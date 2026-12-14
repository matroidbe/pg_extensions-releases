//! A local web app for pg_sheet. See design/sheet_app/README.md.

mod api;
mod guard;
mod sheet;

use axum::body::Body;
use axum::http::{header, StatusCode, Uri};
use axum::response::{IntoResponse, Response};

const USAGE: &str = "\
Usage: pg-sheet-app [--port <port>] [--allow-host <name>] <connection string>

  pg-sheet-app postgres://me@localhost/mydb
  pg-sheet-app 'host=/var/run/postgresql dbname=mydb user=me'

The connection string can also be in DATABASE_URL, which keeps a password out of
the process list. The app listens on 127.0.0.1, by default on port 8765.

--allow-host also accepts requests for that name, for a proxy such as
`tailscale serve`. Anyone who can reach it can then change sheets: there is no
login.";

/// The built web page. Without one (`npm run build` was not run) the app
/// starts and says so.
#[derive(rust_embed::RustEmbed)]
#[folder = "web/dist"]
#[allow_missing = true]
struct Web;

#[tokio::main]
async fn main() {
    if let Err(e) = run().await {
        eprintln!("{e}");
        std::process::exit(1);
    }
}

async fn run() -> Result<(), String> {
    let mut port: u16 = 8765;
    let mut database = std::env::var("DATABASE_URL").ok();
    let mut hosts: Vec<String> = Vec::new();
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--port" => {
                let value = args.next().unwrap_or_default();
                port = value
                    .parse()
                    .map_err(|_| format!("Invalid port '{value}'"))?;
            }
            "--allow-host" => match args.next() {
                Some(name) if !name.is_empty() && !name.contains([':', '/']) => {
                    hosts.push(name.to_lowercase());
                }
                _ => return Err("--allow-host needs a name, such as box.example.ts.net".into()),
            },
            "-h" | "--help" => {
                println!("{USAGE}");
                return Ok(());
            }
            _ if arg.starts_with('-') => return Err(format!("Unknown option {arg}\n\n{USAGE}")),
            _ => database = Some(arg),
        }
    }
    let database = database.ok_or(USAGE)?;
    let config: tokio_postgres::Config = database
        .parse()
        .map_err(|e| format!("Invalid connection string: {e}"))?;
    let app = api::App::new(config);
    app.check().await?;

    let router = api::router(app)
        .fallback(web_page)
        .layer(axum::middleware::from_fn_with_state(
            std::sync::Arc::new(hosts.clone()),
            guard::local_only,
        ));
    let listener = tokio::net::TcpListener::bind(("127.0.0.1", port))
        .await
        .map_err(|e| format!("Cannot listen on port {port}: {e}"))?;
    println!("pg_sheet is at http://localhost:{port}  (Ctrl+C stops it)");
    for host in &hosts {
        println!("Also accepted for {host}");
    }
    axum::serve(listener, router)
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await
        .map_err(|e| e.to_string())
}

async fn web_page(uri: Uri) -> Response {
    let path = match uri.path().trim_start_matches('/') {
        "" => "index.html",
        path => path,
    };
    let Some(file) = Web::get(path) else {
        let message = if Web::get("index.html").is_none() {
            "The web page is not built. Run `npm ci && npm run build` in crates/sheet_app/web, \
             then build the app again."
        } else {
            "Not found"
        };
        return (StatusCode::NOT_FOUND, message).into_response();
    };
    let kind = match path.rsplit('.').next().unwrap_or_default() {
        "html" => "text/html; charset=utf-8",
        "js" => "text/javascript; charset=utf-8",
        "css" => "text/css; charset=utf-8",
        "svg" => "image/svg+xml",
        _ => "application/octet-stream",
    };
    // No scripts or requests from or to anywhere else. Univer needs inline styles.
    let policy = "default-src 'self'; style-src 'self' 'unsafe-inline'; \
                  img-src 'self' data: blob:; font-src 'self' data:; frame-ancestors 'none'";
    Response::builder()
        .header(header::CONTENT_TYPE, kind)
        .header(header::CONTENT_SECURITY_POLICY, policy)
        .header(header::X_CONTENT_TYPE_OPTIONS, "nosniff")
        .body(Body::from(file.data.into_owned()))
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}
