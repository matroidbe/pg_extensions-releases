//! Only the app's own page may use the server.
//!
//! There is no login, so a page on the internet, opened in the same browser,
//! must not get through.

use std::sync::Arc;

use axum::extract::{Request, State};
use axum::http::{header, HeaderMap, Method, StatusCode};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};

/// Sent by our page. Another origin cannot add it: the browser first asks for
/// permission, which is never given.
pub const HEADER: &str = "x-sheet-app";

/// `hosts` are names besides localhost, given with `--allow-host`.
pub async fn local_only(
    State(hosts): State<Arc<Vec<String>>>,
    request: Request,
    next: Next,
) -> Response {
    match check(request.method(), request.headers(), &hosts) {
        Ok(()) => next.run(request).await,
        Err(reason) => (StatusCode::FORBIDDEN, reason).into_response(),
    }
}

fn check(method: &Method, headers: &HeaderMap, hosts: &[String]) -> Result<(), &'static str> {
    // A name on the internet can be pointed at 127.0.0.1 (DNS rebinding)
    let host = headers
        .get(header::HOST)
        .and_then(|h| h.to_str().ok())
        .unwrap_or_default();
    let name = host.rsplit_once(':').map_or(host, |(name, _)| name);
    let allowed = hosts.iter().any(|h| h.eq_ignore_ascii_case(name));
    if !matches!(name, "localhost" | "127.0.0.1") && !allowed {
        return Err("Open the app as http://localhost");
    }
    if !matches!(*method, Method::GET | Method::HEAD) && !headers.contains_key(HEADER) {
        return Err("This request did not come from the app");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn allowed(method: Method, host: &str, ours: bool) -> bool {
        let mut headers = HeaderMap::new();
        headers.insert(header::HOST, host.parse().unwrap());
        if ours {
            headers.insert(HEADER, "1".parse().unwrap());
        }
        check(&method, &headers, &["box.example.ts.net".to_string()]).is_ok()
    }

    #[test]
    fn only_our_own_page() {
        assert!(allowed(Method::GET, "localhost:8765", false));
        assert!(allowed(Method::POST, "127.0.0.1:8765", true));
        assert!(!allowed(Method::POST, "localhost:8765", false));
        assert!(!allowed(Method::DELETE, "localhost:8765", false));
        assert!(allowed(Method::POST, "Box.example.ts.net", true));
        assert!(!allowed(Method::POST, "box.example.ts.net", false));
        assert!(!allowed(Method::GET, "evil.box.example.ts.net", true));
        for host in [
            "evil.example",
            "localhost.evil.example:8765",
            "evil.example:80",
            "",
        ] {
            assert!(!allowed(Method::GET, host, true), "{host}");
        }
    }
}
