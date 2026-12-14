//! The JSON API. Each request has its own connection and transaction.

use std::sync::Arc;

use axum::body::Bytes;
use axum::extract::{DefaultBodyLimit, Path, Query, State};
use axum::http::{header, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post, put};
use axum::{Json, Router};
use serde::Deserialize;
use serde_json::{json, Value};
use tokio_postgres::{Client, Config, NoTls};
use uuid::Uuid;

use crate::sheet::{self, Kind, Sheet};

/// Largest upload.
const MAX_FILE: usize = 100 << 20;

#[derive(Clone)]
pub struct App {
    config: Arc<Config>,
}

/// A message for the user.
pub struct Error(StatusCode, String);

impl From<String> for Error {
    fn from(message: String) -> Self {
        Self(StatusCode::BAD_REQUEST, message)
    }
}

impl From<tokio_postgres::Error> for Error {
    fn from(error: tokio_postgres::Error) -> Self {
        match error.as_db_error() {
            Some(e) => Self(StatusCode::BAD_REQUEST, e.message().to_string()),
            None => Self(StatusCode::BAD_GATEWAY, format!("Database: {error}")),
        }
    }
}

impl IntoResponse for Error {
    fn into_response(self) -> Response {
        (self.0, Json(json!({ "error": self.1 }))).into_response()
    }
}

type Result<T> = std::result::Result<T, Error>;

impl App {
    pub fn new(mut config: Config) -> Self {
        config.application_name("pg-sheet-app");
        Self {
            config: Arc::new(config),
        }
    }

    async fn connect(&self) -> Result<Client> {
        let (client, connection) = self.config.connect(NoTls).await?;
        tokio::spawn(connection);
        // Who changed a cell, for pg_sheet's history
        client
            .batch_execute(
                "SELECT set_config('app.user_id', session_user, false);
                 SET DateStyle = 'ISO, YMD'",
            )
            .await?;
        Ok(client)
    }

    /// Whether the database can be used at all, with a hint if not.
    pub async fn check(&self) -> std::result::Result<(), String> {
        let client = self
            .connect()
            .await
            .map_err(|e| format!("Cannot connect to the database: {}", e.1))?;
        let found = client
            .query_opt(
                "SELECT to_regprocedure('pgsheet.read_model(text)') IS NOT NULL
                 FROM pg_extension WHERE extname = 'pg_sheet'",
                &[],
            )
            .await
            .map_err(|e| e.to_string())?;
        match found.map(|row| row.get::<_, bool>(0)) {
            Some(true) => Ok(()),
            Some(false) => Err(
                "The database has an older pg_sheet. Install 0.4.0 and run: \
                                ALTER EXTENSION pg_sheet UPDATE"
                    .to_string(),
            ),
            None => {
                Err("The database does not have pg_sheet. Run: CREATE EXTENSION pg_sheet".into())
            }
        }
    }
}

pub fn router(app: App) -> Router {
    Router::new()
        .route("/api/sheets", get(list).post(create))
        .route("/api/sources", get(sources))
        .route("/api/sheets/{sheet}", get(read))
        .route("/api/sheets/{sheet}/cells", post(set_cells))
        .route("/api/sheets/{sheet}/history", get(history))
        .route("/api/sheets/{sheet}/changes", get(changes))
        .route("/api/notices", get(notices))
        .route("/api/notices/seen", post(seen))
        .route("/api/sheets/{sheet}/columns", post(add_column))
        .route(
            "/api/sheets/{sheet}/columns/{column}",
            put(change_column).delete(drop_column),
        )
        .route("/api/sheets/{sheet}/columns/{column}/insight", get(insight))
        .route("/api/sheets/{sheet}/columns/{column}/spread", get(spread))
        .route("/api/sheets/{sheet}/file", get(download).post(upload))
        .route("/api/sheets/{sheet}/columns/{column}/labels", get(labels))
        .route("/api/pivots", get(pivots))
        .route(
            "/api/pivots/{pivot}",
            get(read_pivot).put(set_pivot).delete(drop_pivot),
        )
        .route("/api/pivots/{pivot}/rows", post(pivot_rows))
        .route("/api/charts", get(charts))
        .route(
            "/api/charts/{chart}",
            get(read_chart).put(set_chart).delete(drop_chart),
        )
        .route("/api/models", get(models))
        .route(
            "/api/models/{model}",
            get(read_model).put(set_model).delete(drop_model),
        )
        .route("/api/models/{model}/train", post(train_model))
        .route("/api/filters", get(filters))
        .route("/api/filters/{filter}", put(set_filter).delete(drop_filter))
        .route(
            "/api/sheets/{sheet}/columns/{column}/suggestions",
            get(suggestions),
        )
        .route("/api/simulations", get(simulations))
        .route(
            "/api/simulations/{simulation}",
            get(read_simulation)
                .put(set_simulation)
                .delete(drop_simulation),
        )
        .route("/api/names", get(names))
        .route("/api/names/{name}", put(set_name).delete(drop_name))
        .route("/api/import", post(import))
        .layer(DefaultBodyLimit::max(MAX_FILE))
        .with_state(app)
}

async fn list(State(app): State<App>) -> Result<Json<Value>> {
    let rows = app
        .connect()
        .await?
        .query(
            "SELECT name, source_schema || '.' || source_table FROM pgsheet.list_sheets()
             ORDER BY lower(name)",
            &[],
        )
        .await?;
    let sheets: Vec<Value> = rows
        .iter()
        .map(|r| json!({ "name": r.get::<_, String>(0), "source": r.get::<_, String>(1) }))
        .collect();
    Ok(Json(json!(sheets)))
}

/// What a new sheet can be made from, and where an import can go.
async fn sources(State(app): State<App>) -> Result<Json<Value>> {
    let client = app.connect().await?;
    let ours = "n.nspname NOT IN ('pgsheet', 'information_schema') AND n.nspname NOT LIKE 'pg\\_%'";
    let tables = client
        .query(
            &format!(
                "SELECT n.nspname::text, c.relname::text
                 FROM pg_class c
                 JOIN pg_namespace n ON n.oid = c.relnamespace
                 JOIN pg_attribute a ON a.attrelid = c.oid AND a.attname = 'id'
                                    AND a.atttypid = 'uuid'::regtype
                 WHERE c.relkind IN ('r', 'p', 'v', 'f') AND {ours}
                   AND has_table_privilege(c.oid, 'SELECT')
                 ORDER BY 1, 2"
            ),
            &[],
        )
        .await?;
    let schemas = client
        .query(
            &format!(
                "SELECT n.nspname::text FROM pg_namespace n
                 WHERE {ours} AND has_schema_privilege(n.oid, 'CREATE')
                 ORDER BY n.nspname <> 'public', 1"
            ),
            &[],
        )
        .await?;
    let tables: Vec<Value> = tables
        .iter()
        .map(|r| json!({ "schema": r.get::<_, String>(0), "table": r.get::<_, String>(1) }))
        .collect();
    let schemas: Vec<String> = schemas.iter().map(|r| r.get(0)).collect();
    Ok(Json(json!({ "tables": tables, "schemas": schemas })))
}

#[derive(Deserialize)]
struct NewSheet {
    name: String,
    schema: String,
    table: String,
}

async fn create(State(app): State<App>, Json(new): Json<NewSheet>) -> Result<Json<Value>> {
    if new.name.trim().is_empty() {
        return Err("Give the sheet a name".to_string().into());
    }
    app.connect()
        .await?
        .execute(
            "SELECT pgsheet.create_sheet($1, $2, $3)",
            &[&new.name.trim(), &new.schema, &new.table],
        )
        .await?;
    Ok(Json(json!({ "name": new.name.trim() })))
}

/// Which rows to read: a filter's definition as JSON, or a saved filter's name.
#[derive(Deserialize)]
struct Rows {
    filter: Option<String>,
}

async fn read(
    State(app): State<App>,
    Path(name): Path<String>,
    Query(wanted): Query<Rows>,
) -> Result<Json<Sheet>> {
    let mut client = app.connect().await?;
    // Columns and rows from one moment
    let transaction = client
        .build_transaction()
        .isolation_level(tokio_postgres::IsolationLevel::RepeatableRead)
        .read_only(true)
        .start()
        .await?;
    let found = transaction
        .query_opt(
            "SELECT source_schema || '.' || source_table, owner::text, require_reason,
                    pgsheet.may_change(name)
             FROM pgsheet._sheets WHERE name = $1",
            &[&name],
        )
        .await?
        .ok_or_else(|| Error(StatusCode::NOT_FOUND, format!("There is no sheet '{name}'")))?;
    let source = found.get(0);
    let client = transaction.client();
    let columns = sheet::columns(client, &name).await?;
    // pg_sheet checks the filter and writes its condition
    let condition: Option<String> = match wanted.filter.as_deref().map(str::trim) {
        None | Some("") => None,
        Some(text) if text.starts_with('{') => {
            let definition: Value = serde_json::from_str(text).map_err(|e| {
                Error(
                    StatusCode::BAD_REQUEST,
                    format!("The filter is not JSON: {e}"),
                )
            })?;
            let sql = "SELECT pgsheet.filter_sql($1, $2::jsonb)";
            Some(client.query_one(sql, &[&name, &definition]).await?.get(0))
        }
        Some(saved) => {
            let sql = "SELECT pgsheet.filter_sql($1, $2::text)";
            Some(client.query_one(sql, &[&name, &saved]).await?.get(0))
        }
    };
    let rows = sheet::lines(client, &name, &columns, None, condition.as_deref()).await?;
    let view = sheet::ident(&format!("_view_{name}"));
    let count = |condition: Option<&str>| {
        format!(
            "SELECT count(*) FROM pgsheet.{view} v WHERE {}",
            condition.unwrap_or("true")
        )
    };
    let mut kept = rows.len() as i64;
    if kept == sheet::MAX_ROWS {
        kept = client
            .query_one(&count(condition.as_deref()), &[])
            .await?
            .get(0);
    }
    let total = match condition {
        Some(_) => client.query_one(&count(None), &[]).await?.get(0),
        None => kept,
    };
    Ok(Json(Sheet {
        name,
        source,
        owner: found.get(1),
        require_reason: found.get(2),
        may_change: found.get(3),
        columns,
        rows,
        total,
        kept: wanted.filter.as_ref().map(|_| kept),
    }))
}

#[derive(Deserialize)]
struct Edit {
    id: Uuid,
    column: String,
    /// As typed; empty clears the cell.
    text: String,
    /// The worksheet row, for references such as C5.
    row: usize,
    /// Typed, so that `=` starts a formula. Pasted text is taken as it is.
    #[serde(default)]
    typed: bool,
    /// Why, for the record of changes.
    reason: Option<String>,
}

/// Why the changes of a transaction are made: pg_sheet records it with them.
async fn give_reason(client: &Client, reason: Option<&str>) -> Result<()> {
    let reason = reason.map(str::trim).unwrap_or_default();
    client
        .execute("SELECT set_config('pg_sheet.reason', $1, true)", &[&reason])
        .await?;
    Ok(())
}

async fn set_cells(
    State(app): State<App>,
    Path(name): Path<String>,
    Json(edits): Json<Vec<Edit>>,
) -> Result<Json<Value>> {
    let mut client = app.connect().await?;
    let transaction = client.transaction().await?;
    let columns = sheet::columns(transaction.client(), &name).await?;
    let known = sheet::known(transaction.client()).await?;
    let mut formulas = Vec::new();
    for edit in &edits {
        let (id, column) = (&edit.id, &edit.column);
        give_reason(transaction.client(), edit.reason.as_deref()).await?;
        if edit.text.is_empty() {
            transaction
                .execute(
                    "SELECT pgsheet.clear_cell($1, $2, $3)",
                    &[&name, id, column],
                )
                .await?;
        } else if edit.typed && edit.text.starts_with('=') && edit.text.len() > 1 {
            formulas.push((
                id,
                column,
                sheet::formula(&edit.text, &name, &known, edit.row)?,
                edit.reason.as_deref(),
            ));
        } else {
            transaction
                .execute(
                    "SELECT pgsheet.set_value($1, $2, $3, $4)",
                    &[&name, id, column, &edit.text],
                )
                .await?;
        }
    }
    for (id, column, formula, reason) in formulas {
        give_reason(transaction.client(), reason).await?;
        let result: Value = transaction
            .query_one(
                "SELECT pgsheet.set_formula($1, $2, $3, $4)",
                &[&name, id, column, &formula],
            )
            .await?
            .get(0);
        // pg_sheet keeps such a formula for other programs; here it is a mistake
        if let Some(reason) = result["reason"].as_str() {
            return Err(format!("The formula cannot be used: {reason}").into());
        }
    }
    let ids: Vec<Uuid> = edits.iter().map(|e| e.id).collect();
    let rows = sheet::lines(transaction.client(), &name, &columns, Some(&ids), None).await?;
    transaction.commit().await?;
    Ok(Json(json!({ "rows": rows })))
}

#[derive(Deserialize)]
struct NewColumn {
    name: String,
    /// For an input column.
    #[serde(rename = "type")]
    sql_type: Option<String>,
    /// For a calculated column.
    formula: Option<String>,
    #[serde(default)]
    row: usize,
    reason: Option<String>,
}

async fn add_column(
    State(app): State<App>,
    Path(sheet): Path<String>,
    Json(new): Json<NewColumn>,
) -> Result<Json<Value>> {
    let mut client = app.connect().await?;
    let transaction = client.transaction().await?;
    give_reason(transaction.client(), new.reason.as_deref()).await?;
    let columns = sheet::columns(transaction.client(), &sheet).await?;
    let name = new.name.trim();
    // add_formula would turn an existing column into a calculated one
    if columns.iter().any(|c| c.name.eq_ignore_ascii_case(name)) || name.eq_ignore_ascii_case("id")
    {
        return Err(format!("There is already a column '{name}'").into());
    }
    match (&new.formula, &new.sql_type) {
        (Some(formula), _) => {
            let known = sheet::known(transaction.client()).await?;
            let formula = sheet::formula(formula, &sheet, &known, new.row)?;
            transaction
                .execute(
                    "SELECT pgsheet.add_formula($1, $2, $3)",
                    &[&sheet, &name, &formula],
                )
                .await?
        }
        (None, sql_type) => {
            let sql_type = sql_type.as_deref().unwrap_or("text");
            transaction
                .execute(
                    "SELECT pgsheet.add_column($1, $2, $3)",
                    &[&sheet, &name, &sql_type],
                )
                .await?
        }
    };
    transaction.commit().await?;
    Ok(Json(json!({})))
}

#[derive(Deserialize)]
struct ColumnChange {
    name: Option<String>,
    formula: Option<String>,
    #[serde(default)]
    row: usize,
    reason: Option<String>,
}

async fn change_column(
    State(app): State<App>,
    Path((sheet, column)): Path<(String, String)>,
    Json(change): Json<ColumnChange>,
) -> Result<Json<Value>> {
    let mut client = app.connect().await?;
    let transaction = client.transaction().await?;
    give_reason(transaction.client(), change.reason.as_deref()).await?;
    if let Some(formula) = &change.formula {
        let columns = sheet::columns(transaction.client(), &sheet).await?;
        let found = columns.iter().find(|c| c.name == column);
        if found.is_none_or(|c| c.kind != Kind::Calculated) {
            return Err(format!("'{column}' is not a calculated column").into());
        }
        let known = sheet::known(transaction.client()).await?;
        let formula = sheet::formula(formula, &sheet, &known, change.row)?;
        transaction
            .execute(
                "SELECT pgsheet.add_formula($1, $2, $3)",
                &[&sheet, &column, &formula],
            )
            .await?;
    }
    if let Some(name) = &change.name {
        transaction
            .execute(
                "SELECT pgsheet.rename_column($1, $2, $3)",
                &[&sheet, &column, &name.trim()],
            )
            .await?;
    }
    transaction.commit().await?;
    Ok(Json(json!({})))
}

async fn insight(
    State(app): State<App>,
    Path((sheet, column)): Path<(String, String)>,
) -> Result<Json<Value>> {
    let client = app.connect().await?;
    let columns = sheet::columns(&client, &sheet).await?;
    let found = columns
        .iter()
        .find(|c| c.name == column)
        .ok_or_else(|| format!("There is no column '{column}'"))?;
    Ok(Json(sheet::insight(&client, &sheet, found).await?))
}

#[derive(Deserialize)]
struct SpreadAt {
    row: Uuid,
    above: Option<f64>,
}

/// The spread of one distribution cell: mean, P5, P50, P95, a histogram, and
/// the chance above a number, all from the sheet's own draws.
async fn spread(
    State(app): State<App>,
    Path((sheet, column)): Path<(String, String)>,
    Query(at): Query<SpreadAt>,
) -> Result<Json<Value>> {
    let client = app.connect().await?;
    let mut described: Value = client
        .query_one(
            "SELECT pgsheet.describe_cell($1, $2, $3)",
            &[&sheet, &at.row, &column],
        )
        .await?
        .get(0);
    if let (Some(above), Some(map)) = (at.above, described.as_object_mut()) {
        let sql = format!(
            "SELECT pgsheet._sim('above', v.{}::text, s.simulation_runs, $1 || '/' || v.\"id\"::text, $3, NULL)
             FROM pgsheet.{} v, pgsheet._sheets s WHERE s.name = $1 AND v.\"id\" = $2",
            sheet::ident(&column),
            sheet::ident(&format!("_view_{sheet}"))
        );
        let chance: Option<f64> = client
            .query_opt(&sql, &[&sheet, &at.row, &above])
            .await?
            .and_then(|r| r.get(0));
        map.insert(
            "above".to_string(),
            json!({ "at": above, "chance": chance }),
        );
    }
    Ok(Json(described))
}

#[derive(Deserialize)]
struct Why {
    reason: Option<String>,
}

async fn drop_column(
    State(app): State<App>,
    Path((sheet, column)): Path<(String, String)>,
    Query(why): Query<Why>,
) -> Result<Json<Value>> {
    let mut client = app.connect().await?;
    let transaction = client.transaction().await?;
    give_reason(transaction.client(), why.reason.as_deref()).await?;
    transaction
        .execute("SELECT pgsheet.drop_column($1, $2)", &[&sheet, &column])
        .await?;
    transaction.commit().await?;
    Ok(Json(json!({})))
}

#[derive(Deserialize)]
struct CellAt {
    row: Uuid,
    column: String,
}

/// The changes of one cell, newest first.
async fn history(
    State(app): State<App>,
    Path(sheet): Path<String>,
    Query(at): Query<CellAt>,
) -> Result<Json<Value>> {
    let client = app.connect().await?;
    let rows = client
        .query(
            "SELECT json_build_object(
                 'old', COALESCE(old_formula, old_value), 'new', COALESCE(new_formula, new_value),
                 'who', COALESCE(modified_by, db_user), 'role', db_user, 'when', modified_at,
                 'reason', reason)
             FROM pgsheet.cell_history($1, $2, $3, 50)",
            &[&sheet, &at.row, &at.column],
        )
        .await?;
    Ok(Json(Value::Array(rows.iter().map(|r| r.get(0)).collect())))
}

/// The changes of a sheet's columns, formulas, pivots and charts, newest first.
async fn changes(State(app): State<App>, Path(sheet): Path<String>) -> Result<Json<Value>> {
    let client = app.connect().await?;
    let rows = client
        .query(
            "SELECT json_build_object(
                 'object', object, 'name', object_name, 'action', action,
                 'old', old->>'formula_expr', 'new', new->>'formula_expr',
                 'who', COALESCE(app_user, db_user), 'role', db_user, 'when', changed_at,
                 'reason', reason)
             FROM pgsheet.definition_changes($1, 200)",
            &[&sheet],
        )
        .await?;
    Ok(Json(Value::Array(rows.iter().map(|r| r.get(0)).collect())))
}

/// What the owners of sheets should know: those of the database user.
async fn notices(State(app): State<App>) -> Result<Json<Value>> {
    let client = app.connect().await?;
    // Another deployed pg_augur model changes predictions silently; tell first
    if let Err(e) = client.query_one("SELECT pgsheet.check_models()", &[]).await {
        eprintln!("could not check the models of PREDICT columns: {e}");
    }
    // And models' predictions on new rows: remembered, and checked
    if let Err(e) = client.query_one("SELECT pgsheet.watch_models()", &[]).await {
        eprintln!("could not watch the models: {e}");
    }
    let rows = client
        .query(
            "SELECT json_build_object('id', id, 'sheet', sheet_name, 'kind', kind,
                                      'message', message, 'when', created_at)
             FROM pgsheet.notices()",
            &[],
        )
        .await?;
    Ok(Json(Value::Array(rows.iter().map(|r| r.get(0)).collect())))
}

#[derive(Deserialize)]
struct Seen {
    id: Option<i64>,
}

async fn seen(State(app): State<App>, Json(seen): Json<Seen>) -> Result<Json<Value>> {
    let client = app.connect().await?;
    let count: i64 = client
        .query_one("SELECT pgsheet.mark_seen($1)", &[&seen.id])
        .await?
        .get(0);
    Ok(Json(json!({ "seen": count })))
}

/// Named values, such as a VAT rate.
async fn names(State(app): State<App>) -> Result<Json<Value>> {
    let client = app.connect().await?;
    let rows = client
        .query("SELECT name, value FROM pgsheet.list_names()", &[])
        .await?;
    let names: Vec<Value> = rows
        .iter()
        .map(|r| json!({ "name": r.get::<_, String>(0), "value": r.get::<_, String>(1) }))
        .collect();
    Ok(Json(json!(names)))
}

#[derive(Deserialize)]
struct NewValue {
    /// As typed: `21%` is 0.21.
    value: String,
    /// Must not exist yet.
    #[serde(default)]
    new: bool,
}

async fn set_name(
    State(app): State<App>,
    Path(name): Path<String>,
    Json(new): Json<NewValue>,
) -> Result<Json<Value>> {
    let mut client = app.connect().await?;
    let transaction = client.transaction().await?;
    let names = sheet::known(transaction.client()).await?.names;
    if new.new && names.contains(&name.trim().to_lowercase()) {
        return Err(format!("There is already a value '{name}'").into());
    }
    transaction
        .execute(
            "SELECT pgsheet.set_name($1, $2)",
            &[&name, &sheet::without_percent(&new.value)],
        )
        .await?;
    transaction.commit().await?;
    Ok(Json(json!({})))
}

async fn drop_name(State(app): State<App>, Path(name): Path<String>) -> Result<Json<Value>> {
    app.connect()
        .await?
        .execute("SELECT pgsheet.drop_name($1)", &[&name])
        .await?;
    Ok(Json(json!({})))
}

async fn pivots(State(app): State<App>) -> Result<Json<Value>> {
    let client = app.connect().await?;
    let rows = client
        .query(
            "SELECT name, sheet_name FROM pgsheet.list_pivots() ORDER BY lower(name)",
            &[],
        )
        .await?;
    let pivots: Vec<Value> = rows
        .iter()
        .map(|r| json!({ "name": r.get::<_, String>(0), "sheet": r.get::<_, String>(1) }))
        .collect();
    Ok(Json(json!(pivots)))
}

/// A pivot with the columns it can use. If it has no table, `problem` says
/// why, so that it can be changed.
async fn read_pivot(State(app): State<App>, Path(name): Path<String>) -> Result<Json<Value>> {
    let client = app.connect().await?;
    let found = client
        .query_opt(
            "SELECT sheet_name, definition FROM pgsheet.list_pivots() WHERE name = $1",
            &[&name],
        )
        .await?
        .ok_or_else(|| Error(StatusCode::NOT_FOUND, format!("There is no pivot '{name}'")))?;
    let (sheet, definition): (String, Value) = (found.get(0), found.get(1));
    let columns = sheet::columns(&client, &sheet).await?;
    let table = client
        .query_one("SELECT pgsheet.read_pivot($1)", &[&name])
        .await;
    let (table, problem) = match table {
        Ok(row) => (row.get::<_, Value>(0), Value::Null),
        Err(e) => match e.as_db_error() {
            Some(e) => (Value::Null, json!(e.message())),
            None => return Err(e.into()),
        },
    };
    Ok(Json(json!({
        "name": name, "sheet": sheet, "columns": columns,
        "definition": definition, "table": table, "problem": problem,
    })))
}

/// A pivot or chart to make or change.
#[derive(Deserialize)]
struct NewDefinition {
    sheet: String,
    definition: Value,
    /// Must not exist yet.
    #[serde(default)]
    new: bool,
}

async fn set_pivot(
    State(app): State<App>,
    Path(name): Path<String>,
    Json(pivot): Json<NewDefinition>,
) -> Result<Json<Value>> {
    let client = app.connect().await?;
    if pivot.new {
        let sql = "SELECT 1 FROM pgsheet.list_pivots() WHERE name = $1";
        if client.query_opt(sql, &[&name]).await?.is_some() {
            return Err(format!("There is already a pivot '{name}'").into());
        }
    }
    client
        .execute(
            "SELECT pgsheet.set_pivot($1, $2, $3)",
            &[&name, &pivot.sheet, &pivot.definition],
        )
        .await?;
    read_pivot(State(app), Path(name)).await
}

async fn drop_pivot(State(app): State<App>, Path(name): Path<String>) -> Result<Json<Value>> {
    app.connect()
        .await?
        .execute("SELECT pgsheet.drop_pivot($1)", &[&name])
        .await?;
    Ok(Json(json!({})))
}

async fn charts(State(app): State<App>) -> Result<Json<Value>> {
    let client = app.connect().await?;
    let rows = client
        .query(
            "SELECT name, sheet_name, definition->>'pivot', definition->>'kind'
             FROM pgsheet.list_charts() ORDER BY lower(name)",
            &[],
        )
        .await?;
    let charts: Vec<Value> = rows
        .iter()
        .map(|r| {
            json!({
                "name": r.get::<_, String>(0), "sheet": r.get::<_, String>(1),
                "pivot": r.get::<_, Option<String>>(2), "kind": r.get::<_, Option<String>>(3),
            })
        })
        .collect();
    Ok(Json(json!(charts)))
}

/// A chart with its data, and the columns and pivots it can use. If it
/// cannot be drawn, `problem` says why, so that it can be changed.
async fn read_chart(State(app): State<App>, Path(name): Path<String>) -> Result<Json<Value>> {
    let client = app.connect().await?;
    let found = client
        .query_opt(
            "SELECT sheet_name, definition FROM pgsheet.list_charts() WHERE name = $1",
            &[&name],
        )
        .await?
        .ok_or_else(|| Error(StatusCode::NOT_FOUND, format!("There is no chart '{name}'")))?;
    let (sheet, definition): (String, Value) = (found.get(0), found.get(1));
    let columns = sheet::columns(&client, &sheet).await?;
    let pivots: Vec<String> = client
        .query(
            "SELECT name FROM pgsheet.list_pivots() WHERE sheet_name = $1 ORDER BY lower(name)",
            &[&sheet],
        )
        .await?
        .iter()
        .map(|r| r.get(0))
        .collect();
    let data = client
        .query_one("SELECT pgsheet.read_chart($1)", &[&name])
        .await;
    let (data, problem) = match data {
        Ok(row) => (row.get::<_, Value>(0), Value::Null),
        Err(e) => match e.as_db_error() {
            Some(e) => (Value::Null, json!(e.message())),
            None => return Err(e.into()),
        },
    };
    Ok(Json(json!({
        "name": name, "sheet": sheet, "columns": columns, "pivots": pivots,
        "definition": definition, "data": data, "problem": problem,
    })))
}

async fn set_chart(
    State(app): State<App>,
    Path(name): Path<String>,
    Json(chart): Json<NewDefinition>,
) -> Result<Json<Value>> {
    let client = app.connect().await?;
    if chart.new {
        let sql = "SELECT 1 FROM pgsheet.list_charts() WHERE name = $1";
        if client.query_opt(sql, &[&name]).await?.is_some() {
            return Err(format!("There is already a chart '{name}'").into());
        }
    }
    client
        .execute(
            "SELECT pgsheet.set_chart($1, $2, $3)",
            &[&name, &chart.sheet, &chart.definition],
        )
        .await?;
    read_chart(State(app), Path(name)).await
}

async fn drop_chart(State(app): State<App>, Path(name): Path<String>) -> Result<Json<Value>> {
    app.connect()
        .await?
        .execute("SELECT pgsheet.drop_chart($1)", &[&name])
        .await?;
    Ok(Json(json!({})))
}

async fn models(State(app): State<App>) -> Result<Json<Value>> {
    let client = app.connect().await?;
    let rows = client
        .query(
            "SELECT name, sheet_name FROM pgsheet.list_models() ORDER BY lower(name)",
            &[],
        )
        .await?;
    let found: Vec<Value> = rows
        .iter()
        .map(|r| json!({ "name": r.get::<_, String>(0), "sheet": r.get::<_, String>(1) }))
        .collect();
    Ok(Json(json!(found)))
}

/// A model with what pg_sheet knows of it, the sheet's columns and saved
/// filters, and whether pg_augur is there to train it.
async fn read_model(State(app): State<App>, Path(name): Path<String>) -> Result<Json<Value>> {
    let client = app.connect().await?;
    // New rows predicted first, so that the page is up to date
    if let Err(e) = client.query_one("SELECT pgsheet.watch_models()", &[]).await {
        eprintln!("could not watch the models: {e}");
    }
    let mut shown: Value = client
        .query_one("SELECT pgsheet.read_model($1)", &[&name])
        .await?
        .get(0);
    let sheet = shown["sheet"].as_str().unwrap_or_default().to_string();
    let columns = sheet::columns(&client, &sheet).await?;
    let filters: Vec<String> = client
        .query(
            "SELECT name FROM pgsheet.list_filters() WHERE sheet_name = $1 ORDER BY lower(name)",
            &[&sheet],
        )
        .await?
        .iter()
        .map(|r| r.get(0))
        .collect();
    let augur: bool = client
        .query_one(
            "SELECT to_regprocedure('pgaugur.experiment(text,boolean)') IS NOT NULL",
            &[],
        )
        .await?
        .get(0);
    if let Some(map) = shown.as_object_mut() {
        map.insert("columns".into(), json!(columns));
        map.insert("filters".into(), json!(filters));
        map.insert("augur".into(), json!(augur));
    }
    Ok(Json(shown))
}

async fn set_model(
    State(app): State<App>,
    Path(name): Path<String>,
    Json(model): Json<NewDefinition>,
) -> Result<Json<Value>> {
    let client = app.connect().await?;
    if model.new {
        let sql = "SELECT 1 FROM pgsheet.list_models() WHERE name = $1";
        if client.query_opt(sql, &[&name]).await?.is_some() {
            return Err(format!("There is already a model '{name}'").into());
        }
    }
    client
        .execute(
            "SELECT pgsheet.set_model($1, $2, $3)",
            &[&name, &model.sheet, &model.definition],
        )
        .await?;
    read_model(State(app), Path(name)).await
}

/// Trains in this request, or in pg_augur's worker on a big training set
/// (pgsheet.train_model decides); the page then shows the training.
async fn train_model(State(app): State<App>, Path(name): Path<String>) -> Result<Json<Value>> {
    app.connect()
        .await?
        .execute("SELECT pgsheet.train_model($1)", &[&name])
        .await?;
    read_model(State(app), Path(name)).await
}

async fn drop_model(State(app): State<App>, Path(name): Path<String>) -> Result<Json<Value>> {
    app.connect()
        .await?
        .execute("SELECT pgsheet.drop_model($1)", &[&name])
        .await?;
    Ok(Json(json!({})))
}

async fn filters(State(app): State<App>) -> Result<Json<Value>> {
    let client = app.connect().await?;
    let rows = client
        .query(
            "SELECT name, sheet_name, definition FROM pgsheet.list_filters() ORDER BY lower(name)",
            &[],
        )
        .await?;
    let found: Vec<Value> = rows
        .iter()
        .map(|r| {
            json!({
                "name": r.get::<_, String>(0),
                "sheet": r.get::<_, String>(1),
                "definition": r.get::<_, Value>(2),
            })
        })
        .collect();
    Ok(Json(json!(found)))
}

async fn set_filter(
    State(app): State<App>,
    Path(name): Path<String>,
    Json(filter): Json<NewDefinition>,
) -> Result<Json<Value>> {
    let client = app.connect().await?;
    if filter.new {
        let sql = "SELECT 1 FROM pgsheet.list_filters() WHERE name = $1";
        if client.query_opt(sql, &[&name]).await?.is_some() {
            return Err(format!("There is already a filter '{name}'").into());
        }
    }
    client
        .execute(
            "SELECT pgsheet.set_filter($1, $2, $3)",
            &[&name, &filter.sheet, &filter.definition],
        )
        .await?;
    Ok(Json(json!({ "name": name })))
}

async fn drop_filter(State(app): State<App>, Path(name): Path<String>) -> Result<Json<Value>> {
    app.connect()
        .await?
        .execute("SELECT pgsheet.drop_filter($1)", &[&name])
        .await?;
    Ok(Json(json!({})))
}

/// Filters worth offering for a column, from pg_sheet.
async fn suggestions(
    State(app): State<App>,
    Path((sheet, column)): Path<(String, String)>,
) -> Result<Json<Value>> {
    let found: Value = app
        .connect()
        .await?
        .query_one("SELECT pgsheet.suggest_filters($1, $2)", &[&sheet, &column])
        .await?
        .get(0);
    Ok(Json(found))
}

async fn simulations(State(app): State<App>) -> Result<Json<Value>> {
    let client = app.connect().await?;
    let rows = client
        .query(
            "SELECT name, sheet_name FROM pgsheet.list_simulations() ORDER BY lower(name)",
            &[],
        )
        .await?;
    let found: Vec<Value> = rows
        .iter()
        .map(|r| json!({ "name": r.get::<_, String>(0), "sheet": r.get::<_, String>(1) }))
        .collect();
    Ok(Json(json!(found)))
}

/// A simulation with its results and the sheet's columns. If it cannot be
/// drawn, `problem` says why, so that it can be changed.
async fn read_simulation(State(app): State<App>, Path(name): Path<String>) -> Result<Json<Value>> {
    let client = app.connect().await?;
    let found = client
        .query_opt(
            "SELECT sheet_name, definition FROM pgsheet.list_simulations() WHERE name = $1",
            &[&name],
        )
        .await?
        .ok_or_else(|| {
            Error(
                StatusCode::NOT_FOUND,
                format!("There is no simulation '{name}'"),
            )
        })?;
    let (sheet, definition): (String, Value) = (found.get(0), found.get(1));
    let columns = sheet::columns(&client, &sheet).await?;
    let data = client
        .query_one("SELECT pgsheet.read_simulation($1)", &[&name])
        .await;
    let (data, problem) = match data {
        Ok(row) => (row.get::<_, Value>(0), Value::Null),
        Err(e) => match e.as_db_error() {
            Some(e) => (Value::Null, json!(e.message())),
            None => return Err(e.into()),
        },
    };
    Ok(Json(json!({
        "name": name, "sheet": sheet, "columns": columns,
        "definition": definition, "data": data, "problem": problem,
    })))
}

async fn set_simulation(
    State(app): State<App>,
    Path(name): Path<String>,
    Json(simulation): Json<NewDefinition>,
) -> Result<Json<Value>> {
    let client = app.connect().await?;
    if simulation.new {
        let sql = "SELECT 1 FROM pgsheet.list_simulations() WHERE name = $1";
        if client.query_opt(sql, &[&name]).await?.is_some() {
            return Err(format!("There is already a simulation '{name}'").into());
        }
    }
    client
        .execute(
            "SELECT pgsheet.set_simulation($1, $2, $3)",
            &[&name, &simulation.sheet, &simulation.definition],
        )
        .await?;
    read_simulation(State(app), Path(name)).await
}

async fn drop_simulation(State(app): State<App>, Path(name): Path<String>) -> Result<Json<Value>> {
    app.connect()
        .await?
        .execute("SELECT pgsheet.drop_simulation($1)", &[&name])
        .await?;
    Ok(Json(json!({})))
}

/// Labels of a row and a column of a pivot.
#[derive(Deserialize)]
struct Behind {
    row: Value,
    column: Value,
}

/// Rows shown behind one number.
const MAX_BEHIND: i32 = 200;

async fn pivot_rows(
    State(app): State<App>,
    Path(name): Path<String>,
    Json(behind): Json<Behind>,
) -> Result<Json<Value>> {
    let found = app
        .connect()
        .await?
        .query_one(
            "SELECT pgsheet.pivot_rows($1, $2, $3, $4)",
            &[&name, &behind.row, &behind.column, &MAX_BEHIND],
        )
        .await?
        .get(0);
    Ok(Json(found))
}

#[derive(Deserialize)]
struct Labels {
    by: Option<String>,
}

async fn labels(
    State(app): State<App>,
    Path((sheet, column)): Path<(String, String)>,
    Query(options): Query<Labels>,
) -> Result<Json<Value>> {
    let found = app
        .connect()
        .await?
        .query_one(
            "SELECT pgsheet.pivot_labels($1, $2, $3)",
            &[&sheet, &column, &options.by],
        )
        .await?
        .get(0);
    Ok(Json(found))
}

async fn download(State(app): State<App>, Path(sheet): Path<String>) -> Result<Response> {
    let file: Vec<u8> = app
        .connect()
        .await?
        .query_one("SELECT pgsheet.export_sheet($1)", &[&sheet])
        .await?
        .get(0);
    let kind = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet";
    // The page names the file
    Ok(([(header::CONTENT_TYPE, kind)], file).into_response())
}

#[derive(Deserialize)]
struct Upload {
    #[serde(default)]
    overwrite: bool,
}

async fn upload(
    State(app): State<App>,
    Path(sheet): Path<String>,
    Query(options): Query<Upload>,
    file: Bytes,
) -> Result<Json<Value>> {
    let report = app
        .connect()
        .await?
        .query_one(
            "SELECT pgsheet.reimport_sheet($1, $2, $3)",
            &[&sheet, &file.as_ref(), &options.overwrite],
        )
        .await?
        .get(0);
    Ok(Json(report))
}

#[derive(Deserialize)]
struct Import {
    schema: String,
    name: Option<String>,
}

async fn import(
    State(app): State<App>,
    Query(options): Query<Import>,
    file: Bytes,
) -> Result<Json<Value>> {
    let name = options.name.filter(|n| !n.trim().is_empty());
    let report = app
        .connect()
        .await?
        .query_one(
            "SELECT pgsheet.import_xlsx($1, $2, $3)",
            &[&file.as_ref(), &options.schema, &name],
        )
        .await?
        .get(0);
    Ok(Json(report))
}
