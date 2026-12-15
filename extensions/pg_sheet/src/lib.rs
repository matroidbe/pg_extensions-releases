#![allow(clippy::type_complexity)]
//! pg_sheet: Domain-aware spreadsheet overlays for PostgreSQL
//!
//! Creates transparent overlay tables on top of existing entity tables,
//! enabling spreadsheet-like editing with formulas, snapshots, audit trails,
//! and cell locking — without modifying the source data.
//!
//! Key concepts:
//! - **Source table**: the real entity data (read-only from the sheet's perspective)
//! - **Overlay table**: per-cell overrides, formulas, and extra columns
//! - **Merged view**: source LEFT JOIN overlay — what users see
//! - **Formula columns**: SQL expressions computed in the merged view
//! - **Cell formulas**: per-cell Excel-like formulas (=SUM, =IF, etc.)
//! - **Snapshots**: point-in-time captures of overlay state
//! - **Audit**: every cell change is recorded
//! - **Locking**: prevent concurrent cell edits

use pgrx::prelude::*;

mod audit;
mod cells;
mod chart_files;
#[cfg(any(test, feature = "pg_test"))]
mod chart_tests;
mod charts;
mod columns;
mod engine;
#[cfg(any(test, feature = "pg_test"))]
mod engine_tests;
pub mod error;
pub mod excel;
mod excel_formula;
#[cfg(any(test, feature = "pg_test"))]
mod filter_tests;
mod filters;
pub mod formulas;
mod governance;
#[cfg(any(test, feature = "pg_test"))]
mod governance_tests;
mod ident;
mod import;
#[cfg(any(test, feature = "pg_test"))]
mod import_tests;
mod locking;
mod loose;
#[cfg(any(test, feature = "pg_test"))]
mod model_tests;
mod models;
mod names;
#[cfg(any(test, feature = "pg_test"))]
mod names_tests;
#[cfg(any(test, feature = "pg_test"))]
mod pivot_file_tests;
mod pivot_files;
#[cfg(any(test, feature = "pg_test"))]
mod pivot_tests;
mod pivots;
mod predict;
#[cfg(any(test, feature = "pg_test"))]
mod predict_tests;
#[cfg(any(test, feature = "pg_test"))]
mod scale_tests;
#[cfg(any(test, feature = "pg_test"))]
mod sheet_tests;
mod sheets;
mod simulation;
#[cfg(any(test, feature = "pg_test"))]
mod simulation_tests;
mod simulations;
mod snapshots;
pub mod translate;
pub mod types;
#[cfg(any(test, feature = "pg_test"))]
mod watch_tests;
mod xlsx;
#[cfg(any(test, feature = "pg_test"))]
mod xlsx_tests;

pub use error::PgSheetError;

pgrx::pg_module_magic!();

// =============================================================================
// Extension Documentation
// =============================================================================

/// Returns the extension documentation.
#[pg_extern]
fn extension_docs() -> &'static str {
    include_str!("../README.md")
}

// =============================================================================
// Bootstrap SQL — Creates metadata tables
// =============================================================================

pgrx::extension_sql!(
    r#"
-- Schema is created by control file (schema = pgsheet)

-- Sheet metadata
CREATE TABLE IF NOT EXISTS pgsheet._sheets (
    name text PRIMARY KEY,
    source_schema text NOT NULL,
    source_table text NOT NULL,
    source_filter text,
    created_at timestamptz DEFAULT now(),
    created_by text DEFAULT current_setting('app.user_id', true),
    source_readonly boolean NOT NULL DEFAULT true,
    owner regrole NOT NULL DEFAULT (CURRENT_USER)::text::regrole,
    require_reason boolean NOT NULL DEFAULT false,
    simulation_runs integer NOT NULL DEFAULT 10000
        CHECK (simulation_runs BETWEEN 1 AND 1000000)
);

-- Column metadata (source + overlay + formula columns)
CREATE TABLE IF NOT EXISTS pgsheet._columns (
    sheet_name text NOT NULL REFERENCES pgsheet._sheets(name) ON DELETE CASCADE,
    col_name text NOT NULL,
    col_type text NOT NULL DEFAULT 'text',
    is_source boolean NOT NULL DEFAULT false,
    is_formula boolean NOT NULL DEFAULT false,
    formula_expr text,
    formula_sql text,
    default_value text,
    PRIMARY KEY (sheet_name, col_name)
);

-- Snapshot metadata
CREATE TABLE IF NOT EXISTS pgsheet._snapshots (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    sheet_name text NOT NULL REFERENCES pgsheet._sheets(name) ON DELETE CASCADE,
    label text,
    cell_count bigint DEFAULT 0,
    created_at timestamptz DEFAULT now(),
    created_by text DEFAULT current_setting('app.user_id', true)
);

CREATE INDEX IF NOT EXISTS idx_snapshots_sheet
    ON pgsheet._snapshots(sheet_name, created_at DESC);

-- Frozen forecasts: what each distribution cell said when a snapshot was
-- taken. See design/pg_sheet/simulation.md.
CREATE TABLE IF NOT EXISTS pgsheet._forecasts (
    snapshot_id uuid NOT NULL REFERENCES pgsheet._snapshots(id) ON DELETE CASCADE,
    sheet_name text NOT NULL,
    entity_id uuid NOT NULL,
    col_name text NOT NULL,
    recipe text NOT NULL,
    mean double precision,
    sd double precision,
    p5 double precision,
    p50 double precision,
    p95 double precision,
    PRIMARY KEY (snapshot_id, entity_id, col_name)
);

-- The deployed pg_augur model each sheet last predicted with, to tell its
-- owners when another is deployed. See design/pg_sheet/simulation.md.
CREATE TABLE IF NOT EXISTS pgsheet._models_seen (
    sheet_name text NOT NULL REFERENCES pgsheet._sheets(name) ON DELETE CASCADE,
    project text NOT NULL,
    model_id bigint,
    PRIMARY KEY (sheet_name, project)
);

-- Simulations: the total of a distribution column, how sure it is and what
-- drives it. See design/pg_sheet/simulation.md.
CREATE TABLE IF NOT EXISTS pgsheet._simulations (
    name text PRIMARY KEY,
    sheet_name text NOT NULL REFERENCES pgsheet._sheets(name) ON DELETE CASCADE,
    definition jsonb NOT NULL,
    created_by text DEFAULT current_setting('app.user_id', true),
    created_at timestamptz NOT NULL DEFAULT now()
);

-- Saved filters: a named view of a sheet's rows. See design/pg_sheet/filters.md.
CREATE TABLE IF NOT EXISTS pgsheet._filters (
    name text PRIMARY KEY,
    sheet_name text NOT NULL REFERENCES pgsheet._sheets(name) ON DELETE CASCADE,
    definition jsonb NOT NULL,
    created_by text DEFAULT current_setting('app.user_id', true),
    created_at timestamptz NOT NULL DEFAULT now()
);

-- Models: a column learned from others with pg_augur. See design/pg_sheet/models.md.
CREATE TABLE IF NOT EXISTS pgsheet._models (
    name text PRIMARY KEY,
    sheet_name text NOT NULL REFERENCES pgsheet._sheets(name) ON DELETE CASCADE,
    definition jsonb NOT NULL,
    -- What the last training gave: algorithm, metrics, pg_augur's run
    result jsonb,
    created_by text DEFAULT current_setting('app.user_id', true),
    created_at timestamptz NOT NULL DEFAULT now(),
    -- A training in pg_augur's worker: its job, who started it, when
    training jsonb,
    -- The sheet's formulas and named values when every stored prediction was
    -- last checked; NULL once they changed. See design/pg_sheet/models.md.
    scores_state text
);

-- What models predicted for rows not yet known, to check against what
-- happens. See design/pg_sheet/models.md.
CREATE TABLE IF NOT EXISTS pgsheet._predictions (
    model text NOT NULL REFERENCES pgsheet._models(name) ON DELETE CASCADE ON UPDATE CASCADE,
    row_id uuid NOT NULL,
    -- pg_augur's deployed model, the version
    model_id bigint NOT NULL,
    predicted text,
    number double precision,
    -- The values the model was given
    features jsonb,
    predicted_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (model, row_id, model_id)
);

-- Notices about a model already given, once per version and kind
CREATE TABLE IF NOT EXISTS pgsheet._model_watch (
    model text NOT NULL REFERENCES pgsheet._models(name) ON DELETE CASCADE ON UPDATE CASCADE,
    model_id bigint NOT NULL,
    kind text NOT NULL,
    told_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (model, model_id, kind)
);

-- Every row's prediction of a model's deployed version, stored at training and
-- by watch_models(); PREDICT reads it when the row's inputs are unchanged.
-- See design/pg_sheet/models.md, Big sheets.
CREATE TABLE IF NOT EXISTS pgsheet._scores (
    model text NOT NULL REFERENCES pgsheet._models(name) ON DELETE CASCADE ON UPDATE CASCADE,
    row_id uuid NOT NULL,
    -- pg_augur's deployed model, the version
    model_id bigint NOT NULL,
    -- md5 of the features as PREDICT gives them
    inputs text NOT NULL,
    prediction jsonb,
    probabilities double precision[],
    PRIMARY KEY (model, row_id),
    -- The source row's version (xmin:ctid) the prediction was made for
    rowver text
);

-- Files made by export_sheet. cell_hashes has a keyed hash per source column;
-- the key is only in the file.
CREATE TABLE pgsheet._exports (
    id uuid PRIMARY KEY,
    sheet_name text NOT NULL REFERENCES pgsheet._sheets(name) ON DELETE CASCADE,
    source_columns text[] NOT NULL,
    other_columns text[] NOT NULL,
    state_hash text NOT NULL,
    time_zone text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    created_by text DEFAULT current_setting('app.user_id', true),
    -- Hidden columns that pivots in the file need: name -> [column, part of a date]
    helper_columns jsonb NOT NULL DEFAULT '{}',
    exported_by regrole NOT NULL DEFAULT (CURRENT_USER)::text::regrole
);

CREATE INDEX idx_exports_sheet ON pgsheet._exports(sheet_name, created_at);

CREATE TABLE pgsheet._export_rows (
    export_id uuid NOT NULL REFERENCES pgsheet._exports(id) ON DELETE CASCADE,
    row_key uuid NOT NULL,
    cell_hashes bigint[] NOT NULL,
    PRIMARY KEY (export_id, row_key)
);

-- Single values that formulas use, such as a VAT rate
CREATE TABLE pgsheet._names (
    name text PRIMARY KEY,
    value text NOT NULL,
    value_type text NOT NULL,
    modified_by text DEFAULT current_setting('app.user_id', true),
    modified_at timestamptz NOT NULL DEFAULT now(),
    owner regrole NOT NULL DEFAULT (CURRENT_USER)::text::regrole
);

-- Pivots: which columns of a sheet go to rows, columns and values
CREATE TABLE pgsheet._pivots (
    name text PRIMARY KEY,
    sheet_name text NOT NULL REFERENCES pgsheet._sheets(name) ON DELETE CASCADE,
    definition jsonb NOT NULL,
    created_by text DEFAULT current_setting('app.user_id', true),
    created_at timestamptz NOT NULL DEFAULT now()
);

-- Charts: a kind, and the columns of a sheet or a pivot it shows
CREATE TABLE pgsheet._charts (
    name text PRIMARY KEY,
    sheet_name text NOT NULL REFERENCES pgsheet._sheets(name) ON DELETE CASCADE,
    definition jsonb NOT NULL,
    created_by text DEFAULT current_setting('app.user_id', true),
    created_at timestamptz NOT NULL DEFAULT now()
);

-- pg_dump leaves out the rows of extension tables, unless told otherwise
SELECT pg_catalog.pg_extension_config_dump('pgsheet._sheets', '');
SELECT pg_catalog.pg_extension_config_dump('pgsheet._columns', '');
SELECT pg_catalog.pg_extension_config_dump('pgsheet._snapshots', '');
SELECT pg_catalog.pg_extension_config_dump('pgsheet._forecasts', '');
SELECT pg_catalog.pg_extension_config_dump('pgsheet._models_seen', '');
SELECT pg_catalog.pg_extension_config_dump('pgsheet._simulations', '');
SELECT pg_catalog.pg_extension_config_dump('pgsheet._filters', '');
SELECT pg_catalog.pg_extension_config_dump('pgsheet._models', '');
SELECT pg_catalog.pg_extension_config_dump('pgsheet._predictions', '');
SELECT pg_catalog.pg_extension_config_dump('pgsheet._model_watch', '');

-- Whether a model gives class probabilities, tried on one row it learned from
CREATE FUNCTION pgsheet._gives_probabilities(project text, relation regclass) RETURNS boolean
LANGUAGE plpgsql AS $$
DECLARE
    one jsonb;
BEGIN
    EXECUTE format('SELECT to_jsonb(t) FROM %s t LIMIT 1', relation) INTO one;
    PERFORM pgaugur.predict_proba_row(project, one);
    RETURN one IS NOT NULL;
EXCEPTION WHEN OTHERS THEN
    RETURN false;
END
$$;

-- A model's prediction for a row: the stored one when it is of the deployed
-- version and was made from the same inputs, otherwise pg_augur's. STABLE, so
-- a query that does not use the column does not compute it.
CREATE FUNCTION pgsheet._predicted(p_model text, p_row uuid, p_version bigint, p_features jsonb)
RETURNS jsonb LANGUAGE plpgsql STABLE AS $$
DECLARE
    stored jsonb;
BEGIN
    IF p_row IS NOT NULL AND p_version IS NOT NULL THEN
        SELECT s.prediction INTO stored FROM pgsheet._scores s
        WHERE s.model = p_model AND s.row_id = p_row AND s.model_id = p_version
          AND s.inputs = md5(p_features::text);
        IF FOUND THEN
            RETURN stored;
        END IF;
    END IF;
    RETURN (pgaugur.predict_row(p_model, p_features))::jsonb -> 'prediction';
END
$$;

-- Runs a statement that counts rows and returns the count; -1, with a
-- warning, when it fails, so that a training or watch_models goes on without
-- stored predictions rather than failing.
CREATE FUNCTION pgsheet._count_or_warn(statement text) RETURNS bigint
LANGUAGE plpgsql AS $$
DECLARE
    n bigint;
BEGIN
    EXECUTE statement INTO n;
    RETURN n;
EXCEPTION WHEN OTHERS THEN
    RAISE WARNING 'pg_sheet: predictions not stored: %', SQLERRM;
    RETURN -1;
END
$$;

-- An edited cell changes its row's features: the row's stored predictions go
CREATE FUNCTION pgsheet._cell_unscored() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    DELETE FROM pgsheet._scores
    WHERE row_id = CASE WHEN TG_OP = 'DELETE' THEN OLD.entity_id ELSE NEW.entity_id END;
    RETURN NULL;
END
$$;

-- The same for class probabilities
CREATE FUNCTION pgsheet._predicted_proba(p_model text, p_row uuid, p_version bigint, p_features jsonb)
RETURNS double precision[] LANGUAGE plpgsql STABLE AS $$
DECLARE
    stored double precision[];
BEGIN
    IF p_row IS NOT NULL AND p_version IS NOT NULL THEN
        SELECT s.probabilities INTO stored FROM pgsheet._scores s
        WHERE s.model = p_model AND s.row_id = p_row AND s.model_id = p_version
          AND s.inputs = md5(p_features::text) AND s.probabilities IS NOT NULL;
        IF FOUND THEN
            RETURN stored;
        END IF;
    END IF;
    RETURN pgaugur.predict_proba_row(p_model, p_features);
END
$$;

-- Which features a model uses, by SHAP; empty when pg_augur can't explain it
CREATE FUNCTION pgsheet._importance(project text, relation text) RETURNS jsonb
LANGUAGE plpgsql AS $$
DECLARE
    found jsonb;
BEGIN
    SELECT COALESCE(jsonb_agg(jsonb_build_object('feature', feature, 'mean_abs_shap', mean_abs_shap)), '[]')
    INTO found FROM pgaugur.shap_importance(project, relation, 200);
    RETURN found;
EXCEPTION WHEN OTHERS THEN
    RETURN '[]';
END
$$;
SELECT pg_catalog.pg_extension_config_dump('pgsheet._exports', '');
SELECT pg_catalog.pg_extension_config_dump('pgsheet._export_rows', '');
SELECT pg_catalog.pg_extension_config_dump('pgsheet._names', '');
SELECT pg_catalog.pg_extension_config_dump('pgsheet._pivots', '');
SELECT pg_catalog.pg_extension_config_dump('pgsheet._charts', '');
"#,
    name = "bootstrap",
    bootstrap
);

pgrx::extension_sql_file!(
    "governance.sql",
    name = "governance",
    requires = ["bootstrap"]
);

// =============================================================================
// Finalize SQL — Permissions
// =============================================================================

pgrx::extension_sql!(
    r#"
GRANT USAGE ON SCHEMA pgsheet TO PUBLIC;
-- Row-level security decides which rows (see governance.sql)
GRANT SELECT, INSERT, UPDATE, DELETE ON pgsheet._sheets, pgsheet._columns, pgsheet._snapshots,
    pgsheet._exports, pgsheet._export_rows, pgsheet._names, pgsheet._pivots, pgsheet._charts,
    pgsheet._forecasts, pgsheet._models_seen, pgsheet._simulations, pgsheet._filters, pgsheet._models, pgsheet._predictions,
    pgsheet._scores
    TO PUBLIC;
-- Only triggers write the record of changes
GRANT SELECT ON pgsheet._cell_changes, pgsheet._definition_changes, pgsheet._notices,
    pgsheet._model_watch TO PUBLIC;
GRANT UPDATE (seen_at) ON pgsheet._notices TO PUBLIC;
"#,
    name = "permissions",
    finalize
);

// =============================================================================
// Sheet Lifecycle
// =============================================================================

/// Create a new spreadsheet overlay on a source table.
///
/// Example:
/// ```sql
/// SELECT pgsheet.create_sheet('pipeline', 'sales', 'deal', 'status IN (''prospect'', ''negotiation'')');
/// ```
#[pg_extern]
fn create_sheet(
    name: &str,
    source_schema: &str,
    source_table: &str,
    source_filter: default!(Option<String>, "NULL"),
) -> bool {
    match sheets::create_sheet_impl(name, source_schema, source_table, source_filter.as_deref()) {
        Ok(result) => result,
        Err(e) => pgrx::error!("{}", e),
    }
}

/// Drop a sheet and all associated objects (overlay, audit, snapshots, locks).
#[pg_extern]
fn drop_sheet(name: &str) -> bool {
    match sheets::drop_sheet_impl(name) {
        Ok(result) => result,
        Err(e) => pgrx::error!("{}", e),
    }
}

/// Rebuild a sheet's merged view.
///
/// The source columns become the source table's columns as they are now: one
/// dropped or renamed since leaves the sheet, one added joins it (call this
/// after changing the source table). Sheets made by pg_sheet 0.3 keep their old
/// view, in which every column is text, until a column changes or this is
/// called. Views that depend on the merged view are dropped.
#[pg_extern]
fn rebuild_sheet(name: &str) -> bool {
    match governance::require_owner(name).and_then(|()| sheets::rebuild_merged_view(name)) {
        Ok(()) => true,
        Err(e) => pgrx::error!("{}", e),
    }
}

/// List all sheets.
#[pg_extern]
#[allow(clippy::type_complexity)]
fn list_sheets() -> TableIterator<
    'static,
    (
        name!(name, String),
        name!(source_schema, String),
        name!(source_table, String),
        name!(source_filter, Option<String>),
        name!(created_at, Option<pgrx::datum::TimestampWithTimeZone>),
    ),
> {
    let rows: Vec<(
        String,
        String,
        String,
        Option<String>,
        Option<pgrx::datum::TimestampWithTimeZone>,
    )> = Spi::connect(|client| {
        let mut results = Vec::new();
        let table = client.select(
            "SELECT name, source_schema, source_table, source_filter, created_at FROM pgsheet._sheets ORDER BY name",
            None,
            &[],
        )?;
        for row in table {
            results.push((
                row.get(1)?.unwrap_or_default(),
                row.get(2)?.unwrap_or_default(),
                row.get(3)?.unwrap_or_default(),
                row.get(4)?,
                row.get(5)?,
            ));
        }
        Ok::<_, pgrx::spi::Error>(results)
    })
    .unwrap_or_else(|e| pgrx::error!("Failed to list sheets: {}", e));

    TableIterator::new(rows)
}

// =============================================================================
// Column Management
// =============================================================================

/// Add an overlay column to a sheet.
///
/// Example:
/// ```sql
/// SELECT pgsheet.add_column('pipeline', 'confidence', 'numeric');
/// SELECT pgsheet.add_column('pipeline', 'notes', 'text', 'N/A');
/// ```
#[pg_extern]
fn add_column(
    sheet_name: &str,
    col_name: &str,
    col_type: &str,
    default_value: default!(Option<String>, "NULL"),
) -> bool {
    match columns::add_column_impl(sheet_name, col_name, col_type, default_value.as_deref()) {
        Ok(result) => result,
        Err(e) => pgrx::error!("{}", e),
    }
}

/// Add a formula column (computed from other columns via SQL).
///
/// Formula must use column references: ={revenue} * {confidence}. They may
/// name source, overlay and other formula columns.
///
/// Example:
/// ```sql
/// SELECT pgsheet.add_formula('pipeline', 'weighted', '={revenue} * {confidence}');
/// SELECT pgsheet.add_formula('pipeline', 'status_label', '=IF({confidence} > 0.7, "high", "low")');
/// ```
#[pg_extern]
fn add_formula(
    sheet_name: &str,
    col_name: &str,
    formula: &str,
    reason: default!(Option<&str>, "NULL"),
) -> bool {
    match governance::with_reason(reason, || {
        columns::add_formula_column_impl(sheet_name, col_name, formula)
    }) {
        Ok(result) => result,
        Err(e) => pgrx::error!("{}", e),
    }
}

/// Drop an overlay or formula column.
#[pg_extern]
fn drop_column(sheet_name: &str, col_name: &str) -> bool {
    match columns::drop_column_impl(sheet_name, col_name) {
        Ok(result) => result,
        Err(e) => pgrx::error!("{}", e),
    }
}

/// Rename an overlay or formula column.
#[pg_extern]
fn rename_column(sheet_name: &str, old_name: &str, new_name: &str) -> bool {
    match columns::rename_column_impl(sheet_name, old_name, new_name) {
        Ok(result) => result,
        Err(e) => pgrx::error!("{}", e),
    }
}

/// List all columns for a sheet (source + overlay + formula).
#[pg_extern]
#[allow(clippy::type_complexity)]
fn list_columns(
    sheet_name: &str,
) -> TableIterator<
    'static,
    (
        name!(col_name, String),
        name!(col_type, String),
        name!(is_source, bool),
        name!(is_formula, bool),
        name!(formula_expr, Option<String>),
        name!(default_value, Option<String>),
    ),
> {
    let rows: Vec<(String, String, bool, bool, Option<String>, Option<String>)> =
        Spi::connect(|client| {
            let mut results = Vec::new();
            let table = client.select(
                r#"SELECT col_name, col_type, is_source, is_formula, formula_expr, default_value
                   FROM pgsheet._columns WHERE sheet_name = $1 ORDER BY is_source DESC, col_name"#,
                None,
                &[sheet_name.into()],
            )?;
            for row in table {
                results.push((
                    row.get(1)?.unwrap_or_default(),
                    row.get(2)?.unwrap_or_default(),
                    row.get(3)?.unwrap_or(false),
                    row.get(4)?.unwrap_or(false),
                    row.get(5)?,
                    row.get(6)?,
                ));
            }
            Ok::<_, pgrx::spi::Error>(results)
        })
        .unwrap_or_else(|e| pgrx::error!("Failed to list columns: {}", e));

    TableIterator::new(rows)
}

// =============================================================================
// Cell Operations
// =============================================================================

/// Set a cell value in the overlay.
///
/// Example:
/// ```sql
/// SELECT pgsheet.set_value('pipeline', 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11', 'confidence', '0.85');
/// ```
#[pg_extern]
fn set_value(
    sheet_name: &str,
    entity_id: pgrx::Uuid,
    col_name: &str,
    value: &str,
    reason: default!(Option<&str>, "NULL"),
) -> bool {
    match governance::with_reason(reason, || {
        cells::set_value_impl(sheet_name, entity_id, col_name, value)
    }) {
        Ok(result) => result,
        Err(e) => pgrx::error!("{}", e),
    }
}

/// Set a cell formula.
///
/// Returns JSONB with parse info: refs, functions, sql_translatable, sql.
///
/// Example:
/// ```sql
/// SELECT pgsheet.set_formula('pipeline', 'a0eebc99-...', 'weighted', '=B2*C2');
/// SELECT pgsheet.set_formula('pipeline', 'a0eebc99-...', 'score', '={revenue} * {confidence}');
/// ```
#[pg_extern]
fn set_formula(
    sheet_name: &str,
    entity_id: pgrx::Uuid,
    col_name: &str,
    formula: &str,
    reason: default!(Option<&str>, "NULL"),
) -> pgrx::JsonB {
    match governance::with_reason(reason, || {
        cells::set_formula_impl(sheet_name, entity_id, col_name, formula)
    }) {
        Ok(result) => result,
        Err(e) => pgrx::error!("{}", e),
    }
}

/// Clear a cell (remove from overlay, reverting to source value).
#[pg_extern]
fn clear_cell(
    sheet_name: &str,
    entity_id: pgrx::Uuid,
    col_name: &str,
    reason: default!(Option<&str>, "NULL"),
) -> bool {
    match governance::with_reason(reason, || {
        cells::clear_cell_impl(sheet_name, entity_id, col_name)
    }) {
        Ok(result) => result,
        Err(e) => pgrx::error!("{}", e),
    }
}

/// Get a cell's value, formula, and metadata as JSONB.
#[pg_extern]
fn get_cell(sheet_name: &str, entity_id: pgrx::Uuid, col_name: &str) -> pgrx::JsonB {
    match cells::get_cell_impl(sheet_name, entity_id, col_name) {
        Ok(result) => result,
        Err(e) => pgrx::error!("{}", e),
    }
}

/// Bulk set multiple cell values/formulas.
///
/// Input: JSONB array of { "entity_id": "uuid", "col_name": "name", "value": "val" }
/// or { "entity_id": "uuid", "col_name": "name", "formula": "=..." }
///
/// Returns count of cells modified.
#[pg_extern]
fn set_values(sheet_name: &str, cells: pgrx::JsonB) -> i32 {
    match cells::set_values_impl(sheet_name, cells) {
        Ok(count) => count,
        Err(e) => pgrx::error!("{}", e),
    }
}

/// Read the merged sheet data (source + overlay + formulas).
///
/// This queries the merged view directly.
#[pg_extern]
fn get_data(sheet_name: &str, limit: default!(i32, 100), offset: default!(i32, 0)) -> pgrx::JsonB {
    let view_name = ident::view_name(sheet_name);
    let query = format!(
        "SELECT row_to_json(v)::jsonb FROM {} v LIMIT {} OFFSET {}",
        view_name, limit, offset
    );

    let rows: Vec<serde_json::Value> = Spi::connect(|client| {
        let mut results = Vec::new();
        let table = client.select(&query, None, &[])?;
        for row in table {
            let json: pgrx::JsonB = row.get(1)?.unwrap();
            results.push(json.0);
        }
        Ok::<_, pgrx::spi::Error>(results)
    })
    .unwrap_or_else(|e| pgrx::error!("Failed to get sheet data: {}", e));

    pgrx::JsonB(serde_json::json!(rows))
}

/// Parse a formula and return metadata without storing it.
///
/// Useful for validation and preview.
#[pg_extern(immutable, parallel_safe)]
fn parse_formula(formula: &str) -> pgrx::JsonB {
    match formulas::parse_formula(formula) {
        Ok(parsed) => pgrx::JsonB(serde_json::json!({
            "valid": true,
            "cell_refs": parsed.cell_refs,
            "col_refs": parsed.col_refs,
            "names": parsed.names,
            "functions": parsed.functions,
            "sql_translatable": parsed.sql_translatable,
            "sql": parsed.sql,
        })),
        Err(e) => pgrx::JsonB(serde_json::json!({
            "valid": false,
            "error": e,
        })),
    }
}

// =============================================================================
// Named values
// =============================================================================

/// Make or change a single value that formulas use as `$name`.
///
/// Every formula that uses it follows at once. Without a type, an existing
/// value keeps its type and a new one gets the type it looks like.
///
/// Example:
/// ```sql
/// SELECT pgsheet.set_name('vat_rate', '0.21');
/// SELECT pgsheet.add_formula('pipeline', 'total', '={net} * (1 + $vat_rate)');
/// ```
#[pg_extern]
fn set_name(
    name: &str,
    value: &str,
    value_type: default!(Option<String>, "NULL"),
    reason: default!(Option<&str>, "NULL"),
) -> bool {
    match governance::with_reason(reason, || names::set(name, value, value_type.as_deref())) {
        Ok(()) => true,
        Err(e) => pgrx::error!("{}", e),
    }
}

/// Remove a named value that no formula uses.
#[pg_extern]
fn drop_name(name: &str) -> bool {
    match names::drop(name) {
        Ok(()) => true,
        Err(e) => pgrx::error!("{}", e),
    }
}

/// List all named values.
#[pg_extern]
fn list_names() -> TableIterator<
    'static,
    (
        name!(name, String),
        name!(value, String),
        name!(value_type, String),
    ),
> {
    match names::all() {
        Ok(all) => TableIterator::new(all.into_iter().map(|n| (n.name, n.value, n.sql_type))),
        Err(e) => pgrx::error!("{}", e),
    }
}

// =============================================================================
// Pivots
// =============================================================================

/// Make or change a pivot: a sheet's rows grouped by some columns.
///
/// Example:
/// ```sql
/// SELECT pgsheet.set_pivot('by_stage', 'pipeline', '{
///     "rows": [{"column": "stage"}],
///     "columns": [{"column": "close date", "by": "quarter"}],
///     "values": [{"column": "revenue", "show": "sum"}]}');
/// ```
#[pg_extern]
fn set_pivot(name: &str, sheet_name: &str, definition: pgrx::JsonB) -> bool {
    match pivots::set(name, sheet_name, definition.0) {
        Ok(()) => true,
        Err(e) => pgrx::error!("{}", e),
    }
}

/// Remove a pivot and its view.
#[pg_extern]
fn drop_pivot(name: &str) -> bool {
    match pivots::drop(name) {
        Ok(()) => true,
        Err(e) => pgrx::error!("{}", e),
    }
}

/// List all pivots.
#[pg_extern]
fn list_pivots() -> TableIterator<
    'static,
    (
        name!(name, String),
        name!(sheet_name, String),
        name!(definition, pgrx::JsonB),
    ),
> {
    match pivots::all() {
        Ok(all) => TableIterator::new(all),
        Err(e) => pgrx::error!("{}", e),
    }
}

/// A pivot's table from the current data, with subtotals and totals.
///
/// `rows` and `columns` hold labels from the outer column in: fewer labels
/// are a total of all below. `cells` is by row, column and value.
#[pg_extern]
fn read_pivot(name: &str) -> pgrx::JsonB {
    match pivots::read(name) {
        Ok(table) => pgrx::JsonB(table),
        Err(e) => pgrx::error!("{}", e),
    }
}

/// The rows of the sheet behind one cell of a pivot, given the labels of its
/// row and column as `read_pivot` returns them.
#[pg_extern]
fn pivot_rows(
    name: &str,
    row_labels: pgrx::JsonB,
    column_labels: pgrx::JsonB,
    max_rows: default!(i32, 100),
) -> pgrx::JsonB {
    match pivots::rows_behind(name, row_labels.0, column_labels.0, max_rows) {
        Ok(rows) => pgrx::JsonB(rows),
        Err(e) => pgrx::error!("{}", e),
    }
}

/// The labels that a column gives in a pivot, each with its number of rows.
/// Use them in a filter.
#[pg_extern]
fn pivot_labels(
    sheet_name: &str,
    column: &str,
    by: default!(Option<String>, "NULL"),
    max_labels: default!(i32, 1000),
) -> pgrx::JsonB {
    match pivots::labels(sheet_name, column, by.as_deref(), max_labels) {
        Ok(labels) => pgrx::JsonB(labels),
        Err(e) => pgrx::error!("{}", e),
    }
}

// =============================================================================
// Charts
// =============================================================================

/// Make or change a chart of a sheet, or of one of its pivots.
///
/// Example:
/// ```sql
/// SELECT pgsheet.set_chart('Revenue per stage', 'pipeline', '{
///     "kind": "column", "pivot": "by_stage"}');
/// SELECT pgsheet.set_chart('Deal sizes', 'pipeline', '{
///     "kind": "bar", "categories": "deal", "series": ["revenue"]}');
/// ```
#[pg_extern]
fn set_chart(name: &str, sheet_name: &str, definition: pgrx::JsonB) -> bool {
    match charts::set(name, sheet_name, definition.0) {
        Ok(()) => true,
        Err(e) => pgrx::error!("{}", e),
    }
}

#[pg_extern]
fn drop_chart(name: &str) -> bool {
    match charts::drop(name) {
        Ok(()) => true,
        Err(e) => pgrx::error!("{}", e),
    }
}

/// A simulation: the total of a distribution column of a sheet, the chance
/// that it reaches a target, its groups and the rows that drive it.
///
/// Example:
/// ```sql
/// SELECT pgsheet.set_simulation('outlook', 'pipeline',
///     '{"value": "revenue", "by": "stage", "target": 1000000}');
/// ```
#[pg_extern]
fn set_simulation(
    name: &str,
    sheet_name: &str,
    definition: pgrx::JsonB,
    reason: default!(Option<&str>, "NULL"),
) -> bool {
    match governance::with_reason(reason, || simulations::set(name, sheet_name, definition.0)) {
        Ok(()) => true,
        Err(e) => pgrx::error!("{}", e),
    }
}

#[pg_extern]
fn drop_simulation(name: &str, reason: default!(Option<&str>, "NULL")) -> bool {
    match governance::with_reason(reason, || simulations::drop(name)) {
        Ok(()) => true,
        Err(e) => pgrx::error!("{}", e),
    }
}

/// List all simulations.
#[pg_extern]
fn list_simulations() -> TableIterator<
    'static,
    (
        name!(name, String),
        name!(sheet_name, String),
        name!(definition, pgrx::JsonB),
    ),
> {
    match simulations::all() {
        Ok(all) => TableIterator::new(all),
        Err(e) => pgrx::error!("{}", e),
    }
}

/// A simulation's total, chance, groups and drivers from the current data.
#[pg_extern]
fn read_simulation(name: &str) -> pgrx::JsonB {
    match simulations::read(name) {
        Ok(shown) => pgrx::JsonB(shown),
        Err(e) => pgrx::error!("{}", e),
    }
}

/// The condition of a filter on a sheet, checked and compiled: SQL over the
/// columns of `pgsheet._view_<sheet>`. See design/pg_sheet/filters.md.
///
/// ```sql
/// SELECT pgsheet.filter_sql('pipeline', '{"column": "stage", "is": "in", "values": ["Won"]}');
/// ```
#[pg_extern]
fn filter_sql(sheet_name: &str, filter: pgrx::JsonB) -> String {
    match filters::sql_for(sheet_name, &filter.0) {
        Ok(sql) => sql,
        Err(e) => pgrx::error!("{}", e),
    }
}

/// The condition of a saved filter of a sheet.
#[pg_extern(name = "filter_sql")]
fn filter_sql_saved(sheet_name: &str, filter_name: &str) -> String {
    match filters::saved(sheet_name, filter_name).and_then(|f| filters::sql_for(sheet_name, &f)) {
        Ok(sql) => sql,
        Err(e) => pgrx::error!("{}", e),
    }
}

/// Make or change a saved filter of a sheet.
#[pg_extern]
fn set_filter(
    name: &str,
    sheet_name: &str,
    definition: pgrx::JsonB,
    reason: default!(Option<&str>, "NULL"),
) -> bool {
    match governance::with_reason(reason, || filters::set(name, sheet_name, definition.0)) {
        Ok(()) => true,
        Err(e) => pgrx::error!("{}", e),
    }
}

#[pg_extern]
fn drop_filter(name: &str, reason: default!(Option<&str>, "NULL")) -> bool {
    match governance::with_reason(reason, || filters::drop(name)) {
        Ok(()) => true,
        Err(e) => pgrx::error!("{}", e),
    }
}

/// List all saved filters.
#[pg_extern]
fn list_filters() -> TableIterator<
    'static,
    (
        name!(name, String),
        name!(sheet_name, String),
        name!(definition, pgrx::JsonB),
    ),
> {
    match filters::all() {
        Ok(all) => TableIterator::new(all),
        Err(e) => pgrx::error!("{}", e),
    }
}

/// Filters worth offering for a column, each with the rows it keeps.
#[pg_extern]
fn suggest_filters(sheet_name: &str, col_name: &str) -> pgrx::JsonB {
    match filters::suggest(sheet_name, col_name) {
        Ok(found) => pgrx::JsonB(found),
        Err(e) => pgrx::error!("{}", e),
    }
}

/// Make or change a model of a sheet: a column learned from others with
/// pg_augur. See design/pg_sheet/models.md.
#[pg_extern]
fn set_model(
    name: &str,
    sheet_name: &str,
    definition: pgrx::JsonB,
    reason: default!(Option<&str>, "NULL"),
) -> bool {
    match governance::with_reason(reason, || models::set(name, sheet_name, definition.0)) {
        Ok(()) => true,
        Err(e) => pgrx::error!("{}", e),
    }
}

#[pg_extern]
fn drop_model(name: &str, reason: default!(Option<&str>, "NULL")) -> bool {
    match governance::with_reason(reason, || models::drop(name)) {
        Ok(()) => true,
        Err(e) => pgrx::error!("{}", e),
    }
}

/// List all models.
#[pg_extern]
fn list_models() -> TableIterator<
    'static,
    (
        name!(name, String),
        name!(sheet_name, String),
        name!(definition, pgrx::JsonB),
    ),
> {
    match models::all() {
        Ok(all) => TableIterator::new(all),
        Err(e) => pgrx::error!("{}", e),
    }
}

/// Train a model with pg_augur and deploy it under its name: now, or in
/// pg_augur's worker (`background`; NULL decides by the size of the training
/// set). See design/pg_sheet/models.md, Big sheets.
#[pg_extern]
fn train_model(
    name: &str,
    reason: default!(Option<&str>, "NULL"),
    background: default!(Option<bool>, "NULL"),
) -> pgrx::JsonB {
    match governance::with_reason(reason, || models::train(name, background)) {
        Ok(shown) => pgrx::JsonB(shown),
        Err(e) => pgrx::error!("{}", e),
    }
}

/// A model: its definition, experiment, metrics, algorithms compared and the
/// features by importance.
#[pg_extern]
fn read_model(name: &str) -> pgrx::JsonB {
    match models::read(name) {
        Ok(shown) => pgrx::JsonB(shown),
        Err(e) => pgrx::error!("{}", e),
    }
}

/// For every trained model: remember what it predicts for rows not yet known,
/// and tell the owners when it does worse on new outcomes or new data drifted.
/// Runs as the extension's owner, like `check_models`; the app calls it before
/// reading notices, and a schedule (pg_cron) can.
#[pg_extern(security_definer)]
#[search_path(pg_catalog, pg_temp)]
fn watch_models() -> pgrx::JsonB {
    match models::watch() {
        Ok(found) => pgrx::JsonB(found),
        Err(e) => pgrx::error!("{}", e),
    }
}

/// List all charts.
#[pg_extern]
fn list_charts() -> TableIterator<
    'static,
    (
        name!(name, String),
        name!(sheet_name, String),
        name!(definition, pgrx::JsonB),
    ),
> {
    match charts::all() {
        Ok(all) => TableIterator::new(all),
        Err(e) => pgrx::error!("{}", e),
    }
}

/// A chart's categories and series from the current data.
#[pg_extern]
fn read_chart(name: &str) -> pgrx::JsonB {
    match charts::read(name) {
        Ok(chart) => pgrx::JsonB(chart),
        Err(e) => pgrx::error!("{}", e),
    }
}

// =============================================================================
// Snapshots
// =============================================================================

/// Create a snapshot of the current overlay state.
///
/// Returns the snapshot UUID.
#[pg_extern]
fn snapshot(sheet_name: &str, label: default!(Option<String>, "NULL")) -> String {
    match snapshots::create_snapshot_impl(sheet_name, label.as_deref()) {
        Ok(id) => id,
        Err(e) => pgrx::error!("{}", e),
    }
}

/// Restore a snapshot, replacing the current overlay state. Formula cells are
/// calculated again, from the current data.
#[pg_extern]
fn restore(sheet_name: &str, snapshot_id: pgrx::Uuid) -> bool {
    match snapshots::restore_snapshot_impl(sheet_name, snapshot_id) {
        Ok(result) => result,
        Err(e) => pgrx::error!("{}", e),
    }
}

/// Diff a snapshot against the current overlay state.
#[pg_extern]
#[allow(clippy::type_complexity)]
fn diff(
    sheet_name: &str,
    snapshot_id: pgrx::Uuid,
) -> TableIterator<
    'static,
    (
        name!(entity_id, pgrx::Uuid),
        name!(col_name, String),
        name!(change_type, String),
        name!(snapshot_value, Option<String>),
        name!(current_value, Option<String>),
    ),
> {
    match snapshots::diff_snapshot_impl(sheet_name, snapshot_id) {
        Ok(iter) => iter,
        Err(e) => pgrx::error!("{}", e),
    }
}

/// List snapshots for a sheet.
#[pg_extern]
#[allow(clippy::type_complexity)]
fn list_snapshots(
    sheet_name: &str,
) -> TableIterator<
    'static,
    (
        name!(id, pgrx::Uuid),
        name!(label, Option<String>),
        name!(cell_count, i64),
        name!(created_at, Option<pgrx::datum::TimestampWithTimeZone>),
        name!(created_by, Option<String>),
    ),
> {
    let rows: Vec<(
        pgrx::Uuid,
        Option<String>,
        i64,
        Option<pgrx::datum::TimestampWithTimeZone>,
        Option<String>,
    )> = Spi::connect(|client| {
        let mut results = Vec::new();
        let table = client.select(
            r#"SELECT id, label, cell_count, created_at, created_by
               FROM pgsheet._snapshots WHERE sheet_name = $1
               ORDER BY created_at DESC"#,
            None,
            &[sheet_name.into()],
        )?;
        for row in table {
            results.push((
                row.get(1)?.unwrap(),
                row.get(2)?,
                row.get(3)?.unwrap_or(0),
                row.get(4)?,
                row.get(5)?,
            ));
        }
        Ok::<_, pgrx::spi::Error>(results)
    })
    .unwrap_or_else(|e| pgrx::error!("Failed to list snapshots: {}", e));

    TableIterator::new(rows)
}

// =============================================================================
// Audit
// =============================================================================

/// The changes of a cell, newest first, with who made them and why.
#[pg_extern]
#[allow(clippy::type_complexity)]
fn cell_history(
    sheet_name: &str,
    entity_id: pgrx::Uuid,
    col_name: &str,
    limit: default!(i32, 20),
) -> TableIterator<
    'static,
    (
        name!(old_value, Option<String>),
        name!(new_value, Option<String>),
        name!(old_formula, Option<String>),
        name!(new_formula, Option<String>),
        name!(modified_by, Option<String>),
        name!(modified_at, Option<pgrx::datum::TimestampWithTimeZone>),
        name!(reason, Option<String>),
        name!(db_user, Option<String>),
    ),
> {
    match audit::cell_history(sheet_name, entity_id, col_name, limit) {
        Ok(rows) => TableIterator::new(rows),
        Err(e) => pgrx::error!("{}", e),
    }
}

/// The changes of a sheet's cells, newest first.
#[pg_extern]
#[allow(clippy::type_complexity)]
fn sheet_changes(
    sheet_name: &str,
    limit: default!(i32, 50),
) -> TableIterator<
    'static,
    (
        name!(entity_id, pgrx::Uuid),
        name!(col_name, String),
        name!(old_value, Option<String>),
        name!(new_value, Option<String>),
        name!(modified_by, Option<String>),
        name!(modified_at, Option<pgrx::datum::TimestampWithTimeZone>),
        name!(old_formula, Option<String>),
        name!(new_formula, Option<String>),
        name!(reason, Option<String>),
        name!(db_user, Option<String>),
    ),
> {
    match audit::sheet_changes(sheet_name, limit) {
        Ok(rows) => TableIterator::new(rows),
        Err(e) => pgrx::error!("{}", e),
    }
}

/// The changes of a sheet's columns, formulas, pivots and charts, newest
/// first. Without a sheet: those of named values.
#[pg_extern]
#[allow(clippy::type_complexity)]
fn definition_changes(
    sheet_name: Option<&str>,
    limit: default!(i32, 50),
) -> TableIterator<
    'static,
    (
        name!(object, String),
        name!(object_name, String),
        name!(action, String),
        name!(old, Option<pgrx::JsonB>),
        name!(new, Option<pgrx::JsonB>),
        name!(reason, Option<String>),
        name!(app_user, Option<String>),
        name!(db_user, Option<String>),
        name!(changed_at, pgrx::datum::TimestampWithTimeZone),
    ),
> {
    match audit::definition_changes(sheet_name, limit) {
        Ok(rows) => TableIterator::new(rows),
        Err(e) => pgrx::error!("{}", e),
    }
}

// =============================================================================
// Owners and notices
// =============================================================================

/// Give a sheet, with its tables and views, to another role.
#[pg_extern]
fn set_sheet_owner(sheet_name: &str, role: &str) -> bool {
    match governance::set_owner(sheet_name, role) {
        Ok(()) => true,
        Err(e) => pgrx::error!("{}", e),
    }
}

/// Make a reason compulsory for every change of the sheet, or not.
#[pg_extern]
fn require_reason(sheet_name: &str, required: bool) -> bool {
    match governance::require_reason(sheet_name, required) {
        Ok(()) => true,
        Err(e) => pgrx::error!("{}", e),
    }
}

/// The sheets over a table, their owners and the columns they use.
#[pg_extern]
#[allow(clippy::type_complexity)]
fn sheets_using(
    schema_name: &str,
    table_name: &str,
) -> TableIterator<
    'static,
    (
        name!(sheet, String),
        name!(owner, String),
        name!(columns, Vec<String>),
    ),
> {
    match governance::sheets_using(schema_name, table_name) {
        Ok(rows) => TableIterator::new(rows),
        Err(e) => pgrx::error!("{}", e),
    }
}

/// Whether DDL that would break a sheet is refused. Installing it needs a
/// superuser.
#[pg_extern]
fn guard_installed() -> bool {
    match governance::guard_installed() {
        Ok(installed) => installed,
        Err(e) => pgrx::error!("{}", e),
    }
}

/// The notices of the roles one is a member of, newest first.
#[pg_extern]
#[allow(clippy::type_complexity)]
fn notices(
    include_seen: default!(bool, false),
) -> TableIterator<
    'static,
    (
        name!(id, i64),
        name!(sheet_name, String),
        name!(owner, String),
        name!(kind, String),
        name!(message, String),
        name!(caused_by, Option<String>),
        name!(app_user, Option<String>),
        name!(created_at, pgrx::datum::TimestampWithTimeZone),
        name!(seen_at, Option<pgrx::datum::TimestampWithTimeZone>),
    ),
> {
    match audit::notices(include_seen) {
        Ok(rows) => TableIterator::new(rows),
        Err(e) => pgrx::error!("{}", e),
    }
}

/// Mark one notice, or all of one's notices, as seen. Returns how many.
#[pg_extern]
fn mark_seen(id: default!(Option<i64>, "NULL")) -> i64 {
    match governance::mark_seen(id) {
        Ok(count) => count,
        Err(e) => pgrx::error!("{}", e),
    }
}

/// The role in effect for the session, also inside SECURITY DEFINER functions.
/// The triggers that record changes use it.
#[pg_extern(stable, parallel_safe)]
fn _outer_role() -> String {
    governance::outer_role()
}

// =============================================================================
// Cell Locking
// =============================================================================

/// Lock a cell for the current user.
#[pg_extern]
fn lock_cell(sheet_name: &str, entity_id: pgrx::Uuid, col_name: &str) -> bool {
    match locking::lock_cell_impl(sheet_name, entity_id, col_name) {
        Ok(result) => result,
        Err(e) => pgrx::error!("{}", e),
    }
}

/// Unlock a cell. Set force=true to unlock even if locked by another user.
#[pg_extern]
fn unlock_cell(
    sheet_name: &str,
    entity_id: pgrx::Uuid,
    col_name: &str,
    force: default!(bool, false),
) -> bool {
    match locking::unlock_cell_impl(sheet_name, entity_id, col_name, force) {
        Ok(result) => result,
        Err(e) => pgrx::error!("{}", e),
    }
}

/// List all locked cells in a sheet.
#[pg_extern]
#[allow(clippy::type_complexity)]
fn locked_cells(
    sheet_name: &str,
) -> TableIterator<
    'static,
    (
        name!(entity_id, pgrx::Uuid),
        name!(col_name, String),
        name!(locked_by, String),
        name!(locked_at, Option<pgrx::datum::TimestampWithTimeZone>),
    ),
> {
    match locking::locked_cells_impl(sheet_name) {
        Ok(iter) => iter,
        Err(e) => pgrx::error!("{}", e),
    }
}

/// Expire locks older than a given interval.
///
/// Example:
/// ```sql
/// SELECT pgsheet.expire_locks('pipeline', '30 minutes');
/// ```
#[pg_extern]
fn expire_locks(sheet_name: &str, older_than: &str) -> i64 {
    match locking::expire_locks_impl(sheet_name, older_than) {
        Ok(count) => count,
        Err(e) => pgrx::error!("{}", e),
    }
}

// =============================================================================
// Calculation engine
// =============================================================================

/// Calculate a formula for one row. Internal: used by generated views.
///
/// `inputs` are the cells of the row that the formula uses. What was calculated
/// is kept for the rest of the query.
#[pg_extern(stable, strict)]
fn _calc(
    sheet: &str,
    formula: &str,
    kind: &str,
    inputs: Vec<Option<String>>,
    fcinfo: pg_sys::FunctionCallInfo,
) -> Option<String> {
    // SAFETY: the state is only ever made here, so it has this type
    let mut state = unsafe { pgrx::fcinfo::pg_func_extra(fcinfo, || None::<engine::Calculator>) };
    let state: &mut Option<engine::Calculator> = &mut state;
    if !matches!(state, Some(calculator) if calculator.is_for(sheet, formula)) {
        match engine::Calculator::new(sheet, formula) {
            Ok(calculator) => *state = Some(calculator),
            Err(e) => pgrx::error!("{}", e),
        }
    }
    let result = match state {
        Some(calculator) => calculator.calculate(inputs),
        None => Ok(None),
    };
    match result {
        Ok(result) => engine::as_kind(result, kind),
        Err(e) => pgrx::error!("{}", e),
    }
}

// =============================================================================
// Distributions (with pg_prob)
// =============================================================================

/// One number from a distribution's draws. Internal: used by generated views
/// for SIM.MEAN and friends. `d` is pg_prob's text form; `key` names the row,
/// whose draws are the same for every column and every read.
#[pg_extern(immutable, parallel_safe)]
fn _sim(
    op: &str,
    d: Option<&str>,
    runs: i32,
    key: Option<&str>,
    a: Option<f64>,
    b: Option<f64>,
) -> Option<f64> {
    let dist = simulation::parse(d?)?;
    let values = simulation::draws(&dist, runs, key.unwrap_or_default());
    simulation::summary(op, &values, a, b)
}

/// Tell the owners of sheets whose PREDICT columns now use another deployed
/// pg_augur model than before. Returns the number of notices. Run it from a
/// schedule (pg_cron) or before reading notices; the app does the latter.
#[pg_extern(security_definer)]
#[search_path(pg_catalog, pg_temp)]
fn check_models() -> i64 {
    match predict::check_models() {
        Ok(result) => result,
        Err(e) => pgrx::error!("{}", e),
    }
}

/// Mean, spread, P5, P50, P95 and a histogram of one distribution cell, from
/// the same draws as the sheet's SIM functions. For the app's side panel.
#[pg_extern]
fn describe_cell(sheet_name: &str, entity_id: pgrx::Uuid, col_name: &str) -> pgrx::JsonB {
    match simulation::describe_cell(sheet_name, entity_id, col_name) {
        Ok(result) => pgrx::JsonB(result),
        Err(e) => pgrx::error!("{}", e),
    }
}

/// The number of runs of the sheet's simulations, 1 to 1,000,000
/// (10,000 when the sheet is made).
///
/// Example:
/// ```sql
/// SELECT pgsheet.set_simulation_runs('pipeline', 50000);
/// ```
#[pg_extern]
fn set_simulation_runs(
    sheet_name: &str,
    runs: i32,
    reason: default!(Option<&str>, "NULL"),
) -> bool {
    match governance::with_reason(reason, || simulation::set_runs(sheet_name, runs)) {
        Ok(result) => result,
        Err(e) => pgrx::error!("{}", e),
    }
}

// =============================================================================
// Excel files
// =============================================================================

/// The sheet as an Excel file (.xlsx), to edit its calculations and inputs.
///
/// Example:
/// ```sql
/// SELECT pgsheet.export_sheet('pipeline');
/// ```
#[pg_extern]
fn export_sheet(sheet_name: &str) -> Vec<u8> {
    match xlsx::export_impl(sheet_name) {
        Ok(file) => file,
        Err(e) => pgrx::error!("{}", e),
    }
}

/// Apply the calculations and inputs of a file made by `export_sheet`.
///
/// Fails if the raw data in the file was changed, or if the sheet was changed
/// after the export (unless `overwrite`). Results use the current raw data.
#[pg_extern]
fn reimport_sheet(
    sheet_name: &str,
    file: &[u8],
    overwrite: default!(bool, "false"),
) -> pgrx::JsonB {
    match xlsx::reimport_impl(sheet_name, file, overwrite) {
        Ok(report) => pgrx::JsonB(report),
        Err(e) => pgrx::error!("{}", e),
    }
}

/// Create a table and a sheet for every table in an Excel file.
///
/// The data is copied once; the new tables are then the raw data. Formula
/// columns become calculated columns. Returns a report as JSONB.
///
/// Example:
/// ```sql
/// SELECT pgsheet.import_xlsx(pg_read_binary_file('/tmp/deals.xlsx'), 'sales');
/// ```
#[pg_extern]
fn import_xlsx(
    file: &[u8],
    target_schema: &str,
    name: default!(Option<String>, "NULL"),
) -> pgrx::JsonB {
    match import::import_impl(file, target_schema, name.as_deref()) {
        Ok(report) => pgrx::JsonB(report),
        Err(e) => pgrx::error!("{}", e),
    }
}

/// Forget exports older than an interval. Their files can no longer be
/// re-imported.
#[pg_extern]
fn expire_exports(sheet_name: &str, older_than: &str) -> i64 {
    match xlsx::expire_impl(sheet_name, older_than) {
        Ok(count) => count,
        Err(e) => pgrx::error!("{}", e),
    }
}

// =============================================================================
// Tests
// =============================================================================

#[cfg(any(test, feature = "pg_test"))]
#[pg_schema]
mod tests {
    use pgrx::prelude::*;

    #[pg_test]
    fn test_formula_parse() {
        let result = Spi::get_one::<pgrx::JsonB>(
            "SELECT pgsheet.parse_formula('={revenue} * {confidence}')",
        );
        assert!(result.is_ok());
        let json = result.unwrap().unwrap();
        assert_eq!(json.0["valid"], true);
        assert_eq!(json.0["sql_translatable"], true);
    }

    #[pg_test]
    fn test_formula_parse_cell_refs() {
        let result = Spi::get_one::<pgrx::JsonB>("SELECT pgsheet.parse_formula('=SUM(A1:A10)')");
        assert!(result.is_ok());
        let json = result.unwrap().unwrap();
        assert_eq!(json.0["valid"], true);
        assert_eq!(json.0["sql_translatable"], false);
    }

    #[pg_test]
    fn test_formula_parse_if() {
        let result = Spi::get_one::<pgrx::JsonB>(
            "SELECT pgsheet.parse_formula('=IF({score} > 0.5, {value}, 0)')",
        );
        assert!(result.is_ok());
        let json = result.unwrap().unwrap();
        assert_eq!(json.0["valid"], true);
        assert_eq!(json.0["sql_translatable"], true);
        assert!(json.0["sql"].as_str().unwrap().contains("CASE "));
    }

    #[pg_test]
    fn test_formula_parse_invalid() {
        let result = Spi::get_one::<pgrx::JsonB>("SELECT pgsheet.parse_formula('no equals sign')");
        assert!(result.is_ok());
        let json = result.unwrap().unwrap();
        assert_eq!(json.0["valid"], false);
    }

    #[pg_test]
    fn test_create_and_drop_sheet() {
        // Create a test table
        Spi::run("CREATE SCHEMA IF NOT EXISTS test_schema").ok();
        Spi::run(
            "CREATE TABLE IF NOT EXISTS test_schema.deals (
                id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
                name text NOT NULL,
                revenue numeric DEFAULT 0
            )",
        )
        .ok();

        // Create sheet
        let result = Spi::get_one::<bool>(
            "SELECT pgsheet.create_sheet('test_deals', 'test_schema', 'deals')",
        );
        assert_eq!(result.unwrap(), Some(true));

        // Verify it shows in list
        let count =
            Spi::get_one::<i64>("SELECT COUNT(*) FROM pgsheet._sheets WHERE name = 'test_deals'");
        assert_eq!(count.unwrap(), Some(1));

        // Drop sheet
        let result = Spi::get_one::<bool>("SELECT pgsheet.drop_sheet('test_deals')");
        assert_eq!(result.unwrap(), Some(true));

        // Cleanup
        Spi::run("DROP TABLE IF EXISTS test_schema.deals CASCADE").ok();
        Spi::run("DROP SCHEMA IF EXISTS test_schema CASCADE").ok();
    }

    /// Deployments with an app_user role get the sheet's tables and view
    /// granted to it; the test above covers databases without one.
    #[pg_test]
    fn test_create_sheet_grants_app_user() {
        Spi::run("CREATE ROLE app_user").unwrap();
        Spi::run("CREATE SCHEMA grant_schema").unwrap();
        Spi::run("CREATE TABLE grant_schema.deals (id uuid PRIMARY KEY DEFAULT gen_random_uuid(), name text)")
            .unwrap();

        let result = Spi::get_one::<bool>(
            "SELECT pgsheet.create_sheet('grant_deals', 'grant_schema', 'deals')",
        );
        assert_eq!(result.unwrap(), Some(true));

        let overlay = Spi::get_one::<bool>(
            "SELECT has_table_privilege('app_user', 'pgsheet.\"_overlay_grant_deals\"', 'INSERT')",
        );
        assert_eq!(overlay.unwrap(), Some(true));
        let view = Spi::get_one::<bool>(
            "SELECT has_table_privilege('app_user', 'pgsheet.\"_view_grant_deals\"', 'SELECT')",
        );
        assert_eq!(view.unwrap(), Some(true));
    }
}

/// Required by `cargo pgrx test`.
#[cfg(test)]
pub mod pg_test {
    pub fn setup(_options: Vec<&str>) {}

    #[must_use]
    pub fn postgresql_conf_options() -> Vec<&'static str> {
        vec![]
    }
}
