//! pg_feature: Automated feature engineering for PostgreSQL
//!
//! This extension implements Deep Feature Synthesis (DFS) as pure SQL,
//! bringing Featuretools-style automated feature engineering directly
//! into PostgreSQL without any Python dependencies.

use pgrx::datum::TimestampWithTimeZone;
use pgrx::prelude::*;
use std::ffi::CString;

mod build;
mod derived;
mod dfs;
mod engine;
mod interesting_values;
mod primitives;
mod relationships;
mod schema;
mod spatial;
mod sql_gen;
mod suggest;
mod time_indexes;

pgrx::pg_module_magic!();

// =============================================================================
// Extension Documentation
// =============================================================================

/// Returns the extension documentation (README.md) as a string.
/// This enables runtime discovery of extension capabilities via pg_mcp.
#[pg_extern]
fn extension_docs() -> &'static str {
    include_str!("../README.md")
}

// =============================================================================
// Error Types
// =============================================================================

#[derive(thiserror::Error, Debug)]
pub enum PgFeatureError {
    #[error("Table not found: {0}")]
    TableNotFound(String),

    #[error("Column not found: {0}.{1}")]
    ColumnNotFound(String, String),

    #[error("Relationship not found: {0}")]
    RelationshipNotFound(String),

    #[error("Time index not found for table: {0}")]
    TimeIndexNotFound(String),

    #[error("Invalid parameter: {0}")]
    InvalidParameter(String),

    #[error("SQL execution error: {0}")]
    SqlError(String),

    #[error("Schema introspection error: {0}")]
    SchemaError(String),

    #[error("Feature generation error: {0}")]
    FeatureGenError(String),

    #[error("SPI error: {0}")]
    SpiError(String),

    #[error("permission denied: {0}")]
    PermissionDenied(String),
}

impl From<pgrx::spi::Error> for PgFeatureError {
    fn from(err: pgrx::spi::Error) -> Self {
        PgFeatureError::SpiError(err.to_string())
    }
}

// =============================================================================
// GUC Settings
// =============================================================================

static DEFAULT_DEPTH: pgrx::GucSetting<i32> = pgrx::GucSetting::<i32>::new(2);

static DEFAULT_AGG_PRIMITIVES: pgrx::GucSetting<Option<CString>> =
    pgrx::GucSetting::<Option<CString>>::new(None);

static DEFAULT_TRANS_PRIMITIVES: pgrx::GucSetting<Option<CString>> =
    pgrx::GucSetting::<Option<CString>>::new(None);

static MAX_FEATURES: pgrx::GucSetting<i32> = pgrx::GucSetting::<i32>::new(500);

static RUNNING_AGGREGATES: pgrx::GucSetting<bool> = pgrx::GucSetting::<bool>::new(true);

static EXPORT_DIR: pgrx::GucSetting<Option<CString>> =
    pgrx::GucSetting::<Option<CString>>::new(None);

static DUCKDB_MEMORY_LIMIT: pgrx::GucSetting<Option<CString>> =
    pgrx::GucSetting::<Option<CString>>::new(None);

/// How much the duckdb engine may spill to disk (default: nothing)
static DUCKDB_SPILL_LIMIT: pgrx::GucSetting<Option<CString>> =
    pgrx::GucSetting::<Option<CString>>::new(Some(c"0"));

#[pg_guard]
pub extern "C-unwind" fn _PG_init() {
    pgrx::GucRegistry::define_int_guc(
        c"pg_feature.default_depth",
        c"Default max_depth for Deep Feature Synthesis",
        c"Controls how many primitives can be stacked (default: 2)",
        &DEFAULT_DEPTH,
        1,
        10,
        pgrx::GucContext::Userset,
        pgrx::GucFlags::default(),
    );

    pgrx::GucRegistry::define_string_guc(
        c"pg_feature.default_agg_primitives",
        c"Default aggregation primitives",
        c"Comma-separated list of aggregation primitives (default: count,sum,mean,max,min,time_since_last,time_since_first)",
        &DEFAULT_AGG_PRIMITIVES,
        pgrx::GucContext::Userset,
        pgrx::GucFlags::default(),
    );

    pgrx::GucRegistry::define_string_guc(
        c"pg_feature.default_trans_primitives",
        c"Default transform primitives",
        c"Comma-separated list of transform primitives (default: year,month,weekday)",
        &DEFAULT_TRANS_PRIMITIVES,
        pgrx::GucContext::Userset,
        pgrx::GucFlags::default(),
    );

    pgrx::GucRegistry::define_bool_guc(
        c"pg_feature.running_aggregates",
        c"Compute event-time parent aggregations as running window aggregates",
        c"With one cutoff per target row at its own time, all-time parent aggregations over the \
target's rows are window functions instead of a lateral scan per row (default: on)",
        &RUNNING_AGGREGATES,
        pgrx::GucContext::Userset,
        pgrx::GucFlags::default(),
    );

    pgrx::GucRegistry::define_string_guc(
        c"pg_feature.export_dir",
        c"Directory export_matrix writes Arrow files in",
        c"Files go in <export_dir>/<database>/<project>/ (default: $PGDATA/pg_feature)",
        &EXPORT_DIR,
        pgrx::GucContext::Suset,
        pgrx::GucFlags::default(),
    );

    pgrx::GucRegistry::define_string_guc(
        c"pg_feature.duckdb_memory_limit",
        c"Memory the duckdb engine may use",
        c"A DuckDB size such as '8GB' (default: a quarter of the machine's memory); an export \
          that needs more fails, unless pg_feature.duckdb_spill_limit lets it spill",
        &DUCKDB_MEMORY_LIMIT,
        pgrx::GucContext::Suset,
        pgrx::GucFlags::default(),
    );

    pgrx::GucRegistry::define_string_guc(
        c"pg_feature.duckdb_spill_limit",
        c"Disk the duckdb engine may spill to beyond its memory limit",
        c"A DuckDB size such as '50GB', in <export_dir>/<database>/<project>/tmp (default: 0, \
          no spilling: an export that does not fit in memory fails)",
        &DUCKDB_SPILL_LIMIT,
        pgrx::GucContext::Suset,
        pgrx::GucFlags::default(),
    );

    pgrx::GucRegistry::define_int_guc(
        c"pg_feature.max_features",
        c"Maximum number of features to generate",
        c"Prevents feature explosion with complex schemas (default: 500)",
        &MAX_FEATURES,
        10,
        10000,
        pgrx::GucContext::Userset,
        pgrx::GucFlags::default(),
    );
}

// =============================================================================
// Schema Bootstrap SQL
// =============================================================================

pgrx::extension_sql!(
    r#"
-- Time index registry (which column represents "when data became known")
CREATE TABLE IF NOT EXISTS pgft.time_indexes (
    id SERIAL PRIMARY KEY,
    schema_name TEXT NOT NULL,
    table_name TEXT NOT NULL,
    time_column TEXT NOT NULL,
    created_at TIMESTAMPTZ DEFAULT NOW(),
    known_after INTERVAL,
    UNIQUE(schema_name, table_name)
);

-- Relationship metadata (supplements foreign keys)
CREATE TABLE IF NOT EXISTS pgft.relationships (
    id SERIAL PRIMARY KEY,
    parent_schema TEXT NOT NULL,
    parent_table TEXT NOT NULL,
    parent_column TEXT NOT NULL,
    child_schema TEXT NOT NULL,
    child_table TEXT NOT NULL,
    child_column TEXT NOT NULL,
    relationship_name TEXT,
    created_at TIMESTAMPTZ DEFAULT NOW(),
    UNIQUE(parent_schema, parent_table, parent_column, child_schema, child_table, child_column)
);

-- Feature definitions (generated features catalog)
CREATE TABLE IF NOT EXISTS pgft.feature_definitions (
    id SERIAL PRIMARY KEY,
    project_name TEXT NOT NULL,
    feature_name TEXT NOT NULL,
    feature_type TEXT NOT NULL,
    primitive TEXT NOT NULL,
    base_column TEXT,
    source_table TEXT,
    depth INT NOT NULL,
    description TEXT,
    created_at TIMESTAMPTZ DEFAULT NOW()
);

-- Generated feature matrices metadata
CREATE TABLE IF NOT EXISTS pgft.feature_matrices (
    id SERIAL PRIMARY KEY,
    project_name TEXT NOT NULL UNIQUE,
    target_schema TEXT NOT NULL,
    target_table TEXT NOT NULL,
    target_id_column TEXT NOT NULL,
    cutoff_time TIMESTAMPTZ,
    cutoff_times_table TEXT,
    cutoff_interval TEXT,
    windows TEXT[],
    output_schema TEXT NOT NULL,
    output_name TEXT NOT NULL,
    output_type TEXT NOT NULL DEFAULT 'table',
    feature_count INT NOT NULL,
    row_count BIGINT NOT NULL,
    created_at TIMESTAMPTZ DEFAULT NOW(),
    -- synthesize_features' arguments, from which build_matrix plans again
    params JSONB
);

-- Pinned interesting values (conditional aggregations)
CREATE TABLE IF NOT EXISTS pgft.interesting_values (
    id SERIAL PRIMARY KEY,
    schema_name TEXT NOT NULL,
    table_name TEXT NOT NULL,
    column_name TEXT NOT NULL,
    pinned_values TEXT[] NOT NULL,
    created_at TIMESTAMPTZ DEFAULT NOW(),
    UNIQUE(schema_name, table_name, column_name)
);

-- Spatial relationships: rows of a table related to the rows of another table
-- within a radius (meters), through PostGIS geo columns
CREATE TABLE IF NOT EXISTS pgft.spatial_relationships (
    id SERIAL PRIMARY KEY,
    table_schema TEXT NOT NULL,
    table_name TEXT NOT NULL,
    column_name TEXT NOT NULL,
    other_schema TEXT NOT NULL,
    other_table TEXT NOT NULL,
    other_column TEXT NOT NULL,
    radius DOUBLE PRECISION NOT NULL,
    relationship_name TEXT,
    created_at TIMESTAMPTZ DEFAULT NOW(),
    UNIQUE(table_schema, table_name, column_name, other_schema, other_table, other_column, radius)
);

-- Matrix builds (build_matrix): one job per project, one row per batch
CREATE TABLE IF NOT EXISTS pgft.build_jobs (
    project_name TEXT PRIMARY KEY,
    status TEXT NOT NULL CHECK (status IN ('running', 'failed', 'done')),
    -- planning, running aggregates, batches, finishing, done
    phase TEXT NOT NULL DEFAULT 'planning',
    phase_since TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    batch_sql TEXT NOT NULL,
    -- with prune: batch_sql that also records the batch's statistics
    -- (build_stats) and returns its row count
    stats_sql TEXT,
    search_path TEXT NOT NULL,
    batch_size BIGINT NOT NULL,
    n_batches INT NOT NULL,
    coordinator_pid INT,
    coordinator_start TIMESTAMPTZ,
    started_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    finished_at TIMESTAMPTZ,
    error TEXT
);
CREATE TABLE IF NOT EXISTS pgft.build_batches (
    project_name TEXT NOT NULL REFERENCES pgft.build_jobs ON DELETE CASCADE,
    batch_no INT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('pending', 'done', 'failed')),
    row_count BIGINT,
    finished_at TIMESTAMPTZ,
    error TEXT,
    -- the backend that built it: the CALLing session or a worker
    built_by INT,
    PRIMARY KEY (project_name, batch_no)
);

-- Per batch, per feature (arrays in feature order): NULLs, min and max as
-- text, and a hash of (row, value) pairs; prune combines them
CREATE TABLE IF NOT EXISTS pgft.build_stats (
    project_name TEXT NOT NULL REFERENCES pgft.build_jobs ON DELETE CASCADE,
    batch_no INT NOT NULL,
    rows BIGINT NOT NULL,
    nulls BIGINT[],
    mins TEXT[],
    maxs TEXT[],
    hashes BIGINT[],
    PRIMARY KEY (project_name, batch_no)
);

-- Create indexes for better query performance
CREATE INDEX IF NOT EXISTS idx_time_indexes_table ON pgft.time_indexes(schema_name, table_name);
CREATE INDEX IF NOT EXISTS idx_relationships_parent ON pgft.relationships(parent_schema, parent_table);
CREATE INDEX IF NOT EXISTS idx_relationships_child ON pgft.relationships(child_schema, child_table);
CREATE INDEX IF NOT EXISTS idx_feature_definitions_project ON pgft.feature_definitions(project_name);
CREATE INDEX IF NOT EXISTS idx_feature_matrices_project ON pgft.feature_matrices(project_name);

-- Derived columns: virtual generated columns pg_feature added to a table
CREATE TABLE IF NOT EXISTS pgft.derived_columns (
    id SERIAL PRIMARY KEY,
    schema_name TEXT NOT NULL,
    table_name TEXT NOT NULL,
    column_name TEXT NOT NULL,
    expression TEXT NOT NULL,
    created_at TIMESTAMPTZ DEFAULT NOW(),
    UNIQUE(schema_name, table_name, column_name)
);

-- Derived entities: a key column, a view of its distinct values, and the
-- relationship from that view to the source table
CREATE TABLE IF NOT EXISTS pgft.derived_entities (
    id SERIAL PRIMARY KEY,
    entity_schema TEXT NOT NULL,
    entity_name TEXT NOT NULL,
    source_schema TEXT NOT NULL,
    source_table TEXT NOT NULL,
    key_column TEXT NOT NULL,
    -- NULL: an existing column is the key
    key_expression TEXT,
    -- the key column was created for this entity (and goes with it)
    owns_column BOOLEAN NOT NULL,
    index_name TEXT,
    relationship_id INT,
    created_at TIMESTAMPTZ DEFAULT NOW(),
    UNIQUE(entity_schema, entity_name)
);
"#,
    name = "bootstrap_schema",
    bootstrap
);

// =============================================================================
// Helper Functions
// =============================================================================

/// Get default aggregation primitives from GUC or use built-in defaults
pub(crate) fn get_default_agg_primitives() -> Vec<String> {
    DEFAULT_AGG_PRIMITIVES
        .get()
        .and_then(|s: CString| s.into_string().ok())
        .map(|s| {
            s.split(',')
                .map(|p| p.trim().to_string())
                .filter(|p| !p.is_empty())
                .collect()
        })
        .unwrap_or_else(|| {
            primitives::DEFAULT_AGG_PRIMITIVES
                .iter()
                .map(|s| s.to_string())
                .collect()
        })
}

/// Get default transform primitives from GUC or use built-in defaults
pub(crate) fn get_default_trans_primitives() -> Vec<String> {
    DEFAULT_TRANS_PRIMITIVES
        .get()
        .and_then(|s: CString| s.into_string().ok())
        .map(|s| {
            s.split(',')
                .map(|p| p.trim().to_string())
                .filter(|p| !p.is_empty())
                .collect()
        })
        .unwrap_or_else(|| {
            vec![
                "year".to_string(),
                "month".to_string(),
                "weekday".to_string(),
            ]
        })
}

/// Get max features limit from GUC
pub(crate) fn get_max_features() -> i32 {
    MAX_FEATURES.get()
}

pub(crate) fn export_dir() -> Option<String> {
    EXPORT_DIR
        .get()
        .map(|d| d.to_string_lossy().into_owned())
        .filter(|d| !d.is_empty())
}

pub(crate) fn duckdb_spill_limit() -> Option<String> {
    DUCKDB_SPILL_LIMIT
        .get()
        .map(|s| s.to_string_lossy().into_owned())
}

pub(crate) fn duckdb_memory_limit() -> Option<String> {
    DUCKDB_MEMORY_LIMIT
        .get()
        .map(|d| d.to_string_lossy().into_owned())
        .filter(|d| !d.is_empty())
}

pub(crate) fn running_aggregates_enabled() -> bool {
    RUNNING_AGGREGATES.get()
}

/// Get default depth from GUC
pub(crate) fn get_default_depth() -> i32 {
    DEFAULT_DEPTH.get()
}

// =============================================================================
// Time Index SQL Functions
// =============================================================================

/// Register a time index for a table
///
/// The time index specifies which column represents "when data became known".
/// This is used for cutoff time filtering to prevent data leakage in ML.
///
/// # Arguments
/// * `table_name` - Fully qualified table name ('schema.table' or 'table')
/// * `time_column` - Name of the timestamp/date column
/// * `known_after` - How long after its time a row becomes known: it feeds
///   features only at cutoffs at least this much later (default: at once)
///
/// # Returns
/// The ID of the created time index record
#[pg_extern]
fn set_time_index(
    table_name: &str,
    time_column: &str,
    known_after: default!(Option<pgrx::datum::Interval>, "NULL"),
) -> i64 {
    match time_indexes::set_time_index_impl(table_name, time_column, known_after) {
        Ok(id) => id,
        Err(e) => pgrx::error!("Failed to set time index: {}", e),
    }
}

/// List all registered time indexes
#[pg_extern]
fn list_time_indexes() -> TableIterator<
    'static,
    (
        name!(id, i64),
        name!(schema_name, String),
        name!(table_name, String),
        name!(time_column, String),
        name!(known_after, Option<String>),
    ),
> {
    match time_indexes::list_time_indexes_impl() {
        Ok(indexes) => TableIterator::new(indexes),
        Err(e) => pgrx::error!("Failed to list time indexes: {}", e),
    }
}

/// Remove a time index for a table
///
/// # Arguments
/// * `table_name` - Fully qualified table name ('schema.table' or 'table')
///
/// # Returns
/// true if the time index was found and removed
#[pg_extern]
fn remove_time_index(table_name: &str) -> bool {
    match time_indexes::remove_time_index_impl(table_name) {
        Ok(removed) => removed,
        Err(e) => pgrx::error!("Failed to remove time index: {}", e),
    }
}

/// Auto-discover time indexes by looking for timestamp columns
///
/// Scans tables in the given schema for columns that look like time indexes
/// (e.g., columns named 'created_at', 'updated_at', 'timestamp', etc.)
///
/// # Arguments
/// * `schema_name` - Schema to scan (default: 'public')
///
/// # Returns
/// Number of time indexes discovered and registered
#[pg_extern]
fn discover_time_indexes(schema_name: default!(Option<&str>, "'public'")) -> i32 {
    let schema = schema_name.unwrap_or("public");
    match time_indexes::discover_time_indexes_impl(schema) {
        Ok(count) => count,
        Err(e) => pgrx::error!("Failed to discover time indexes: {}", e),
    }
}

// =============================================================================
// Relationship SQL Functions
// =============================================================================

/// Add a relationship between two tables
///
/// Relationships define how tables are connected for feature aggregation.
/// The parent table is the "one" side, child table is the "many" side.
///
/// # Arguments
/// * `parent_table` - Parent table ('schema.table' or 'table')
/// * `parent_column` - Primary key column in parent table
/// * `child_table` - Child table ('schema.table' or 'table')
/// * `child_column` - Foreign key column in child table
/// * `relationship_name` - Optional descriptive name
///
/// # Returns
/// The ID of the created relationship record
#[pg_extern]
fn add_relationship(
    parent_table: &str,
    parent_column: &str,
    child_table: &str,
    child_column: &str,
    relationship_name: default!(Option<&str>, "NULL"),
) -> i64 {
    match relationships::add_relationship_impl(
        parent_table,
        parent_column,
        child_table,
        child_column,
        relationship_name,
    ) {
        Ok(id) => id,
        Err(e) => pgrx::error!("Failed to add relationship: {}", e),
    }
}

/// List all registered relationships
#[pg_extern]
#[allow(clippy::type_complexity)]
fn list_relationships() -> TableIterator<
    'static,
    (
        name!(id, i64),
        name!(parent_schema, String),
        name!(parent_table, String),
        name!(parent_column, String),
        name!(child_schema, String),
        name!(child_table, String),
        name!(child_column, String),
        name!(relationship_name, Option<String>),
    ),
> {
    match relationships::list_relationships_impl() {
        Ok(rels) => TableIterator::new(rels),
        Err(e) => pgrx::error!("Failed to list relationships: {}", e),
    }
}

/// Remove a relationship by ID
///
/// # Arguments
/// * `relationship_id` - ID of the relationship to remove
///
/// # Returns
/// true if the relationship was found and removed
#[pg_extern]
fn remove_relationship(relationship_id: i64) -> bool {
    match relationships::remove_relationship_impl(relationship_id) {
        Ok(removed) => removed,
        Err(e) => pgrx::error!("Failed to remove relationship: {}", e),
    }
}

/// Auto-discover relationships from foreign key constraints
///
/// Scans tables in the given schema for foreign key constraints
/// and registers them as relationships.
///
/// # Arguments
/// * `schema_name` - Schema to scan (default: 'public')
///
/// # Returns
/// Number of relationships discovered and registered
#[pg_extern]
fn discover_relationships(schema_name: default!(Option<&str>, "'public'")) -> i32 {
    let schema = schema_name.unwrap_or("public");
    match relationships::discover_relationships_impl(schema) {
        Ok(count) => count,
        Err(e) => pgrx::error!("Failed to discover relationships: {}", e),
    }
}

// =============================================================================
// Derived Columns and Entities SQL Functions
// =============================================================================

/// Add a virtual generated column `column_name` = `expression` to a table.
/// The expression must be immutable (PostgreSQL's rule for generated
/// columns); new rows get the column too.
///
/// # Returns
/// The id of the derived column record
#[pg_extern]
fn add_derived_column(table_name: &str, column_name: &str, expression: &str) -> i64 {
    match derived::add_derived_column_impl(table_name, column_name, expression) {
        Ok(id) => id,
        Err(e) => pgrx::error!("Failed to add derived column: {}", e),
    }
}

/// List derived columns
#[pg_extern]
fn list_derived_columns() -> TableIterator<
    'static,
    (
        name!(id, i64),
        name!(schema_name, String),
        name!(table_name, String),
        name!(column_name, String),
        name!(expression, String),
    ),
> {
    match derived::list_derived_columns_impl() {
        Ok(rows) => TableIterator::new(rows),
        Err(e) => pgrx::error!("Failed to list derived columns: {}", e),
    }
}

/// Drop a derived column; refused while a derived entity uses it as its key
///
/// # Returns
/// true if the column was a derived column and is dropped
#[pg_extern]
fn remove_derived_column(table_name: &str, column_name: &str) -> bool {
    match derived::remove_derived_column_impl(table_name, column_name) {
        Ok(removed) => removed,
        Err(e) => pgrx::error!("Failed to remove derived column: {}", e),
    }
}

/// Create a derived entity: a key computed from `source_table`'s columns
/// becomes a parent table (a view of its distinct values) related to the
/// source, so DFS aggregates per entity.
///
/// # Arguments
/// * `entity` - Name of the entity view (in the source's schema unless qualified)
/// * `source_table` - The table whose rows belong to the entities
/// * `key_columns` - A composite key from these columns (derived ones are inlined)
/// * `key_expression` - Or: an immutable expression over the source's columns
/// * `key_column` - Name of the key column to create (default `<entity>_key`),
///   or alone: an existing column to use as the key
/// * `index` - Create an index on (key, time index column)
/// * `relationship_name` - Default `<entity>_<source>`
///
/// # Returns
/// The id of the relationship from the entity to the source
#[pg_extern]
#[allow(clippy::too_many_arguments)]
fn add_derived_entity(
    entity: &str,
    source_table: &str,
    key_columns: default!(Option<Vec<String>>, "NULL"),
    key_expression: default!(Option<&str>, "NULL"),
    key_column: default!(Option<&str>, "NULL"),
    index: default!(bool, false),
    relationship_name: default!(Option<&str>, "NULL"),
) -> i64 {
    match derived::add_derived_entity_impl(derived::EntitySpec {
        entity,
        source_table,
        key_columns,
        key_expression,
        key_column,
        index,
        relationship_name,
    }) {
        Ok(id) => id,
        Err(e) => pgrx::error!("Failed to add derived entity: {}", e),
    }
}

/// List derived entities
#[pg_extern]
#[allow(clippy::type_complexity)]
fn list_derived_entities() -> TableIterator<
    'static,
    (
        name!(id, i64),
        name!(entity_schema, String),
        name!(entity_name, String),
        name!(source_schema, String),
        name!(source_table, String),
        name!(key_column, String),
        name!(key_expression, Option<String>),
        name!(owns_column, bool),
        name!(index_name, Option<String>),
    ),
> {
    match derived::list_derived_entities_impl() {
        Ok(rows) => TableIterator::new(rows),
        Err(e) => pgrx::error!("Failed to list derived entities: {}", e),
    }
}

/// Drop a derived entity: its view, relationship, index, and its key column
/// if the entity created it
///
/// # Returns
/// true if the entity existed
#[pg_extern]
fn remove_derived_entity(entity: &str) -> bool {
    match derived::remove_derived_entity_impl(entity) {
        Ok(removed) => removed,
        Err(e) => pgrx::error!("Failed to remove derived entity: {}", e),
    }
}

/// Propose derived columns (parts of structured strings, "days since"
/// anchors) and derived entities (composite keys) for a table, from a
/// sample. Nothing is applied: each row's `definition` is SQL to review and
/// run, with the evidence behind it.
#[pg_extern]
fn suggest(
    table_name: &str,
    sample_rows: default!(i32, 200000),
) -> TableIterator<
    'static,
    (
        name!(kind, String),
        name!(column_name, String),
        name!(definition, String),
        name!(score, f64),
        name!(evidence, pgrx::JsonB),
    ),
> {
    match suggest::suggest_impl(table_name, sample_rows) {
        Ok(rows) => TableIterator::new(rows),
        Err(e) => pgrx::error!("Failed to suggest: {}", e),
    }
}

// =============================================================================
// Interesting Values SQL Functions
// =============================================================================

/// Pin the interesting values of a column: conditional aggregations are then
/// computed for exactly these values, whatever `max_interesting_values` is
///
/// # Arguments
/// * `table_name` - Table ('schema.table' or 'table')
/// * `column_name` - Column of any type; values are coerced to it
/// * `pinned_values` - Values in feature order; non-empty, no NULL or duplicate
///
/// # Returns
/// The id of the pinned record
#[pg_extern]
fn set_interesting_values(
    table_name: &str,
    column_name: &str,
    pinned_values: Vec<Option<String>>,
) -> i64 {
    match interesting_values::set_interesting_values_impl(table_name, column_name, pinned_values) {
        Ok(id) => id,
        Err(e) => pgrx::error!("Failed to set interesting values: {}", e),
    }
}

/// List pinned interesting values
#[pg_extern]
fn list_interesting_values() -> TableIterator<
    'static,
    (
        name!(id, i64),
        name!(schema_name, String),
        name!(table_name, String),
        name!(column_name, String),
        name!(pinned_values, Vec<String>),
    ),
> {
    match interesting_values::list_interesting_values_impl() {
        Ok(rows) => TableIterator::new(rows),
        Err(e) => pgrx::error!("Failed to list interesting values: {}", e),
    }
}

/// Unpin a column's interesting values; true if it was pinned
#[pg_extern]
fn remove_interesting_values(table_name: &str, column_name: &str) -> bool {
    match interesting_values::remove_interesting_values_impl(table_name, column_name) {
        Ok(removed) => removed,
        Err(e) => pgrx::error!("Failed to remove interesting values: {}", e),
    }
}

// =============================================================================
// Spatial Relationship SQL Functions
// =============================================================================

/// Relate each row of `table_name` to the rows of `other_table` whose geo
/// column is within `radius` meters of its own (PostGIS geometry/geography)
///
/// # Arguments
/// * `table_name` - Table ('schema.table' or 'table'), usually a target
/// * `column_name` - Its geometry or geography column
/// * `other_table` - The table whose nearby rows are aggregated
/// * `other_column` - Its geometry or geography column
/// * `radius` - Meters, >= 0 (0: touching or containing)
/// * `relationship_name` - Optional name
///
/// # Returns
/// The id of the spatial relationship (the same one registered again keeps its id)
#[pg_extern]
fn add_spatial_relationship(
    table_name: &str,
    column_name: &str,
    other_table: &str,
    other_column: &str,
    radius: f64,
    relationship_name: default!(Option<&str>, "NULL"),
) -> i64 {
    match spatial::add_spatial_relationship_impl(
        table_name,
        column_name,
        other_table,
        other_column,
        radius,
        relationship_name,
    ) {
        Ok(id) => id,
        Err(e) => pgrx::error!("Failed to add spatial relationship: {}", e),
    }
}

/// List all registered spatial relationships
#[pg_extern]
#[allow(clippy::type_complexity)]
fn list_spatial_relationships() -> TableIterator<
    'static,
    (
        name!(id, i64),
        name!(table_schema, String),
        name!(table_name, String),
        name!(column_name, String),
        name!(other_schema, String),
        name!(other_table, String),
        name!(other_column, String),
        name!(radius, f64),
        name!(relationship_name, Option<String>),
    ),
> {
    match spatial::get_all_spatial_relationships() {
        Ok(rels) => TableIterator::new(rels.into_iter().map(|r| {
            (
                r.id,
                r.table.schema,
                r.table.name,
                r.column,
                r.other.schema,
                r.other.name,
                r.other_column,
                r.radius,
                r.name,
            )
        })),
        Err(e) => pgrx::error!("Failed to list spatial relationships: {}", e),
    }
}

/// Remove a spatial relationship by id; true if it existed
#[pg_extern]
fn remove_spatial_relationship(relationship_id: i64) -> bool {
    match spatial::remove_spatial_relationship_impl(relationship_id) {
        Ok(removed) => removed,
        Err(e) => pgrx::error!("Failed to remove spatial relationship: {}", e),
    }
}

// =============================================================================
// Feature Synthesis SQL Functions
// =============================================================================

/// Generate features using Deep Feature Synthesis
///
/// This is the main entry point for automated feature engineering.
/// It generates features from related tables using aggregation and transform
/// primitives, respecting cutoff times to prevent data leakage.
///
/// # Arguments
/// * `project_name` - Unique name for this feature set
/// * `target_table` - Table to generate features for ('schema.table' or 'table')
/// * `target_id` - Primary key column in target table
/// * `cutoff_time` - Single cutoff time for all entities (optional)
/// * `cutoff_times_table` - Table with per-entity cutoff times (optional)
/// * `cutoff_time_column` - Column name in cutoff_times_table (default: 'cutoff_time')
/// * `cutoff_interval` - Interval for auto-generating cutoffs from data (e.g., '1 month')
/// * `windows` - Rolling window intervals for time-relative features (e.g., ['30 days', '90 days'])
/// * `tables` - Tables to include in feature generation (optional, defaults to all related)
/// * `agg_primitives` - Aggregation primitives to use (optional, uses GUC default)
/// * `trans_primitives` - Transform primitives to use (optional, uses GUC default)
/// * `max_depth` - Maximum depth for stacking primitives (optional, uses GUC default)
/// * `output_name` - Name for output materialized view (optional, defaults to project_name)
/// * `if_exists` - 'error' or 'replace' (default: 'error')
/// * `max_interesting_values` - Up to this many frequent values per categorical (text)
///   child column get conditional aggregations, e.g. `orders_COUNT_WHERE_status_refunded`
///   (default: 0, off)
/// * `where_primitives` - Aggregations computed per interesting value (default: ['count'])
/// * `window_ratios` - Add short-window / next-longer-window ratios of count, sum and mean
///   features, e.g. `orders_COUNT_30d_PER_90d` (default: false)
/// * `prune` - Drop features that are constant or duplicate an earlier one (default: false)
/// * `ignore_columns` - Columns no primitive reads, as 'table.column' (labels, leaky columns)
/// * `agg_trans_primitives` - Transforms applied to child columns before aggregating, e.g.
///   `orders_PERCENT_TRUE_ordered_at_IS_WEEKEND` (default: none)
/// * `parents` - Add features of the tables the target references: transforms of their
///   columns, and their aggregations of their children (the target's other rows
///   included, its own row excluded), e.g. `customers_orders_COUNT` (default: false)
/// * `novelty_columns` - Target columns to count the parent's earlier rows with this row's value
///   of, e.g. `accounts_events_COUNT_SAME_device_id` (0 = first time); needs `parents`
/// * `deviations` - Compare numeric target columns with the parent's mean/std of the target's
///   other rows, e.g. `amount_ZSCORE_accounts_events_30d`; needs `parents` (default: false)
/// * `same_columns` - Target columns (e.g. a cluster label) whose value the rows of a spatial
///   relationship must share with this row, e.g. `houses_WITHIN_1km_MEAN_price_SAME_cluster`
///
/// # Returns
/// Summary table with project_name, feature_count, row_count, output_name
///
/// # Output Objects
/// Always creates a table and auxiliary views:
/// - `{output_name}` - Table with features (rebuild with `CALL pgft.build_matrix(project)`;
///   `build => false` leaves it empty for that)
/// - `{output_name}_train` - View excluding cutoff_time (ML ready, use SELECT *)
/// - `{output_name}_live` - View with cutoff = now() (real-time inference)
#[pg_extern]
#[allow(clippy::too_many_arguments)]
fn synthesize_features(
    project_name: &str,
    target_table: &str,
    target_id: &str,
    cutoff_time: default!(Option<TimestampWithTimeZone>, "NULL"),
    cutoff_times_table: default!(Option<&str>, "NULL"),
    cutoff_time_column: default!(Option<&str>, "'cutoff_time'"),
    cutoff_interval: default!(Option<&str>, "NULL"),
    windows: default!(Option<Vec<String>>, "NULL"),
    tables: default!(Option<Vec<String>>, "NULL"),
    agg_primitives: default!(Option<Vec<String>>, "NULL"),
    trans_primitives: default!(Option<Vec<String>>, "NULL"),
    max_depth: default!(Option<i32>, "NULL"),
    output_name: default!(Option<&str>, "NULL"),
    if_exists: default!(Option<&str>, "'error'"),
    max_interesting_values: default!(Option<i32>, 0),
    where_primitives: default!(Option<Vec<String>>, "NULL"),
    window_ratios: default!(Option<bool>, false),
    prune: default!(Option<bool>, false),
    ignore_columns: default!(Option<Vec<String>>, "NULL"),
    agg_trans_primitives: default!(Option<Vec<String>>, "NULL"),
    parents: default!(Option<bool>, false),
    novelty_columns: default!(Option<Vec<String>>, "NULL"),
    deviations: default!(Option<bool>, false),
    same_columns: default!(Option<Vec<String>>, "NULL"),
    build: default!(Option<bool>, true),
) -> TableIterator<
    'static,
    (
        name!(project_name, String),
        name!(feature_count, i32),
        name!(row_count, i64),
        name!(output_name, String),
    ),
> {
    let depth = max_depth.unwrap_or_else(get_default_depth);
    let agg_prims = agg_primitives.unwrap_or_else(get_default_agg_primitives);
    let trans_prims = trans_primitives.unwrap_or_else(get_default_trans_primitives);
    let out_name = output_name.unwrap_or(project_name);
    let exists_behavior = if_exists.unwrap_or("error");
    let cutoff_col = cutoff_time_column.unwrap_or("cutoff_time");
    let where_prims = where_primitives.unwrap_or_else(|| vec!["count".to_string()]);

    // Validate if_exists
    if !["error", "replace"].contains(&exists_behavior) {
        pgrx::error!(
            "if_exists must be 'error' or 'replace', got '{}'",
            exists_behavior
        );
    }

    let params = dfs::SynthParams {
        project_name: project_name.to_string(),
        target_table: target_table.to_string(),
        target_id: target_id.to_string(),
        cutoff_time: cutoff_time.map(|t| t.to_iso_string()),
        cutoff_times_table: cutoff_times_table.map(str::to_string),
        cutoff_time_column: cutoff_col.to_string(),
        cutoff_interval: cutoff_interval.map(str::to_string),
        windows,
        tables,
        agg_primitives: agg_prims,
        trans_primitives: trans_prims,
        where_primitives: where_prims,
        max_interesting_values: max_interesting_values.unwrap_or(0),
        window_ratios: window_ratios.unwrap_or(false),
        prune: prune.unwrap_or(false),
        ignore_columns: ignore_columns.unwrap_or_default(),
        agg_trans_primitives: agg_trans_primitives.unwrap_or_default(),
        parents: parents.unwrap_or(false),
        novelty_columns: novelty_columns.unwrap_or_default(),
        deviations: deviations.unwrap_or(false),
        same_columns: same_columns.unwrap_or_default(),
        max_depth: depth,
        output_name: out_name.to_string(),
    };
    match dfs::synthesize_features_impl(&params, exists_behavior, build.unwrap_or(true)) {
        Ok(result) => TableIterator::once((
            result.project_name,
            result.feature_count,
            result.row_count,
            result.output_name,
        )),
        Err(e) => pgrx::error!("Feature synthesis failed: {}", e),
    }
}

/// Set up a matrix build (`CALL build_matrix` step 1): plan, store the batch
/// SQL, number the cutoffs into batches, or resume an unfinished build
#[pg_extern]
fn _build_prepare(project_name: &str, batch_size: i64, restart: bool) {
    if let Err(e) = build::prepare(project_name, batch_size, restart) {
        pgrx::error!("build_matrix: {}", e);
    }
}

/// One step of computing a prepared build's running tables (start_build's
/// coordinator and workers, together): computes one group no other process
/// is computing; `computed`, `waiting`, `done` or `stop`
#[pg_extern]
fn _build_running_step(project_name: &str) -> String {
    match build::running_step(project_name) {
        Ok(step) => step.to_string(),
        Err(e) => pgrx::error!("build_matrix: {}", e),
    }
}

/// Start up to `workers` background workers on a prepared build; returns how
/// many started
#[pg_extern]
fn _build_launch(project_name: &str, workers: i32) -> i32 {
    build::launch(project_name, workers)
}

/// End a build: raise a failed batch's error, else prune and record counts
#[pg_extern]
fn _build_finish(project_name: &str) {
    match build::finish(project_name) {
        Ok((rows, features)) => pgrx::notice!(
            "pg_feature: built {} rows of {} features for '{}'",
            rows,
            features,
            project_name
        ),
        Err(e) => pgrx::error!("build_matrix: {}", e),
    }
}

/// Keep only these features of a project (and what a kept window ratio or
/// deviation is computed from): the others' columns leave the matrix and its
/// views, nothing is recomputed, and later builds compute only these.
/// For the features a model found useful (pg_augur's `explain`). Returns how
/// many are kept
#[pg_extern]
fn keep_features(project_name: &str, features: Vec<String>) -> i32 {
    match build::keep_features(project_name, &features) {
        Ok(n) => n,
        Err(e) => pgrx::error!("keep_features: {}", e),
    }
}

/// Compute a project's matrix with the DuckDB engine and write it, with the
/// target's `export_columns` (label, base columns), as an Arrow IPC file;
/// returns its path. Defined with `synthesize_features` (`build => false`
/// is enough); no table is written. Needs pg_write_server_files
#[pg_extern]
fn export_matrix(
    project_name: &str,
    export_columns: default!(Vec<String>, "ARRAY[]::text[]"),
    threads: default!(i32, 0),
) -> String {
    match engine::export_matrix(project_name, &export_columns, threads.max(0) as usize) {
        Ok(path) => path,
        Err(e) => pgrx::error!("export_matrix: {}", e),
    }
}

/// Build a project's matrix in the background, like `CALL build_matrix`, and
/// return at once; follow it with `pgft.build_status(project)`
#[pg_extern]
fn start_build(
    project_name: &str,
    workers: default!(i32, 4),
    batch_size: default!(i64, 10000),
    restart: default!(bool, false),
) {
    match build::start(project_name, workers, batch_size, restart) {
        Ok(_) => pgrx::notice!(
            "pg_feature: building '{}' in the background once this transaction commits; \
             SELECT * FROM pgft.build_status('{}')",
            project_name,
            project_name
        ),
        Err(e) => pgrx::error!("start_build: {}", e),
    }
}

// One batch, and the build procedure (design: "Building Large Matrices").
// PL/pgSQL because a batch's error is caught in a subtransaction (EXCEPTION)
// and recorded, and the procedure commits after each batch.
pgrx::extension_sql!(
    r#"
CREATE FUNCTION pgft._build_next(p_project text, p_as_worker boolean DEFAULT false)
RETURNS integer LANGUAGE plpgsql AS $fn$
DECLARE
    v_batch integer;
    v_sql text;
    v_stats text;
    v_path text;
    v_rows bigint;
BEGIN
    -- A worker stops when its coordinator is gone: the CALL that started it
    -- no longer running, or start_build's coordinator process exited
    -- (coordinator_start NULL)
    IF p_as_worker AND NOT EXISTS (
        SELECT 1 FROM pgft.build_jobs j JOIN pg_stat_activity a ON a.pid = j.coordinator_pid
        WHERE j.project_name = p_project AND j.status = 'running'
          AND (j.coordinator_start IS NULL
               OR (a.state = 'active' AND a.query_start = j.coordinator_start))
    ) THEN
        RETURN NULL;
    END IF;
    SELECT b.batch_no INTO v_batch
    FROM pgft.build_batches b JOIN pgft.build_jobs j ON j.project_name = b.project_name
    WHERE b.project_name = p_project AND b.status = 'pending' AND j.status = 'running'
    ORDER BY b.batch_no LIMIT 1
    FOR UPDATE OF b SKIP LOCKED;
    IF v_batch IS NULL THEN
        RETURN NULL;
    END IF;
    SELECT j.batch_sql, j.stats_sql, j.search_path INTO v_sql, v_stats, v_path
    FROM pgft.build_jobs j WHERE j.project_name = p_project;
    BEGIN
        PERFORM set_config('search_path', v_path, true);
        IF v_stats IS NOT NULL THEN
            EXECUTE v_stats INTO v_rows USING v_batch;
        ELSIF position('$1' IN v_sql) > 0 THEN
            EXECUTE v_sql USING v_batch;
            GET DIAGNOSTICS v_rows = ROW_COUNT;
        ELSE
            EXECUTE v_sql;
            GET DIAGNOSTICS v_rows = ROW_COUNT;
        END IF;
        UPDATE pgft.build_batches b
        SET status = 'done', row_count = v_rows, finished_at = clock_timestamp(), error = NULL,
            built_by = pg_backend_pid()
        WHERE b.project_name = p_project AND b.batch_no = v_batch;
    EXCEPTION WHEN OTHERS THEN
        UPDATE pgft.build_batches b
        SET status = 'failed', error = SQLERRM, finished_at = clock_timestamp()
        WHERE b.project_name = p_project AND b.batch_no = v_batch;
        UPDATE pgft.build_jobs j
        SET status = 'failed', error = format('batch %s: %s', v_batch, SQLERRM)
        WHERE j.project_name = p_project;
    END;
    RETURN v_batch;
END
$fn$;

CREATE PROCEDURE pgft.build_matrix(
    project_name text,
    workers integer DEFAULT 4,
    batch_size bigint DEFAULT 10000,
    restart boolean DEFAULT false
) LANGUAGE plpgsql AS $proc$
#variable_conflict use_variable
DECLARE
    v_project text := project_name;
    v_batch integer;
    v_done bigint;
    v_total bigint;
    v_rows bigint;
    v_start timestamptz := clock_timestamp();
    v_last timestamptz := clock_timestamp();
BEGIN
    IF workers < 1 THEN
        RAISE EXCEPTION 'build_matrix: workers must be at least 1, got %', workers;
    END IF;
    PERFORM pgft._build_prepare(v_project, batch_size, restart);
    COMMIT;
    PERFORM pgft._build_launch(v_project, workers - 1);
    LOOP
        v_batch := pgft._build_next(v_project, false);
        COMMIT;
        EXIT WHEN EXISTS (SELECT 1 FROM pgft.build_jobs j
                          WHERE j.project_name = v_project AND j.status = 'failed');
        IF v_batch IS NULL THEN
            -- none left to take: wait for the ones workers are building
            EXIT WHEN NOT EXISTS (SELECT 1 FROM pgft.build_batches b
                                  WHERE b.project_name = v_project AND b.status = 'pending');
            PERFORM pg_sleep(0.2);
        END IF;
        IF clock_timestamp() - v_last > interval '5 seconds' THEN
            SELECT count(*) FILTER (WHERE b.status = 'done'), count(*), coalesce(sum(b.row_count), 0)
            INTO v_done, v_total, v_rows
            FROM pgft.build_batches b WHERE b.project_name = v_project;
            RAISE NOTICE 'pg_feature: % of % batches, % rows (% rows/s)', v_done, v_total, v_rows,
                round(v_rows / greatest(extract(epoch FROM clock_timestamp() - v_start), 0.001));
            v_last := clock_timestamp();
        END IF;
    END LOOP;
    -- committed first, so build_status shows it while pruning runs
    UPDATE pgft.build_jobs j SET phase = 'finishing', phase_since = clock_timestamp()
    WHERE j.project_name = v_project AND j.status = 'running';
    COMMIT;
    PERFORM pgft._build_finish(v_project);
END
$proc$;

-- Record an error of start_build's coordinator on the job (it has no
-- session to raise it in)
CREATE FUNCTION pgft._build_fail(p_project text, p_error text)
RETURNS void LANGUAGE sql AS $fn$
    INSERT INTO pgft.build_jobs (project_name, status, batch_sql, search_path, batch_size,
                                 n_batches, error, finished_at)
    VALUES (p_project, 'failed', '', current_setting('search_path'), 0, 0, p_error,
            clock_timestamp())
    ON CONFLICT (project_name) DO UPDATE
    SET status = 'failed', error = EXCLUDED.error, finished_at = EXCLUDED.finished_at;
$fn$;

CREATE FUNCTION pgft._build_running_step_recorded(p_project text)
RETURNS text LANGUAGE plpgsql AS $fn$
BEGIN
    RETURN pgft._build_running_step(p_project);
EXCEPTION WHEN OTHERS THEN
    PERFORM pgft._build_fail(p_project, SQLERRM);
    RETURN 'stop';
END
$fn$;

CREATE FUNCTION pgft._build_finish_recorded(p_project text)
RETURNS void LANGUAGE plpgsql AS $fn$
BEGIN
    PERFORM pgft._build_finish(p_project);
EXCEPTION WHEN OTHERS THEN
    PERFORM pgft._build_fail(p_project, SQLERRM);
END
$fn$;

-- Where a build is: 'running', 'stopped' (its coordinator is gone: cancelled
-- CALL or stop_build; start_build or CALL again resumes), 'failed', 'done'
CREATE FUNCTION pgft.build_status(p_project text DEFAULT NULL)
RETURNS TABLE (
    project_name text, status text, phase text, batches_done bigint, batches_total integer,
    rows_built bigint, rows_per_second numeric, elapsed interval, eta interval,
    active_builders bigint, error text
) LANGUAGE sql AS $fn$
SELECT j.project_name,
       CASE WHEN j.status = 'running' AND NOT EXISTS (
                SELECT 1 FROM pg_stat_activity a
                WHERE a.pid = j.coordinator_pid
                  AND (j.coordinator_start IS NULL
                       OR (a.state = 'active' AND a.query_start = j.coordinator_start)))
            THEN 'stopped' ELSE j.status END,
       j.phase, b.done, j.n_batches, b.rows_built,
       -- rate and time left of the batches phase
       round(((CASE WHEN j.phase = 'batches' THEN b.rows_now ELSE b.rows_built END)
             / greatest(extract(epoch FROM
             CASE WHEN j.phase = 'batches' THEN clock_timestamp() - j.phase_since
                  ELSE coalesce(j.finished_at, clock_timestamp()) - j.started_at END),
             0.001))::numeric, 1),
       coalesce(j.finished_at, clock_timestamp()) - j.started_at,
       CASE WHEN j.status = 'running' AND j.phase = 'batches' AND b.done_now > 0
            THEN (clock_timestamp() - j.phase_since) / b.done_now * (j.n_batches - b.done) END,
       CASE WHEN j.status = 'running' THEN
           -- the background processes building it (application_name), and
           -- the session of a CALL build_matrix
           (SELECT count(*) FROM pg_stat_activity a
            WHERE a.application_name = 'pg_feature build: ' || j.project_name)
           + (SELECT count(*) FROM pg_stat_activity a
              WHERE j.coordinator_start IS NOT NULL AND a.pid = j.coordinator_pid
                AND a.state = 'active' AND a.query_start = j.coordinator_start)
       ELSE 0 END,
       j.error
FROM pgft.build_jobs j
CROSS JOIN LATERAL (
    SELECT count(*) FILTER (WHERE bb.status = 'done') AS done,
           coalesce(sum(bb.row_count), 0)::bigint AS rows_built,
           -- since the batches phase started (a resumed build's earlier batches
           -- do not count toward its rate)
           count(*) FILTER (WHERE bb.status = 'done' AND bb.finished_at >= j.phase_since)
               AS done_now,
           coalesce(sum(bb.row_count) FILTER (WHERE bb.finished_at >= j.phase_since), 0)
               AS rows_now
    FROM pgft.build_batches bb WHERE bb.project_name = j.project_name
) b
WHERE p_project IS NULL OR j.project_name = p_project
ORDER BY j.project_name
$fn$;

-- Stop a background build now (its batches in progress roll back); start_build resumes
CREATE FUNCTION pgft.stop_build(p_project text)
RETURNS boolean LANGUAGE sql AS $fn$
    SELECT coalesce(bool_or(pg_terminate_backend(j.coordinator_pid)), false)
    FROM pgft.build_jobs j
    WHERE j.project_name = p_project AND j.status = 'running' AND j.coordinator_start IS NULL;
$fn$;
"#,
    name = "build_matrix_sql",
    requires = [
        _build_prepare,
        _build_launch,
        _build_finish,
        _build_running_step
    ],
);

/// Generate evenly-spaced cutoff times for time-series feature engineering
///
/// Creates a table with cutoff times for each entity at regular intervals.
/// This is useful for creating training sets for time-series ML models.
///
/// # Arguments
/// * `target_table` - Table containing entities
/// * `target_id` - Primary key column
/// * `start_time` - First cutoff time
/// * `window_size` - Interval between cutoffs (e.g., '1 month', '1 week')
/// * `output_table` - Name for the output cutoff times table
/// * `end_time` - Last cutoff time (optional if num_windows is specified)
/// * `num_windows` - Number of cutoff windows (optional if end_time is specified)
///
/// # Returns
/// Number of cutoff records created
#[pg_extern]
fn make_temporal_cutoffs(
    target_table: &str,
    target_id: &str,
    start_time: TimestampWithTimeZone,
    window_size: &str,
    output_table: &str,
    end_time: default!(Option<TimestampWithTimeZone>, "NULL"),
    num_windows: default!(Option<i32>, "NULL"),
) -> i64 {
    // Must have either end_time or num_windows
    if end_time.is_none() && num_windows.is_none() {
        pgrx::error!("Must specify either end_time or num_windows");
    }

    match dfs::make_temporal_cutoffs_impl(
        target_table,
        target_id,
        start_time,
        end_time,
        window_size,
        num_windows,
        output_table,
    ) {
        Ok(count) => count,
        Err(e) => pgrx::error!("Failed to create temporal cutoffs: {}", e),
    }
}

/// List features generated for a project
///
/// # Arguments
/// * `project_name` - Name of the project
///
/// # Returns
/// Table with feature_name, feature_type, primitive, base_column, depth, description
#[pg_extern]
#[allow(clippy::type_complexity)]
fn list_features(
    project_name: &str,
) -> TableIterator<
    'static,
    (
        name!(feature_name, String),
        name!(feature_type, String),
        name!(primitive, String),
        name!(base_column, Option<String>),
        name!(source_table, Option<String>),
        name!(depth, i32),
        name!(description, Option<String>),
    ),
> {
    match dfs::list_features_impl(project_name) {
        Ok(features) => TableIterator::new(features),
        Err(e) => pgrx::error!("Failed to list features: {}", e),
    }
}

/// Get a human-readable explanation of how a feature was derived
///
/// # Arguments
/// * `project_name` - Name of the project
/// * `feature_name` - Name of the feature to explain
///
/// # Returns
/// Human-readable description of the feature derivation
#[pg_extern]
fn explain_feature(project_name: &str, feature_name: &str) -> String {
    match dfs::explain_feature_impl(project_name, feature_name) {
        Ok(explanation) => explanation,
        Err(e) => pgrx::error!("Failed to explain feature: {}", e),
    }
}

/// List the available primitives
///
/// # Returns
/// Table with name, primitive_type ('aggregation' | 'transform'), input
/// ('rows' | 'time_index' | 'column'), input_types, needs_time_index, description
#[pg_extern]
#[allow(clippy::type_complexity)]
fn list_primitives() -> TableIterator<
    'static,
    (
        name!(name, String),
        name!(primitive_type, String),
        name!(input, String),
        name!(input_types, Option<String>),
        name!(needs_time_index, bool),
        name!(description, String),
    ),
> {
    let all = primitives::all_aggregation_primitives()
        .iter()
        .chain(primitives::all_transform_primitives())
        .chain(primitives::GEO_PRIMITIVES);
    let rows: Vec<_> = all
        .map(|p| {
            let input = match p.input() {
                primitives::Input::Rows => "rows",
                primitives::Input::TimeIndex => "time_index",
                primitives::Input::Column => "column",
            };
            let types = p
                .applicable_types()
                .iter()
                .map(|t| format!("{:?}", t).to_lowercase())
                .collect::<Vec<_>>();
            let kind = if primitives::GEO_PRIMITIVES
                .iter()
                .any(|g| g.name() == p.name())
            {
                "geo"
            } else if p.is_aggregation() {
                "aggregation"
            } else {
                "transform"
            };
            (
                p.name().to_string(),
                kind.to_string(),
                input.to_string(),
                (!types.is_empty()).then(|| types.join(", ")),
                p.needs_time_index(),
                p.description().to_string(),
            )
        })
        .collect();
    TableIterator::new(rows)
}

// =============================================================================
// Tests
// =============================================================================

// Note: GUC-related tests are in pg_tests since they require pgrx runtime

#[cfg(any(test, feature = "pg_test"))]
#[pg_schema]
mod tests {
    use pgrx::prelude::*;

    #[pg_test]
    fn test_extension_loads() {
        // Verify schema was created
        let schema_exists = Spi::get_one::<bool>(
            "SELECT EXISTS(SELECT 1 FROM information_schema.schemata WHERE schema_name = 'pgft')",
        )
        .unwrap()
        .unwrap_or(false);
        assert!(schema_exists, "pgft schema should exist");
    }

    #[pg_test]
    fn test_metadata_tables_exist() {
        // Verify time_indexes table exists
        let time_indexes_exists = Spi::get_one::<bool>(
            "SELECT EXISTS(SELECT 1 FROM information_schema.tables
             WHERE table_schema = 'pgft' AND table_name = 'time_indexes')",
        )
        .unwrap()
        .unwrap_or(false);
        assert!(time_indexes_exists, "pgft.time_indexes should exist");

        // Verify relationships table exists
        let relationships_exists = Spi::get_one::<bool>(
            "SELECT EXISTS(SELECT 1 FROM information_schema.tables
             WHERE table_schema = 'pgft' AND table_name = 'relationships')",
        )
        .unwrap()
        .unwrap_or(false);
        assert!(relationships_exists, "pgft.relationships should exist");

        // Verify feature_definitions table exists
        let feature_defs_exists = Spi::get_one::<bool>(
            "SELECT EXISTS(SELECT 1 FROM information_schema.tables
             WHERE table_schema = 'pgft' AND table_name = 'feature_definitions')",
        )
        .unwrap()
        .unwrap_or(false);
        assert!(feature_defs_exists, "pgft.feature_definitions should exist");
    }

    #[pg_test]
    fn test_feature_matrices_has_new_columns() {
        // Verify feature_matrices table has the new columns
        let cutoff_interval_exists = Spi::get_one::<bool>(
            "SELECT EXISTS(SELECT 1 FROM information_schema.columns
             WHERE table_schema = 'pgft' AND table_name = 'feature_matrices'
             AND column_name = 'cutoff_interval')",
        )
        .unwrap()
        .unwrap_or(false);
        assert!(
            cutoff_interval_exists,
            "pgft.feature_matrices should have cutoff_interval column"
        );

        let windows_exists = Spi::get_one::<bool>(
            "SELECT EXISTS(SELECT 1 FROM information_schema.columns
             WHERE table_schema = 'pgft' AND table_name = 'feature_matrices'
             AND column_name = 'windows')",
        )
        .unwrap()
        .unwrap_or(false);
        assert!(
            windows_exists,
            "pgft.feature_matrices should have windows column"
        );
    }

    #[pg_test]
    fn test_synthesize_with_windows() {
        // Create test tables
        Spi::run(
            "CREATE TABLE test_customers (
                id SERIAL PRIMARY KEY,
                name TEXT,
                created_at TIMESTAMPTZ DEFAULT NOW()
            )",
        )
        .unwrap();

        Spi::run(
            "CREATE TABLE test_orders (
                id SERIAL PRIMARY KEY,
                customer_id INT REFERENCES test_customers(id),
                amount NUMERIC,
                order_date TIMESTAMPTZ
            )",
        )
        .unwrap();

        // Insert test data
        Spi::run("INSERT INTO test_customers (name) VALUES ('Alice'), ('Bob')").unwrap();

        Spi::run(
            "INSERT INTO test_orders (customer_id, amount, order_date) VALUES
             (1, 100, '2024-01-15'),
             (1, 200, '2024-02-15'),
             (1, 150, '2024-03-15'),
             (2, 50, '2024-01-20'),
             (2, 75, '2024-03-01')",
        )
        .unwrap();

        // Setup relationships and time indexes
        Spi::run(
            "SELECT pgft.add_relationship('test_customers', 'id', 'test_orders', 'customer_id')",
        )
        .unwrap();

        Spi::run("SELECT pgft.set_time_index('test_orders', 'order_date')").unwrap();

        // Create cutoffs table
        Spi::run(
            "CREATE TABLE test_cutoffs AS
             SELECT id AS id, '2024-04-01'::timestamptz AS cutoff_time
             FROM test_customers",
        )
        .unwrap();

        // Synthesize features with windows
        Spi::run(
            "SELECT * FROM pgft.synthesize_features(
                project_name := 'test_windows',
                target_table := 'test_customers',
                target_id := 'id',
                cutoff_times_table := 'test_cutoffs',
                windows := ARRAY['30 days', '90 days'],
                agg_primitives := ARRAY['count', 'sum'],
                max_depth := 1,
                output_name := 'test_features'
            )",
        )
        .unwrap();

        // Verify feature count includes window variants
        let feature_count = Spi::get_one::<i64>(
            "SELECT COUNT(*) FROM pgft.feature_definitions WHERE project_name = 'test_windows'",
        )
        .unwrap()
        .unwrap_or(0);

        // Should have: COUNT (all-time, 30d, 90d) + SUM_amount (all-time, 30d, 90d) = 6 features
        assert!(
            feature_count >= 6,
            "Should have at least 6 features (count and sum with windows), got {}",
            feature_count
        );

        // Verify window-suffixed features exist
        let has_30d = Spi::get_one::<bool>(
            "SELECT EXISTS(SELECT 1 FROM pgft.feature_definitions
             WHERE project_name = 'test_windows' AND feature_name LIKE '%_30d')",
        )
        .unwrap()
        .unwrap_or(false);
        assert!(has_30d, "Should have 30d window features");

        let has_90d = Spi::get_one::<bool>(
            "SELECT EXISTS(SELECT 1 FROM pgft.feature_definitions
             WHERE project_name = 'test_windows' AND feature_name LIKE '%_90d')",
        )
        .unwrap()
        .unwrap_or(false);
        assert!(has_90d, "Should have 90d window features");

        // Verify _train view was created
        let train_view_exists = Spi::get_one::<bool>(
            "SELECT EXISTS(SELECT 1 FROM information_schema.views
             WHERE table_name = 'test_features_train')",
        )
        .unwrap()
        .unwrap_or(false);
        assert!(train_view_exists, "test_features_train view should exist");

        // Verify _live view was created
        let live_view_exists = Spi::get_one::<bool>(
            "SELECT EXISTS(SELECT 1 FROM information_schema.views
             WHERE table_name = 'test_features_live')",
        )
        .unwrap()
        .unwrap_or(false);
        assert!(live_view_exists, "test_features_live view should exist");

        // Verify _train view excludes cutoff_time
        let train_has_cutoff = Spi::get_one::<bool>(
            "SELECT EXISTS(SELECT 1 FROM information_schema.columns
             WHERE table_name = 'test_features_train' AND column_name = 'cutoff_time')",
        )
        .unwrap()
        .unwrap_or(true);
        assert!(
            !train_has_cutoff,
            "_train view should not have cutoff_time column"
        );

        // The matrix is a table (0.5.0 made a materialized view)
        let kind = Spi::get_one::<String>(
            "SELECT relkind::text FROM pg_class WHERE oid = 'test_features'::regclass",
        )
        .unwrap();
        assert_eq!(
            kind.as_deref(),
            Some("r"),
            "test_features should be a table"
        );

        // Clean up
        Spi::run("DROP TABLE IF EXISTS test_features CASCADE").unwrap();
        Spi::run("DROP VIEW IF EXISTS test_features_train CASCADE").unwrap();
        Spi::run("DROP VIEW IF EXISTS test_features_live CASCADE").unwrap();
        Spi::run("DROP TABLE IF EXISTS test_cutoffs CASCADE").unwrap();
        Spi::run("DROP TABLE IF EXISTS test_orders CASCADE").unwrap();
        Spi::run("DROP TABLE IF EXISTS test_customers CASCADE").unwrap();
        Spi::run("DELETE FROM pgft.relationships").unwrap();
        Spi::run("DELETE FROM pgft.time_indexes").unwrap();
        Spi::run("DELETE FROM pgft.feature_definitions").unwrap();
        Spi::run("DELETE FROM pgft.feature_matrices").unwrap();
    }

    /// customers <- orders <- items, orders time-indexed on ordered_at
    fn setup_shop(prefix: &str) {
        Spi::run(&format!(
            "CREATE TABLE {p}_customers (id INT PRIMARY KEY, name TEXT, signup TIMESTAMPTZ);
             CREATE TABLE {p}_orders (id INT PRIMARY KEY, customer_id INT REFERENCES {p}_customers(id),
                                      amount NUMERIC, ordered_at TIMESTAMPTZ);
             CREATE TABLE {p}_items (id INT PRIMARY KEY, order_id INT REFERENCES {p}_orders(id), qty INT);
             INSERT INTO {p}_customers VALUES
               (1, 'Alice', '2024-01-01'), (2, 'Bob', '2024-02-10'), (3, 'Carol', '2024-03-20');
             INSERT INTO {p}_orders VALUES
               (10, 1, 100, '2024-01-15'), (11, 1, NULL, '2024-02-15'), (12, 1, 150, '2024-03-15'),
               (20, 2, 50, '2024-02-20'), (21, 2, 75, '2024-03-01');
             INSERT INTO {p}_items VALUES
               (100, 10, 1), (101, 10, 2), (102, 11, 5), (103, 12, 3), (200, 20, 4);
             SELECT pgft.add_relationship('{p}_customers', 'id', '{p}_orders', 'customer_id');
             SELECT pgft.add_relationship('{p}_orders', 'id', '{p}_items', 'order_id');
             SELECT pgft.set_time_index('{p}_orders', 'ordered_at');",
            p = prefix
        ))
        .unwrap();
    }

    fn count(sql: &str) -> i64 {
        Spi::get_one::<i64>(sql).unwrap().unwrap_or(-1)
    }

    fn exists(relname: &str) -> bool {
        Spi::get_one::<bool>(&format!("SELECT to_regclass('{}') IS NOT NULL", relname))
            .unwrap()
            .unwrap_or(false)
    }

    /// The shop with monthly cutoffs for every customer, and a reference matrix
    /// `{p}_ref` built the usual way (one batch)
    fn setup_build(p: &str) {
        setup_shop(p);
        Spi::run(&format!(
            "SELECT pgft.make_temporal_cutoffs('{p}_customers', 'id', '2024-01-01', '1 month',
                                               '{p}_cutoffs', num_windows := 4);
             SELECT * FROM pgft.synthesize_features('{p}_ref', '{p}_customers', 'id',
                cutoff_times_table := '{p}_cutoffs', windows := ARRAY['30 days'], max_depth := 2);"
        ))
        .unwrap();
    }

    /// Rows of `a` not in `b`, and of `b` not in `a`
    fn differing_rows(a: &str, b: &str) -> i64 {
        count(&format!(
            "SELECT (SELECT COUNT(*) FROM (TABLE {a} EXCEPT ALL TABLE {b}) x)
                  + (SELECT COUNT(*) FROM (TABLE {b} EXCEPT ALL TABLE {a}) y)"
        ))
    }

    /// Take batches in this transaction until none is left
    fn run_batches(project: &str) -> i64 {
        let mut n = 0;
        while Spi::get_one::<i32>(&format!("SELECT pgft._build_next('{project}')"))
            .unwrap()
            .is_some()
        {
            n += 1;
        }
        n
    }

    /// build => false defines the features and creates the empty matrix and
    /// its views; building it in batches gives the matrix built in one
    #[pg_test]
    fn test_deferred_build_in_batches_matches_one_batch() {
        setup_build("bb");
        Spi::run(
            "SELECT * FROM pgft.synthesize_features('bb_proj', 'bb_customers', 'id',
                cutoff_times_table := 'bb_cutoffs', windows := ARRAY['30 days'], max_depth := 2,
                output_name := 'bb_deferred', build := false)",
        )
        .unwrap();
        assert_eq!(count("SELECT COUNT(*) FROM bb_deferred"), 0);
        assert!(exists("bb_deferred_train") && exists("bb_deferred_live"));
        assert_eq!(
            count("SELECT COUNT(*) FROM pgft.feature_definitions WHERE project_name = 'bb_proj'"),
            count("SELECT COUNT(*) FROM pgft.feature_definitions WHERE project_name = 'bb_ref'")
        );

        Spi::run("SELECT pgft._build_prepare('bb_proj', 5, false)").unwrap();
        let batches = count("SELECT n_batches FROM pgft.build_jobs WHERE project_name = 'bb_proj'");
        let status = |col: &str| {
            Spi::get_one::<String>(&format!(
                "SELECT {col}::text FROM pgft.build_status('bb_proj')"
            ))
            .unwrap()
            .unwrap_or_default()
        };
        assert_eq!(status("status"), "running");
        assert_eq!(status("phase"), "batches");
        assert_eq!(status("batches_done"), "0");
        assert_eq!(status("batches_total"), batches.to_string());
        assert_eq!(batches, count("SELECT (COUNT(*) + 4) / 5 FROM bb_cutoffs"));
        assert_eq!(run_batches("bb_proj"), batches);
        Spi::run("SELECT pgft._build_finish('bb_proj')").unwrap();
        assert_eq!(status("status"), "done");
        assert_eq!(status("phase"), "done");
        assert_eq!(
            status("rows_built"),
            count("SELECT COUNT(*) FROM bb_ref").to_string()
        );
        assert!(status("eta").is_empty(), "no time left once done");

        assert_eq!(differing_rows("bb_deferred", "bb_ref"), 0);
        assert_eq!(
            count("SELECT row_count FROM pgft.feature_matrices WHERE project_name = 'bb_proj'"),
            count("SELECT COUNT(*) FROM bb_ref")
        );
        assert_eq!(
            Spi::get_one::<String>(
                "SELECT status FROM pgft.build_jobs WHERE project_name = 'bb_proj'"
            )
            .unwrap()
            .as_deref(),
            Some("done")
        );
        assert!(!exists("pgft._work_bb_proj"), "the work list is dropped");
    }

    /// A failing batch is recorded with its error and fails the build; the
    /// next build resumes: done batches are kept, the failed one is redone
    #[pg_test]
    fn test_failed_batch_is_reported_and_resumed() {
        setup_build("bf");
        Spi::run(
            "SELECT * FROM pgft.synthesize_features('bf_proj', 'bf_customers', 'id',
                cutoff_times_table := 'bf_cutoffs', windows := ARRAY['30 days'], max_depth := 2,
                output_name := 'bf_matrix', build := false);
             SELECT pgft._build_prepare('bf_proj', 4, false);
             SELECT pgft._build_next('bf_proj');",
        )
        .unwrap();
        let kept = count("SELECT COUNT(*) FROM bf_matrix");
        assert!(kept > 0);
        // break the batch SQL: the next batch fails
        Spi::run(
            "UPDATE pgft.build_jobs SET batch_sql = 'INSERT INTO bf_matrix (id) SELECT 1 / ($1 - $1)'
             WHERE project_name = 'bf_proj';
             SELECT pgft._build_next('bf_proj');",
        )
        .unwrap();
        assert_eq!(
            Spi::get_one::<String>(
                "SELECT error FROM pgft.build_jobs WHERE project_name = 'bf_proj'"
            )
            .unwrap()
            .as_deref(),
            Some("batch 1: division by zero")
        );
        assert_eq!(count("SELECT COUNT(*) FROM pgft.build_batches WHERE project_name = 'bf_proj' AND status = 'failed'"), 1);
        // a failed job hands out no more batches
        assert!(Spi::get_one::<i32>("SELECT pgft._build_next('bf_proj')")
            .unwrap()
            .is_none());
        assert_eq!(
            count("SELECT COUNT(*) FROM bf_matrix"),
            kept,
            "the failed batch left nothing"
        );

        // resume: the stored SQL is planned again, the failed batch is pending
        Spi::run("SELECT pgft._build_prepare('bf_proj', 4, false)").unwrap();
        assert_eq!(
            count("SELECT COUNT(*) FROM bf_matrix"),
            kept,
            "done batches are kept"
        );
        run_batches("bf_proj");
        Spi::run("SELECT pgft._build_finish('bf_proj')").unwrap();
        assert_eq!(differing_rows("bf_matrix", "bf_ref"), 0);
    }

    #[pg_test]
    #[should_panic(expected = "division by zero")]
    fn test_finish_raises_the_failed_batch() {
        setup_build("bg");
        Spi::run(
            "SELECT * FROM pgft.synthesize_features('bg_proj', 'bg_customers', 'id',
                cutoff_times_table := 'bg_cutoffs', output_name := 'bg_matrix', build := false);
             SELECT pgft._build_prepare('bg_proj', 4, false);
             UPDATE pgft.build_jobs SET batch_sql = 'SELECT 1 / ($1 - $1)' WHERE project_name = 'bg_proj';
             SELECT pgft._build_next('bg_proj');
             SELECT pgft._build_finish('bg_proj');",
        )
        .unwrap();
    }

    /// A feature that can no longer be generated (its column is gone) stops
    /// the build instead of building other features than defined
    #[pg_test]
    #[should_panic(expected = "run synthesize_features again")]
    fn test_build_refuses_features_that_changed() {
        setup_build("bs");
        Spi::run(
            "ALTER TABLE bs_orders DROP COLUMN amount CASCADE;
             SELECT pgft._build_prepare('bs_ref', 4, false);",
        )
        .unwrap();
    }

    /// start_build's coordinator records a failing finish on the job, where
    /// build_status shows it (it has no session to raise it in)
    #[pg_test]
    fn test_background_failure_is_in_the_status() {
        setup_build("be");
        Spi::run(
            "SELECT pgft._build_prepare('be_ref', 4, false);
             UPDATE pgft.build_jobs SET batch_sql = 'SELECT 1 / ($1 - $1)' WHERE project_name = 'be_ref';
             SELECT pgft._build_next('be_ref');
             SELECT pgft._build_finish_recorded('be_ref');",
        )
        .unwrap();
        let (status, error) =
            Spi::get_two::<String, String>("SELECT status, error FROM pgft.build_status('be_ref')")
                .unwrap();
        assert_eq!(status.as_deref(), Some("failed"));
        assert!(error.unwrap_or_default().contains("division by zero"));
    }

    /// Defining a project again clears its old build: its batches and status
    /// were of the previous definition
    #[pg_test]
    fn test_synthesize_again_clears_the_old_build() {
        setup_build("br");
        assert_eq!(
            count("SELECT COUNT(*) FROM pgft.build_jobs WHERE project_name = 'br_ref'"),
            1
        );
        Spi::run(
            "SELECT pgft._build_prepare('br_ref', 4, false);
             SELECT * FROM pgft.synthesize_features('br_ref', 'br_customers', 'id',
                cutoff_times_table := 'br_cutoffs', max_depth := 1, if_exists := 'replace',
                build := false);",
        )
        .unwrap();
        assert_eq!(
            count("SELECT COUNT(*) FROM pgft.build_jobs WHERE project_name = 'br_ref'"),
            0
        );
        assert_eq!(
            count("SELECT COUNT(*) FROM pgft.build_batches WHERE project_name = 'br_ref'"),
            0
        );
        assert!(!exists("pgft._work_br_ref"));
    }

    /// A build whose CALL is no longer running is 'stopped', and resumable
    #[pg_test]
    fn test_build_without_its_coordinator_is_stopped() {
        setup_build("bo");
        Spi::run(
            "SELECT * FROM pgft.synthesize_features('bo_proj', 'bo_customers', 'id',
                cutoff_times_table := 'bo_cutoffs', output_name := 'bo_matrix', build := false);
             SELECT pgft._build_prepare('bo_proj', 4, false);
             UPDATE pgft.build_jobs SET coordinator_pid = -1 WHERE project_name = 'bo_proj';",
        )
        .unwrap();
        assert_eq!(
            Spi::get_one::<String>("SELECT status FROM pgft.build_status('bo_proj')")
                .unwrap()
                .as_deref(),
            Some("stopped")
        );
    }

    /// Workers stop unless the CALL that started them is still running: a
    /// worker's request outside a CALL gets no batch
    #[pg_test]
    fn test_worker_gets_nothing_without_a_running_call() {
        setup_build("bw");
        Spi::run(
            "SELECT * FROM pgft.synthesize_features('bw_proj', 'bw_customers', 'id',
                cutoff_times_table := 'bw_cutoffs', output_name := 'bw_matrix', build := false);
             UPDATE pgft.build_jobs SET coordinator_start = now() - interval '1 hour'
             WHERE project_name = 'bw_proj';",
        )
        .unwrap();
        Spi::run("SELECT pgft._build_prepare('bw_proj', 4, false)").unwrap();
        Spi::run(
            "UPDATE pgft.build_jobs SET coordinator_start = now() - interval '1 hour'
             WHERE project_name = 'bw_proj'",
        )
        .unwrap();
        assert!(
            Spi::get_one::<i32>("SELECT pgft._build_next('bw_proj', true)")
                .unwrap()
                .is_none()
        );
        assert!(
            Spi::get_one::<i32>("SELECT pgft._build_next('bw_proj', false)")
                .unwrap()
                .is_some()
        );
    }

    /// A 0.5.0 matrix (a materialized view) is replaced by a table
    #[pg_test]
    fn test_replace_drops_an_old_materialized_view() {
        setup_shop("mv");
        Spi::run(
            "CREATE MATERIALIZED VIEW mv_matrix AS SELECT 1 AS id;
             SELECT * FROM pgft.synthesize_features('mv_proj', 'mv_customers', 'id',
                output_name := 'mv_matrix', if_exists := 'replace', max_depth := 1);",
        )
        .unwrap();
        assert_eq!(
            Spi::get_one::<String>(
                "SELECT relkind::text FROM pg_class WHERE oid = 'mv_matrix'::regclass"
            )
            .unwrap()
            .as_deref(),
            Some("r")
        );
        assert_eq!(count("SELECT COUNT(*) FROM mv_matrix"), 3);
    }

    /// The pruning statistics the batches record combine into what one pass
    /// over the whole matrix gives (constant or not, and the row hash)
    #[pg_test]
    fn test_batch_statistics_match_the_matrix() {
        setup_build("bt");
        Spi::run(
            "SELECT * FROM pgft.synthesize_features('bt_proj', 'bt_customers', 'id',
                cutoff_times_table := 'bt_cutoffs', windows := ARRAY['30 days'], max_depth := 2,
                prune := true, output_name := 'bt_matrix', build := false);
             SELECT pgft._build_prepare('bt_proj', 3, false);",
        )
        .unwrap();
        run_batches("bt_proj");
        let (_, plan) = crate::build::defined_plan("bt_proj").unwrap();
        let from_batches = crate::build::batch_stats("bt_proj", plan.features.len())
            .unwrap()
            .expect("every batch recorded statistics");
        let from_matrix = crate::dfs::matrix_stats(
            &plan.output,
            &plan.target_id,
            plan.per_entity(),
            &plan.features,
        )
        .unwrap();
        let constant = |s: &[(i64, i64)]| s.iter().map(|(d, h)| (*d <= 1, *h)).collect::<Vec<_>>();
        assert_eq!(constant(&from_batches), constant(&from_matrix));
        assert!(
            from_batches.iter().any(|(d, _)| *d <= 1),
            "the fixture has constant features"
        );
    }

    /// Pruning after a deferred build drops columns (nothing is recomputed)
    /// and recreates the views
    #[pg_test]
    fn test_deferred_build_prunes_by_dropping_columns() {
        setup_build("bp");
        Spi::run(
            "SELECT * FROM pgft.synthesize_features('bp_proj', 'bp_customers', 'id',
                cutoff_times_table := 'bp_cutoffs', windows := ARRAY['30 days'], max_depth := 2,
                prune := true, output_name := 'bp_matrix', build := false);",
        )
        .unwrap();
        let defined =
            count("SELECT COUNT(*) FROM pgft.feature_definitions WHERE project_name = 'bp_proj'");
        crate::build::build_in_transaction("bp_proj").unwrap();
        let kept =
            count("SELECT COUNT(*) FROM pgft.feature_definitions WHERE project_name = 'bp_proj'");
        assert!(kept < defined, "{kept} of {defined}");
        let columns = |rel: &str| {
            count(&format!(
                "SELECT COUNT(*) FROM pg_attribute WHERE attrelid = '{rel}'::regclass
                 AND attnum > 0 AND NOT attisdropped AND attname NOT IN ('id', 'cutoff_time')"
            ))
        };
        assert_eq!(columns("bp_matrix"), kept);
        assert_eq!(columns("bp_matrix_train"), kept);
        assert_eq!(columns("bp_matrix_live"), kept);
        assert_eq!(
            count("SELECT feature_count FROM pgft.feature_matrices WHERE project_name = 'bp_proj'"),
            kept
        );
    }

    /// #168: with cutoff_interval the matrix reads the generated cutoffs table;
    /// dropping that table (CASCADE) took the matrix and _train with it
    #[pg_test]
    fn test_auto_cutoff_matrix_survives() {
        setup_shop("ac");
        Spi::run(
            "SELECT * FROM pgft.synthesize_features(
                project_name := 'ac_proj', target_table := 'ac_customers', target_id := 'id',
                cutoff_interval := '1 month', agg_primitives := ARRAY['count', 'sum'],
                max_depth := 1, output_name := 'ac_features')",
        )
        .unwrap();
        assert!(exists("ac_features"), "matrix dropped");
        assert!(exists("ac_features_train"), "_train dropped");
        assert!(exists("ac_features_live"));
        assert!(exists("pgft._cutoffs_ac_proj"));
        let rows = count("SELECT COUNT(*) FROM ac_features");
        assert!(rows > 0);
        // rebuilt from the kept cutoffs (what REFRESH MATERIALIZED VIEW did)
        crate::build::build_in_transaction("ac_proj").unwrap();
        assert_eq!(count("SELECT COUNT(*) FROM ac_features"), rows);
        assert_eq!(
            Spi::get_one::<String>(
                "SELECT cutoff_times_table FROM pgft.feature_matrices WHERE project_name = 'ac_proj'"
            )
            .unwrap()
            .as_deref(),
            Some("pgft._cutoffs_ac_proj")
        );
    }

    /// #168: _live must compute features exactly like the matrix (it used
    /// COUNT(*) where the matrix used COUNT(col) on a nullable column)
    #[pg_test]
    fn test_live_matches_matrix() {
        setup_shop("lm");
        Spi::run(
            "CREATE TABLE lm_cutoffs AS SELECT id, '2100-01-01'::timestamptz AS cutoff_time FROM lm_customers;
             SELECT * FROM pgft.synthesize_features(
                project_name := 'lm_proj', target_table := 'lm_customers', target_id := 'id',
                cutoff_times_table := 'lm_cutoffs',
                agg_primitives := ARRAY['count', 'sum', 'mean', 'max', 'num_unique'],
                trans_primitives := ARRAY['year'],
                max_depth := 2, output_name := 'lm_features')",
        )
        .unwrap();
        // Identical columns in identical order, identical values
        assert_eq!(
            count("SELECT COUNT(*) FROM (SELECT * FROM lm_features_train EXCEPT SELECT * FROM lm_features_live) d"),
            0
        );
        assert_eq!(
            count("SELECT COUNT(*) FROM (SELECT * FROM lm_features_live EXCEPT SELECT * FROM lm_features_train) d"),
            0
        );
        // Alice has 3 orders, one with a NULL amount: COUNT counts rows
        assert_eq!(
            count(r#"SELECT "lm_orders_COUNT" FROM lm_features_live WHERE id = 1"#),
            3
        );
        // Carol has none
        assert_eq!(
            count(r#"SELECT "lm_orders_COUNT" FROM lm_features_train WHERE id = 3"#),
            0
        );
        assert_eq!(
            count(r#"SELECT "lm_orders_NUM_UNIQUE_amount" FROM lm_features_train WHERE id = 3"#),
            0
        );
    }

    /// #168: depth-2 features were listed by _train but never computed
    #[pg_test]
    fn test_depth2_features_computed() {
        setup_shop("d2");
        Spi::run(
            "SELECT * FROM pgft.synthesize_features(
                project_name := 'd2_proj', target_table := 'd2_customers', target_id := 'id',
                agg_primitives := ARRAY['count', 'sum', 'max'], trans_primitives := ARRAY[]::text[],
                max_depth := 2, output_name := 'd2_features')",
        )
        .unwrap();
        // Alice's orders hold 3, 5 and 3 items: sum 11, max 5; Bob's single order holds 4
        assert_eq!(
            count(
                r#"SELECT "d2_orders_SUM_d2_items_SUM_qty"::bigint FROM d2_features WHERE id = 1"#
            ),
            11
        );
        assert_eq!(
            count(
                r#"SELECT "d2_orders_MAX_d2_items_SUM_qty"::bigint FROM d2_features WHERE id = 1"#
            ),
            5
        );
        assert_eq!(
            count(r#"SELECT "d2_orders_SUM_d2_items_COUNT"::bigint FROM d2_features WHERE id = 1"#),
            4
        );
        // Bob's order 21 has no items: COUNT 0 per order, so the max is still 1
        assert_eq!(
            count(r#"SELECT "d2_orders_MAX_d2_items_COUNT"::bigint FROM d2_features WHERE id = 2"#),
            1
        );
        let defs = count("SELECT COUNT(*) FROM pgft.feature_definitions WHERE project_name = 'd2_proj' AND depth = 2");
        assert!(defs > 0);
    }

    /// Windows were ignored without per-entity cutoffs
    #[pg_test]
    fn test_single_cutoff_windows() {
        setup_shop("sw");
        Spi::run(
            "SELECT * FROM pgft.synthesize_features(
                project_name := 'sw_proj', target_table := 'sw_customers', target_id := 'id',
                cutoff_time := '2024-03-10'::timestamptz, windows := ARRAY['30 days'],
                agg_primitives := ARRAY['count'], trans_primitives := ARRAY[]::text[],
                max_depth := 1, output_name := 'sw_features')",
        )
        .unwrap();
        // As of 2024-03-10 Alice has 2 orders, 1 of them within 30 days
        assert_eq!(
            count(r#"SELECT "sw_orders_COUNT" FROM sw_features WHERE id = 1"#),
            2
        );
        assert_eq!(
            count(r#"SELECT "sw_orders_COUNT_30d" FROM sw_features WHERE id = 1"#),
            1
        );
        assert_eq!(
            count(r#"SELECT "sw_orders_COUNT_30d" FROM sw_features WHERE id = 2"#),
            2
        );
    }

    /// An entity has no row at cutoffs before its own time index
    #[pg_test]
    fn test_target_time_index_filters_entities() {
        setup_shop("tt");
        Spi::run(
            "SELECT pgft.set_time_index('tt_customers', 'signup');
             SELECT * FROM pgft.synthesize_features(
                project_name := 'tt_proj', target_table := 'tt_customers', target_id := 'id',
                cutoff_time := '2024-02-01'::timestamptz, agg_primitives := ARRAY['count'],
                max_depth := 1, output_name := 'tt_features')",
        )
        .unwrap();
        assert_eq!(count("SELECT COUNT(*) FROM tt_features"), 1);
    }

    #[pg_test]
    fn test_if_exists_error_and_replace() {
        setup_shop("ie");
        let synth = |if_exists: &str, prims: &str| {
            Spi::run(&format!(
                "CREATE TABLE IF NOT EXISTS ie_cutoffs AS SELECT id, now() AS cutoff_time FROM ie_customers;
                 SELECT * FROM pgft.synthesize_features(
                    project_name := 'ie_proj', target_table := 'ie_customers', target_id := 'id',
                    cutoff_times_table := 'ie_cutoffs', agg_primitives := ARRAY[{prims}],
                    max_depth := 1, output_name := 'ie_features', if_exists := '{if_exists}')"
            ))
        };
        synth("error", "'count'").unwrap();
        // Rerun with different features replaces the views, including _live
        synth("replace", "'count', 'sum'").unwrap();
        assert!(Spi::get_one::<bool>(
            "SELECT EXISTS(SELECT 1 FROM information_schema.columns
             WHERE table_name = 'ie_features_live' AND column_name = 'ie_orders_SUM_amount')"
        )
        .unwrap()
        .unwrap());
    }

    #[pg_test]
    #[should_panic(expected = "already exists")]
    fn test_if_exists_error_refuses_existing_output() {
        setup_shop("ee");
        let sql = "SELECT * FROM pgft.synthesize_features(
            project_name := 'ee_proj', target_table := 'ee_customers', target_id := 'id',
            cutoff_interval := '1 month', agg_primitives := ARRAY['count'],
            max_depth := 1, output_name := 'ee_features')";
        Spi::run(sql).unwrap();
        Spi::run(sql).unwrap();
    }

    #[pg_test]
    #[should_panic(expected = "unknown aggregation primitive")]
    fn test_unknown_primitive_rejected() {
        setup_shop("up");
        Spi::run(
            "SELECT * FROM pgft.synthesize_features('up_proj', 'up_customers', 'id',
                agg_primitives := ARRAY['average'])",
        )
        .unwrap();
    }

    /// Every primitive renders valid SQL in every cutoff mode (grouped and lateral)
    #[pg_test]
    fn test_all_primitives_all_modes() {
        setup_shop("ap");
        Spi::run(
            "ALTER TABLE ap_orders ADD COLUMN gift BOOLEAN DEFAULT false, ADD COLUMN channel TEXT DEFAULT 'web';
             SELECT pgft.set_time_index('ap_customers', 'signup');
             CREATE TABLE ap_cutoffs AS SELECT id, '2024-03-01'::timestamptz AS cutoff_time FROM ap_customers;",
        )
        .unwrap();
        let modes = [
            ("none", ""),
            ("single", "cutoff_time := '2024-03-01'::timestamptz,"),
            ("table", "cutoff_times_table := 'ap_cutoffs',"),
            ("auto", "cutoff_interval := '1 month',"),
        ];
        for (name, cutoff) in modes {
            Spi::run(&format!(
                "SELECT * FROM pgft.synthesize_features(
                    project_name := 'ap_{name}', target_table := 'ap_customers', target_id := 'id',
                    {cutoff}
                    windows := ARRAY['30 days'],
                    agg_primitives := (SELECT array_agg(name) FROM pgft.list_primitives() WHERE primitive_type = 'aggregation'),
                    trans_primitives := (SELECT array_agg(name) FROM pgft.list_primitives() WHERE primitive_type = 'transform'),
                    agg_trans_primitives := (SELECT array_agg(name) FROM pgft.list_primitives() WHERE primitive_type = 'transform'),
                    max_depth := 2, output_name := 'ap_{name}_features')"
            ))
            .unwrap();
            assert!(
                count(&format!("SELECT COUNT(*) FROM ap_{name}_features")) > 0,
                "{name}"
            );
        }
        assert!(count("SELECT COUNT(*) FROM ap_table_features_live") > 0);
        assert!(count("SELECT COUNT(*) FROM ap_auto_features_live") > 0);
    }

    /// orders.status: paid ×3 (Alice 10, 12; Bob 20), refunded (Alice 11), cancelled (Bob 21)
    fn setup_status(prefix: &str) {
        setup_shop(prefix);
        Spi::run(&format!(
            "ALTER TABLE {p}_orders ADD COLUMN status TEXT;
             UPDATE {p}_orders SET status = CASE id WHEN 11 THEN 'refunded' WHEN 21 THEN 'cancelled'
                                                    ELSE 'paid' END;",
            p = prefix
        ))
        .unwrap();
    }

    #[pg_test]
    fn test_conditional_aggregates() {
        setup_status("ca");
        Spi::run(
            "CREATE TABLE ca_cutoffs AS SELECT id, '2100-01-01'::timestamptz AS cutoff_time FROM ca_customers;
             SELECT * FROM pgft.synthesize_features(
                project_name := 'ca_proj', target_table := 'ca_customers', target_id := 'id',
                cutoff_times_table := 'ca_cutoffs',
                agg_primitives := ARRAY['count'], trans_primitives := ARRAY[]::text[],
                max_depth := 1, output_name := 'ca_features',
                max_interesting_values := 2,
                where_primitives := ARRAY['count', 'sum', 'last'])",
        )
        .unwrap();
        // the 2 most frequent: paid (3), then the tie refunded/cancelled by value: cancelled
        assert!(!exists_column(
            "ca_features",
            "ca_orders_COUNT_WHERE_status_refunded"
        ));
        assert_eq!(
            count(
                r#"SELECT "ca_orders_COUNT_WHERE_status_paid" FROM ca_features_train WHERE id = 1"#
            ),
            2
        );
        assert_eq!(
            count(
                r#"SELECT "ca_orders_SUM_amount_WHERE_status_paid"::bigint FROM ca_features_train WHERE id = 1"#
            ),
            250
        );
        // last by time among the matching rows only: Alice's latest order (12) is paid, Bob's (21) is not
        assert_eq!(
            count(
                r#"SELECT "ca_orders_LAST_amount_WHERE_status_paid"::bigint FROM ca_features_train WHERE id = 1"#
            ),
            150
        );
        assert_eq!(
            count(
                r#"SELECT "ca_orders_LAST_amount_WHERE_status_paid"::bigint FROM ca_features_train WHERE id = 2"#
            ),
            50
        );
        assert_eq!(
            count(
                r#"SELECT "ca_orders_COUNT_WHERE_status_cancelled" FROM ca_features_train WHERE id = 2"#
            ),
            1
        );
        // counts are 0, not NULL, without matching rows
        assert_eq!(
            count(
                r#"SELECT "ca_orders_COUNT_WHERE_status_cancelled" FROM ca_features_train WHERE id = 3"#
            ),
            0
        );
        // _live computes them the same way
        assert_eq!(
            count("SELECT COUNT(*) FROM (SELECT * FROM ca_features_train EXCEPT SELECT * FROM ca_features_live) d"),
            0
        );
        // unconditional features come first
        assert_eq!(
            Spi::get_one::<String>(
                "SELECT attname::text FROM pg_attribute
                 WHERE attrelid = 'ca_features_train'::regclass AND attnum = 2"
            )
            .unwrap()
            .as_deref(),
            Some("ca_orders_COUNT")
        );
        let desc = Spi::get_one::<String>(
            "SELECT description FROM pgft.feature_definitions
             WHERE project_name = 'ca_proj' AND feature_name = 'ca_orders_SUM_amount_WHERE_status_paid'",
        )
        .unwrap()
        .unwrap();
        assert!(desc.contains("where status = 'paid'"), "{desc}");
    }

    fn exists_column(rel: &str, column: &str) -> bool {
        Spi::get_one::<bool>(&format!(
            "SELECT EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid = '{rel}'::regclass
                            AND attname = '{column}' AND NOT attisdropped)"
        ))
        .unwrap()
        .unwrap_or(false)
    }

    /// Columns with one value, or more than 100, are not categorical
    #[pg_test]
    fn test_interesting_values_need_categorical_columns() {
        setup_status("ic");
        Spi::run(
            "ALTER TABLE ic_orders ADD COLUMN channel TEXT DEFAULT 'web', ADD COLUMN note TEXT;
             INSERT INTO ic_orders (id, customer_id, amount, ordered_at, status, note)
               SELECT 1000 + g, 3, g, '2024-03-01', 'paid', 'note ' || g FROM generate_series(1, 101) g;
             SELECT * FROM pgft.synthesize_features(
                project_name := 'ic_proj', target_table := 'ic_customers', target_id := 'id',
                agg_primitives := ARRAY['count'], trans_primitives := ARRAY[]::text[],
                max_depth := 1, output_name := 'ic_features', max_interesting_values := 3)",
        )
        .unwrap();
        let cond = |pattern: &str| {
            count(&format!(
                "SELECT COUNT(*) FROM pgft.feature_definitions
                 WHERE project_name = 'ic_proj' AND feature_name LIKE '{pattern}'"
            ))
        };
        assert_eq!(cond("%WHERE_status%"), 3);
        assert_eq!(cond("%WHERE_channel%"), 0);
        assert_eq!(cond("%WHERE_note%"), 0);
        // where_primitives defaults to count
        assert!(exists_column(
            "ic_features",
            "ic_orders_COUNT_WHERE_status_paid"
        ));
    }

    /// Every aggregation renders valid SQL as a where-primitive, in every cutoff mode
    #[pg_test]
    fn test_where_primitives_all_modes() {
        setup_status("wp");
        Spi::run(
            "ALTER TABLE wp_orders ADD COLUMN gift BOOLEAN DEFAULT false;
             CREATE TABLE wp_cutoffs AS SELECT id, '2024-03-01'::timestamptz AS cutoff_time FROM wp_customers;",
        )
        .unwrap();
        let modes = [
            ("none", ""),
            ("single", "cutoff_time := '2024-03-01'::timestamptz,"),
            ("table", "cutoff_times_table := 'wp_cutoffs',"),
            ("auto", "cutoff_interval := '1 month',"),
        ];
        for (name, cutoff) in modes {
            Spi::run(&format!(
                "SELECT * FROM pgft.synthesize_features(
                    project_name := 'wp_{name}', target_table := 'wp_customers', target_id := 'id',
                    {cutoff}
                    windows := ARRAY['30 days'],
                    agg_primitives := ARRAY['count'], trans_primitives := ARRAY[]::text[],
                    max_depth := 1, output_name := 'wp_{name}_features',
                    max_interesting_values := 2,
                    where_primitives := (SELECT array_agg(name) FROM pgft.list_primitives() WHERE primitive_type = 'aggregation'))"
            ))
            .unwrap();
            assert!(
                count(&format!(
                    "SELECT COUNT(*) FROM pgft.feature_definitions
                     WHERE project_name = 'wp_{name}' AND feature_name LIKE '%_WHERE_%'"
                )) > 10,
                "{name}"
            );
            assert!(
                count(&format!("SELECT COUNT(*) FROM wp_{name}_features")) > 0,
                "{name}"
            );
        }
        assert!(count("SELECT COUNT(*) FROM wp_table_features_live") > 0);
    }

    #[pg_test]
    #[should_panic(expected = "max_interesting_values must not be negative")]
    fn test_negative_interesting_values_rejected() {
        setup_status("ni");
        Spi::run(
            "SELECT * FROM pgft.synthesize_features('ni_proj', 'ni_customers', 'id',
                max_interesting_values := -1)",
        )
        .unwrap();
    }

    #[pg_test]
    #[should_panic(expected = "where_primitives")]
    fn test_transform_where_primitive_rejected() {
        setup_status("tw");
        Spi::run(
            "SELECT * FROM pgft.synthesize_features('tw_proj', 'tw_customers', 'id',
                max_interesting_values := 2, where_primitives := ARRAY['year'])",
        )
        .unwrap();
    }

    #[pg_test]
    fn test_window_ratios() {
        setup_shop("wr");
        Spi::run(
            "SELECT * FROM pgft.synthesize_features(
                project_name := 'wr_proj', target_table := 'wr_customers', target_id := 'id',
                cutoff_time := '2024-03-31'::timestamptz,
                windows := ARRAY['90 days', '30 days'],
                agg_primitives := ARRAY['count', 'sum', 'max'], trans_primitives := ARRAY[]::text[],
                max_depth := 1, output_name := 'wr_features', window_ratios := true)",
        )
        .unwrap();
        let ratio = |col: &str, id: i32| {
            Spi::get_one::<f64>(&format!(
                r#"SELECT "{col}"::float8 FROM wr_features WHERE id = {id}"#
            ))
            .unwrap()
        };
        // Alice: 1 order in the last 30 days, 3 in the last 90; amounts 150 of 250
        assert!((ratio("wr_orders_COUNT_30d_PER_90d", 1).unwrap() - 1.0 / 3.0).abs() < 1e-9);
        assert!((ratio("wr_orders_SUM_amount_30d_PER_90d", 1).unwrap() - 0.6).abs() < 1e-9);
        // Bob: none in the last 30 days, 2 in the last 90
        assert_eq!(ratio("wr_orders_COUNT_30d_PER_90d", 2), Some(0.0));
        // Carol: no orders at all, so no ratio
        assert_eq!(ratio("wr_orders_COUNT_30d_PER_90d", 3), None);
        assert!(!exists_column(
            "wr_features",
            "wr_orders_MAX_amount_30d_PER_90d"
        ));
        assert_eq!(
            Spi::get_one::<String>(
                "SELECT primitive FROM pgft.feature_definitions
                 WHERE project_name = 'wr_proj' AND feature_name = 'wr_orders_SUM_amount_30d_PER_90d'"
            )
            .unwrap()
            .as_deref(),
            Some("ratio(sum)")
        );
    }

    #[pg_test]
    fn test_prune_drops_constant_and_duplicate_features() {
        setup_shop("pr");
        let (feature_count, output): (Option<i32>, Option<String>) = Spi::get_two(
            "CREATE TABLE pr_cutoffs AS SELECT id, '2100-01-01'::timestamptz AS cutoff_time FROM pr_customers;
             SELECT feature_count, output_name FROM pgft.synthesize_features(
                project_name := 'pr_proj', target_table := 'pr_customers', target_id := 'id',
                cutoff_times_table := 'pr_cutoffs',
                agg_primitives := ARRAY['count', 'sum', 'num_unique'],
                trans_primitives := ARRAY['is_null'],
                max_depth := 1, output_name := 'pr_features', prune := true)",
        )
        .unwrap();
        assert_eq!(output.as_deref(), Some("public.pr_features"));
        // name_IS_NULL and signup_IS_NULL are always false; NUM_UNIQUE_ordered_at equals COUNT
        for dropped in [
            "name_IS_NULL",
            "signup_IS_NULL",
            "pr_orders_NUM_UNIQUE_ordered_at",
        ] {
            assert!(!exists_column("pr_features", dropped), "{dropped}");
            assert!(!exists_column("pr_features_train", dropped), "{dropped}");
            assert!(!exists_column("pr_features_live", dropped), "{dropped}");
        }
        for kept in [
            "pr_orders_COUNT",
            "pr_orders_SUM_amount",
            "pr_orders_NUM_UNIQUE_amount",
        ] {
            assert!(exists_column("pr_features_train", kept), "{kept}");
        }
        assert_eq!(feature_count, Some(3));
        assert_eq!(
            count("SELECT COUNT(*) FROM pgft.feature_definitions WHERE project_name = 'pr_proj'"),
            3
        );
        assert_eq!(
            count("SELECT feature_count::bigint FROM pgft.feature_matrices WHERE project_name = 'pr_proj'"),
            3
        );
        assert_eq!(
            count("SELECT COUNT(*) FROM (SELECT * FROM pr_features_train EXCEPT SELECT * FROM pr_features_live) d"),
            0
        );
    }

    /// keep_features keeps the named features (and what a kept window ratio
    /// divides): the others' columns leave the matrix and its views, the
    /// kept values stay, and the definitions (what a build computes) follow
    #[pg_test]
    fn test_keep_features_keeps_the_named_and_what_they_need() {
        setup_shop("kf");
        Spi::run(
            "CREATE TABLE kf_cutoffs AS SELECT id, '2100-01-01'::timestamptz AS cutoff_time FROM kf_customers;
             SELECT * FROM pgft.synthesize_features(
                project_name := 'kf_proj', target_table := 'kf_customers', target_id := 'id',
                cutoff_times_table := 'kf_cutoffs',
                agg_primitives := ARRAY['count', 'sum', 'mean'], trans_primitives := ARRAY[]::text[],
                windows := ARRAY['30 days', '365 days'], window_ratios := true,
                max_depth := 1, output_name := 'kf_features');
             CREATE TEMP TABLE kf_before AS SELECT * FROM kf_features;",
        )
        .unwrap();
        let ratio = "kf_orders_COUNT_30d_PER_365d";
        let kept = Spi::get_one::<i32>(&format!(
            "SELECT pgft.keep_features('kf_proj', ARRAY['kf_orders_SUM_amount', '{ratio}'])"
        ))
        .unwrap();
        // the ratio brings the two windowed counts it divides
        assert_eq!(kept, Some(4));
        let defined = |q: &str| {
            count(&format!(
                "SELECT COUNT(*) FROM pgft.feature_definitions WHERE project_name = 'kf_proj' {q}"
            ))
        };
        assert_eq!(defined(""), 4);
        assert_eq!(
            defined("AND feature_name IN ('kf_orders_COUNT_30d', 'kf_orders_COUNT_365d')"),
            2
        );
        assert!(!exists_column("kf_features", "kf_orders_MEAN_amount"));
        assert!(!exists_column("kf_features", "kf_orders_COUNT"));
        assert!(!exists_column("kf_features_train", "kf_orders_MEAN_amount"));
        assert!(exists_column("kf_features_train", ratio));
        assert_eq!(
            count("SELECT feature_count::bigint FROM pgft.feature_matrices WHERE project_name = 'kf_proj'"),
            4
        );
        // nothing recomputed: the kept columns hold the values they had
        assert_eq!(
            count(&format!(
                "SELECT COUNT(*) FROM (SELECT id, \"kf_orders_SUM_amount\", \"{ratio}\" FROM kf_before
                 EXCEPT SELECT id, \"kf_orders_SUM_amount\", \"{ratio}\" FROM kf_features) d"
            )),
            0
        );
    }

    #[pg_test(
        error = "keep_features: Invalid parameter: not features of 'kn_proj': nope, gone; see pgft.list_features('kn_proj')"
    )]
    fn test_keep_features_names_unknown_features() {
        setup_shop("kn");
        Spi::run(
            "SELECT * FROM pgft.synthesize_features(
                project_name := 'kn_proj', target_table := 'kn_customers', target_id := 'id',
                agg_primitives := ARRAY['count'], trans_primitives := ARRAY[]::text[],
                max_depth := 1, output_name := 'kn_features', build := false);
             SELECT pgft.keep_features('kn_proj', ARRAY['kn_orders_COUNT', 'nope', 'gone'])",
        )
        .unwrap();
    }

    #[pg_test(error = "keep_features: Invalid parameter: keep_features needs at least one feature")]
    fn test_keep_features_needs_a_feature() {
        Spi::run("SELECT pgft.keep_features('nobody', ARRAY[]::text[])").unwrap();
    }

    /// Without prune, the same call keeps everything
    #[pg_test]
    fn test_prune_is_off_by_default() {
        setup_shop("po");
        Spi::run(
            "SELECT * FROM pgft.synthesize_features(
                project_name := 'po_proj', target_table := 'po_customers', target_id := 'id',
                agg_primitives := ARRAY['count', 'num_unique'], trans_primitives := ARRAY['is_null'],
                max_depth := 1, output_name := 'po_features')",
        )
        .unwrap();
        assert!(exists_column("po_features", "name_IS_NULL"));
        assert!(exists_column(
            "po_features",
            "po_orders_NUM_UNIQUE_ordered_at"
        ));
    }

    #[pg_test]
    fn test_pinned_interesting_values() {
        setup_status("pv");
        Spi::run(
            "SELECT pgft.set_interesting_values('pv_orders', 'status', ARRAY['refunded', 'chargeback']);
             SELECT pgft.set_interesting_values('pv_orders', 'amount', ARRAY['100']);
             SELECT * FROM pgft.synthesize_features(
                project_name := 'pv_proj', target_table := 'pv_customers', target_id := 'id',
                agg_primitives := ARRAY['count'], trans_primitives := ARRAY[]::text[],
                max_depth := 1, output_name := 'pv_features')",
        )
        .unwrap();
        // pinned values are used without max_interesting_values, in the given order
        let cond: Vec<String> = Spi::connect(|c| {
            c.select(
                "SELECT feature_name FROM pgft.feature_definitions
                 WHERE project_name = 'pv_proj' AND feature_name LIKE '%WHERE%' ORDER BY id",
                None,
                &[],
            )
            .unwrap()
            .map(|r| r.get::<String>(1).unwrap().unwrap())
            .collect()
        });
        // column order: amount comes before status
        assert_eq!(
            cond,
            vec![
                "pv_orders_COUNT_WHERE_amount_100",
                "pv_orders_COUNT_WHERE_status_refunded",
                "pv_orders_COUNT_WHERE_status_chargeback",
            ]
        );
        // a numeric column: the literal is coerced to its type
        assert_eq!(
            count(r#"SELECT "pv_orders_COUNT_WHERE_amount_100" FROM pv_features WHERE id = 1"#),
            1
        );
        assert_eq!(
            count(
                r#"SELECT "pv_orders_COUNT_WHERE_status_chargeback" FROM pv_features WHERE id = 1"#
            ),
            0
        );
        assert_eq!(
            count("SELECT COUNT(*) FROM pgft.list_interesting_values() WHERE table_name = 'pv_orders'"),
            2
        );
        assert_eq!(
            Spi::get_one::<Vec<String>>(
                "SELECT pinned_values FROM pgft.list_interesting_values() WHERE column_name = 'status'"
            )
            .unwrap(),
            Some(vec!["refunded".to_string(), "chargeback".to_string()])
        );

        // pinning again replaces; discovery still covers unpinned columns
        Spi::run(
            "SELECT pgft.set_interesting_values('pv_orders', 'status', ARRAY['cancelled']);
             SELECT pgft.remove_interesting_values('pv_orders', 'amount');",
        )
        .unwrap();
        assert!(!Spi::get_one::<bool>(
            "SELECT pgft.remove_interesting_values('pv_orders', 'amount')"
        )
        .unwrap()
        .unwrap());
        Spi::run(
            "ALTER TABLE pv_orders ADD COLUMN channel TEXT;
             UPDATE pv_orders SET channel = CASE WHEN id < 20 THEN 'web' ELSE 'store' END;
             SELECT * FROM pgft.synthesize_features(
                project_name := 'pv_proj', target_table := 'pv_customers', target_id := 'id',
                agg_primitives := ARRAY['count'], trans_primitives := ARRAY[]::text[],
                max_depth := 1, output_name := 'pv_features', if_exists := 'replace',
                max_interesting_values := 1)",
        )
        .unwrap();
        assert!(exists_column(
            "pv_features",
            "pv_orders_COUNT_WHERE_status_cancelled"
        ));
        assert!(!exists_column(
            "pv_features",
            "pv_orders_COUNT_WHERE_status_paid"
        ));
        assert!(exists_column(
            "pv_features",
            "pv_orders_COUNT_WHERE_channel_web"
        ));
        assert!(!exists_column(
            "pv_features",
            "pv_orders_COUNT_WHERE_amount_100"
        ));
    }

    #[pg_test]
    #[should_panic(expected = "no column")]
    fn test_pin_unknown_column_rejected() {
        setup_status("pu");
        Spi::run("SELECT pgft.set_interesting_values('pu_orders', 'nope', ARRAY['x'])").unwrap();
    }

    #[pg_test]
    #[should_panic(expected = "duplicate")]
    fn test_pin_duplicate_value_rejected() {
        setup_status("pd");
        Spi::run("SELECT pgft.set_interesting_values('pd_orders', 'status', ARRAY['a', 'a'])")
            .unwrap();
    }

    #[pg_test]
    #[should_panic(expected = "NULL")]
    fn test_pin_null_value_rejected() {
        setup_status("pn");
        Spi::run("SELECT pgft.set_interesting_values('pn_orders', 'status', ARRAY['a', NULL])")
            .unwrap();
    }

    #[pg_test]
    #[should_panic(expected = "at least one value")]
    fn test_pin_empty_rejected() {
        setup_status("pe");
        Spi::run("SELECT pgft.set_interesting_values('pe_orders', 'status', ARRAY[]::text[])")
            .unwrap();
    }

    #[pg_test]
    fn test_ignore_columns() {
        setup_status("ig");
        Spi::run(
            "SELECT pgft.set_interesting_values('ig_orders', 'status', ARRAY['paid']);
             SELECT * FROM pgft.synthesize_features(
                project_name := 'ig_proj', target_table := 'ig_customers', target_id := 'id',
                agg_primitives := ARRAY['count', 'sum', 'max'], trans_primitives := ARRAY['year', 'num_characters'],
                max_depth := 2, output_name := 'ig_features',
                ignore_columns := ARRAY['ig_orders.amount', 'public.ig_customers.name', 'ig_orders.status'])",
        )
        .unwrap();
        assert_eq!(
            count("SELECT COUNT(*) FROM pgft.feature_definitions WHERE project_name = 'ig_proj'
                   AND (feature_name LIKE '%amount%' OR feature_name LIKE '%name%' OR feature_name LIKE '%status%')"),
            0
        );
        assert!(exists_column("ig_features", "ig_orders_COUNT"));
        assert!(exists_column("ig_features", "signup_YEAR"));
        assert!(exists_column(
            "ig_features",
            "ig_orders_SUM_ig_items_SUM_qty"
        ));
    }

    #[pg_test]
    #[should_panic(expected = "ignore_columns")]
    fn test_ignore_unknown_column_rejected() {
        setup_status("iu");
        Spi::run(
            "SELECT * FROM pgft.synthesize_features('iu_proj', 'iu_customers', 'id',
                ignore_columns := ARRAY['iu_orders.nope'])",
        )
        .unwrap();
    }

    #[pg_test]
    fn test_aggregated_transforms() {
        setup_shop("at");
        Spi::run(
            "CREATE TABLE at_cutoffs AS SELECT id, '2100-01-01'::timestamptz AS cutoff_time FROM at_customers;
             SELECT * FROM pgft.synthesize_features(
                project_name := 'at_proj', target_table := 'at_customers', target_id := 'id',
                cutoff_times_table := 'at_cutoffs',
                agg_primitives := ARRAY['count', 'mean', 'percent_true', 'num_unique'],
                trans_primitives := ARRAY[]::text[], max_depth := 1, output_name := 'at_features',
                agg_trans_primitives := ARRAY['month', 'is_weekend'])",
        )
        .unwrap();
        // Alice ordered in months 1, 2 and 3
        assert_eq!(
            count(
                r#"SELECT "at_orders_NUM_UNIQUE_ordered_at_MONTH" FROM at_features_train WHERE id = 1"#
            ),
            3
        );
        assert_eq!(
            count(
                r#"SELECT "at_orders_MEAN_ordered_at_MONTH"::bigint FROM at_features_train WHERE id = 1"#
            ),
            2
        );
        // Bob: 2024-02-20 (Tuesday) and 2024-03-01 (Friday)
        assert_eq!(
            count(
                r#"SELECT "at_orders_PERCENT_TRUE_ordered_at_IS_WEEKEND"::bigint FROM at_features_train WHERE id = 2"#
            ),
            0
        );
        assert!(!exists_column(
            "at_features",
            "at_orders_COUNT_ordered_at_MONTH"
        ));
        assert_eq!(
            count("SELECT COUNT(*) FROM (SELECT * FROM at_features_train EXCEPT SELECT * FROM at_features_live) d"),
            0
        );
    }

    #[pg_test]
    #[should_panic(expected = "agg_trans_primitives")]
    fn test_agg_trans_rejects_aggregations() {
        setup_shop("ar");
        Spi::run(
            "SELECT * FROM pgft.synthesize_features('ar_proj', 'ar_customers', 'id',
                agg_trans_primitives := ARRAY['sum'])",
        )
        .unwrap();
    }

    /// Target orders, one cutoff per order at its own time: the customer's history so far
    #[pg_test]
    fn test_parent_features() {
        setup_shop("pa");
        Spi::run(
            "CREATE TABLE pa_tickets (id INT PRIMARY KEY, customer_id INT REFERENCES pa_customers(id),
                                      minutes INT, opened_at TIMESTAMPTZ);
             INSERT INTO pa_tickets VALUES (1, 1, 10, '2024-02-01'), (2, 1, 20, '2024-04-01');
             SELECT pgft.add_relationship('pa_customers', 'id', 'pa_tickets', 'customer_id');
             SELECT pgft.set_time_index('pa_tickets', 'opened_at');
             CREATE TABLE pa_cutoffs AS SELECT id, ordered_at AS cutoff_time FROM pa_orders;
             SELECT * FROM pgft.synthesize_features(
                project_name := 'pa_proj', target_table := 'pa_orders', target_id := 'id',
                cutoff_times_table := 'pa_cutoffs',
                agg_primitives := ARRAY['count', 'sum'], trans_primitives := ARRAY['time_since'],
                max_depth := 2, output_name := 'pa_features', parents := true)",
        )
        .unwrap();
        let v = |col: &str, id: i32| {
            Spi::get_one::<i64>(&format!(
                r#"SELECT "{col}"::bigint FROM pa_features_train WHERE id = {id}"#
            ))
            .unwrap()
        };
        // Alice's orders: 10 (Jan 15, 100), 11 (Feb 15, NULL), 12 (Mar 15, 150)
        // at order 12 she has 2 *other* orders so far, worth 100
        assert_eq!(v("pa_customers_pa_orders_COUNT", 12), Some(2));
        assert_eq!(v("pa_customers_pa_orders_SUM_amount", 12), Some(100));
        // her first order sees none: never its own row, never later ones
        assert_eq!(v("pa_customers_pa_orders_COUNT", 10), Some(0));
        assert_eq!(v("pa_customers_pa_orders_SUM_amount", 10), None);
        // tickets: one opened before order 12, the other after
        assert_eq!(v("pa_customers_pa_tickets_COUNT", 12), Some(1));
        assert_eq!(v("pa_customers_pa_tickets_SUM_minutes", 12), Some(10));
        // tenure at order 10: Jan 1 -> Jan 15
        assert_eq!(v("pa_customers_signup_TIME_SINCE", 10), Some(14 * 86400));
        // the items below each order still come through
        assert_eq!(v("pa_items_COUNT", 10), Some(2));
        // _live computes the same SQL as of now(): all other orders and tickets
        assert_eq!(
            count(r#"SELECT "pa_customers_pa_orders_COUNT" FROM pa_features_live WHERE id = 12"#),
            2
        );
        assert_eq!(
            count(r#"SELECT "pa_customers_pa_tickets_COUNT" FROM pa_features_live WHERE id = 12"#),
            2
        );
        assert_eq!(
            Spi::get_one::<i32>(
                "SELECT depth FROM pgft.feature_definitions
                 WHERE project_name = 'pa_proj' AND feature_name = 'pa_customers_pa_orders_COUNT'"
            )
            .unwrap(),
            Some(2)
        );
    }

    /// ignore_columns keeps a label on the target out of the siblings' aggregations
    #[pg_test]
    fn test_parent_features_respect_ignore_columns() {
        setup_shop("pl");
        Spi::run(
            "ALTER TABLE pl_orders ADD COLUMN returned INT DEFAULT 0;
             SELECT * FROM pgft.synthesize_features(
                project_name := 'pl_proj', target_table := 'pl_orders', target_id := 'id',
                agg_primitives := ARRAY['sum'], trans_primitives := ARRAY[]::text[],
                max_depth := 2, output_name := 'pl_features', parents := true,
                ignore_columns := ARRAY['pl_orders.returned'])",
        )
        .unwrap();
        assert!(exists_column(
            "pl_features",
            "pl_customers_pl_orders_SUM_amount"
        ));
        assert!(!exists_column(
            "pl_features",
            "pl_customers_pl_orders_SUM_returned"
        ));
    }

    /// Parent features are off by default
    #[pg_test]
    fn test_parent_features_off_by_default() {
        setup_shop("pf");
        Spi::run(
            "SELECT * FROM pgft.synthesize_features(
                project_name := 'pf_proj', target_table := 'pf_orders', target_id := 'id',
                agg_primitives := ARRAY['count'], max_depth := 2, output_name := 'pf_features')",
        )
        .unwrap();
        assert!(!exists_column(
            "pf_features",
            "pf_customers_pf_orders_COUNT"
        ));
    }

    /// Every 0.5.0 option at once, with orders (which has a parent) as target, in each cutoff mode
    #[pg_test]
    fn test_all_options_all_modes() {
        setup_status("ao");
        Spi::run(
            "CREATE TABLE ao_tickets (id INT PRIMARY KEY, customer_id INT REFERENCES ao_customers(id),
                                      kind TEXT, opened_at TIMESTAMPTZ);
             INSERT INTO ao_tickets VALUES (1, 1, 'bug', '2024-02-01'), (2, 2, 'billing', '2024-03-01');
             SELECT pgft.add_relationship('ao_customers', 'id', 'ao_tickets', 'customer_id');
             SELECT pgft.set_time_index('ao_tickets', 'opened_at');
             ALTER TABLE ao_items ADD COLUMN added_at TIMESTAMPTZ DEFAULT '2024-02-01', ADD COLUMN size TEXT;
             UPDATE ao_items SET size = CASE WHEN qty > 2 THEN 'big' ELSE 'small' END;
             SELECT pgft.set_time_index('ao_items', 'added_at');
             CREATE TABLE ao_cutoffs AS SELECT id, ordered_at AS cutoff_time FROM ao_orders;",
        )
        .unwrap();
        let modes = [
            ("none", ""),
            ("single", "cutoff_time := '2024-03-01'::timestamptz,"),
            ("table", "cutoff_times_table := 'ao_cutoffs',"),
            ("auto", "cutoff_interval := '1 month',"),
        ];
        for (name, cutoff) in modes {
            Spi::run(&format!(
                "SELECT * FROM pgft.synthesize_features(
                    project_name := 'ao_{name}', target_table := 'ao_orders', target_id := 'id',
                    {cutoff}
                    windows := ARRAY['30 days', '90 days'],
                    agg_primitives := (SELECT array_agg(name) FROM pgft.list_primitives() WHERE primitive_type = 'aggregation'),
                    trans_primitives := (SELECT array_agg(name) FROM pgft.list_primitives() WHERE primitive_type = 'transform'),
                    agg_trans_primitives := ARRAY['month', 'is_weekend', 'time_since'],
                    max_interesting_values := 2, where_primitives := ARRAY['count', 'sum', 'last'],
                    window_ratios := true, parents := true, prune := true,
                    novelty_columns := ARRAY['status'], deviations := true,
                    max_depth := 2, output_name := 'ao_{name}_features')"
            ))
            .unwrap();
            assert!(
                count(&format!("SELECT COUNT(*) FROM ao_{name}_features")) > 0,
                "{name}"
            );
            // the catalog lists exactly the matrix's feature columns, after pruning
            assert_eq!(
                count(&format!(
                    "SELECT COUNT(*) FROM pgft.feature_definitions WHERE project_name = 'ao_{name}'"
                )),
                count(&format!(
                    "SELECT COUNT(*) FROM pg_attribute WHERE attrelid = 'ao_{name}_features'::regclass
                     AND attnum > 0 AND NOT attisdropped AND attname NOT IN ('id', 'cutoff_time')"
                )),
                "{name}"
            );
        }
        // auto: items' times are all equal, so one cutoff and a one-row matrix, where
        // every feature is constant; the per-order cutoffs keep parent features
        for kind in [
            "ao_customers_ao_orders_%",
            "ao_customers_ao_tickets_%",
            "%_PER_%",
        ] {
            assert!(
                count(&format!(
                    "SELECT COUNT(*) FROM pgft.feature_definitions
                     WHERE project_name = 'ao_table' AND feature_name LIKE '{kind}'"
                )) > 0,
                "{kind}"
            );
        }
        assert!(count("SELECT COUNT(*) FROM ao_table_features_live") > 0);
        assert!(count("SELECT COUNT(*) FROM ao_auto_features_live") > 0);
    }

    /// An event log with what makes running aggregations hard: three events
    /// per timestamp (ties within and across accounts), events without an
    /// account, NULL amounts, a boolean, a pinned category, a float column
    fn setup_running(p: &str, time_type: &str) {
        Spi::run(&format!(
            "CREATE TABLE {p}_accounts (id INT PRIMARY KEY);
             CREATE TABLE {p}_events (id INT PRIMARY KEY, account_id INT REFERENCES {p}_accounts(id),
                                      device TEXT, kind TEXT, flagged BOOLEAN, amount NUMERIC,
                                      score FLOAT8, ts {time_type});
             INSERT INTO {p}_accounts SELECT a FROM generate_series(1, 6) a;
             INSERT INTO {p}_events
               SELECT g, CASE WHEN g % 37 = 0 THEN NULL ELSE 1 + g % 6 END,
                      CASE WHEN g % 9 = 0 THEN NULL ELSE 'd' || (g * 7 % 5) END,
                      CASE WHEN g % 4 = 0 THEN 'refund' ELSE 'buy' END, g % 3 = 0,
                      CASE WHEN g % 11 = 0 THEN NULL ELSE g * 13 % 97 END, (g * 17 % 89) / 7.0,
                      ('2024-01-01'::timestamptz + (g / 3) * interval '7 hours')::{time_type}
               FROM generate_series(1, 300) g;
             SELECT pgft.add_relationship('{p}_accounts', 'id', '{p}_events', 'account_id');
             SELECT pgft.set_interesting_values('{p}_events', 'kind', ARRAY['refund']);
             CREATE TABLE {p}_cutoffs AS SELECT id, ts::timestamptz AS cutoff_time FROM {p}_events;"
        ))
        .unwrap();
    }

    /// Build the project with running aggregations off and on; every feature
    /// must agree (std to 1e-9 relative), and the second build must use them
    fn assert_running_matches_lateral(p: &str, args: &str) {
        let synth = |name: &str, running: bool| {
            Spi::run(&format!(
                "SET LOCAL pg_feature.running_aggregates = {running};
                 SELECT * FROM pgft.synthesize_features('{name}', '{p}_events', 'id',
                    cutoff_times_table := '{p}_cutoffs', output_name := '{name}', {args});"
            ))
            .unwrap();
        };
        synth(&format!("{p}_lat"), false);
        synth(&format!("{p}_run"), true);
        // build_in_transaction stored the batch SQL of each
        let sql_of = |name: &str| {
            Spi::get_one::<String>(&format!(
                "SELECT batch_sql FROM pgft.build_jobs WHERE project_name = '{name}'"
            ))
            .unwrap()
            .unwrap_or_default()
        };
        // a build computes running groups once into pgft._run_<project>_g<n>
        assert!(
            !sql_of(&format!("{p}_lat")).contains("_run_"),
            "lateral build used running tables"
        );
        let run_sql = sql_of(&format!("{p}_run"));
        assert!(
            run_sql.contains(&format!("pgft._run_{p}_run_g")),
            "running build did not: {}",
            run_sql
                .lines()
                .filter(|l| l.contains("JOIN"))
                .take(3)
                .collect::<Vec<_>>()
                .join(" | ")
        );
        assert_eq!(
            count(&format!(
                "SELECT COUNT(*) FROM pg_class WHERE relname LIKE '\\_run\\_{p}%'"
            )),
            0,
            "the running tables are dropped with the build"
        );
        let cols: Vec<String> = Spi::connect(|c| {
            c.select(
                &format!(
                    "SELECT attname::text FROM pg_attribute WHERE attrelid = '{p}_lat'::regclass
                     AND attnum > 0 AND NOT attisdropped AND attname NOT IN ('id', 'cutoff_time')
                     ORDER BY attnum"
                ),
                None,
                &[],
            )
            .unwrap()
            .map(|r| r.get::<String>(1).unwrap().unwrap())
            .collect()
        });
        assert!(cols.len() > 20, "{} features", cols.len());
        // novelty counts (with NULL values in the fixture) are covered
        assert!(
            cols.iter().any(|c| c.contains("COUNT_SAME_device")),
            "no novelty counts: {cols:?}"
        );
        assert_eq!(
            count(&format!("SELECT COUNT(*) FROM {p}_run")),
            count(&format!("SELECT COUNT(*) FROM {p}_lat"))
        );
        for c in &cols {
            let q = quote_ident(c);
            let bad = count(&format!(
                "SELECT COUNT(*) FROM {p}_lat a JOIN {p}_run b USING (id)
                 WHERE NOT ((a.{q} IS NULL AND b.{q} IS NULL)
                     OR abs(a.{q}::numeric - b.{q}::numeric) <= 1e-9 * greatest(1, abs(a.{q}::numeric)))"
            ));
            assert_eq!(bad, 0, "{c}: {bad} rows differ");
        }
    }

    fn quote_ident(s: &str) -> String {
        format!("\"{}\"", s.replace('"', "\"\""))
    }

    const RUNNING_ARGS: &str = "agg_primitives := ARRAY['count', 'sum', 'mean', 'std', 'min', 'max',
            'num_unique', 'percent_true', 'time_since_last', 'time_since_first', 'avg_time_between'],
        trans_primitives := ARRAY[]::text[], windows := ARRAY['1 day', '30 hours'], max_depth := 2,
        parents := true, deviations := true, novelty_columns := ARRAY['device', 'kind'],
        max_interesting_values := 2, where_primitives := ARRAY['count', 'sum', 'max', 'num_unique']";

    #[pg_test]
    fn test_running_aggregations_match_lateral() {
        setup_running("ra", "timestamptz");
        Spi::run("SELECT pgft.set_time_index('ra_events', 'ts')").unwrap();
        assert_running_matches_lateral("ra", RUNNING_ARGS);
    }

    #[pg_test]
    fn test_running_aggregations_match_lateral_with_known_after() {
        setup_running("rk", "timestamptz");
        Spi::run("SELECT pgft.set_time_index('rk_events', 'ts', known_after => '10 hours')")
            .unwrap();
        assert_running_matches_lateral("rk", RUNNING_ARGS);
    }

    #[pg_test]
    fn test_running_aggregations_match_lateral_on_dates() {
        setup_running("rd", "date");
        Spi::run("SELECT pgft.set_time_index('rd_events', 'ts')").unwrap();
        assert_running_matches_lateral("rd", RUNNING_ARGS);
    }

    /// A child table without an index on its parent key gets the statement
    /// that adds one (the per-row subqueries and `_live` scan it otherwise);
    /// with the index, nothing
    #[pg_test]
    fn test_missing_indexes_are_named() {
        setup_running("mi", "timestamptz");
        Spi::run(
            "SELECT pgft.set_time_index('mi_events', 'ts');
             SELECT * FROM pgft.synthesize_features('mi_proj', 'mi_events', 'id',
                cutoff_times_table := 'mi_cutoffs', parents := true,
                agg_primitives := ARRAY['count'], build := false);",
        )
        .unwrap();
        let (_, plan) = crate::build::defined_plan("mi_proj").unwrap();
        assert_eq!(
            crate::dfs::missing_indexes(&plan).unwrap(),
            vec!["CREATE INDEX ON public.mi_events (account_id, ts)".to_string()]
        );
        Spi::run("CREATE INDEX ON mi_events (account_id)").unwrap();
        assert!(crate::dfs::missing_indexes(&plan).unwrap().is_empty());
    }

    /// Running aggregations for a few of the events (cutoffs for a tenth):
    /// the groups read only those events' partitions, with the same values
    #[pg_test]
    fn test_running_aggregations_match_lateral_for_some_events() {
        setup_running("rs", "timestamptz");
        Spi::run(
            "SELECT pgft.set_time_index('rs_events', 'ts');
             DELETE FROM rs_cutoffs WHERE id % 10 <> 3;",
        )
        .unwrap();
        assert_running_matches_lateral("rs", RUNNING_ARGS);
    }

    /// The DuckDB engine computes the same matrix as Postgres: build the
    /// project on Postgres, export it with DuckDB, read the Arrow file back
    /// and compare every value (1e-9 relative)
    fn assert_duckdb_matches_postgres(p: &str, args: &str) {
        Spi::run(&format!(
            "SELECT * FROM pgft.synthesize_features('{p}_pg', '{p}_events', 'id',
                cutoff_times_table := '{p}_cutoffs', output_name := '{p}_pg', {args});"
        ))
        .unwrap();
        let path = Spi::get_one::<String>(&format!(
            "SELECT pgft.export_matrix('{p}_pg', export_columns => ARRAY['amount', 'kind'])"
        ))
        .unwrap()
        .unwrap();
        // the file: the matrix's columns, then the export columns
        let file = std::fs::File::open(&path).unwrap();
        let reader = arrow::ipc::reader::FileReader::try_new(file, None).unwrap();
        let schema = reader.schema();
        let names: Vec<String> = schema.fields().iter().map(|f| f.name().clone()).collect();
        let cols: Vec<String> = Spi::connect(|c| {
            c.select(
                &format!(
                    "SELECT attname::text FROM pg_attribute WHERE attrelid = '{p}_pg'::regclass
                     AND attnum > 0 AND NOT attisdropped ORDER BY attnum"
                ),
                None,
                &[],
            )
            .unwrap()
            .map(|r| r.get::<String>(1).unwrap().unwrap())
            .collect()
        });
        assert!(cols.len() > 20, "{} columns", cols.len());
        let mut want = cols.clone();
        want.extend(["amount".to_string(), "kind".to_string()]);
        assert_eq!(names, want);
        let batches: Vec<arrow::record_batch::RecordBatch> = reader.map(|b| b.unwrap()).collect();
        let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(rows as i64, count(&format!("SELECT COUNT(*) FROM {p}_pg")));
        // load the file into Postgres to compare in SQL: one VALUES row per row
        let cast = |v: &dyn arrow::array::Array, i: usize| -> String {
            if v.is_null(i) {
                return "NULL".to_string();
            }
            // timestamps as microseconds since the epoch (the zone name DuckDB
            // gives them is not one arrow's formatter knows)
            if let Some(ts) = v
                .as_any()
                .downcast_ref::<arrow::array::TimestampMicrosecondArray>()
            {
                return format!("'{}'", ts.value(i));
            }
            let s = arrow::util::display::ArrayFormatter::try_new(v, &Default::default())
                .unwrap()
                .value(i)
                .to_string();
            format!("'{}'", s.replace('\'', "''"))
        };
        let defs: Vec<String> = names
            .iter()
            .map(|n| format!("{} text", quote_ident(n)))
            .collect();
        Spi::run(&format!("CREATE TABLE {p}_duck ({})", defs.join(", "))).unwrap();
        for b in &batches {
            for chunk in (0..b.num_rows()).collect::<Vec<_>>().chunks(500) {
                let values: Vec<String> = chunk
                    .iter()
                    .map(|&i| {
                        let row: Vec<String> =
                            b.columns().iter().map(|c| cast(c.as_ref(), i)).collect();
                        format!("({})", row.join(", "))
                    })
                    .collect();
                Spi::run(&format!(
                    "INSERT INTO {p}_duck VALUES {}",
                    values.join(", ")
                ))
                .unwrap();
            }
        }
        for c in cols.iter().filter(|c| *c != "id") {
            let q = quote_ident(c);
            let expr = if c == "cutoff_time" {
                format!("(a.{q} = to_timestamp(b.{q}::numeric / 1000000))")
            } else {
                format!(
                    "abs(a.{q}::numeric - b.{q}::numeric) <= 1e-9 * greatest(1, abs(a.{q}::numeric))"
                )
            };
            let bad = count(&format!(
                "SELECT COUNT(*) FROM {p}_pg a JOIN {p}_duck b ON b.id::int = a.id
                 WHERE NOT ((a.{q} IS NULL AND b.{q} IS NULL) OR {expr})"
            ));
            assert_eq!(bad, 0, "{c}: {bad} rows differ");
        }
        let bad = count(&format!(
            "SELECT COUNT(*) FROM {p}_events e JOIN {p}_duck b ON b.id::int = e.id
             WHERE b.amount::numeric IS DISTINCT FROM e.amount OR b.kind IS DISTINCT FROM e.kind"
        ));
        assert_eq!(bad, 0, "export columns differ");
    }

    #[pg_test]
    fn test_duckdb_matches_postgres() {
        setup_running("dk", "timestamptz");
        Spi::run("SELECT pgft.set_time_index('dk_events', 'ts')").unwrap();
        assert_duckdb_matches_postgres("dk", RUNNING_ARGS);
    }

    #[pg_test]
    fn test_duckdb_matches_postgres_with_known_after() {
        setup_running("dka", "timestamptz");
        Spi::run("SELECT pgft.set_time_index('dka_events', 'ts', known_after => '10 hours')")
            .unwrap();
        assert_duckdb_matches_postgres("dka", RUNNING_ARGS);
    }

    #[pg_test]
    fn test_duckdb_matches_postgres_on_dates() {
        setup_running("dkd", "date");
        Spi::run("SELECT pgft.set_time_index('dkd_events', 'ts')").unwrap();
        assert_duckdb_matches_postgres("dkd", RUNNING_ARGS);
    }

    /// Writing server files takes pg_write_server_files, as COPY TO a file does
    #[pg_test(
        error = "export_matrix: permission denied: writing files needs pg_write_server_files"
    )]
    fn test_export_matrix_needs_pg_write_server_files() {
        setup_running("dkp", "timestamptz");
        Spi::run(
            "SELECT pgft.set_time_index('dkp_events', 'ts');
             SELECT * FROM pgft.synthesize_features('dkp_pg', 'dkp_events', 'id',
                cutoff_times_table := 'dkp_cutoffs', agg_primitives := ARRAY['count']);
             CREATE ROLE dkp_user;
             GRANT USAGE ON SCHEMA pgft TO dkp_user;
             GRANT SELECT ON ALL TABLES IN SCHEMA pgft, public TO dkp_user;
             SET LOCAL ROLE dkp_user;
             SELECT pgft.export_matrix('dkp_pg');",
        )
        .unwrap();
    }

    /// More than the DuckDB memory limit, with spilling off (the default):
    /// the export fails and says what to do; with a spill limit it spills
    /// and leaves no spill files
    #[pg_test]
    fn test_export_matrix_out_of_memory_says_what_to_do() {
        setup_running("dko", "timestamptz");
        Spi::run(
            "INSERT INTO dko_events
               SELECT g, 1 + g % 6, 'd' || (g % 5), 'buy', false, g % 97, g % 89,
                      '2024-01-01'::timestamptz + g * interval '1 minute'
               FROM generate_series(301, 200000) g;
             INSERT INTO dko_cutoffs SELECT id, ts FROM dko_events WHERE id > 300;
             SELECT pgft.set_time_index('dko_events', 'ts');
             SELECT * FROM pgft.synthesize_features('dko_pg', 'dko_events', 'id',
                cutoff_times_table := 'dko_cutoffs', agg_primitives := ARRAY['count', 'mean'],
                windows := ARRAY['1 day'], build := false);
             CREATE TEMP TABLE dko_msg (m text);
             SET LOCAL pg_feature.duckdb_memory_limit = '1MB';
             DO $$ BEGIN
               PERFORM pgft.export_matrix('dko_pg');
               INSERT INTO dko_msg VALUES ('exported');
             EXCEPTION WHEN others THEN INSERT INTO dko_msg VALUES (SQLERRM);
             END $$;",
        )
        .unwrap();
        let m = Spi::get_one::<String>("SELECT m FROM dko_msg")
            .unwrap()
            .unwrap();
        assert!(
            m.starts_with(
                "export_matrix: SQL execution error: duckdb: the matrix needs more memory than \
                 pg_feature.duckdb_memory_limit (1MB), and spilling to disk is off."
            ),
            "{m}"
        );
        assert!(m.contains("SET pg_feature.duckdb_spill_limit"), "{m}");

        let path = Spi::get_one::<String>(
            "SET LOCAL pg_feature.duckdb_memory_limit = '64MB';
             SET LOCAL pg_feature.duckdb_spill_limit = '2GB';
             SELECT pgft.export_matrix('dko_pg', threads => 2)",
        )
        .unwrap()
        .unwrap();
        let spill = std::path::Path::new(&path).with_file_name("tmp");
        assert!(!spill.exists() || std::fs::read_dir(&spill).unwrap().next().is_none());
    }

    /// Cutoffs other than each row's own time: no running aggregations
    #[pg_test]
    fn test_running_aggregations_need_event_cutoffs() {
        setup_running("rn", "timestamptz");
        Spi::run(
            "SELECT pgft.set_time_index('rn_events', 'ts');
             UPDATE rn_cutoffs SET cutoff_time = cutoff_time + interval '1 hour' WHERE id = 5;
             SELECT * FROM pgft.synthesize_features('rn_proj', 'rn_events', 'id',
                cutoff_times_table := 'rn_cutoffs', parents := true, max_depth := 2,
                agg_primitives := ARRAY['count', 'mean']);",
        )
        .unwrap();
        let sql = Spi::get_one::<String>(
            "SELECT batch_sql FROM pgft.build_jobs WHERE project_name = 'rn_proj'",
        )
        .unwrap()
        .unwrap_or_default();
        assert!(!sql.contains("_run_"), "{sql}");
    }

    /// A synthetic fraud event log: normal purchases per account on its own device, a
    /// device shared by accounts 2-4, then for account 1 a password reset and, ten minutes
    /// later, a 900 purchase on the shared device (event 999)
    /// customers (home: geography) <- orders (location: geography, ordered_at);
    /// stores (location: geometry, SRID 4326). Brussels and Lisbon are ~1700 km apart.
    fn setup_geo() {
        Spi::run(
            "CREATE EXTENSION IF NOT EXISTS postgis;
             CREATE TABLE geo_customers (id INT PRIMARY KEY, home geography(Point, 4326));
             CREATE TABLE geo_orders (id INT PRIMARY KEY,
                                      customer_id INT REFERENCES geo_customers(id),
                                      location geography(Point, 4326), ordered_at TIMESTAMPTZ);
             CREATE TABLE geo_stores (id INT PRIMARY KEY, location geometry(Point, 4326),
                                      size NUMERIC, opened_at TIMESTAMPTZ);
             INSERT INTO geo_customers VALUES (1, 'SRID=4326;POINT(4.3517 50.8503)'), (2, NULL);
             INSERT INTO geo_orders VALUES
               (10, 1, 'SRID=4326;POINT(4.3517 50.8503)', '2024-03-01 10:00'),
               (11, 1, 'SRID=4326;POINT(-9.1393 38.7223)', '2024-03-01 10:20'),
               (12, 1, NULL, '2024-03-01 11:00'),
               (13, 1, 'SRID=4326;POINT(4.3520 50.8505)', '2024-03-02 09:00'),
               (20, 2, 'SRID=4326;POINT(4.3517 50.8503)', '2024-03-01 12:00');
             INSERT INTO geo_stores VALUES
               (1, 'SRID=4326;POINT(4.3570 50.8503)'::geometry, 100, '2024-01-01'),
               (2, 'SRID=4326;POINT(4.3517 50.8550)'::geometry, 300, '2024-03-01 11:30'),
               (3, 'SRID=4326;POINT(-9.1393 38.7223)'::geometry, 50, '2024-01-01');
             SELECT pgft.add_relationship('geo_customers', 'id', 'geo_orders', 'customer_id');
             SELECT pgft.set_time_index('geo_orders', 'ordered_at');
             SELECT pgft.set_time_index('geo_stores', 'opened_at');
             SELECT pgft.add_spatial_relationship('geo_orders', 'location',
                                                  'geo_stores', 'location', 1000);",
        )
        .unwrap();
    }

    #[pg_test]
    fn test_spatial_relationship_registry() {
        setup_geo();
        let id = Spi::get_one::<i64>(
            "SELECT pgft.add_spatial_relationship('geo_orders', 'location', 'geo_stores', 'location', 1000, 'near')",
        )
        .unwrap()
        .unwrap();
        // the same one again keeps its id, renamed
        assert_eq!(
            Spi::get_one::<i64>("SELECT count(*) FROM pgft.list_spatial_relationships()").unwrap(),
            Some(1)
        );
        assert_eq!(
            Spi::get_one::<String>(&format!(
                "SELECT relationship_name FROM pgft.list_spatial_relationships() WHERE id = {id}"
            ))
            .unwrap()
            .as_deref(),
            Some("near")
        );
        assert_eq!(
            Spi::get_one::<f64>("SELECT radius FROM pgft.list_spatial_relationships()").unwrap(),
            Some(1000.0)
        );
        assert_eq!(
            Spi::get_one::<bool>(&format!("SELECT pgft.remove_spatial_relationship({id})"))
                .unwrap(),
            Some(true)
        );
        assert_eq!(
            Spi::get_one::<bool>(&format!("SELECT pgft.remove_spatial_relationship({id})"))
                .unwrap(),
            Some(false)
        );
    }

    #[pg_test]
    #[should_panic(expected = "is not a geometry or geography column")]
    fn test_spatial_relationship_needs_geo_columns() {
        setup_geo();
        Spi::run("SELECT pgft.add_spatial_relationship('geo_orders', 'location', 'geo_stores', 'size', 100)")
            .unwrap();
    }

    #[pg_test]
    #[should_panic(expected = "radius must be a finite number of meters >= 0")]
    fn test_spatial_relationship_rejects_negative_radius() {
        setup_geo();
        Spi::run("SELECT pgft.add_spatial_relationship('geo_orders', 'location', 'geo_stores', 'location', -1)")
            .unwrap();
    }

    #[pg_test]
    #[should_panic(expected = "Column not found")]
    fn test_spatial_relationship_rejects_unknown_column() {
        setup_geo();
        Spi::run("SELECT pgft.add_spatial_relationship('geo_orders', 'nowhere', 'geo_stores', 'location', 1)")
            .unwrap();
    }

    #[pg_test]
    fn test_geographic_features() {
        setup_geo();
        Spi::run(
            "CREATE TABLE geo_cutoffs AS SELECT id, ordered_at AS cutoff_time FROM geo_orders;",
        )
        .unwrap();
        // matrix with per-row cutoffs (lateral) and without cutoff (grouped)
        for (output, cutoff) in [
            ("geo_rows", "cutoff_times_table := 'geo_cutoffs'"),
            ("geo_all", "cutoff_time := NULL"),
        ] {
            Spi::run(&format!(
                "SELECT * FROM pgft.synthesize_features(
                    project_name := '{output}', target_table := 'geo_orders', target_id := 'id',
                    {cutoff}, agg_primitives := ARRAY['count', 'mean'],
                    trans_primitives := ARRAY[]::text[], max_depth := 2,
                    output_name := '{output}', parents := true)"
            ))
            .unwrap();
        }
        let f = |table: &str, col: &str, id: i32| {
            Spi::get_one::<f64>(&format!(
                r#"SELECT "{col}"::float8 FROM {table} WHERE id = {id}"#
            ))
            .unwrap()
        };
        let rows = |col: &str, id: i32| f("geo_rows", col, id);

        // within 1 km: store 1 (~370 m east) for the Brussels orders; store 2 (~520 m
        // north) only opened at 11:30, so order 13 (next day) sees it, order 10 does not
        assert_eq!(rows("geo_stores_WITHIN_1km_COUNT", 10), Some(1.0));
        assert_eq!(rows("geo_stores_WITHIN_1km_COUNT", 13), Some(2.0));
        assert_eq!(rows("geo_stores_WITHIN_1km_MEAN_size", 13), Some(200.0));
        assert_eq!(rows("geo_stores_WITHIN_1km_COUNT", 11), Some(1.0));
        // no location: NULL, not 0
        assert_eq!(rows("geo_stores_WITHIN_1km_COUNT", 12), None);
        let near = rows("geo_stores_NEAREST_DISTANCE", 10).unwrap();
        assert!((300.0..450.0).contains(&near), "{near}");
        assert!(rows("geo_stores_NEAREST_DISTANCE", 11).unwrap() < 1.0);

        // distance from the customer's home
        assert!(rows("location_DISTANCE_geo_customers_home", 10).unwrap() < 1.0);
        let away = rows("location_DISTANCE_geo_customers_home", 11).unwrap();
        assert!((1_650_000.0..1_800_000.0).contains(&away), "{away}");
        assert_eq!(rows("location_DISTANCE_geo_customers_home", 20), None);

        // travel: Brussels 10:00 -> Lisbon 10:20 is ~1430 m/s, impossible
        assert_eq!(rows("location_SPEED_PREV_geo_customers", 10), None);
        let speed = rows("location_SPEED_PREV_geo_customers", 11).unwrap();
        assert!((1_350.0..1_500.0).contains(&speed), "{speed}");
        assert!((rows("location_DISTANCE_PREV_geo_customers", 11).unwrap() - away).abs() < 1.0);
        // order 13's previous located order is 11 (12 has no location): back from Lisbon
        let back = rows("location_DISTANCE_PREV_geo_customers", 13).unwrap();
        assert!((1_650_000.0..1_800_000.0).contains(&back), "{back}");
        // customer 2's only order: no previous one
        assert_eq!(rows("location_DISTANCE_PREV_geo_customers", 20), None);

        // without a cutoff every store is visible
        assert_eq!(f("geo_all", "geo_stores_WITHIN_1km_COUNT", 10), Some(2.0));
        // the live view computes the same features
        assert_eq!(
            Spi::get_one::<f64>(
                r#"SELECT "geo_stores_WITHIN_1km_COUNT"::float8 FROM geo_rows_live WHERE id = 10"#
            )
            .unwrap(),
            Some(2.0)
        );
        // explained like other features
        assert_eq!(
            Spi::get_one::<String>(
                "SELECT primitive FROM pgft.list_features('geo_rows')
                 WHERE feature_name = 'location_SPEED_PREV_geo_customers'"
            )
            .unwrap()
            .as_deref(),
            Some("speed")
        );
    }

    #[pg_test]
    fn test_same_cluster_nearby() {
        // flats (odd ids, ~200k) and villas (even ids, ~800k) mixed along one Brussels
        // street, a villa in Lisbon, and a house without a cluster; one sale a day
        Spi::run(
            "CREATE EXTENSION IF NOT EXISTS postgis;
             CREATE TABLE sc_houses (id INT PRIMARY KEY, location geography(Point, 4326),
                                     cluster TEXT, price NUMERIC, sold_at TIMESTAMPTZ);
             INSERT INTO sc_houses
               SELECT i, ST_SetSRID(ST_MakePoint(4.3517 + i * 0.0005, 50.8503), 4326)::geography,
                      CASE WHEN i % 2 = 1 THEN 'flat' ELSE 'villa' END,
                      CASE WHEN i % 2 = 1 THEN 200000 ELSE 800000 END + i * 1000,
                      '2024-01-01'::timestamptz + i * interval '1 day'
               FROM generate_series(1, 8) i;
             INSERT INTO sc_houses VALUES
               (9, 'SRID=4326;POINT(-9.1393 38.7223)', 'villa', 900000, '2024-01-03'),
               (10, 'SRID=4326;POINT(4.3530 50.8503)', NULL, 500000, '2024-01-20');
             SELECT pgft.set_time_index('sc_houses', 'sold_at');
             SELECT pgft.add_spatial_relationship('sc_houses', 'location', 'sc_houses', 'location', 1000);
             CREATE TABLE sc_cutoffs AS SELECT id, sold_at AS cutoff_time FROM sc_houses;
             SELECT * FROM pgft.synthesize_features(
                 project_name := 'sc', target_table := 'sc_houses', target_id := 'id',
                 cutoff_times_table := 'sc_cutoffs', agg_primitives := ARRAY['count', 'mean'],
                 trans_primitives := ARRAY[]::text[], max_depth := 1, output_name := 'sc_features',
                 same_columns := ARRAY['cluster']);",
        )
        .unwrap_or_else(|e| panic!("{e}"));
        let f = |col: &str, id: i32| {
            Spi::get_one::<f64>(&format!(
                r#"SELECT "{col}"::float8 FROM sc_features_train WHERE id = {id}"#
            ))
            .unwrap()
        };
        // villa 8 at its sale: the earlier villas nearby (2, 4, 6), not itself, not
        // Lisbon, not the flats
        assert_eq!(f("sc_houses_WITHIN_1km_COUNT_SAME_cluster", 8), Some(3.0));
        assert_eq!(
            f("sc_houses_WITHIN_1km_MEAN_price_SAME_cluster", 8),
            Some(804000.0)
        );
        // ... while the plain mean mixes both types
        assert_eq!(f("sc_houses_WITHIN_1km_COUNT", 8), Some(7.0));
        let mixed = f("sc_houses_WITHIN_1km_MEAN_price", 8).unwrap();
        assert!((461000.0..461300.0).contains(&mixed), "{mixed}");
        // villa 2: only flat 1 sold before it
        assert_eq!(f("sc_houses_WITHIN_1km_COUNT_SAME_cluster", 2), Some(0.0));
        assert_eq!(f("sc_houses_WITHIN_1km_MEAN_price_SAME_cluster", 2), None);
        // no cluster: no same features, the plain ones still there
        assert_eq!(f("sc_houses_WITHIN_1km_COUNT_SAME_cluster", 10), None);
        assert_eq!(f("sc_houses_WITHIN_1km_COUNT", 10), Some(8.0));
    }

    #[pg_test]
    fn test_known_after_keeps_same_day_sales_apart() {
        // sales registered by date: 1 and 2 on Jan 1, 3 on Jan 2, all on one street
        Spi::run(
            "CREATE EXTENSION IF NOT EXISTS postgis;
             CREATE TABLE ka_sales (id INT PRIMARY KEY, location geography(Point, 4326),
                                    price NUMERIC, sold_on DATE);
             INSERT INTO ka_sales VALUES
               (1, 'SRID=4326;POINT(4.3517 50.8503)', 100, '2024-01-01'),
               (2, 'SRID=4326;POINT(4.3520 50.8503)', 200, '2024-01-01'),
               (3, 'SRID=4326;POINT(4.3523 50.8503)', 300, '2024-01-02');
             SELECT pgft.set_time_index('ka_sales', 'sold_on', known_after => '1 day');
             SELECT pgft.add_spatial_relationship('ka_sales', 'location', 'ka_sales', 'location', 500);
             CREATE TABLE ka_cutoffs AS SELECT id, sold_on::timestamptz AS cutoff_time FROM ka_sales;
             SELECT * FROM pgft.synthesize_features(
                 project_name := 'ka', target_table := 'ka_sales', target_id := 'id',
                 cutoff_times_table := 'ka_cutoffs', agg_primitives := ARRAY['count', 'mean'],
                 trans_primitives := ARRAY[]::text[], max_depth := 1, output_name := 'ka_features');",
        )
        .unwrap_or_else(|e| panic!("{e}"));
        let f = |col: &str, id: i32| {
            Spi::get_one::<f64>(&format!(
                r#"SELECT "{col}"::float8 FROM ka_features_train WHERE id = {id}"#
            ))
            .unwrap()
        };
        // every sale has its row: the delay is about what is known of the others
        assert_eq!(
            Spi::get_one::<i64>("SELECT count(*) FROM ka_features_train").unwrap(),
            Some(3)
        );
        // 1 and 2 sold the same day: neither knows the other's price yet
        assert_eq!(f("ka_sales_WITHIN_500m_COUNT", 1), Some(0.0));
        assert_eq!(f("ka_sales_WITHIN_500m_COUNT", 2), Some(0.0));
        // 3 sold the next day, when both were known
        assert_eq!(f("ka_sales_WITHIN_500m_COUNT", 3), Some(2.0));
        assert_eq!(f("ka_sales_WITHIN_500m_MEAN_price", 3), Some(150.0));
        // listed with the delay
        assert_eq!(
            Spi::get_one::<String>(
                "SELECT known_after FROM pgft.list_time_indexes() WHERE table_name = 'ka_sales'"
            )
            .unwrap()
            .as_deref(),
            Some("1 day")
        );
    }

    #[pg_test]
    #[should_panic(expected = "known_after")]
    fn test_negative_known_after_rejected() {
        Spi::run(
            "CREATE TABLE ka_neg (id INT PRIMARY KEY, at DATE);
             SELECT pgft.set_time_index('ka_neg', 'at', known_after => '-1 day');",
        )
        .unwrap();
    }

    #[pg_test]
    #[should_panic(expected = "same_columns")]
    fn test_same_columns_unknown_column_rejected() {
        setup_geo();
        Spi::run(
            "SELECT * FROM pgft.synthesize_features(
                project_name := 'scx', target_table := 'geo_orders', target_id := 'id',
                output_name := 'scx', same_columns := ARRAY['nope'])",
        )
        .unwrap();
    }

    fn setup_fraud_log() {
        Spi::run(
            "CREATE TABLE fd_accounts (id INT PRIMARY KEY, opened_at TIMESTAMPTZ);
             CREATE TABLE fd_devices (id TEXT PRIMARY KEY);
             CREATE TABLE fd_events (id INT PRIMARY KEY, account_id INT REFERENCES fd_accounts(id),
                                     device_id TEXT REFERENCES fd_devices(id), type TEXT,
                                     amount NUMERIC, ts TIMESTAMPTZ);
             INSERT INTO fd_accounts SELECT a, '2024-01-01' FROM generate_series(1, 4) a;
             INSERT INTO fd_devices VALUES ('d1'), ('d2'), ('d3'), ('d4'), ('dX');
             INSERT INTO fd_events
               SELECT a * 100 + g, a, 'd' || a, 'purchase', 20 + (g % 5) * 5,
                      '2024-03-01'::timestamptz + g * interval '1 day' + a * interval '1 hour'
               FROM generate_series(1, 4) a, generate_series(1, 20) g;
             INSERT INTO fd_events
               SELECT 900 + a, a, 'dX', 'purchase', 30, '2024-03-25 10:00'::timestamptz + a * interval '1 minute'
               FROM generate_series(2, 4) a;
             INSERT INTO fd_events VALUES
               (998, 1, 'd1', 'password_reset', NULL, '2024-03-26 02:50'),
               (999, 1, 'dX', 'purchase', 900, '2024-03-26 03:00');
             SELECT pgft.add_relationship('fd_accounts', 'id', 'fd_events', 'account_id');
             SELECT pgft.add_relationship('fd_devices', 'id', 'fd_events', 'device_id');
             SELECT pgft.set_time_index('fd_events', 'ts');
             SELECT pgft.set_interesting_values('fd_events', 'type', ARRAY['password_reset']);
             CREATE TABLE fd_cutoffs AS SELECT id, ts AS cutoff_time FROM fd_events;",
        )
        .unwrap();
    }

    #[pg_test]
    fn test_fraud_event_log() {
        setup_fraud_log();
        Spi::run(
            "SELECT * FROM pgft.synthesize_features(
                project_name := 'fd_proj', target_table := 'fd_events', target_id := 'id',
                cutoff_times_table := 'fd_cutoffs',
                windows := ARRAY['1 hour', '30 days'],
                agg_primitives := ARRAY['count', 'mean', 'std', 'num_unique'],
                trans_primitives := ARRAY[]::text[],
                max_depth := 2, output_name := 'fd_features',
                parents := true, deviations := true, novelty_columns := ARRAY['device_id'])",
        )
        .unwrap();
        let f = |col: &str, id: i32| {
            Spi::get_one::<f64>(&format!(
                r#"SELECT "{col}"::float8 FROM fd_features_train WHERE id = {id}"#
            ))
            .unwrap()
        };
        // 1. far from the account's history: ~120 standard deviations above its mean of 30
        let z = "amount_ZSCORE_fd_accounts_fd_events";
        assert!(f(z, 999).unwrap() > 50.0, "{:?}", f(z, 999));
        assert!(f("amount_PER_MEAN_fd_accounts_fd_events", 999).unwrap() > 25.0);
        // ... while the account's ordinary purchases stay within 3
        assert!(
            Spi::get_one::<f64>(&format!(
                r#"SELECT max(abs("{z}"))::float8 FROM fd_features_train WHERE id BETWEEN 101 AND 120"#
            ))
            .unwrap()
            .unwrap()
                < 3.0
        );
        // and it is the most anomalous event of the whole log
        assert_eq!(
            Spi::get_one::<i32>(&format!(
                r#"SELECT id FROM fd_features_train ORDER BY "{z}" DESC NULLS LAST LIMIT 1"#
            ))
            .unwrap(),
            Some(999)
        );
        // 2. first time this account uses this device; an ordinary purchase has 19 before it
        let same = "fd_accounts_fd_events_COUNT_SAME_device_id";
        assert_eq!(f(same, 999), Some(0.0));
        assert_eq!(f(same, 120), Some(19.0));
        // 3. the device is shared by 3 other accounts; an own device by none but this one
        let shared = "fd_devices_fd_events_NUM_UNIQUE_account_id";
        assert_eq!(f(shared, 999), Some(3.0));
        assert_eq!(f(shared, 120), Some(1.0));
        // 4. a password reset on the account within the hour before
        let reset = "fd_accounts_fd_events_COUNT_WHERE_type_password_reset_1hour";
        assert_eq!(f(reset, 999), Some(1.0));
        assert_eq!(f(reset, 120), Some(0.0));
    }

    #[pg_test]
    #[should_panic(expected = "need parents")]
    fn test_novelty_needs_parents() {
        setup_fraud_log();
        Spi::run(
            "SELECT * FROM pgft.synthesize_features('nv_proj', 'fd_events', 'id',
                novelty_columns := ARRAY['device_id'])",
        )
        .unwrap();
    }

    #[pg_test]
    #[should_panic(expected = "novelty_columns")]
    fn test_novelty_unknown_column_rejected() {
        setup_fraud_log();
        Spi::run(
            "SELECT * FROM pgft.synthesize_features('nu_proj', 'fd_events', 'id', parents := true,
                novelty_columns := ARRAY['nope'])",
        )
        .unwrap();
    }

    #[pg_test]
    fn test_list_primitives() {
        assert_eq!(
            count("SELECT COUNT(*) FROM pgft.list_primitives() WHERE name IN ('count', 'time_since_last', 'year')"),
            3
        );
        assert_eq!(
            Spi::get_one::<String>("SELECT input FROM pgft.list_primitives() WHERE name = 'count'")
                .unwrap()
                .as_deref(),
            Some("rows")
        );
    }

    /// Registry writes went through read-only SPI: they failed whenever they were
    /// the transaction's first write (any plain `SELECT pgft.add_relationship(...)`
    /// in autocommit). The test transaction already holds an xid, so this guards
    /// the calls rather than reproducing that failure.
    #[pg_test]
    fn test_registry_writes_as_first_statement() {
        let id = Spi::get_one::<i64>(
            "SELECT pgft.add_relationship('pg_catalog.pg_class', 'oid',
                                          'pg_catalog.pg_attribute', 'attrelid')",
        )
        .unwrap()
        .unwrap();
        assert!(
            Spi::get_one::<bool>(&format!("SELECT pgft.remove_relationship({id})"))
                .unwrap()
                .unwrap()
        );
        assert!(
            !Spi::get_one::<bool>("SELECT pgft.remove_time_index('public.no_such_table')")
                .unwrap()
                .unwrap()
        );
    }

    #[pg_test]
    fn test_discover_time_indexes() {
        Spi::run(
            "CREATE SCHEMA dti;
             CREATE TABLE dti.events (id INT, updated_at TIMESTAMPTZ, occurred_at TIMESTAMPTZ);
             CREATE TABLE dti.daily (id INT, date DATE);
             CREATE TABLE dti.plain (id INT, created_at TEXT);",
        )
        .unwrap();
        assert_eq!(count("SELECT pgft.discover_time_indexes('dti')"), 2);
        // updated_at moves when a row changes, so it is the last choice
        assert_eq!(
            Spi::get_one::<String>(
                "SELECT time_column FROM pgft.time_indexes
                 WHERE schema_name = 'dti' AND table_name = 'events'"
            )
            .unwrap()
            .as_deref(),
            Some("occurred_at")
        );
    }

    // ---- derived columns and entities (#257)

    fn setup_cards(p: &str) {
        // orders of clients identified by (card, addr); no client table exists
        Spi::run(&format!(
            "CREATE TABLE {p}_tx (id INT PRIMARY KEY, card INT, addr INT, amount NUMERIC,
                                  days_open INT, at TIMESTAMPTZ);
             INSERT INTO {p}_tx VALUES
               (1, 7, 1, 100, 10, '2024-01-11'), (2, 7, 1, 50, 12, '2024-01-13'),
               (3, 7, 2, 30, 0, '2024-01-14'), (4, 7, 1, 20, 20, '2024-01-21'),
               (5, NULL, NULL, 5, 1, '2024-01-22'), (6, 8, NULL, 9, 3, '2024-01-23');
             SELECT pgft.set_time_index('{p}_tx', 'at');"
        ))
        .unwrap();
    }

    #[pg_test]
    fn test_derived_column_is_virtual_and_follows_new_rows() {
        setup_cards("dc");
        Spi::run("SELECT pgft.add_derived_column('dc_tx', 'twice', 'amount * 2')").unwrap();
        assert_eq!(
            Spi::get_one::<String>(
                "SELECT attgenerated::text FROM pg_attribute
                 WHERE attrelid = 'dc_tx'::regclass AND attname = 'twice'"
            )
            .unwrap()
            .as_deref(),
            Some("v")
        );
        Spi::run("INSERT INTO dc_tx (id, amount) VALUES (99, 21)").unwrap();
        assert_eq!(count("SELECT twice::bigint FROM dc_tx WHERE id = 99"), 42);
        assert_eq!(
            count("SELECT count(*) FROM pgft.list_derived_columns() WHERE table_name = 'dc_tx'"),
            1
        );
        assert!(
            Spi::get_one::<bool>("SELECT pgft.remove_derived_column('dc_tx', 'twice')")
                .unwrap()
                .unwrap()
        );
        assert!(!exists_column("dc_tx", "twice"));
        assert_eq!(count("SELECT count(*) FROM pgft.derived_columns"), 0);
        // not a derived column: nothing to remove
        assert!(
            !Spi::get_one::<bool>("SELECT pgft.remove_derived_column('dc_tx', 'amount')")
                .unwrap()
                .unwrap()
        );
    }

    #[pg_test]
    #[should_panic(expected = "generation expression is not immutable")]
    fn test_derived_column_must_be_immutable() {
        setup_cards("dm");
        Spi::run("SELECT pgft.add_derived_column('dm_tx', 'k', $$concat_ws('|', card, addr)$$)")
            .unwrap();
    }

    #[pg_test]
    fn test_derived_entity_from_columns() {
        setup_cards("de");
        Spi::run(
            "SELECT pgft.add_derived_entity('de_client', 'de_tx',
                key_columns := ARRAY['card', 'addr'], index := true)",
        )
        .unwrap();
        // (7,1), (7,2), (8,NULL): a NULL part is a value; all parts NULL is no key
        assert_eq!(count("SELECT count(*) FROM de_client"), 3);
        assert_eq!(
            count("SELECT count(*) FROM de_tx WHERE de_client_key = '8|'"),
            1
        );
        assert_eq!(
            count("SELECT count(*) FROM de_tx WHERE de_client_key IS NULL"),
            1
        );
        assert_eq!(
            count(
                "SELECT count(*) FROM pgft.relationships WHERE parent_table = 'de_client'
                   AND parent_column = 'de_client_key' AND child_table = 'de_tx'
                   AND child_column = 'de_client_key' AND relationship_name = 'de_client_de_tx'"
            ),
            1
        );
        assert!(exists("de_tx_de_client_key_pgft_idx"));
        // the index is on the key expression and the time column
        let def = Spi::get_one::<String>(
            "SELECT pg_get_indexdef('de_tx_de_client_key_pgft_idx'::regclass)",
        )
        .unwrap()
        .unwrap();
        assert!(def.contains("card") && def.ends_with("at)"), "{def}");

        assert!(
            Spi::get_one::<bool>("SELECT pgft.remove_derived_entity('de_client')")
                .unwrap()
                .unwrap()
        );
        assert!(!exists("de_client"));
        assert!(!exists("de_tx_de_client_key_pgft_idx"));
        assert!(!exists_column("de_tx", "de_client_key"));
        assert_eq!(
            count("SELECT count(*) FROM pgft.relationships WHERE parent_table = 'de_client'"),
            0
        );
        assert_eq!(count("SELECT count(*) FROM pgft.derived_entities"), 0);
        assert_eq!(count("SELECT count(*) FROM pgft.derived_columns"), 0);
    }

    /// A generated column can't reference another: a derived key part is inlined
    #[pg_test]
    fn test_derived_entity_inlines_derived_columns() {
        setup_cards("di");
        Spi::run(
            "SELECT pgft.add_derived_column('di_tx', 'opened',
                $$floor(extract(epoch from (at - timestamptz '1970-01-01 00:00:00+00')) / 86400) - days_open$$);
             SELECT pgft.add_derived_entity('di_client', 'di_tx', key_columns := ARRAY['card', 'opened']);",
        )
        .unwrap();
        // rows 1, 2 and 4 opened on 2024-01-01: one client
        assert_eq!(
            count("SELECT count(DISTINCT di_client_key) FROM di_tx WHERE id IN (1, 2, 4)"),
            1
        );
        // the anchor is still needed by the entity's key expression only
        // through its expression, so it can be removed after the entity
        Spi::run("SELECT pgft.remove_derived_entity('di_client')").unwrap();
        assert!(
            Spi::get_one::<bool>("SELECT pgft.remove_derived_column('di_tx', 'opened')")
                .unwrap()
                .unwrap()
        );
    }

    #[pg_test]
    fn test_derived_entity_from_existing_column_keeps_it() {
        setup_cards("dx");
        Spi::run("SELECT pgft.add_derived_entity('dx_card', 'dx_tx', key_column := 'card')")
            .unwrap();
        assert_eq!(count("SELECT count(*) FROM dx_card"), 2);
        Spi::run("SELECT pgft.remove_derived_entity('dx_card')").unwrap();
        assert!(exists_column("dx_tx", "card"));
    }

    #[pg_test]
    #[should_panic(expected = "remove_derived_entity")]
    fn test_remove_derived_column_refused_while_an_entity_uses_it() {
        setup_cards("dr");
        Spi::run(
            "SELECT pgft.add_derived_entity('dr_client', 'dr_tx', key_expression := 'card * 10 + addr');
             SELECT pgft.remove_derived_column('dr_tx', 'dr_client_key');",
        )
        .unwrap();
    }

    #[pg_test]
    #[should_panic(expected = "not both")]
    fn test_derived_entity_takes_one_key() {
        setup_cards("d2");
        Spi::run(
            "SELECT pgft.add_derived_entity('d2_client', 'd2_tx',
                key_columns := ARRAY['card'], key_expression := 'card')",
        )
        .unwrap();
    }

    /// DFS aggregates per derived entity, with the usual cutoff semantics
    #[pg_test]
    fn test_features_per_derived_entity() {
        setup_cards("df");
        Spi::run(
            "SELECT pgft.add_derived_entity('df_client', 'df_tx', key_columns := ARRAY['card', 'addr']);
             CREATE TABLE df_cutoffs AS SELECT id, at AS cutoff_time FROM df_tx;
             SELECT * FROM pgft.synthesize_features(
                project_name := 'df_proj', target_table := 'df_tx', target_id := 'id',
                cutoff_times_table := 'df_cutoffs', agg_primitives := ARRAY['count', 'sum'],
                trans_primitives := ARRAY[]::text[], max_depth := 2,
                output_name := 'df_features', parents := true,
                ignore_columns := ARRAY['df_tx.card', 'df_tx.addr', 'df_tx.days_open'])",
        )
        .unwrap();
        let v = |col: &str, id: i32| {
            Spi::get_one::<i64>(&format!(
                r#"SELECT "{col}"::bigint FROM df_features_train WHERE id = {id}"#
            ))
            .unwrap()
        };
        // client (7,1): tx 1, 2, 4. At tx 4 two earlier ones, worth 150;
        // tx 3 is client (7,2) and does not count
        assert_eq!(v("df_client_df_tx_COUNT", 4), Some(2));
        assert_eq!(v("df_client_df_tx_SUM_amount", 4), Some(150));
        assert_eq!(v("df_client_df_tx_COUNT", 3), Some(0));
    }

    #[pg_test]
    fn test_suggest_finds_planted_key_anchor_and_string_parts() {
        // 400 clients = (card, addr): cards shared by several clients; each
        // client has a constant email, brand and opening day; days_open
        // counts days since that day. browser holds a name and a version.
        Spi::run(
            "CREATE TABLE sg_tx AS
             SELECT g AS id, c % 60 AS card, (c / 60) % 8 AS addr,
                    'mail' || (hashint4(c) & 7) || '.com' AS email,
                    'brand' || (hashint4(c + 1) & 3) AS brand,
                    (hashint4(c + 2) & 15) AS region,
                    (array['chrome','firefox','safari','edge'])[1 + (g % 4)] || ' ' ||
                        (50 + g % 20) || '.0' AS browser,
                    d AS days_open,
                    timestamptz '2024-01-01' + ((hashint4(c + 3) & 255) + d) * interval '1 day' AS at,
                    (hashint4(g) & 1023) AS amount
             FROM generate_series(1, 30000) g,
                  LATERAL (SELECT abs(hashint4(g * 7)) % 400 AS c, abs(hashint4(g * 13)) % 90 AS d) x;
             ALTER TABLE sg_tx ADD PRIMARY KEY (id);
             ANALYZE sg_tx;
             SELECT pgft.set_time_index('sg_tx', 'at');",
        )
        .unwrap();
        let rows: Vec<(String, String, String)> = Spi::connect(|c| {
            c.select(
                "SELECT kind, column_name, definition FROM pgft.suggest('sg_tx', 20000)",
                None,
                &[],
            )?
            .map(|r| {
                Ok((
                    r.get::<String>(1)?.unwrap(),
                    r.get::<String>(2)?.unwrap(),
                    r.get::<String>(3)?.unwrap(),
                ))
            })
            .collect::<Result<Vec<_>, pgrx::spi::Error>>()
        })
        .unwrap();
        let has = |kind: &str, col: &str| rows.iter().any(|r| r.0 == kind && r.1 == col);
        assert!(has("time_anchor", "days_open"), "{rows:?}");
        assert!(has("version", "browser"), "{rows:?}");
        let key = rows.iter().find(|r| r.0 == "composite_key").expect("a key");
        let mut parts: Vec<&str> = key.1.split(", ").collect();
        parts.sort();
        // (card, addr) or (card, opening day): both identify the planted clients
        assert!(
            parts.contains(&"card")
                && (parts.contains(&"addr") || parts.contains(&"days_open_anchor")),
            "{rows:?}"
        );
        // the definitions run as they are
        Spi::run(&key.2).unwrap();
        assert!(exists("sg_tx_entity"));
        for r in rows.iter().filter(|r| r.0 == "version") {
            Spi::run(&r.2).unwrap();
        }
        assert_eq!(
            Spi::get_one::<String>("SELECT browser_name FROM sg_tx WHERE id = 1")
                .unwrap()
                .as_deref(),
            Some("firefox")
        );
    }

    #[pg_test]
    #[should_panic(expected = "is not a table")]
    fn test_suggest_needs_a_table() {
        Spi::run(
            "CREATE VIEW sv AS SELECT 1 AS x;
             SELECT * FROM pgft.suggest('sv')",
        )
        .unwrap();
    }

    /// FKs into another schema were missed; composite FKs became a cross product
    /// of single-column relationships
    #[pg_test]
    fn test_discover_relationships_cross_schema_and_composite() {
        Spi::run(
            "CREATE SCHEMA drp; CREATE SCHEMA drc;
             CREATE TABLE drp.customers (id INT PRIMARY KEY);
             CREATE TABLE drc.orders (id INT PRIMARY KEY, customer_id INT REFERENCES drp.customers(id));
             CREATE TABLE drc.ab (a INT, b INT, PRIMARY KEY (a, b));
             CREATE TABLE drc.abc (id INT PRIMARY KEY, a INT, b INT, FOREIGN KEY (a, b) REFERENCES drc.ab(a, b));",
        )
        .unwrap();
        assert_eq!(count("SELECT pgft.discover_relationships('drc')"), 1);
        assert_eq!(
            count(
                "SELECT COUNT(*) FROM pgft.relationships
                 WHERE parent_schema = 'drp' AND parent_table = 'customers' AND parent_column = 'id'
                   AND child_schema = 'drc' AND child_table = 'orders' AND child_column = 'customer_id'"
            ),
            1
        );
        // A second run finds nothing new
        assert_eq!(count("SELECT pgft.discover_relationships('drc')"), 0);
    }

    #[pg_test]
    fn test_make_temporal_cutoffs_num_windows() {
        setup_shop("mt");
        assert_eq!(
            count(
                "SELECT pgft.make_temporal_cutoffs('mt_customers', 'id', '2024-01-01', '1 month',
                                                   'mt_cutoffs', num_windows := 3)"
            ),
            9
        );
        assert_eq!(
            count("SELECT COUNT(*) FROM mt_cutoffs WHERE cutoff_time = '2024-03-01'"),
            3
        );
    }

    #[pg_test]
    #[should_panic(expected = "num_windows must be at least 1")]
    fn test_make_temporal_cutoffs_rejects_zero_windows() {
        setup_shop("mz");
        Spi::run(
            "SELECT pgft.make_temporal_cutoffs('mz_customers', 'id', '2024-01-01', '1 month',
                                               'mz_cutoffs', num_windows := 0)",
        )
        .unwrap();
    }

    /// Regenerating cutoffs once silently dropped the matrix built on them
    /// (CASCADE). The matrix is a table now and does not depend on its
    /// cutoffs: it keeps its rows until rebuilt, and a rebuild reads the new ones.
    #[pg_test]
    fn test_make_temporal_cutoffs_keeps_dependent_matrix() {
        setup_shop("mk");
        Spi::run(
            "SELECT pgft.make_temporal_cutoffs('mk_customers', 'id', '2024-01-01', '1 month',
                                               'mk_cutoffs', num_windows := 2);
             SELECT * FROM pgft.synthesize_features('mk_proj', 'mk_customers', 'id',
                cutoff_times_table := 'mk_cutoffs', max_depth := 1);",
        )
        .unwrap();
        let before = count("SELECT COUNT(*) FROM mk_proj");
        Spi::run(
            "SELECT pgft.make_temporal_cutoffs('mk_customers', 'id', '2024-01-01', '1 month',
                                               'mk_cutoffs', num_windows := 3);",
        )
        .unwrap();
        assert_eq!(count("SELECT COUNT(*) FROM mk_proj"), before);
        crate::build::build_in_transaction("mk_proj").unwrap();
        assert_eq!(count("SELECT COUNT(*) FROM mk_proj"), before / 2 * 3);
    }

    /// AVG_TIME_BETWEEN subtracted two dates, which is an integer, not an interval
    #[pg_test]
    fn test_date_time_index() {
        Spi::run(
            "CREATE TABLE dt_customers (id INT PRIMARY KEY);
             CREATE TABLE dt_visits (id INT PRIMARY KEY, customer_id INT REFERENCES dt_customers(id), day DATE);
             INSERT INTO dt_customers VALUES (1);
             INSERT INTO dt_visits VALUES (1, 1, '2024-01-01'), (2, 1, '2024-01-03'), (3, 1, '2024-01-05');
             SELECT pgft.add_relationship('dt_customers', 'id', 'dt_visits', 'customer_id');
             SELECT pgft.set_time_index('dt_visits', 'day');
             SELECT * FROM pgft.synthesize_features('dt_proj', 'dt_customers', 'id',
                cutoff_time := '2024-02-01', max_depth := 1,
                agg_primitives := ARRAY['avg_time_between', 'time_since_last', 'trend', 'last'],
                windows := ARRAY['30 days']);",
        )
        .unwrap();
        assert_eq!(
            count(r#"SELECT "dt_visits_AVG_TIME_BETWEEN"::bigint FROM dt_proj"#),
            2 * 86400
        );
    }

    /// Keywords such as `desc` were left unquoted in the generated views
    #[pg_test]
    fn test_keyword_identifiers() {
        Spi::run(
            r#"CREATE TABLE kw ("desc" INT PRIMARY KEY, "user" TEXT);
               CREATE TABLE kw_rows (id INT PRIMARY KEY, "desc" INT REFERENCES kw("desc"),
                                     "do" NUMERIC, "window" TIMESTAMPTZ);
               INSERT INTO kw VALUES (1, 'a');
               INSERT INTO kw_rows VALUES (1, 1, 2, '2024-01-01'), (2, 1, 3, '2024-01-02');
               SELECT pgft.add_relationship('kw', 'desc', 'kw_rows', 'desc');
               SELECT pgft.set_time_index('kw_rows', 'window');
               SELECT * FROM pgft.synthesize_features('kw_proj', 'kw', 'desc',
                  cutoff_interval := '1 day', max_depth := 1);"#,
        )
        .unwrap();
        assert!(count("SELECT COUNT(*) FROM kw_proj_train") > 0);
        assert_eq!(count("SELECT COUNT(*) FROM kw_proj_live"), 1);
    }

    /// `tables` listing only related tables dropped every relationship of the target
    #[pg_test]
    fn test_tables_filter_implies_target() {
        setup_shop("tf");
        Spi::run(
            "SELECT * FROM pgft.synthesize_features('tf_proj', 'tf_customers', 'id',
                tables := ARRAY['tf_orders'], agg_primitives := ARRAY['count'],
                trans_primitives := ARRAY[]::text[])",
        )
        .unwrap();
        assert_eq!(
            count("SELECT feature_count FROM pgft.feature_matrices WHERE project_name = 'tf_proj'"),
            1
        );
        assert_eq!(
            count(r#"SELECT "tf_orders_COUNT" FROM tf_proj WHERE id = 1"#),
            3
        );
    }

    #[pg_test]
    #[should_panic(expected = "Column not found: public.vc_customers.nope")]
    fn test_unknown_target_id_rejected() {
        setup_shop("vc");
        Spi::run("SELECT * FROM pgft.synthesize_features('vc_proj', 'vc_customers', 'nope')")
            .unwrap();
    }

    #[pg_test]
    #[should_panic(expected = "only one of cutoff_time, cutoff_times_table and cutoff_interval")]
    fn test_conflicting_cutoffs_rejected() {
        setup_shop("cc");
        Spi::run(
            "SELECT * FROM pgft.synthesize_features('cc_proj', 'cc_customers', 'id',
                cutoff_time := '2024-03-01', cutoff_interval := '1 month')",
        )
        .unwrap();
    }

    #[pg_test]
    #[should_panic(expected = "cutoff_interval must be a positive interval")]
    fn test_non_positive_cutoff_interval_rejected() {
        setup_shop("ni");
        Spi::run(
            "SELECT * FROM pgft.synthesize_features('ni_proj', 'ni_customers', 'id',
                cutoff_interval := '-1 month')",
        )
        .unwrap();
    }

    #[pg_test]
    #[should_panic(expected = "window '-1 day' is not a positive interval")]
    fn test_negative_window_rejected() {
        setup_shop("nw");
        Spi::run(
            "SELECT * FROM pgft.synthesize_features('nw_proj', 'nw_customers', 'id',
                windows := ARRAY['-1 day'])",
        )
        .unwrap();
    }

    #[pg_test]
    #[should_panic(expected = "invalid input syntax for type interval")]
    fn test_invalid_window_rejected() {
        // Rejected up front, before any SQL is generated
        setup_shop("iw");
        Spi::run(
            "SELECT * FROM pgft.synthesize_features('iw_proj', 'iw_customers', 'id',
                windows := ARRAY['banana'])",
        )
        .unwrap();
    }
}

/// This module is required by `cargo pgrx test` invocations.
#[cfg(test)]
pub mod pg_test {
    pub fn setup(_options: Vec<&str>) {}

    #[must_use]
    pub fn postgresql_conf_options() -> Vec<&'static str> {
        vec![]
    }
}
