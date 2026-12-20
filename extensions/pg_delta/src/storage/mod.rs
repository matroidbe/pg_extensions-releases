//! Storage operations for Delta Lake integration.
//!
//! This module handles:
//! - Reading Delta tables into Postgres
//! - Writing Postgres data to Delta tables
//! - Delta table metadata queries
//! - Storage configuration and connectivity testing

mod config;
mod convert;
mod delta_ops;

pub use config::*;
#[allow(unused_imports)]
pub use convert::*;
pub use delta_ops::*;

/// A table location as deltalake opens it: a URL as given, a local path made
/// absolute (it must exist)
pub fn table_url(uri: &str) -> Result<url::Url, String> {
    deltalake::table::builder::parse_table_uri(uri)
        .map_err(|e| format!("Invalid Delta table location '{}': {}", uri, e))
}

/// A table location for a table that may not exist yet: as `table_url`, but
/// a local directory is created
pub fn new_table_url(uri: &str) -> Result<url::Url, String> {
    deltalake::table::builder::ensure_table_uri(uri)
        .map_err(|e| format!("Invalid Delta table location '{}': {}", uri, e))
}

/// A table's version, -1 before its first commit
pub fn table_version(table: &deltalake::DeltaTable) -> i64 {
    table.version().map(|v| v as i64).unwrap_or(-1)
}
