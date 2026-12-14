//! The record of changes: see design/pg_sheet/governance.md.
//!
//! Triggers write `_cell_changes` and `_definition_changes`; this module reads
//! them. Row-level security decides what the caller may see.

use pgrx::datum::TimestampWithTimeZone as Time;
use pgrx::prelude::*;
use pgrx::spi::SpiTupleTable;

pub type CellChange = (
    Option<String>,
    Option<String>,
    Option<String>,
    Option<String>,
    Option<String>,
    Option<Time>,
    Option<String>,
    Option<String>,
);

pub type SheetChange = (
    pgrx::Uuid,
    String,
    Option<String>,
    Option<String>,
    Option<String>,
    Option<Time>,
    Option<String>,
    Option<String>,
    Option<String>,
    Option<String>,
);

pub type DefinitionChange = (
    String,
    String,
    String,
    Option<pgrx::JsonB>,
    Option<pgrx::JsonB>,
    Option<String>,
    Option<String>,
    Option<String>,
    Time,
);

pub type Notice = (
    i64,
    String,
    String,
    String,
    String,
    Option<String>,
    Option<String>,
    Time,
    Option<Time>,
);

fn rows<T>(
    sql: &str,
    args: &[pgrx::datum::DatumWithOid],
    row: impl Fn(&pgrx::spi::SpiHeapTupleData) -> Result<T, pgrx::spi::Error>,
) -> Result<Vec<T>, String> {
    Spi::connect(|client| {
        let table: SpiTupleTable = client.select(sql, None, args)?;
        table.map(|r| row(&r)).collect::<Result<Vec<T>, _>>()
    })
    .map_err(|e| e.to_string())
}

/// The changes of one cell, newest first.
pub fn cell_history(
    sheet: &str,
    entity_id: pgrx::Uuid,
    column: &str,
    limit: i32,
) -> Result<Vec<CellChange>, String> {
    rows(
        "SELECT old_value, new_value, old_formula, new_formula, app_user, changed_at, reason,
                db_user
         FROM pgsheet._cell_changes
         WHERE sheet_name = $1 AND entity_id = $2 AND col_name = $3
         ORDER BY id DESC LIMIT $4",
        &[sheet.into(), entity_id.into(), column.into(), limit.into()],
        |r| {
            Ok((
                r.get(1)?,
                r.get(2)?,
                r.get(3)?,
                r.get(4)?,
                r.get(5)?,
                r.get(6)?,
                r.get(7)?,
                r.get(8)?,
            ))
        },
    )
}

/// The changes of a sheet's cells, newest first.
pub fn sheet_changes(sheet: &str, limit: i32) -> Result<Vec<SheetChange>, String> {
    rows(
        "SELECT entity_id, col_name, old_value, new_value, app_user, changed_at, old_formula,
                new_formula, reason, db_user
         FROM pgsheet._cell_changes WHERE sheet_name = $1
         ORDER BY id DESC LIMIT $2",
        &[sheet.into(), limit.into()],
        |r| {
            Ok((
                r.get::<pgrx::Uuid>(1)?.expect("entity_id is NOT NULL"),
                r.get(2)?.unwrap_or_default(),
                r.get(3)?,
                r.get(4)?,
                r.get(5)?,
                r.get(6)?,
                r.get(7)?,
                r.get(8)?,
                r.get(9)?,
                r.get(10)?,
            ))
        },
    )
}

/// The changes of a sheet's definition, newest first; with no sheet, those of
/// named values.
pub fn definition_changes(
    sheet: Option<&str>,
    limit: i32,
) -> Result<Vec<DefinitionChange>, String> {
    rows(
        "SELECT object, object_name, action, old, new, reason, app_user, db_user, changed_at
         FROM pgsheet._definition_changes
         WHERE sheet_name IS NOT DISTINCT FROM $1
         ORDER BY id DESC LIMIT $2",
        &[sheet.into(), limit.into()],
        |r| {
            Ok((
                r.get(1)?.unwrap_or_default(),
                r.get(2)?.unwrap_or_default(),
                r.get(3)?.unwrap_or_default(),
                r.get(4)?,
                r.get(5)?,
                r.get(6)?,
                r.get(7)?,
                r.get(8)?,
                r.get::<Time>(9)?.expect("changed_at is NOT NULL"),
            ))
        },
    )
}

/// The notices of the roles the caller is a member of, newest first.
pub fn notices(include_seen: bool) -> Result<Vec<Notice>, String> {
    rows(
        "SELECT id, sheet_name, owner::text, kind, message, caused_by, app_user, created_at,
                seen_at
         FROM pgsheet._notices WHERE $1 OR seen_at IS NULL
         ORDER BY id DESC",
        &[include_seen.into()],
        |r| {
            Ok((
                r.get(1)?.unwrap_or_default(),
                r.get(2)?.unwrap_or_default(),
                r.get(3)?.unwrap_or_default(),
                r.get(4)?.unwrap_or_default(),
                r.get(5)?.unwrap_or_default(),
                r.get(6)?,
                r.get(7)?,
                r.get::<Time>(8)?.expect("created_at is NOT NULL"),
                r.get(9)?,
            ))
        },
    )
}
