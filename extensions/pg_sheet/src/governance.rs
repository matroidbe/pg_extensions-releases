//! Owners, reasons, notices: see design/pg_sheet/governance.md.
//!
//! The rules themselves are row-level security policies and triggers in SQL;
//! this module gives the functions clear errors and the SQL its entry points.

use std::ffi::CStr;

use pgrx::prelude::*;

use crate::ident;

/// The role in effect for the session: the login role, or the one it switched
/// to with SET ROLE. Unlike `current_user` it is the same inside a
/// `SECURITY DEFINER` function, so the triggers that record changes use it.
pub fn outer_role() -> String {
    // SAFETY: both are plain catalog lookups; with noerr a missing role gives
    // NULL, which is handled.
    unsafe {
        let name = pg_sys::GetUserNameFromId(pg_sys::GetOuterUserId(), true);
        if name.is_null() {
            return String::new();
        }
        CStr::from_ptr(name).to_string_lossy().into_owned()
    }
}

/// An error unless the caller is a member of the sheet's owner.
pub fn require_owner(sheet: &str) -> Result<(), String> {
    let found = Spi::connect(|client| {
        let mut rows = client.select(
            "SELECT owner::text, pgsheet.may_change(name) FROM pgsheet._sheets WHERE name = $1",
            None,
            &[sheet.into()],
        )?;
        match rows.next() {
            Some(row) => Ok::<_, pgrx::spi::Error>(Some((
                row.get::<String>(1)?.unwrap_or_default(),
                row.get::<bool>(2)?.unwrap_or(false),
            ))),
            None => Ok(None),
        }
    })
    .map_err(|e| e.to_string())?;
    match found {
        None => Err(format!("Sheet '{sheet}' not found")),
        Some((_, true)) => Ok(()),
        Some((owner, false)) => Err(format!(
            "Only members of role {owner}, the owner of sheet '{sheet}', may change what it is"
        )),
    }
}

/// An error unless the caller may change the sheet of pivot or chart `name`
/// in `table`; nothing if there is no such pivot or chart.
pub fn require_owner_of(table: &str, name: &str) -> Result<(), String> {
    let sheet = Spi::get_one_with_args::<String>(
        &format!("SELECT (SELECT sheet_name FROM pgsheet.{table} WHERE name = $1)"),
        &[name.into()],
    )
    .map_err(|e| e.to_string())?;
    match sheet {
        Some(sheet) => require_owner(&sheet),
        None => Ok(()),
    }
}

/// Runs `f` with `pg_sheet.reason` set to `reason`, if there is one. The
/// triggers that record changes read it.
pub fn with_reason<T>(
    reason: Option<&str>,
    f: impl FnOnce() -> Result<T, String>,
) -> Result<T, String> {
    let Some(reason) = reason.map(str::trim).filter(|r| !r.is_empty()) else {
        return f();
    };
    let before = Spi::get_one::<String>("SELECT current_setting('pg_sheet.reason', true)")
        .map_err(|e| e.to_string())?
        .unwrap_or_default();
    set_reason(reason)?;
    let result = f();
    set_reason(&before)?;
    result
}

fn set_reason(reason: &str) -> Result<(), String> {
    Spi::run_with_args(
        "SELECT pg_catalog.set_config('pg_sheet.reason', $1, true)",
        &[reason.into()],
    )
    .map_err(|e| e.to_string())
}

/// Give the sheet, its tables and views to `role`.
pub fn set_owner(sheet: &str, role: &str) -> Result<(), String> {
    require_owner(sheet)?;
    let member = Spi::get_one_with_args::<bool>(
        "SELECT pg_catalog.pg_has_role(r.oid, 'MEMBER') FROM pg_catalog.pg_roles r
         WHERE r.rolname = $1",
        &[role.into()],
    )
    .map_err(|e| e.to_string())?;
    match member {
        None => return Err(format!("There is no role {role}")),
        Some(false) => {
            return Err(format!(
                "A sheet can only be given to a role you are a member of, which {role} is not"
            ))
        }
        Some(true) => {}
    }
    let objects = Spi::get_one_with_args::<Vec<String>>(
        "SELECT array_agg(c.oid::regclass::text)
         FROM pg_catalog.pg_class c
         WHERE c.relnamespace = 'pgsheet'::regnamespace
           AND c.relname IN (SELECT p || $1 FROM unnest(ARRAY['_overlay_', '_audit_', '_snap_',
                                                              '_lock_', '_view_']) p
                             UNION SELECT '_pivot_' || name FROM pgsheet._pivots
                             WHERE sheet_name = $1)",
        &[sheet.into()],
    )
    .map_err(|e| e.to_string())?
    .unwrap_or_default();
    for object in objects {
        Spi::run(&format!(
            "ALTER TABLE {object} OWNER TO {}",
            ident::quote_ident(role)
        ))
        .map_err(|e| e.to_string())?;
    }
    Spi::run_with_args(
        "UPDATE pgsheet._sheets SET owner = $2::regrole WHERE name = $1",
        &[sheet.into(), ident::quote_ident(role).into()],
    )
    .map_err(|e| e.to_string())
}

pub fn require_reason(sheet: &str, on: bool) -> Result<(), String> {
    require_owner(sheet)?;
    Spi::run_with_args(
        "UPDATE pgsheet._sheets SET require_reason = $2 WHERE name = $1",
        &[sheet.into(), on.into()],
    )
    .map_err(|e| e.to_string())
}

type Using = (String, String, Vec<String>);

/// The sheets over `schema.table`, their owners and the columns they use.
pub fn sheets_using(schema: &str, table: &str) -> Result<Vec<Using>, String> {
    Spi::connect(|client| {
        let rows = client.select(
            "SELECT s.name, s.owner::text,
                    array_agg(c.col_name::text ORDER BY c.col_name) FILTER (WHERE c.is_source)
             FROM pgsheet._sheets s LEFT JOIN pgsheet._columns c ON c.sheet_name = s.name
             WHERE s.source_schema = $1 AND s.source_table = $2
             GROUP BY s.name, s.owner ORDER BY s.name",
            None,
            &[schema.into(), table.into()],
        )?;
        rows.map(|row| {
            Ok((
                row.get::<String>(1)?.unwrap_or_default(),
                row.get::<String>(2)?.unwrap_or_default(),
                row.get::<Vec<String>>(3)?.unwrap_or_default(),
            ))
        })
        .collect::<Result<Vec<_>, pgrx::spi::Error>>()
    })
    .map_err(|e| e.to_string())
}

pub fn guard_installed() -> Result<bool, String> {
    Spi::get_one::<bool>(
        "SELECT count(*) = 3 FROM pg_catalog.pg_event_trigger
         WHERE evtname IN ('pgsheet_guard_drop', 'pgsheet_guard_alter_start',
                           'pgsheet_guard_alter')
           AND evtenabled <> 'D'",
    )
    .map(|installed| installed == Some(true))
    .map_err(|e| e.to_string())
}

/// Mark the caller's notices as seen: one, or all.
pub fn mark_seen(id: Option<i64>) -> Result<i64, String> {
    Spi::get_one_with_args::<i64>(
        "WITH seen AS (
             UPDATE pgsheet._notices SET seen_at = now()
             WHERE seen_at IS NULL AND ($1::bigint IS NULL OR id = $1) RETURNING 1
         ) SELECT count(*) FROM seen",
        &[id.into()],
    )
    .map(Option::unwrap_or_default)
    .map_err(|e| e.to_string())
}
