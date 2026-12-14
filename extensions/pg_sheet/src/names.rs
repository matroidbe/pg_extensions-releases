//! Named values: single values that formulas use, such as a VAT rate.
//!
//! See design/pg_sheet/names.md. `$vat_rate` in a formula is a column named
//! [`MARK`] + `vat_rate` in its syntax tree.

use pgrx::prelude::*;

use xlsx_core::{refs, Value as FileValue};

use crate::formulas::parse_formula;
use crate::ident::{self, quote_literal};
use crate::translate::{Kind, Value};
use crate::types::parse_column_type;
use crate::xlsx::{cell_text, parse_cell_text, starts_with_iso_date};
use crate::{cells, sheets};

/// Longest name, as for a column.
const MAX_LENGTH: usize = 63;

// No column name contains a brace.
const MARK: &str = "{$";

pub struct Named {
    pub name: String,
    pub value: String,
    pub sql_type: String,
}

/// The column that stands for a named value in a syntax tree.
pub fn column(name: &str) -> String {
    format!("{MARK}{name}")
}

/// The name, if `column` stands for a named value.
pub fn of_column(column: &str) -> Option<&str> {
    column.strip_prefix(MARK)
}

pub fn find(name: &str) -> Result<Option<Named>, String> {
    Ok(select("WHERE name = $1", &[name.into()])?.pop())
}

pub fn all() -> Result<Vec<Named>, String> {
    select("ORDER BY name", &[])
}

fn select(rest: &str, arguments: &[pgrx::datum::DatumWithOid]) -> Result<Vec<Named>, String> {
    Spi::connect(|client| {
        let table = client.select(
            &format!("SELECT name, value, value_type FROM pgsheet._names {rest}"),
            None,
            arguments,
        )?;
        let mut found = Vec::new();
        for row in table {
            found.push(Named {
                name: row.get(1)?.unwrap_or_default(),
                value: row.get(2)?.unwrap_or_default(),
                sql_type: row.get(3)?.unwrap_or_default(),
            });
        }
        Ok::<_, pgrx::spi::Error>(found)
    })
    .map_err(|e| e.to_string())
}

/// SQL that reads the value when the query runs.
fn read_sql(name: &str) -> String {
    format!(
        "(SELECT n.value FROM pgsheet._names n WHERE n.name = {})",
        quote_literal(name)
    )
}

pub fn resolve(name: &str) -> Result<Value, String> {
    let named = find(name)?.ok_or_else(|| format!("There is no named value '{name}'"))?;
    let reference = format!("{}::{}", read_sql(name), named.sql_type);
    Ok(Value::column(&reference, &named.sql_type))
}

/// Without a type: the preview of a formula may not look in the database.
pub fn preview(name: &str) -> Value {
    Value {
        sql: read_sql(name),
        kind: Kind::Unknown,
        empty_is_null: true,
    }
}

/// The value as a file holds it.
pub fn file_value(named: &Named) -> Result<FileValue, String> {
    let sql_type = &named.sql_type;
    let select = cell_text("v.x", sql_type);
    Spi::get_one_with_args::<String>(
        &format!("SELECT {select} FROM (SELECT $1::{sql_type} AS x) v"),
        &[named.value.as_str().into()],
    )
    .map(|text| text.map(|t| parse_cell_text(&t)).unwrap_or_default())
    .map_err(|e| e.to_string())
}

/// Names that the formulas of a sheet use, of columns and of cells.
pub fn used_by(sheet: &str) -> Result<Vec<String>, String> {
    let formulas = Spi::get_one_with_args::<Vec<String>>(
        &format!(
            "SELECT array_agg(f) FROM (
                 SELECT formula_expr AS f FROM pgsheet._columns
                 WHERE sheet_name = $1 AND is_formula
                 UNION SELECT formula FROM {}) x
             WHERE f LIKE '%$%'",
            ident::overlay_table(sheet)
        ),
        &[sheet.into()],
    )
    .map_err(|e| e.to_string())?;
    let mut names: Vec<String> = formulas
        .unwrap_or_default()
        .iter()
        .filter_map(|f| parse_formula(f).ok())
        .flat_map(|f| f.names)
        .collect();
    names.sort();
    names.dedup();
    Ok(names)
}

/// Sheets with a formula that uses the name.
fn users(name: &str) -> Result<Vec<String>, String> {
    let sheets =
        Spi::get_one::<Vec<String>>("SELECT array_agg(name ORDER BY name) FROM pgsheet._sheets")
            .map_err(|e| e.to_string())?
            .unwrap_or_default();
    let mut users = Vec::new();
    for sheet in sheets {
        if used_by(&sheet)?.iter().any(|n| n == name) {
            users.push(sheet);
        }
    }
    Ok(users)
}

/// An error unless the caller is a member of the role that owns the name.
fn require_owner(name: &str) -> Result<(), String> {
    let owner = Spi::connect(|client| {
        let mut rows = client.select(
            "SELECT owner::text, pg_catalog.pg_has_role(owner, 'MEMBER')
             FROM pgsheet._names WHERE name = $1",
            None,
            &[name.into()],
        )?;
        let Some(row) = rows.next() else {
            return Ok::<_, pgrx::spi::Error>(None);
        };
        Ok(Some((
            row.get::<String>(1)?.unwrap_or_default(),
            row.get::<bool>(2)?.unwrap_or(false),
        )))
    })
    .map_err(|e| e.to_string())?;
    match owner {
        Some((owner, false)) => Err(format!(
            "Named value '{name}' belongs to role {owner}; only its members may change it"
        )),
        _ => Ok(()),
    }
}

/// The name as it is stored.
fn checked(name: &str) -> Result<String, String> {
    let name = name.trim().to_lowercase();
    if !refs::is_name(&name) || name.len() > MAX_LENGTH {
        return Err(format!(
            "'{name}' cannot be a name: use letters, digits and _, starting with a letter, \
             and not something that looks like a cell, such as q1"
        ));
    }
    Ok(name)
}

fn is_valid(value: &str, sql_type: &str) -> Result<bool, String> {
    Spi::get_one_with_args::<bool>(
        "SELECT pg_catalog.pg_input_is_valid($1, $2)",
        &[value.into(), sql_type.into()],
    )
    .map(|valid| valid == Some(true))
    .map_err(|e| e.to_string())
}

/// The type that a value looks like.
fn type_of(value: &str) -> Result<&'static str, String> {
    let is_number = value.parse::<f64>().is_ok_and(f64::is_finite);
    Ok(match value.to_lowercase().as_str() {
        "true" | "false" => "boolean",
        _ if is_number => "numeric",
        _ if !starts_with_iso_date(value) => "text",
        _ if value.len() == 10 && is_valid(value, "date")? => "date",
        _ if is_valid(value, "timestamp")? => "timestamp",
        _ => "text",
    })
}

/// Make or change a named value. Formulas that use it follow.
pub fn set(name: &str, value: &str, sql_type: Option<&str>) -> Result<(), String> {
    let name = checked(name)?;
    let old = find(&name)?;
    if old.is_some() {
        require_owner(&name)?;
    }
    let trimmed = value.trim();
    let sql_type = match (sql_type, &old) {
        (Some(wanted), _) => {
            parse_column_type(wanted).ok_or_else(|| format!("Invalid type: {wanted}"))?
        }
        (None, Some(old)) => old.sql_type.clone(),
        (None, None) => type_of(trimmed)?.to_string(),
    };
    let value = if Kind::of_type(&sql_type) == Kind::Text {
        value
    } else {
        trimmed
    };
    if value.is_empty() || !is_valid(value, &sql_type)? {
        return Err(format!(
            "'{value}' is not a valid {sql_type} for named value '{name}'"
        ));
    }
    Spi::run_with_args(
        "INSERT INTO pgsheet._names (name, value, value_type) VALUES ($1, $2, $3)
         ON CONFLICT (name) DO UPDATE
         SET value = $2, value_type = $3, modified_at = now(),
             modified_by = current_setting('app.user_id', true)",
        &[name.as_str().into(), value.into(), sql_type.as_str().into()],
    )
    .map_err(|e| e.to_string())?;

    let Some(old) = old else {
        return Ok(());
    };
    // Views read the value themselves, but are made for its type, and results
    // of cell formulas are stored
    for sheet in users(&name)? {
        if old.sql_type != sql_type {
            sheets::rebuild_merged_view(&sheet)?;
        }
        cells::recalculate_cells(&sheet)?;
    }
    Ok(())
}

pub fn drop(name: &str) -> Result<(), String> {
    let name = name.trim().to_lowercase();
    if find(&name)?.is_none() {
        return Err(format!("There is no named value '{name}'"));
    }
    require_owner(&name)?;
    if let Some(sheet) = users(&name)?.first() {
        return Err(format!(
            "Named value '{name}' is used by a formula of sheet '{sheet}'; change that first"
        ));
    }
    Spi::run_with_args("DELETE FROM pgsheet._names WHERE name = $1", &[name.into()])
        .map_err(|e| e.to_string())
}
