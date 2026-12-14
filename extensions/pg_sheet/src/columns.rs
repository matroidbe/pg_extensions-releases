//! Column management for pg_sheet.
//!
//! Add, drop, rename overlay columns. Source columns are read-only.
//! Formula columns store a SQL expression that is embedded in the merged view.

use pgrx::prelude::*;

use crate::ident;

use crate::charts;
use crate::formulas;
use crate::governance;
use crate::pivots;
use crate::sheets::{self, Sheet};
use crate::types;

/// Names must fit in a view and in a `{name}` reference.
fn validate_column_name(name: &str) -> Result<(), String> {
    if name.trim() != name || name.is_empty() || name.len() > 63 {
        return Err(format!(
            "Invalid column name '{name}': use 1 to 63 bytes without surrounding spaces"
        ));
    }
    if name.contains(['{', '}', '\0']) {
        return Err(format!(
            "Invalid column name '{name}': it contains {{ or }}"
        ));
    }
    Ok(())
}

/// Add an overlay column to a sheet.
pub fn add_column_impl(
    sheet_name: &str,
    col_name: &str,
    col_type: &str,
    default_value: Option<&str>,
) -> Result<bool, String> {
    governance::require_owner(sheet_name)?;
    insert_input(sheet_name, col_name, col_type, default_value)?;
    sheets::rebuild_merged_view(sheet_name)?;
    Ok(true)
}

/// Add an input column without rebuilding the view; the caller does that.
pub fn put_input(sheet_name: &str, col_name: &str, col_type: &str) -> Result<(), String> {
    insert_input(sheet_name, col_name, col_type, None)
}

fn insert_input(
    sheet_name: &str,
    col_name: &str,
    col_type: &str,
    default_value: Option<&str>,
) -> Result<(), String> {
    // Validate column type
    let col_type = types::parse_column_type(col_type)
        .ok_or_else(|| format!("Invalid column type: {}", col_type))?;
    if col_type == "pgprob.dist" {
        crate::simulation::require_pg_prob()?;
    }
    validate_column_name(col_name)?;

    // Check column doesn't already exist
    let exists = Spi::get_one_with_args::<bool>(
        "SELECT EXISTS(SELECT 1 FROM pgsheet._columns WHERE sheet_name = $1 AND col_name = $2)",
        &[sheet_name.into(), col_name.into()],
    )
    .map_err(|e| e.to_string())?;

    if exists == Some(true) {
        return Err(format!(
            "Column '{}' already exists in sheet '{}'",
            col_name, sheet_name
        ));
    }

    // Insert column metadata
    Spi::run_with_args(
        r#"INSERT INTO pgsheet._columns
           (sheet_name, col_name, col_type, is_source, is_formula, default_value)
           VALUES ($1, $2, $3, false, false, $4)"#,
        &[
            sheet_name.into(),
            col_name.into(),
            col_type.into(),
            default_value.map(|s| s.to_string()).into(),
        ],
    )
    .map_err(|e| e.to_string())
}

/// Add a formula column to a sheet.
///
/// Formula columns are not stored in the overlay — they're computed SQL expressions
/// in the merged view.
pub fn add_formula_column_impl(
    sheet_name: &str,
    col_name: &str,
    formula: &str,
) -> Result<bool, String> {
    governance::require_owner(sheet_name)?;
    put_formula(sheet_name, col_name, formula)?;
    sheets::rebuild_merged_view(sheet_name)?;
    Ok(true)
}

/// Add or change a formula column without rebuilding the view. The caller does
/// that, which also checks the formula.
pub fn put_formula(sheet_name: &str, col_name: &str, formula: &str) -> Result<(), String> {
    validate_column_name(col_name)?;
    // Types are checked against the sheet's columns when the view is rebuilt
    let parsed = formulas::parse_formula(formula)?;
    let sql_expr = parsed.sql;

    // Check if column already exists
    let existing = Spi::get_one_with_args::<bool>(
        "SELECT is_source FROM pgsheet._columns WHERE sheet_name = $1 AND col_name = $2",
        &[sheet_name.into(), col_name.into()],
    );

    match existing {
        Ok(Some(true)) => {
            return Err(format!(
                "Column '{}' is a source column and cannot be converted to a formula",
                col_name
            ));
        }
        Ok(Some(false)) | Ok(None) => {
            // Column exists (overlay or formula) — update it to a formula column
            Spi::run_with_args(
                r#"UPDATE pgsheet._columns
                   SET is_formula = true, formula_expr = $3, formula_sql = $4, col_type = 'double precision'
                   WHERE sheet_name = $1 AND col_name = $2"#,
                &[
                    sheet_name.into(),
                    col_name.into(),
                    formula.into(),
                    sql_expr.into(),
                ],
            )
            .map_err(|e| e.to_string())?;
        }
        Err(pgrx::spi::Error::InvalidPosition) => {
            // Column doesn't exist — insert new
            Spi::run_with_args(
                r#"INSERT INTO pgsheet._columns
                   (sheet_name, col_name, col_type, is_source, is_formula, formula_expr, formula_sql)
                   VALUES ($1, $2, 'double precision', false, true, $3, $4)"#,
                &[
                    sheet_name.into(),
                    col_name.into(),
                    formula.into(),
                    sql_expr.into(),
                ],
            )
            .map_err(|e| e.to_string())?;
        }
        Err(e) => return Err(e.to_string()),
    }
    Ok(())
}

/// Drop an overlay or formula column from a sheet.
pub fn drop_column_impl(sheet_name: &str, col_name: &str) -> Result<bool, String> {
    governance::require_owner(sheet_name)?;
    // Check column exists and is not a source column
    let is_source = match Spi::get_one_with_args::<bool>(
        "SELECT is_source FROM pgsheet._columns WHERE sheet_name = $1 AND col_name = $2",
        &[sheet_name.into(), col_name.into()],
    ) {
        Ok(val) => val,
        Err(pgrx::spi::Error::InvalidPosition) => None,
        Err(e) => return Err(e.to_string()),
    };

    match is_source {
        None => {
            return Err(format!(
                "Column '{}' not found in sheet '{}'",
                col_name, sheet_name
            ))
        }
        Some(true) => {
            return Err(format!(
                "Column '{}' is a source column and cannot be dropped",
                col_name
            ))
        }
        Some(false) => {}
    }

    let sheet = Sheet::load(sheet_name)?;
    let users: Vec<_> = sheet
        .formulas_using(col_name)
        .into_iter()
        .filter(|c| c.name != col_name)
        .map(|c| c.name.as_str())
        .collect();
    if !users.is_empty() {
        return Err(format!(
            "Column '{}' is used by formula column(s) {}; change or drop those first",
            col_name,
            users.join(", ")
        ));
    }

    if let Some((other, column, _)) = sheets::used_elsewhere(sheet_name, Some(col_name))?.first() {
        return Err(format!(
            "Column '{col_name}' is used by formula column '{column}' of sheet '{other}'; change \
             or drop that first"
        ));
    }

    if let Some(pivot) = pivots::user_of(sheet_name, col_name)? {
        return Err(format!(
            "Column '{col_name}' is used by pivot '{pivot}'; change or drop that first"
        ));
    }
    if let Some(chart) = charts::user_of(sheet_name, col_name)? {
        return Err(format!(
            "Column '{col_name}' is used by chart '{chart}'; change or drop that first"
        ));
    }
    if let Some(simulation) = crate::simulations::user_of(sheet_name, col_name)? {
        return Err(format!(
            "Column '{col_name}' is used by simulation '{simulation}'; change or drop that first"
        ));
    }
    if let Some(model) = crate::models::user_of(sheet_name, col_name)? {
        return Err(format!(
            "Column '{col_name}' is used by model '{model}'; change or drop that first"
        ));
    }
    if let Some(filter) = crate::filters::user_of(sheet_name, col_name)? {
        return Err(format!(
            "Column '{col_name}' is used by filter '{filter}'; change or drop that first"
        ));
    }

    // Remove any overlay data for this column
    let overlay_table = ident::overlay_table(sheet_name);
    Spi::run_with_args(
        &format!("DELETE FROM {} WHERE col_name = $1", overlay_table),
        &[col_name.into()],
    )
    .map_err(|e| e.to_string())?;

    // Remove column metadata
    Spi::run_with_args(
        "DELETE FROM pgsheet._columns WHERE sheet_name = $1 AND col_name = $2",
        &[sheet_name.into(), col_name.into()],
    )
    .map_err(|e| e.to_string())?;

    // Rebuild merged view
    sheets::rebuild_merged_view(sheet_name)?;

    Ok(true)
}

/// Rename an overlay or formula column.
pub fn rename_column_impl(
    sheet_name: &str,
    old_name: &str,
    new_name: &str,
) -> Result<bool, String> {
    governance::require_owner(sheet_name)?;
    validate_column_name(new_name)?;
    let sheet = Sheet::load(sheet_name)?;
    if sheet.column(old_name)?.is_source {
        return Err(format!(
            "Column '{}' is a source column and cannot be renamed",
            old_name
        ));
    }
    if sheet.column(new_name).is_ok() {
        return Err(format!(
            "Column '{}' already exists in sheet '{}'",
            new_name, sheet_name
        ));
    }

    // Formulas follow the rename
    for column in sheet.formulas_using(old_name) {
        let formula = column.formula.as_deref().unwrap_or_default();
        Spi::run_with_args(
            "UPDATE pgsheet._columns SET formula_expr = $3 WHERE sheet_name = $1 AND col_name = $2",
            &[
                sheet_name.into(),
                column.name.as_str().into(),
                formulas::rename_column_ref(formula, None, old_name, new_name)?.into(),
            ],
        )
        .map_err(|e| e.to_string())?;
    }

    let elsewhere = sheets::used_elsewhere(sheet_name, Some(old_name))?;
    for (other, column, formula) in &elsewhere {
        let formula = formulas::rename_column_ref(formula, Some(sheet_name), old_name, new_name)?;
        Spi::run_with_args(
            "UPDATE pgsheet._columns SET formula_expr = $3 WHERE sheet_name = $1 AND col_name = $2",
            &[
                other.as_str().into(),
                column.as_str().into(),
                formula.into(),
            ],
        )
        .map_err(|e| e.to_string())?;
    }

    pivots::rename_column(sheet_name, old_name, new_name)?;
    charts::rename_column(sheet_name, old_name, new_name)?;
    crate::simulations::rename_column(sheet_name, old_name, new_name)?;
    crate::filters::rename_column(sheet_name, old_name, new_name)?;
    crate::models::rename_column(sheet_name, old_name, new_name)?;

    // Update column metadata
    Spi::run_with_args(
        "UPDATE pgsheet._columns SET col_name = $3 WHERE sheet_name = $1 AND col_name = $2",
        &[sheet_name.into(), old_name.into(), new_name.into()],
    )
    .map_err(|e| e.to_string())?;

    // Update overlay data
    let overlay_table = ident::overlay_table(sheet_name);
    Spi::run_with_args(
        &format!(
            "UPDATE {} SET col_name = $2 WHERE col_name = $1",
            overlay_table
        ),
        &[old_name.into(), new_name.into()],
    )
    .map_err(|e| e.to_string())?;

    // Rebuild merged view
    sheets::rebuild_merged_view(sheet_name)?;
    let mut others: Vec<&String> = elsewhere.iter().map(|(sheet, _, _)| sheet).collect();
    others.dedup();
    for other in others {
        sheets::rebuild_merged_view(other)?;
    }

    Ok(true)
}
