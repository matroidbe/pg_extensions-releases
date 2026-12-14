//! Cell operations for pg_sheet.
//!
//! Get, set, clear individual cells. Bulk operations for efficiency.
//! All writes go through the overlay table; its trigger records them.

use std::collections::{HashMap, HashSet};

use pgrx::prelude::*;

use crate::formulas;
use crate::governance;
use crate::ident;
use crate::sheets::{column_refs, Column, Sheet};
use crate::translate::Kind;
use crate::types::ParsedFormula;

/// Try to get a single optional value. Returns Ok(None) if no rows found.
/// pgrx 0.16 `get_one_with_args` throws InvalidPosition on empty results
/// instead of returning None, so we catch that case.
fn try_get_one<'a, T: FromDatum + pgrx::IntoDatum>(
    query: &str,
    args: &[pgrx::datum::DatumWithOid<'a>],
) -> Result<Option<T>, String> {
    match Spi::get_one_with_args::<T>(query, args) {
        Ok(val) => Ok(val),
        Err(pgrx::spi::Error::InvalidPosition) => Ok(None),
        Err(e) => Err(e.to_string()),
    }
}

/// Set a cell value in the overlay.
///
/// The value must be valid for the column's type. An empty value clears a cell
/// that is not text.
pub fn set_value_impl(
    sheet_name: &str,
    entity_id: pgrx::Uuid,
    col_name: &str,
    value: &str,
) -> Result<bool, String> {
    let overlay_table = ident::overlay_table(sheet_name);

    let sheet = Sheet::load(sheet_name)?;
    let column = sheet.editable_column(col_name)?;
    let is_text = Kind::of_type(&column.sql_type) == Kind::Text;
    if !is_text && value.trim().is_empty() {
        return clear_cell_impl(sheet_name, entity_id, col_name); // an emptied cell
    }
    // pg_prob's input cannot be asked softly: a distribution is checked here
    let typed;
    let value = if Kind::of_type(&column.sql_type) == Kind::Dist {
        typed = crate::simulation::typed(value)?;
        typed.as_str()
    } else {
        value
    };
    let valid = match Kind::of_type(&column.sql_type) {
        Kind::Dist => Some(true),
        _ => Spi::get_one_with_args::<bool>(
            "SELECT pg_catalog.pg_input_is_valid($1, $2)",
            &[value.into(), column.sql_type.as_str().into()],
        )
        .map_err(|e| e.to_string())?,
    };
    if valid != Some(true) {
        return Err(format!(
            "'{}' is not a valid {} for column '{}'",
            value, column.sql_type, col_name
        ));
    }

    // Check for lock
    check_cell_lock(sheet_name, entity_id, col_name)?;

    // Upsert the cell value
    Spi::run_with_args(
        &format!(
            r#"INSERT INTO {} (entity_id, col_name, value, formula, evaluated, refs)
               VALUES ($1, $2, $3, NULL, NULL, NULL)
               ON CONFLICT (entity_id, col_name) DO UPDATE
               SET value = $3, formula = NULL, evaluated = NULL, refs = NULL,
                   modified_at = now(),
                   modified_by = current_setting('app.user_id', true)"#,
            overlay_table
        ),
        &[entity_id.into(), col_name.into(), value.into()],
    )
    .map_err(|e| e.to_string())?;

    Ok(true)
}

/// Set a cell formula in the overlay.
///
/// The formula is parsed, dependencies extracted, and (if possible) evaluated
/// server-side via SQL translation.
pub fn set_formula_impl(
    sheet_name: &str,
    entity_id: pgrx::Uuid,
    col_name: &str,
    formula: &str,
) -> Result<pgrx::JsonB, String> {
    let overlay_table = ident::overlay_table(sheet_name);

    let sheet = Sheet::load(sheet_name)?;
    let column = sheet.editable_column(col_name)?;

    // Check for lock
    check_cell_lock(sheet_name, entity_id, col_name)?;

    // Parse the formula
    let parsed = formulas::parse_formula(formula)?;

    // Extract refs as text array
    let refs = formula_refs(&parsed);

    // Upsert the formula
    let refs_literal = if refs.is_empty() {
        "NULL".to_string()
    } else {
        format!(
            "ARRAY[{}]",
            refs.iter()
                .map(|r| format!("'{}'", r.replace('\'', "''")))
                .collect::<Vec<_>>()
                .join(",")
        )
    };

    // Evaluate it for this row, if it can be done in SQL. Other formulas are
    // stored for a client-side engine.
    if let Some(missing) = parsed.col_refs.iter().find(|r| sheet.column(r).is_err()) {
        return Err(format!(
            "Column '{}' not found in sheet '{}'",
            missing, sheet_name
        ));
    }
    if sheet.depends_on(&column_refs(formula), col_name) {
        return Err(format!(
            "Circular reference: the formula depends on column '{}' itself",
            col_name
        ));
    }
    let (query, formula_types) = sheet.query()?;
    let compiled = compile_for(&sheet, &formula_types, column, formula);
    let evaluated = match &compiled {
        Ok(sql) => try_get_one::<String>(
            &format!("SELECT {sql} FROM ({query}) v WHERE v.\"id\" = $1"),
            &[entity_id.into()],
        )?,
        Err(_) => None,
    };

    Spi::run_with_args(
        &format!(
            r#"INSERT INTO {} (entity_id, col_name, value, formula, evaluated, refs)
               VALUES ($1, $2, NULL, $3, $4, {})
               ON CONFLICT (entity_id, col_name) DO UPDATE
               SET value = NULL, formula = $3, evaluated = $4, refs = {},
                   modified_at = now(),
                   modified_by = current_setting('app.user_id', true)"#,
            overlay_table, refs_literal, refs_literal
        ),
        &[
            entity_id.into(),
            col_name.into(),
            formula.into(),
            evaluated.clone().into(),
        ],
    )
    .map_err(|e| e.to_string())?;

    // Return parsed formula info
    let result = serde_json::json!({
        "valid": true,
        "formula": formula,
        "refs": refs,
        "functions": parsed.functions,
        "sql_translatable": compiled.is_ok(),
        "sql": compiled.as_ref().ok(),
        "reason": compiled.as_ref().err(),
        "evaluated": evaluated,
    });

    Ok(pgrx::JsonB(result))
}

/// SQL for a cell formula's result, as stored in `column`. It reads the row
/// from the sheet's query under the alias `v`.
fn compile_for(
    sheet: &Sheet,
    formula_types: &[(String, &'static str)],
    column: &Column,
    formula: &str,
) -> Result<String, String> {
    let resolve = |name: &str| sheet.shown(name, formula_types);
    sheet
        .compile(formula, &resolve, Kind::of_type(&column.sql_type))
        .and_then(|value| value.stored_as(&column.sql_type))
}

/// The cells and columns a formula uses, as stored with it.
fn formula_refs(parsed: &ParsedFormula) -> Vec<String> {
    parsed
        .cell_refs
        .iter()
        .map(|r| format!("{}{}", r.col, r.row))
        .chain(parsed.col_refs.iter().cloned())
        .chain(parsed.areas.iter().map(|a| a.text()))
        .chain(parsed.names.iter().map(|n| format!("${n}")))
        .collect()
}

/// Calculate every cell formula of a sheet again, from the current data.
///
/// A formula without a result (an error, not supported in SQL, a column that
/// no longer exists, a cycle) leaves its cell empty.
pub fn recalculate_cells(sheet_name: &str) -> Result<(), String> {
    let overlay_table = ident::overlay_table(sheet_name);
    let cells: Vec<(pgrx::Uuid, String, String)> = Spi::connect(|client| {
        let table = client.select(
            &format!("SELECT entity_id, col_name, formula FROM {overlay_table} WHERE formula IS NOT NULL"),
            None,
            &[],
        )?;
        let mut cells = Vec::new();
        for row in table {
            if let (Some(id), Some(column), Some(formula)) = (row.get(1)?, row.get(2)?, row.get(3)?) {
                cells.push((id, column, formula));
            }
        }
        Ok::<_, pgrx::spi::Error>(cells)
    })
    .map_err(|e| e.to_string())?;
    if cells.is_empty() {
        return Ok(());
    }

    Spi::run(&format!(
        "UPDATE {overlay_table} SET evaluated = NULL WHERE formula IS NOT NULL"
    ))
    .map_err(|e| e.to_string())?;

    let sheet = Sheet::load(sheet_name)?;
    let (query, formula_types) = match sheet.query() {
        Ok(query) => query,
        Err(e) => {
            // A formula column from an older version that is now refused
            pgrx::warning!("The formula cells of sheet '{sheet_name}' have no result: {e}");
            return Ok(());
        }
    };

    // Per distinct formula: its SQL, and the cells it reads
    type Compiled = (String, Vec<String>, Vec<String>);
    let mut compiled: HashMap<(&str, &str), Option<Compiled>> = HashMap::new();
    for (_, column, formula) in &cells {
        if compiled.contains_key(&(column.as_str(), formula.as_str())) {
            continue;
        }
        let parsed = formulas::parse_formula(formula).ok();
        if let Some(parsed) = &parsed {
            Spi::run_with_args(
                &format!(
                    "UPDATE {overlay_table} SET refs = $3 WHERE col_name = $1 AND formula = $2"
                ),
                &[
                    column.as_str().into(),
                    formula.as_str().into(),
                    Some(formula_refs(parsed)).filter(|r| !r.is_empty()).into(),
                ],
            )
            .map_err(|e| e.to_string())?;
        }
        let sql = sheet
            .column(column)
            .and_then(|c| compile_for(&sheet, &formula_types, c, formula));
        let cell = parsed.zip(sql.ok());
        compiled.insert(
            (column, formula),
            cell.map(|(parsed, sql)| {
                let own = parsed.areas.iter().filter(|a| a.sheet.is_none());
                let whole: Vec<String> = own.flat_map(|a| a.columns.clone()).collect();
                let row = sheet.cells_behind(&parsed.col_refs);
                (sql, row, sheet.cells_behind(&whole))
            }),
        );
    }

    // Round by round, the cells whose inputs have been calculated. What is
    // left when a round has none is a cycle.
    let mut pending = cells.iter().collect::<Vec<_>>();
    while !pending.is_empty() {
        let waiting: HashSet<([u8; 16], &str)> = pending
            .iter()
            .map(|(id, column, _)| (*id.as_bytes(), column.as_str()))
            .collect();
        let (ready, blocked): (Vec<_>, Vec<_>) = pending.into_iter().partition(|(id, c, f)| {
            match &compiled[&(c.as_str(), f.as_str())] {
                // Cells of its row, and any cell of the whole columns it uses
                Some((_, inputs, whole)) => {
                    !inputs
                        .iter()
                        .any(|input| waiting.contains(&(*id.as_bytes(), input.as_str())))
                        && !whole.iter().any(|w| waiting.iter().any(|(_, c)| c == w))
                }
                None => true,
            }
        });
        if ready.is_empty() {
            break;
        }
        let mut rows: HashMap<(&str, &str), Vec<pgrx::Uuid>> = HashMap::new();
        for (id, column, formula) in ready {
            rows.entry((column, formula)).or_default().push(*id);
        }
        for ((column, formula), ids) in rows {
            let Some((sql, _, _)) = &compiled[&(column, formula)] else {
                continue;
            };
            Spi::run_with_args(
                &format!(
                    "UPDATE {overlay_table} o SET evaluated = r.result
                     FROM (SELECT v.\"id\", {sql} AS result FROM ({query}) v
                           WHERE v.\"id\" = ANY($2)) r
                     WHERE o.entity_id = r.\"id\" AND o.col_name = $1"
                ),
                &[column.into(), ids.into()],
            )
            .map_err(|e| e.to_string())?;
        }
        pending = blocked;
    }
    Ok(())
}

/// Clear a cell (remove from overlay).
pub fn clear_cell_impl(
    sheet_name: &str,
    entity_id: pgrx::Uuid,
    col_name: &str,
) -> Result<bool, String> {
    let overlay_table = ident::overlay_table(sheet_name);

    check_cell_lock(sheet_name, entity_id, col_name)?;

    // Delete from overlay
    Spi::run_with_args(
        &format!(
            "DELETE FROM {} WHERE entity_id = $1 AND col_name = $2",
            overlay_table
        ),
        &[entity_id.into(), col_name.into()],
    )
    .map_err(|e| e.to_string())?;

    Ok(true)
}

/// Get a single cell's value, formula, and metadata.
pub fn get_cell_impl(
    sheet_name: &str,
    entity_id: pgrx::Uuid,
    col_name: &str,
) -> Result<pgrx::JsonB, String> {
    let overlay_table = ident::overlay_table(sheet_name);

    let result: Option<(Option<String>, Option<String>, Option<String>)> = Spi::connect(|client| {
        let mut table = client.select(
            &format!(
                "SELECT value, formula, evaluated FROM {} WHERE entity_id = $1 AND col_name = $2",
                overlay_table
            ),
            None,
            &[entity_id.into(), col_name.into()],
        )?;
        if let Some(row) = table.next() {
            let value: Option<String> = row.get(1)?;
            let formula: Option<String> = row.get(2)?;
            let evaluated: Option<String> = row.get(3)?;
            return Ok(Some((value, formula, evaluated)));
        }
        Ok(None)
    })
    .map_err(|e: pgrx::spi::Error| e.to_string())?;

    let json = match result {
        Some((value, formula, evaluated)) => serde_json::json!({
            "entity_id": entity_id.to_string(),
            "col_name": col_name,
            "value": value,
            "formula": formula,
            "evaluated": evaluated,
            "has_overlay": true,
        }),
        None => serde_json::json!({
            "entity_id": entity_id.to_string(),
            "col_name": col_name,
            "value": null,
            "formula": null,
            "evaluated": null,
            "has_overlay": false,
        }),
    };

    Ok(pgrx::JsonB(json))
}

/// Bulk set multiple cell values at once.
///
/// Input: JSONB array of { entity_id, col_name, value?, formula? }
pub fn set_values_impl(sheet_name: &str, cells: pgrx::JsonB) -> Result<i32, String> {
    let arr = cells.0.as_array().ok_or("Input must be a JSON array")?;

    let mut count = 0;

    for cell in arr {
        let entity_id_str = cell
            .get("entity_id")
            .and_then(|v| v.as_str())
            .ok_or("Each cell must have entity_id")?;

        let col_name = cell
            .get("col_name")
            .and_then(|v| v.as_str())
            .ok_or("Each cell must have col_name")?;

        // Parse UUID string into pgrx::Uuid via SPI
        let pg_uuid =
            Spi::get_one_with_args::<pgrx::Uuid>("SELECT $1::uuid", &[entity_id_str.into()])
                .map_err(|e| format!("Invalid UUID '{}': {}", entity_id_str, e))?
                .ok_or_else(|| format!("Invalid UUID: {}", entity_id_str))?;

        let reason = cell.get("reason").and_then(|v| v.as_str());
        governance::with_reason(reason, || {
            if let Some(formula) = cell.get("formula").and_then(|v| v.as_str()) {
                set_formula_impl(sheet_name, pg_uuid, col_name, formula).map(|_| ())
            } else if let Some(value) = cell.get("value").and_then(|v| v.as_str()) {
                set_value_impl(sheet_name, pg_uuid, col_name, value).map(|_| ())
            } else {
                clear_cell_impl(sheet_name, pg_uuid, col_name).map(|_| ())
            }
        })?;

        count += 1;
    }

    Ok(count)
}

/// Check if a cell is locked by another user.
fn check_cell_lock(sheet_name: &str, entity_id: pgrx::Uuid, col_name: &str) -> Result<(), String> {
    let lock_table = ident::lock_table(sheet_name);

    let locked_by = try_get_one::<String>(
        &format!(
            "SELECT locked_by FROM {} WHERE entity_id = $1 AND col_name = $2",
            lock_table
        ),
        &[entity_id.into(), col_name.into()],
    )?;

    if let Some(locker) = locked_by {
        let current_user = Spi::get_one::<String>("SELECT current_setting('app.user_id', true)")
            .map_err(|e| e.to_string())?
            .unwrap_or_default();

        if locker != current_user {
            return Err(format!("Cell is locked by user '{}'", locker));
        }
    }

    Ok(())
}
