//! A sheet as an .xlsx file, and its calculations back from that file.
//!
//! The file holds a copy of the source data only to calculate with. Coming
//! back, that data must be as it was exported; then the formulas and inputs
//! are applied. See design/pg_sheet/xlsx.md.

use std::collections::{BTreeMap, HashMap, HashSet};

use pgrx::prelude::*;
use serde_json::{json, Map};
use sha2::{Digest, Sha256};
use xlsx_core::{
    column_letters, refs, Format, NamedValue, OutCell, ReadCell, Table, TableFile, Value, Workbook,
};

use crate::excel::UNIX_EPOCH_SERIAL;
use crate::excel_formula::{for_file, normalize};
use crate::formulas::{parse_expr, parse_formula, Expr};
use crate::ident;
use crate::names;
use crate::pivot_files::{self, Helper};
use crate::pivots::{self, By};
use crate::sheets::{self, Column, Sheet};
use crate::translate::Kind;
use crate::{cells, columns};
use crate::{chart_files, charts};

/// The document property that says which export a file is.
const PROPERTY: &str = "pgsheet_export";

/// Changed cells listed in an error.
const MAX_LISTED: usize = 20;

/// Rows per statement when recording an export.
const BATCH: usize = 10_000;

// =============================================================================
// Export
// =============================================================================

/// The sheet as an Excel file.
pub fn export_impl(name: &str) -> Result<Vec<u8>, String> {
    let sheet = Sheet::load(name)?;
    // Before the rows: a change in between then counts as made after the export
    let state = state_hash(name)?;
    let columns = export_order(&sheet)?;
    let rows = read_rows(name, &sheet, &columns)?;
    let table = TableFile::table_name(name);

    let order: Vec<&str> = columns.iter().map(|c| c.name.as_str()).collect();
    let excel = |formula: &str| -> Result<String, String> {
        for_file(&normalize(&parse_expr(formula)?)?, &table, &order)
    };
    let mut out_columns = Vec::new();
    for column in &columns {
        let formula = match &column.formula {
            // The other sheet is not in the file, and Excel has no
            // distributions nor models: only the results go
            Some(f) if values_only(f) => None,
            Some(f) => Some(excel(f).map_err(|e| {
                format!("Formula column '{}' cannot be exported: {e}", column.name)
            })?),
            None => None,
        };
        out_columns.push(xlsx_core::Column {
            name: column.name.clone(),
            format: format_of(&column.sql_type),
            hidden: column.name == "id",
            shaded: column.is_source,
            formula,
        });
    }
    // Hidden columns for pivots that group by a part of a date
    let helpers = pivot_files::helpers(name, &order)?;
    let mut helper_labels = Vec::new();
    for helper in &helpers {
        out_columns.push(xlsx_core::Column {
            name: helper.name.clone(),
            format: Format::General,
            hidden: true,
            shaded: false,
            formula: Some(helper.formula(&table)),
        });
        helper_labels.push(pivots::row_labels(name, &helper.column, Some(helper.by))?);
    }

    let export = new_uuid()?;
    let secret = new_uuid()?.to_string();
    let sources: Vec<usize> = (0..columns.len())
        .filter(|&i| columns[i].is_source)
        .collect();
    record_export(&export, name, &columns, &state, &helpers)?;
    for batch in rows.chunks(BATCH) {
        let mut hashes = Vec::with_capacity(batch.len() * sources.len());
        for row in batch {
            for &i in &sources {
                let value = &row.cells[i].value;
                let canonical = if is_time(&columns[i].sql_type) {
                    canonical_time(value)
                } else {
                    canonical(value)
                };
                hashes.push(cell_hash(&secret, row.key, &columns[i].name, &canonical));
            }
        }
        let keys: Vec<pgrx::Uuid> = batch.iter().map(|r| r.key).collect();
        Spi::run_with_args(
            "INSERT INTO pgsheet._export_rows (export_id, row_key, cell_hashes)
             SELECT $1, k, ($3::bigint[])[(i - 1) * $4 + 1 : i * $4]
             FROM unnest($2::uuid[]) WITH ORDINALITY u(k, i)",
            &[
                export.into(),
                keys.into(),
                hashes.into(),
                (sources.len() as i64).into(),
            ],
        )
        .map_err(|e| e.to_string())?;
    }

    let mut out_rows = Vec::with_capacity(rows.len());
    for row in rows {
        let mut cells = Vec::with_capacity(columns.len());
        for ((cell, column), out) in row.cells.into_iter().zip(&columns).zip(&out_columns) {
            let formula = match &cell.formula {
                Some(f) => Some(excel(f).map_err(|e| {
                    format!(
                        "The formula of row {}, column '{}' cannot be exported: {e}",
                        row.key, column.name
                    )
                })?),
                None => out.formula.clone(),
            };
            let value = match cell.value {
                Value::Empty if formula.is_some() => Value::Error("#VALUE!".to_string()),
                value => value,
            };
            cells.push(OutCell { value, formula });
        }
        for (labels, out) in helper_labels.iter().zip(&out_columns[columns.len()..]) {
            let label = labels.get(row.key.as_bytes()).cloned().flatten();
            cells.push(OutCell {
                value: Value::Text(label.unwrap_or_default()),
                formula: out.formula.clone(),
            });
        }
        out_rows.push(cells);
    }
    let mut values = Vec::new();
    for named in names::used_by(name)? {
        if let Some(named) = names::find(&named)? {
            values.push(NamedValue {
                value: names::file_value(&named)?,
                format: format_of(&named.sql_type),
                name: named.name,
            });
        }
    }
    let file_columns: Vec<String> = out_columns.iter().map(|c| c.name.clone()).collect();
    let mut pivots_out = Vec::new();
    for (pivot, definition) in pivots::of_sheet(name)? {
        let made = pivot_files::to_file(&pivot, &sheet, &definition, &file_columns, &helpers);
        pivots_out.extend(made.map_err(|e| format!("Pivot '{pivot}' cannot be exported: {e}"))?);
    }
    let pivot_names: Vec<String> = pivots_out.iter().map(|p| p.name.clone()).collect();
    let mut charts_out = Vec::new();
    for (chart, definition) in charts::of_sheet(name)? {
        let made =
            chart_files::to_file(&chart, &definition, &file_columns, &out_rows, &pivot_names)
                .map_err(|e| format!("Chart '{chart}' cannot be exported: {e}"))?;
        match made {
            Some(made) => charts_out.push(made),
            None => pgrx::warning!("Chart '{chart}' is left out: its pivot is not in the file"),
        }
    }
    xlsx_core::write(&TableFile {
        name: name.to_string(),
        columns: out_columns,
        rows: out_rows,
        names: values,
        pivots: pivots_out,
        charts: charts_out,
        property: (PROPERTY.to_string(), format!("{export}:{secret}")),
    })
}

fn format_of(sql_type: &str) -> Format {
    match Kind::of_type(sql_type) {
        Kind::Date => Format::Date,
        Kind::Timestamp => Format::DateTime,
        _ => Format::General,
    }
}

/// A formula column that goes to a file as its results: it uses other sheets,
/// distributions (pg_prob) or predictions (pg_augur), which Excel lacks.
fn values_only(formula: &str) -> bool {
    parse_formula(formula).is_ok_and(|p| {
        p.areas.iter().any(|a| a.sheet.is_some())
            || p.functions.iter().any(|f| {
                let f = f.to_uppercase();
                f.starts_with("SIM.") || f == "PREDICT" || f == "PREDICT.PROBA"
            })
    })
}

fn new_uuid() -> Result<pgrx::Uuid, String> {
    Spi::get_one::<pgrx::Uuid>("SELECT pg_catalog.gen_random_uuid()")
        .map_err(|e| e.to_string())?
        .ok_or_else(|| "Failed to generate a uuid".to_string())
}

fn record_export(
    id: &pgrx::Uuid,
    sheet: &str,
    columns: &[&Column],
    state: &str,
    helpers: &[Helper],
) -> Result<(), String> {
    let helpers: serde_json::Value = helpers
        .iter()
        .map(|h| (h.name.clone(), json!([h.column, h.by.word()])))
        .collect::<Map<String, serde_json::Value>>()
        .into();
    let names = |source: bool| -> Vec<String> {
        let wanted = columns.iter().filter(|c| c.is_source == source);
        wanted.map(|c| c.name.clone()).collect()
    };
    Spi::run_with_args(
        "INSERT INTO pgsheet._exports
             (id, sheet_name, source_columns, other_columns, state_hash, time_zone, helper_columns)
         VALUES ($1, $2, $3, $4, $5, current_setting('TimeZone'), $6)",
        &[
            (*id).into(),
            sheet.into(),
            names(true).into(),
            names(false).into(),
            state.into(),
            pgrx::JsonB(helpers).into(),
        ],
    )
    .map_err(|e| e.to_string())
}

/// Forget exports, so that their files can no longer be re-imported.
pub fn expire_impl(name: &str, older_than: &str) -> Result<i64, String> {
    crate::governance::require_owner(name)?;
    Spi::get_one_with_args::<i64>(
        "WITH deleted AS (
             DELETE FROM pgsheet._exports
             WHERE sheet_name = $1 AND created_at <= now() - $2::interval RETURNING 1
         ) SELECT count(*) FROM deleted",
        &[name.into(), older_than.into()],
    )
    .map(Option::unwrap_or_default)
    .map_err(|e| e.to_string())
}

/// `id`, the other source columns as in their table, then the sheet's own.
fn export_order(sheet: &Sheet) -> Result<Vec<&Column>, String> {
    let positions = sheet.source_order()?;
    let mut columns: Vec<&Column> = sheet.columns.iter().collect();
    columns.sort_by_key(|c| {
        let position = positions.iter().position(|p| *p == c.name);
        (
            c.name != "id",
            !c.is_source,
            position.unwrap_or(usize::MAX),
            c.formula.is_some(),
            c.name.clone(),
        )
    });
    Ok(columns)
}

/// Covers everything a re-import can change.
fn state_hash(name: &str) -> Result<String, String> {
    let names = names::used_by(name)?;
    Spi::get_one_with_args::<String>(
        &format!(
            "SELECT md5(
                 COALESCE((SELECT jsonb_agg(jsonb_build_array(col_name, col_type, formula_expr)
                                            ORDER BY col_name COLLATE \"C\")::text
                           FROM pgsheet._columns
                           WHERE sheet_name = $1 AND NOT is_source), '')
                 || COALESCE((SELECT string_agg(
                                  md5(jsonb_build_array(entity_id, col_name, value, formula)::text),
                                  '' ORDER BY entity_id, col_name COLLATE \"C\")
                              FROM {}), '')
                 || COALESCE((SELECT jsonb_agg(jsonb_build_array(n.name, value, value_type)
                                               ORDER BY n.name COLLATE \"C\")::text
                              FROM pgsheet._names n WHERE n.name = ANY($2)), '')
                 || COALESCE((SELECT jsonb_agg(jsonb_build_array(p.name, definition)
                                               ORDER BY p.name COLLATE \"C\")::text
                              FROM pgsheet._pivots p WHERE p.sheet_name = $1), '')
                 || COALESCE((SELECT jsonb_agg(jsonb_build_array(c.name, definition)
                                               ORDER BY c.name COLLATE \"C\")::text
                              FROM pgsheet._charts c WHERE c.sheet_name = $1), ''))",
            ident::overlay_table(name)
        ),
        &[name.into(), names.into()],
    )
    .map_err(|e| e.to_string())?
    .ok_or_else(|| "Failed to fingerprint the sheet".to_string())
}

pub struct Row {
    pub key: pgrx::Uuid,
    pub cells: Vec<Cell>,
}

#[derive(Default)]
pub struct Cell {
    pub value: Value,
    /// Of this cell only; not set in a formula column.
    pub formula: Option<String>,
}

/// Every row with the values a file would hold.
pub fn read_rows(name: &str, sheet: &Sheet, columns: &[&Column]) -> Result<Vec<Row>, String> {
    let (query, types) = sheet.query()?;
    let mut select = vec!["v.\"id\"".to_string()];
    for column in columns {
        let sql_type = match types.iter().find(|(n, _)| *n == column.name) {
            Some((_, sql_type)) => sql_type,
            None => column.sql_type.as_str(),
        };
        let reference = format!("v.{}", ident::quote_ident(&column.name));
        select.push(match Kind::of_type(sql_type) {
            // The mean the app shows: the same runs and draws of the row
            Kind::Dist => format!(
                "'n' || pgsheet._sim('mean', {reference}::text, {}, {}, NULL, NULL)",
                sheet.runs,
                crate::simulation::row_key_sql(name, "v.\"id\"")
            ),
            _ => cell_text(&reference, sql_type),
        });
    }
    // In the same statement, so that values and formulas belong together
    select.push(format!(
        "(SELECT jsonb_object_agg(o.col_name, o.formula)::text FROM {} o
          WHERE o.entity_id = v.\"id\" AND o.formula IS NOT NULL)",
        ident::overlay_table(name)
    ));
    let sql = format!("SELECT {} FROM ({query}) v ORDER BY 1", select.join(", "));

    Spi::connect(|client| {
        let mut rows: Vec<Row> = Vec::new();
        for row in client.select(&sql, None, &[]).map_err(|e| e.to_string())? {
            let text = |i: usize| row.get::<String>(i).map_err(|e| e.to_string());
            let key = row
                .get::<pgrx::Uuid>(1)
                .map_err(|e| e.to_string())?
                .ok_or("The source table has a row without an id")?;
            if rows.last().is_some_and(|r| r.key == key) {
                return Err(format!(
                    "The source table has more than one row with id {key}"
                ));
            }
            let formulas: Map<String, serde_json::Value> = text(columns.len() + 2)?
                .and_then(|t| serde_json::from_str(&t).ok())
                .unwrap_or_default();
            let mut cells = Vec::with_capacity(columns.len());
            for (i, column) in columns.iter().enumerate() {
                let own =
                    if column.formula.is_none() && !(column.is_source && sheet.source_readonly) {
                        formulas.get(&column.name).and_then(|f| f.as_str())
                    } else {
                        None
                    };
                cells.push(Cell {
                    value: text(i + 2)?
                        .map(|t| parse_cell_text(&t))
                        .unwrap_or_default(),
                    formula: own.map(str::to_string),
                });
            }
            rows.push(Row { key, cells });
        }
        Ok(rows)
    })
}

/// SQL for a value as text, after a letter for what it becomes in a file.
pub fn cell_text(reference: &str, sql_type: &str) -> String {
    // Excel's calendar is a day off before March 1900
    let serial = |value: &str| {
        format!(
            "CASE WHEN {value} >= DATE '1900-03-01' AND {value} < DATE '10000-01-01'
                  THEN 'n' || (EXTRACT(EPOCH FROM {value}) / 86400 + {UNIX_EPOCH_SERIAL})::float8
                  ELSE 't' || {value} END"
        )
    };
    match Kind::of_type(sql_type) {
        Kind::Number if sql_type == "money" => format!("'n' || {reference}::numeric"),
        Kind::Number => format!("'n' || {reference}"),
        Kind::Bool => format!("'b' || {reference}"),
        Kind::Date => serial(reference),
        // Editors keep times to the millisecond
        Kind::Timestamp => serial(&format!(
            "date_trunc('milliseconds', {reference}::timestamp)"
        )),
        Kind::Text | Kind::Unknown => format!("'t' || {reference}::text"),
        // Excel has no distributions: the mean
        Kind::Dist => format!(
            "'n' || pgsheet._sim('mean', {reference}::text, {}, '', NULL, NULL)",
            crate::translate::DEFAULT_RUNS
        ),
    }
}

pub fn parse_cell_text(text: &str) -> Value {
    let (kind, rest) = text.split_at(1);
    match kind {
        "n" => match rest.parse::<f64>() {
            // A whole number that Excel would round stays readable as text
            Ok(n) if n.is_finite() && !(n.abs() >= 1e15 && is_long_integer(rest)) => {
                Value::Number(digits_15(n))
            }
            _ => Value::Text(rest.to_string()),
        },
        "b" => Value::Bool(rest == "true"),
        _ if rest.is_empty() => Value::Empty,
        _ => Value::Text(rest.to_string()),
    }
}

/// What Excel keeps of a number. Programs save the digits beyond these in
/// different ways, so a file must not have them: its values would come back
/// changed.
pub fn digits_15(n: f64) -> f64 {
    format!("{n:.14e}").parse().unwrap_or(n)
}

/// More than 15 digits that matter, without a fraction or an exponent.
fn is_long_integer(number: &str) -> bool {
    let digits = number.trim_start_matches('-');
    digits.bytes().all(|b| b.is_ascii_digit()) && digits.trim_end_matches('0').len() > 15
}

/// A value as it is compared: equal if an editor only rewrote it.
pub fn canonical(value: &Value) -> String {
    match value {
        Value::Empty => String::new(),
        Value::Number(n) if *n == 0.0 => "n0".to_string(),
        Value::Number(n) => format!("n{:e}", digits_15(*n)),
        Value::Text(t) if t.is_empty() => String::new(),
        Value::Text(t) => format!("t{}", t.replace("\r\n", "\n").replace('\r', "\n")),
        Value::Bool(b) => format!("b{b}"),
        Value::Error(e) => format!("e{e}"),
    }
}

/// Like [`canonical`], for a date or a time. An editor may compute the day
/// number again, which changes its last digits.
fn canonical_time(value: &Value) -> String {
    match value {
        Value::Number(n) => format!("ms{}", (n * 86_400_000.0).round()),
        other => canonical(other),
    }
}

fn is_time(sql_type: &str) -> bool {
    matches!(Kind::of_type(sql_type), Kind::Date | Kind::Timestamp)
}

/// Fingerprint of a source cell. Anyone can read these in the database, so
/// they are keyed with a secret that only the file has.
fn cell_hash(secret: &str, key: pgrx::Uuid, column: &str, canonical: &str) -> i64 {
    let mut hash = Sha256::new();
    hash.update(secret.as_bytes());
    hash.update(key.as_bytes());
    hash.update((column.len() as u64).to_be_bytes());
    hash.update(column.as_bytes());
    hash.update(canonical.as_bytes());
    let digest = hash.finalize();
    i64::from_be_bytes(digest[..8].try_into().unwrap_or_default())
}

// =============================================================================
// Re-import
// =============================================================================

struct Export {
    /// Hidden columns for pivots, and what they stand for.
    helpers: HashMap<String, (String, By)>,
    id: pgrx::Uuid,
    secret: String,
    source_columns: Vec<String>,
    other_columns: Vec<String>,
    state: String,
    time_zone: String,
}

/// Apply a file's formulas and inputs to the sheet it was exported from.
pub fn reimport_impl(
    name: &str,
    bytes: &[u8],
    overwrite: bool,
) -> Result<serde_json::Value, String> {
    let book = xlsx_core::read(bytes)?;
    Sheet::load(name)?;
    let export = find_export(name, &book)?;
    let file = FileTable::find(&book, name)?;
    let rows = check_source(&file, &export)?;

    // Nobody else changes cells while the file is compared and applied
    Spi::run(&format!(
        "LOCK TABLE {} IN SHARE ROW EXCLUSIVE MODE",
        ident::overlay_table(name)
    ))
    .map_err(|e| e.to_string())?;
    if !overwrite && state_hash(name)? != export.state {
        return Err(format!(
            "Sheet '{name}' was changed after this file was exported. Export it again, \
             or pass overwrite => true to replace those changes"
        ));
    }
    for column in &export.other_columns {
        if file.position(column).is_none() {
            return Err(format!(
                "Column '{column}' is missing from the file. To rename or drop it, use \
                 pgsheet.rename_column or pgsheet.drop_column and export again"
            ));
        }
    }

    // Dates with a time zone mean what they meant when exported
    let zone = Spi::get_one::<String>("SELECT current_setting('TimeZone')")
        .map_err(|e| e.to_string())?
        .unwrap_or_default();
    set_time_zone(&export.time_zone)?;
    let values = apply_names(name, &file)?;
    let report = apply(name, &file, &rows, &export)?;
    let changed_pivots = apply_pivots(name, &book, &file, &export)?;
    let (changed_charts, left_out_charts) = apply_charts(name, &book, &file)?;
    set_time_zone(&zone)?;

    // The file and the sheet now agree, so it can be edited and imported again
    Spi::run_with_args(
        "UPDATE pgsheet._exports SET state_hash = $2, other_columns = $3 WHERE id = $1",
        &[
            export.id.into(),
            state_hash(name)?.into(),
            file.other_columns(&export).into(),
        ],
    )
    .map_err(|e| e.to_string())?;

    let mut report = report;
    report["names_changed"] = json!(values);
    report["pivots_changed"] = json!(changed_pivots);
    report["charts_changed"] = json!(changed_charts);
    report["charts_left_out"] = json!(left_out_charts);
    report["ignored"] = json!(file.ignored(&book));
    Ok(report)
}

fn set_time_zone(zone: &str) -> Result<(), String> {
    Spi::run_with_args("SELECT set_config('TimeZone', $1, true)", &[zone.into()])
        .map_err(|e| e.to_string())
}

/// Whether a file was made by `export_sheet`, here or in another database.
pub fn is_export(book: &Workbook) -> bool {
    book.properties.contains_key(PROPERTY)
}

/// The sheet that a file is an export of, if that export is known here.
pub fn known_export(book: &Workbook) -> Result<Option<String>, String> {
    let property = book
        .properties
        .get(PROPERTY)
        .and_then(|p| p.split_once(':'));
    let Some((id, _)) = property else {
        return Ok(None);
    };
    Spi::get_one_with_args::<String>(
        "SELECT max(sheet_name) FROM pgsheet._exports WHERE id::text = $1",
        &[id.into()],
    )
    .map_err(|e| e.to_string())
}

fn find_export(name: &str, book: &Workbook) -> Result<Export, String> {
    let property = book
        .properties
        .get(PROPERTY)
        .and_then(|p| p.split_once(':'));
    let Some((id, secret)) = property else {
        return Err(
            "This file is not an export of a sheet, or the program that saved it removed \
             the mark that says so"
                .to_string(),
        );
    };
    let found = Spi::connect(|client| {
        let mut table = client.select(
            "SELECT id, sheet_name, source_columns, other_columns, state_hash, time_zone, helper_columns
             FROM pgsheet._exports WHERE id::text = $1",
            None,
            &[id.into()],
        )?;
        let Some(row) = table.next() else {
            return Ok(None);
        };
        Ok::<_, pgrx::spi::Error>(row.get::<pgrx::Uuid>(1)?.map(|id| {
            let text = |i: usize| row.get::<String>(i).ok().flatten().unwrap_or_default();
            let list = |i: usize| row.get::<Vec<String>>(i).ok().flatten().unwrap_or_default();
            let export = Export {
                id,
                secret: secret.to_string(),
                source_columns: list(3),
                other_columns: list(4),
                state: text(5),
                time_zone: text(6),
                helpers: row
                    .get::<pgrx::JsonB>(7)
                    .ok()
                    .flatten()
                    .and_then(|h| serde_json::from_value(h.0).ok())
                    .unwrap_or_default(),
            };
            (text(2), export)
        }))
    })
    .map_err(|e| e.to_string())?;
    match found {
        None => Err("This export is not known here, or it has expired".to_string()),
        Some((sheet, _)) if sheet != name => Err(format!(
            "This file is an export of sheet '{sheet}', not '{name}'"
        )),
        Some((_, export)) => Ok(export),
    }
}

/// The exported table in the file that came back.
struct FileTable<'a> {
    sheet: usize,
    table: &'a Table,
    /// Column names, left to right.
    headers: Vec<String>,
    cells: HashMap<(usize, usize), &'a ReadCell>,
    names: Vec<FileName<'a>>,
    sheet_names: Vec<String>,
}

/// A named value of ours in the file.
struct FileName<'a> {
    name: String,
    /// Worksheet, row and column.
    place: (usize, usize, usize),
    cell: Option<&'a ReadCell>,
}

/// The names in the file that are known here and stand for one cell.
fn file_names(book: &Workbook) -> Result<Vec<FileName<'_>>, String> {
    let mut found = Vec::new();
    for defined in &book.names {
        let name = defined.name.to_lowercase();
        let Some((Some(sheet), row, column)) = refs::single_cell(&defined.text) else {
            continue;
        };
        let sheets = book.sheets.iter();
        let Some(index) = sheets.clone().position(|s| s.name == sheet) else {
            continue;
        };
        if names::find(&name)?.is_some() {
            let mut cells = book.sheets[index].cells.iter();
            found.push(FileName {
                name,
                place: (index, row, column),
                cell: cells.find(|c| (c.row, c.column) == (row, column)),
            });
        }
    }
    Ok(found)
}

impl<'a> FileTable<'a> {
    fn find(book: &'a Workbook, name: &str) -> Result<Self, String> {
        let wanted = TableFile::table_name(name);
        let tables: Vec<(usize, &Table)> = book
            .sheets
            .iter()
            .enumerate()
            .flat_map(|(i, s)| s.tables.iter().map(move |t| (i, t)))
            .collect();
        let (sheet, table) = match tables
            .iter()
            .find(|(_, t)| t.name.eq_ignore_ascii_case(&wanted))
        {
            Some(found) => *found,
            None if tables.len() == 1 => tables[0],
            None => return Err(format!("The file has no table '{wanted}'")),
        };
        let cells: HashMap<_, _> = book.sheets[sheet]
            .cells
            .iter()
            .filter(|c| {
                (table.first.0..=table.last.0).contains(&c.row)
                    && (table.first.1..=table.last.1).contains(&c.column)
            })
            .map(|c| ((c.row, c.column), c))
            .collect();

        let mut headers = Vec::new();
        let mut seen = HashSet::new();
        for column in table.first.1..=table.last.1 {
            let header = match cells.get(&(table.first.0, column)).map(|c| &c.value) {
                Some(Value::Text(t)) => t.replace("\r\n", "\n"),
                Some(Value::Number(n)) => n.to_string(),
                _ => String::new(),
            };
            if header.is_empty() || !seen.insert(header.to_lowercase()) {
                return Err(format!(
                    "Cell {} needs a column name that no other column has",
                    cell_name(table.first.0, column)
                ));
            }
            headers.push(header);
        }
        Ok(Self {
            sheet,
            table,
            headers,
            cells,
            names: file_names(book)?,
            sheet_names: book.sheets.iter().map(|s| s.name.clone()).collect(),
        })
    }

    /// Worksheet column of a header.
    fn position(&self, header: &str) -> Option<usize> {
        let index = self.headers.iter().position(|h| h == header)?;
        Some(self.table.first.1 + index)
    }

    fn other_columns(&self, export: &Export) -> Vec<String> {
        let others = self.headers.iter();
        others
            .filter(|h| !export.source_columns.contains(h) && !export.helpers.contains_key(*h))
            .cloned()
            .collect()
    }

    fn value(&self, row: usize, column: usize) -> &Value {
        self.cells
            .get(&(row, column))
            .map_or(&Value::Empty, |c| &c.value)
    }

    /// A cell's formula, unless it only stands for a value: LibreOffice saves
    /// TRUE as the formula TRUE().
    fn own_formula(&self, row: usize, column: usize) -> Option<&xlsx_core::Formula> {
        let formula = self.cells.get(&(row, column))?.formula.as_ref()?;
        let is_value = matches!(formula.text.as_str(), "TRUE()" | "FALSE()");
        (!is_value).then_some(formula)
    }

    /// A cell's formula in pg_sheet's notation, if it has one.
    fn formula(&self, row: usize, column: usize) -> Result<Option<(String, Expr)>, String> {
        let Some(formula) = self
            .cells
            .get(&(row, column))
            .and_then(|c| c.formula.as_ref())
        else {
            return Ok(None);
        };
        self.convert(formula, row, column).map(Some)
    }

    fn convert(
        &self,
        formula: &xlsx_core::Formula,
        row: usize,
        column: usize,
    ) -> Result<(String, Expr), String> {
        let at = |c: usize| {
            let index = c.checked_sub(self.table.first.1)?;
            self.headers.get(index).cloned()
        };
        let named = |name: &str| {
            let name = name.replace("\r\n", "\n").to_lowercase();
            let mut headers = self.headers.iter();
            headers.find(|h| h.to_lowercase() == name).cloned()
        };
        let context = refs::Context {
            table: &self.table.name,
            row,
            column,
            at: &at,
            named: &named,
            whole: &|whole| self.whole(whole),
            outside: &|outside| self.named_value(outside),
        };
        refs::to_columns(formula, &context)
            .and_then(|text| {
                let expr = normalize(&parse_expr(&text)?)?;
                Ok((text, expr))
            })
            .map_err(|e| {
                format!(
                    "Cell {}: the formula cannot be used: {e}",
                    cell_name(row, column)
                )
            })
    }

    /// Whether a pivot table is over this table.
    /// The column of the table that a chart's reference is, such as
    /// `deals!$C$2:$C$9`, with or without its header.
    fn column_at(&self, text: &str) -> Result<String, String> {
        let not_whole = || "its data is not a whole column of the table".to_string();
        let (sheet, first, last) = xlsx_core::chart::range(text).ok_or_else(not_whole)?;
        let (top, left) = self.table.first;
        let (bottom, right) = self.table.last;
        let on_table = sheet.is_none_or(|s| s == self.sheet_names[self.sheet]);
        let fits = on_table
            && first.1 == last.1
            && (left..=right).contains(&first.1)
            && (first.0 == top || first.0 == top + 1)
            && last.0 >= bottom;
        match fits {
            true => self
                .headers
                .get(first.1 - left)
                .cloned()
                .ok_or_else(not_whole),
            false => Err(not_whole()),
        }
    }

    fn is_source(&self, pivot: &xlsx_core::pivot::ReadPivot) -> bool {
        match (&pivot.source.name, &pivot.source.range, &pivot.source.sheet) {
            (Some(name), _, _) => name.eq_ignore_ascii_case(&self.table.name),
            (None, Some((first, _)), Some(sheet)) => {
                *sheet == self.sheet_names[self.sheet] && *first == self.table.first
            }
            _ => false,
        }
    }

    /// The named value that a formula uses, by its name or its cell.
    fn named_value(&self, outside: &refs::Outside) -> Result<String, String> {
        let found = match outside {
            refs::Outside::Name { name, .. } => {
                let name = name.to_lowercase();
                self.names.iter().find(|n| n.name == name)
            }
            refs::Outside::Cell { sheet, row, column } => self.names.iter().find(|n| {
                let same = sheet.as_ref() == Some(&self.sheet_names[n.place.0]);
                same && (n.place.1, n.place.2) == (*row, *column)
            }),
        };
        match (found, outside) {
            (Some(found), _) => Ok(format!("${}", found.name)),
            (None, refs::Outside::Name { name, .. }) => Err(format!(
                "which is not known here; make it first with pgsheet.set_name('{name}', ...)"
            )),
            (None, refs::Outside::Cell { .. }) => Err(
                "which is not in its own row of the table. For a single value, make a name \
                 with pgsheet.set_name and use that"
                    .to_string(),
            ),
        }
    }

    /// Whole columns of the table that a formula refers to.
    fn whole(&self, whole: &refs::Whole) -> Result<refs::Area, String> {
        let columns = match whole {
            refs::Whole::Table {
                table: Some(table), ..
            } => {
                return Err(format!(
                    "it uses table {table}, which is not part of this sheet. Formulas over \
                     other sheets can be made in pg_sheet itself"
                ))
            }
            refs::Whole::Table { columns, .. } => named_columns(&self.headers, columns)?,
            refs::Whole::Cells { sheet: Some(_), .. } => {
                return Err("it is on another worksheet".to_string())
            }
            refs::Whole::Cells {
                rows,
                columns: (first, last),
                ..
            } => {
                let (header, end) = (self.table.first.0, self.table.last.0);
                let all_rows = rows
                    .is_none_or(|(from, to)| (from == header || from == header + 1) && to == end);
                let left = self.table.first.1;
                let index = |column: usize| column.checked_sub(left);
                match (index(*first), index(*last)) {
                    (Some(a), Some(b)) if all_rows && b < self.headers.len() => {
                        self.headers[a..=b].to_vec()
                    }
                    _ => return Err("it does not cover all rows of the table".to_string()),
                }
            }
        };
        Ok(refs::Area {
            table: None,
            columns,
        })
    }

    /// What is in the file but has no place in the sheet.
    fn ignored(&self, book: &Workbook) -> Vec<String> {
        let mut ignored = Vec::new();
        for (i, sheet) in book.sheets.iter().enumerate() {
            // The worksheets that export made for the named values and pivots
            if i != self.sheet && self.names.iter().any(|n| n.place.0 == i) {
                continue;
            }
            if i != self.sheet && sheet.pivots.iter().any(|p| self.is_source(p)) {
                continue;
            }
            let outside = if i == self.sheet {
                sheet.cells.len() - self.cells.len()
            } else {
                sheet.cells.len()
            };
            if outside > 0 {
                ignored.push(format!(
                    "{outside} cell(s) outside the table on worksheet '{}'",
                    sheet.name
                ));
            }
            if sheet.has_drawing {
                ignored.push(format!("pictures or shapes on worksheet '{}'", sheet.name));
            }
        }
        ignored
    }
}

/// The names that a table reference means, given all names in order.
pub fn named_columns(all: &[String], wanted: &refs::Columns) -> Result<Vec<String>, String> {
    let position = |name: &str| {
        let lower = name.replace("\r\n", "\n").to_lowercase();
        let found = all.iter().position(|h| h.to_lowercase() == lower);
        found.ok_or_else(|| format!("it uses the unknown column {name}"))
    };
    Ok(match wanted {
        refs::Columns::All => all.to_vec(),
        refs::Columns::List(names) => {
            let found: Result<Vec<usize>, String> = names.iter().map(|n| position(n)).collect();
            found?.into_iter().map(|i| all[i].clone()).collect()
        }
        refs::Columns::Span(first, last) => {
            let (a, b) = (position(first)?, position(last)?);
            all[a.min(b)..=a.max(b)].to_vec()
        }
    })
}

pub fn cell_name(row: usize, column: usize) -> String {
    format!("{}{}", column_letters(column), row + 1)
}

/// Check that the source data is as it was exported. Returns the worksheet row
/// of each key.
fn check_source(file: &FileTable, export: &Export) -> Result<BTreeMap<[u8; 16], usize>, String> {
    let mut differences: Vec<String> = Vec::new();
    let mut count = 0;
    let mut differs = |text: String| {
        count += 1;
        if differences.len() < MAX_LISTED {
            differences.push(text);
        }
    };

    let mut sources = Vec::new();
    for name in &export.source_columns {
        match file.position(name) {
            Some(column) => sources.push((name, column)),
            None => differs(format!("column '{name}' is missing or renamed")),
        }
    }
    let key_column = file.position("id");
    let mut expected = exported_rows(export)?;
    let mut rows = BTreeMap::new();
    if let (Some(key_column), true) = (key_column, sources.len() == export.source_columns.len()) {
        let filled: std::collections::BTreeSet<usize> = file
            .cells
            .values()
            .filter(|c| c.row > file.table.first.0)
            .map(|c| c.row)
            .collect();
        for row in filled {
            let key = match file.value(row, key_column) {
                Value::Text(t) => parse_uuid(t),
                _ => None,
            };
            let Some(hashes) = key.and_then(|k| expected.remove(&k)) else {
                differs(if key.is_some_and(|k| rows.contains_key(&k)) {
                    format!("row {} is a copy of another row", row + 1)
                } else {
                    format!("row {} was added", row + 1)
                });
                continue;
            };
            let key = key.unwrap_or_default();
            rows.insert(key, row);
            for ((name, column), hash) in sources.iter().zip(hashes) {
                let value = file.value(row, *column);
                // Either notation: the column's type may be another by now
                let same = |canonical: String| {
                    cell_hash(
                        &export.secret,
                        pgrx::Uuid::from_bytes(key),
                        name,
                        &canonical,
                    ) == hash
                };
                if file.own_formula(row, *column).is_some() {
                    differs(format!(
                        "{} ('{name}') is now a formula",
                        cell_name(row, *column)
                    ));
                } else if !same(canonical(value)) && !same(canonical_time(value)) {
                    differs(format!(
                        "{} ('{name}') is now {}",
                        cell_name(row, *column),
                        shown(value)
                    ));
                }
            }
        }
        let mut missing: Vec<_> = expected.into_keys().collect();
        missing.sort_unstable();
        for key in missing {
            differs(format!(
                "the row with id {} was removed",
                pgrx::Uuid::from_bytes(key)
            ));
        }
    }
    if count == 0 {
        return Ok(rows);
    }
    let more = match count - differences.len() {
        0 => String::new(),
        n => format!("; and {n} more"),
    };
    Err(format!(
        "The raw data was changed in the file, which is not allowed: {}{more}",
        differences.join("; ")
    ))
}

pub fn shown(value: &Value) -> String {
    match value {
        Value::Empty => "empty".to_string(),
        Value::Number(n) => n.to_string(),
        Value::Bool(b) => b.to_string().to_uppercase(),
        Value::Error(e) => e.clone(),
        Value::Text(t) => {
            let short: String = t.chars().take(40).collect();
            let dots = if short.len() < t.len() { "…" } else { "" };
            format!("'{short}{dots}'")
        }
    }
}

pub fn parse_uuid(text: &str) -> Option<[u8; 16]> {
    let hex: Vec<u8> = text.trim().bytes().filter(|b| *b != b'-').collect();
    if hex.len() != 32 {
        return None;
    }
    let mut bytes = [0; 16];
    for (i, pair) in hex.chunks(2).enumerate() {
        bytes[i] = u8::from_str_radix(std::str::from_utf8(pair).ok()?, 16).ok()?;
    }
    Some(bytes)
}

fn exported_rows(export: &Export) -> Result<HashMap<[u8; 16], Vec<i64>>, String> {
    Spi::connect(|client| {
        let mut rows = HashMap::new();
        let table = client.select(
            "SELECT row_key, cell_hashes FROM pgsheet._export_rows WHERE export_id = $1",
            None,
            &[export.id.into()],
        )?;
        for row in table {
            if let (Some(key), Some(hashes)) = (row.get::<pgrx::Uuid>(1)?, row.get(2)?) {
                rows.insert(*key.as_bytes(), hashes);
            }
        }
        Ok::<_, pgrx::spi::Error>(rows)
    })
    .map_err(|e| e.to_string())
}

/// Take over the pivots that were changed or made in the file. One that is
/// not in the file stays.
fn apply_pivots(
    sheet: &str,
    book: &Workbook,
    file: &FileTable,
    export: &Export,
) -> Result<Vec<String>, String> {
    let ours: HashMap<String, pivots::Definition> = pivots::of_sheet(sheet)?.into_iter().collect();
    let column_of = |name: &str| -> Option<(String, Option<By>)> {
        if let Some((column, by)) = export.helpers.get(name) {
            return Some((column.clone(), Some(*by)));
        }
        let lower = name.to_lowercase();
        let found = file.headers.iter().find(|h| h.to_lowercase() == lower)?;
        Some((found.clone(), None))
    };
    let mut changed = Vec::new();
    for found in book.sheets.iter().flat_map(|s| &s.pivots) {
        if !file.is_source(found) {
            continue;
        }
        let (mut definition, _) = pivot_files::from_file(found, sheet, &column_of)?;
        pivot_files::without_gone(&mut definition, sheet)?;
        let same = ours.get(&found.name).is_some_and(|old| {
            let mut old = old.clone();
            pivot_files::without_gone(&mut old, sheet).is_ok()
                && pivot_files::same_definition(&old, &definition)
        });
        if !same {
            pivots::put(&found.name, sheet, &definition)
                .map_err(|e| format!("Pivot '{}' in the file cannot be used: {e}", found.name))?;
            changed.push(found.name.clone());
        }
    }
    Ok(changed)
}

/// Take over the charts that were changed or made in the file. One that is
/// not in the file stays. Charts that cannot be used are listed with why.
fn apply_charts(
    sheet: &str,
    book: &Workbook,
    file: &FileTable,
) -> Result<(Vec<String>, Vec<serde_json::Value>), String> {
    let ours: HashMap<String, charts::Definition> = charts::of_sheet(sheet)?.into_iter().collect();
    let mut taken: HashSet<String> = charts::all()?.into_iter().map(|c| c.0).collect();
    let pivots: Vec<String> = pivots::of_sheet(sheet)?.into_iter().map(|p| p.0).collect();
    let column_at = |text: &str| file.column_at(text).map(|c| (sheet.to_string(), c));
    let pivot_of = |_: &str, table: &str| {
        pivots
            .iter()
            .any(|p| p == table)
            .then(|| (table.to_string(), sheet.to_string()))
    };
    let (mut changed, mut left_out) = (Vec::new(), Vec::new());
    for worksheet in &book.sheets {
        for chart in &worksheet.charts {
            let found = chart_files::from_file(chart, &column_at, &pivot_of);
            let found = match found {
                Ok(found) => found,
                Err(why) => {
                    left_out.push(json!({ "name": chart.name, "notes": [why] }));
                    continue;
                }
            };
            // One of ours keeps its name; a new one gets a name of its own
            let name = if ours.contains_key(&chart.name) {
                chart.name.clone()
            } else {
                let wanted = chart_files::wanted_name(chart, &worksheet.name);
                let mut name = wanted.clone();
                let mut number = 2;
                while taken.contains(&name) {
                    name = format!("{wanted} {number}");
                    number += 1;
                }
                name
            };
            taken.insert(name.clone());
            if ours.get(&name) == Some(&found.definition) {
                continue;
            }
            match charts::put(&name, sheet, &found.definition) {
                Ok(()) => changed.push(name),
                Err(why) => left_out.push(json!({ "name": chart.name, "notes": [why] })),
            }
        }
    }
    Ok((changed, left_out))
}

/// Take over the named values that were changed in the file.
fn apply_names(sheet: &str, file: &FileTable) -> Result<Vec<String>, String> {
    let used = names::used_by(sheet)?;
    let mut changed = Vec::new();
    for found in file.names.iter().filter(|n| used.contains(&n.name)) {
        let Some(named) = names::find(&found.name)? else {
            continue;
        };
        let value = found.cell.map_or(&Value::Empty, |c| &c.value);
        let ours = names::file_value(&named)?;
        let same = match is_time(&named.sql_type) {
            true => canonical_time(&ours) == canonical_time(value),
            false => canonical(&ours) == canonical(value),
        };
        if same || changed.contains(&found.name) {
            continue;
        }
        input_text(value, &named.sql_type)
            .and_then(|text| text.ok_or_else(|| "it is empty".to_string()))
            .and_then(|text| names::set(&named.name, &text, None))
            .map_err(|e| {
                let cell = cell_name(found.place.1, found.place.2);
                format!("Cell {cell}, named value '{}': {e}", named.name)
            })?;
        changed.push(found.name.clone());
    }
    Ok(changed)
}

/// Apply formulas first, then inputs.
fn apply(
    name: &str,
    file: &FileTable,
    rows: &BTreeMap<[u8; 16], usize>,
    export: &Export,
) -> Result<serde_json::Value, String> {
    let sheet = Sheet::load(name)?;
    let mut formulas_changed = Vec::new();
    let mut columns_added = Vec::new();
    let mut inputs = Vec::new();

    for header in file.other_columns(export) {
        let Some(position) = file.position(&header) else {
            continue;
        };
        let existing = sheet.column(&header).ok();
        match existing.map(|c| (c, c.formula.as_deref())) {
            Some((column, _)) if column.is_source => {
                return Err(format!(
                    "The file has its own column '{header}', but the source table has one \
                     with that name now. Rename it in the file"
                ));
            }
            Some((_, Some(stored))) => {
                let formula = column_formula(file, rows, position)?;
                // No cell to hold it, or a formula that was not in the file
                if formula.is_none() && (rows.is_empty() || values_only(stored)) {
                    continue;
                }
                let Some((text, expr)) = formula else {
                    return Err(format!(
                        "Column '{header}' is calculated in the sheet, but has no formula \
                         in the file"
                    ));
                };
                if parse_expr(stored).and_then(|e| normalize(&e)) != Ok(expr) {
                    columns::put_formula(name, &header, &text)?;
                    formulas_changed.push(header);
                }
            }
            Some((_, None)) => inputs.push((header, position)),
            None => {
                let all_formulas = !rows.is_empty()
                    && rows
                        .values()
                        .all(|row| file.own_formula(*row, position).is_some());
                let formula = if all_formulas || rows.is_empty() {
                    column_formula(file, rows, position)?
                } else {
                    None
                };
                match formula {
                    Some((text, _)) => columns::put_formula(name, &header, &text)?,
                    None => {
                        columns::put_input(name, &header, input_type(file, rows, position))?;
                        inputs.push((header.clone(), position));
                    }
                }
                columns_added.push(header);
            }
        }
    }
    if !formulas_changed.is_empty() || !columns_added.is_empty() {
        sheets::rebuild_merged_view(name)?;
    }

    let (changed, skipped) = apply_inputs(name, file, rows, &inputs)?;
    if changed > 0 || !formulas_changed.is_empty() {
        cells::recalculate_cells(name)?;
    }
    Ok(json!({
        "formulas_changed": formulas_changed,
        "columns_added": columns_added,
        "cells_changed": changed,
        "rows_skipped": skipped,
    }))
}

/// The one formula of a calculated column.
fn column_formula(
    file: &FileTable,
    rows: &BTreeMap<[u8; 16], usize>,
    column: usize,
) -> Result<Option<(String, Expr)>, String> {
    if rows.is_empty() {
        let formula = file.table.formulas.get(column - file.table.first.1);
        let row = file.table.first.0 + 1;
        return match formula.and_then(Option::as_ref) {
            Some(text) => {
                let formula = xlsx_core::Formula {
                    text: text.clone(),
                    written_for: (row, column),
                };
                file.convert(&formula, row, column).map(Some)
            }
            None => Ok(None),
        };
    }

    // The most common one, so that the error names the odd cell out
    let mut found: Vec<(String, Expr, usize)> = Vec::new();
    let mut cells = Vec::new();
    let mut in_order: Vec<usize> = rows.values().copied().collect();
    in_order.sort_unstable();
    for row in in_order {
        let index = match file.formula(row, column)? {
            None => None,
            Some((text, expr)) => Some(match found.iter().position(|(_, e, _)| *e == expr) {
                Some(i) => {
                    found[i].2 += 1;
                    i
                }
                None => {
                    if found.len() > MAX_LISTED {
                        return Err(format!(
                            "Column '{}' has a different formula in many cells; a calculated \
                             column needs one formula",
                            file.headers[column - file.table.first.1]
                        ));
                    }
                    found.push((text, expr, 1));
                    found.len() - 1
                }
            }),
        };
        cells.push((row, index));
    }
    let Some(common) = (0..found.len()).max_by_key(|&i| (found[i].2, usize::MAX - i)) else {
        return Ok(None);
    };
    if let Some((row, index)) = cells.iter().find(|(_, i)| *i != Some(common)) {
        return Err(format!(
            "Cell {}: column '{}' is calculated, but this cell has {}. Use one formula for \
             the whole column",
            cell_name(*row, column),
            file.headers[column - file.table.first.1],
            if index.is_some() {
                "another formula"
            } else {
                "no formula"
            }
        ));
    }
    let (text, expr, _) = found.swap_remove(common);
    Ok(Some((text, expr)))
}

/// Type for a new input column, from what its cells hold.
fn input_type(file: &FileTable, rows: &BTreeMap<[u8; 16], usize>, column: usize) -> &'static str {
    let mut found: Option<&str> = None;
    for row in rows.values() {
        let Some(cell) = file.cells.get(&(*row, column)) else {
            continue;
        };
        let this = match &cell.value {
            Value::Empty | Value::Error(_) => continue,
            Value::Number(n) if cell.is_date && n.fract() == 0.0 => "date",
            Value::Number(_) if cell.is_date => "timestamp",
            Value::Number(_) => "numeric",
            Value::Bool(_) => "boolean",
            Value::Text(_) => "text",
        };
        found = match (found, this) {
            (None, this) => Some(this),
            (Some(a), b) if a == b => found,
            (Some("date"), "timestamp") | (Some("timestamp"), "date") => Some("timestamp"),
            _ => return "text",
        };
    }
    found.unwrap_or("text")
}

/// Write the input cells that differ. Returns how many, and how many rows of
/// the file no longer exist in the source.
fn apply_inputs(
    name: &str,
    file: &FileTable,
    rows: &BTreeMap<[u8; 16], usize>,
    inputs: &[(String, usize)],
) -> Result<(usize, usize), String> {
    let sheet = Sheet::load(name)?;
    let mut columns = Vec::new();
    for (header, _) in inputs {
        columns.push(sheet.column(header)?);
    }
    let live = read_rows(name, &sheet, &columns)?;
    let skipped = rows.len()
        - live
            .iter()
            .filter(|r| rows.contains_key(r.key.as_bytes()))
            .count();

    let mut values = Vec::new();
    let mut formulas = Vec::new();
    for current in &live {
        let Some(&row) = rows.get(current.key.as_bytes()) else {
            continue; // added to the source after the export
        };
        for ((cell, column), (_, position)) in current.cells.iter().zip(&columns).zip(inputs) {
            let formula = match file.own_formula(row, *position) {
                Some(_) => file.formula(row, *position)?,
                None => None,
            };
            let value = file.value(row, *position);
            let same = match (&cell.formula, &formula) {
                (Some(ours), Some((_, theirs))) => {
                    parse_expr(ours).and_then(|e| normalize(&e)).as_ref() == Ok(theirs)
                }
                (None, None) if is_time(&column.sql_type) => {
                    canonical_time(&cell.value) == canonical_time(value)
                }
                (None, None) => canonical(&cell.value) == canonical(value),
                _ => false,
            };
            if same {
                continue;
            }
            match formula {
                Some((text, _)) => formulas.push((current.key, *column, (row, *position), text)),
                None => values.push((current.key, *column, (row, *position), value)),
            }
        }
    }

    let changed = values.len() + formulas.len();
    for (key, column, (row, position), value) in values {
        input_text(value, &column.sql_type)
            .and_then(|text| match text {
                Some(text) => cells::set_value_impl(name, key, &column.name, &text),
                None => cells::clear_cell_impl(name, key, &column.name),
            })
            .map_err(|e| format!("Cell {}: {e}", cell_name(row, position)))?;
    }
    // After the values, which they may use
    for (key, column, (row, position), formula) in formulas {
        cells::set_formula_impl(name, key, &column.name, &formula)
            .and_then(
                |result| match result.0.get("reason").and_then(|r| r.as_str()) {
                    Some(reason) => Err(format!("the formula cannot be used: {reason}")),
                    None => Ok(()),
                },
            )
            .map_err(|e| format!("Cell {}: {e}", cell_name(row, position)))?;
    }
    Ok((changed, skipped))
}

/// A cell from the file as input for a column. `None` is an empty cell.
fn input_text(value: &Value, sql_type: &str) -> Result<Option<String>, String> {
    let kind = Kind::of_type(sql_type);
    let is_date = matches!(kind, Kind::Date | Kind::Timestamp);
    Ok(match value {
        Value::Empty => None,
        Value::Error(e) => return Err(format!("{e} cannot be stored as a value")),
        Value::Bool(b) if kind == Kind::Text => Some(b.to_string().to_uppercase()),
        Value::Bool(b) if kind == Kind::Bool => Some(b.to_string()),
        Value::Bool(_) => return Err("TRUE/FALSE does not fit this column".to_string()),
        Value::Number(n) if is_date => Some(date_text(*n, sql_type, kind)?),
        Value::Number(n) => Some(n.to_string()),
        Value::Text(t) if t.is_empty() => None,
        // 1/2/2026 would depend on the server's settings
        Value::Text(t) if is_date && !starts_with_iso_date(t) => {
            return Err(format!("'{t}' is text, not a date"))
        }
        Value::Text(t) => Some(t.clone()),
    })
}

pub fn starts_with_iso_date(text: &str) -> bool {
    let bytes = text.trim().as_bytes();
    let digits = |range: std::ops::Range<usize>| {
        bytes
            .get(range)
            .is_some_and(|b| b.iter().all(u8::is_ascii_digit))
    };
    digits(0..4)
        && bytes.get(4) == Some(&b'-')
        && digits(5..7)
        && bytes.get(7) == Some(&b'-')
        && digits(8..10)
}

/// Excel's day number as a date or a time. Seconds are exact to a millisecond.
pub fn date_text(serial: f64, sql_type: &str, kind: Kind) -> Result<String, String> {
    if !(0.0..2_958_466.0).contains(&serial) {
        return Err(format!("{serial} is not a date"));
    }
    let time = "TIMESTAMP '1899-12-30' + round($1 * 86400000)::bigint * INTERVAL '1 millisecond'";
    let sql = match kind {
        Kind::Date if serial.fract() != 0.0 => {
            return Err("it has a time, but the column holds dates".to_string())
        }
        Kind::Date => "SELECT to_char(DATE '1899-12-30' + $1::int, 'YYYY-MM-DD')".to_string(),
        // With its zone, or it would mean another time to a reader elsewhere
        _ if sql_type == "timestamptz" => format!(
            "SELECT to_char(({time})::timestamptz AT TIME ZONE 'UTC',
                            'YYYY-MM-DD HH24:MI:SS.MS') || '+00'"
        ),
        _ => format!("SELECT to_char({time}, 'YYYY-MM-DD HH24:MI:SS.MS')"),
    };
    Spi::get_one_with_args::<String>(&sql, &[serial.into()])
        .map_err(|e| e.to_string())?
        .ok_or_else(|| "it is not a date".to_string())
}
