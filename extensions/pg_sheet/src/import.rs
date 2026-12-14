//! Tables from an outside Excel file.
//!
//! The data is copied once into a new Postgres table, with a sheet on it. See
//! design/pg_sheet/xlsx.md.

use std::collections::{BTreeMap, HashMap, HashSet};

use pgrx::prelude::*;
use serde_json::json;
use xlsx_core::{refs, Formula, ReadCell, Value, Workbook};

use crate::columns;
use crate::excel_formula::normalize;
use crate::formulas::{parse_expr, Expr};
use crate::ident;
use crate::loose::Loose;
use crate::pivot_files;
use crate::pivots;
use crate::sheets::{self, Column, Sheet};
use crate::translate::Kind;
use crate::xlsx::{
    canonical, cell_name, date_text, digits_15, is_export, known_export, named_columns, parse_uuid,
    read_rows, shown,
};
use crate::{chart_files, charts};

/// Rows per INSERT.
const BATCH: usize = 5_000;

/// Postgres allows 1600, less for wide types.
const MAX_COLUMNS: usize = 1_000;

/// Leaves room for the prefixes of a sheet's own tables in 63 bytes.
const MAX_TABLE_NAME: usize = 50;
const MAX_COLUMN_NAME: usize = 63;

/// Names that every Postgres table has already.
const SYSTEM_COLUMNS: [&str; 6] = ["tableoid", "xmin", "cmin", "xmax", "cmax", "ctid"];

/// Excel's calendar is right from 1900-03-01 on.
pub const FIRST_DATE: f64 = 61.0;

/// Create a table and a sheet for every table in the file.
pub fn import_impl(
    bytes: &[u8],
    target_schema: &str,
    name: Option<&str>,
) -> Result<serde_json::Value, String> {
    import_book(&xlsx_core::read(bytes)?, target_schema, name)
}

pub fn import_book(
    book: &Workbook,
    target_schema: &str,
    name: Option<&str>,
) -> Result<serde_json::Value, String> {
    if let Some(sheet) = known_export(book)? {
        return Err(format!(
            "This file is an export of sheet '{sheet}'. Use pgsheet.reimport_sheet to apply \
             its changes"
        ));
    }
    let schema_exists = Spi::get_one_with_args::<bool>(
        "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_namespace WHERE nspname = $1)",
        &[target_schema.into()],
    );
    if schema_exists.map_err(|e| e.to_string())? != Some(true) {
        return Err(format!("Schema '{target_schema}' does not exist"));
    }

    let mut areas = find_areas(book);
    // Our own exports ask for a calculation too, but hold real results
    let needs_calculation = book.needs_calculation && !is_export(book);
    for area in &mut areas {
        area.needs_calculation = needs_calculation;
    }
    if areas.is_empty() {
        return Err(
            "No table found in the file. A table needs a header row with two or more \
             different names and data directly below it"
                .to_string(),
        );
    }
    let names = table_names(&areas, name)?;
    let loose = Loose::new(book, &areas);
    let mut plans: Vec<Plan> = Vec::new();
    for (area, name) in areas.iter().zip(names) {
        let plan = check_free(target_schema, &name).and_then(|()| Plan::new(area, name));
        plans.push(plan.map_err(|e| format!("{}: {e}", area.describe(book)))?);
    }
    for i in 0..plans.len() {
        let failed = |e| format!("{}: {e}", areas[i].describe(book));
        let columns = classify(book, &plans, i, &loose).map_err(failed)?;
        (plans[i].columns, plans[i].notes) = columns;
    }

    let formulas: Vec<&str> = plans
        .iter()
        .flat_map(|p| p.columns.iter().filter_map(|c| c.formula.as_deref()))
        .collect();
    let values = loose.finish(&formulas)?;

    // All tables first: formulas may use a table that comes later in the file
    for plan in &plans {
        let failed = |e| format!("{}: {e}", plan.area.describe(book));
        let table = ident::qualified(target_schema, &plan.name);
        create_table(plan.area, &table, plan.key, &plan.columns).map_err(failed)?;
        sheets::create_sheet_impl(&plan.name, target_schema, &plan.name, None).map_err(failed)?;
    }
    let calculated: Vec<&Plan> = plans
        .iter()
        .filter(|p| p.columns.iter().any(|c| c.formula.is_some()))
        .collect();
    for plan in &calculated {
        for column in &plan.columns {
            if let Some(formula) = &column.formula {
                columns::put_formula(&plan.name, &column.name, formula)?;
            }
        }
    }
    // The type of one sheet's column can depend on that of another
    for _ in 0..calculated.len() {
        let mut changed = false;
        for plan in &calculated {
            changed |= sheets::settle_types(&plan.name)?;
        }
        if !changed {
            break;
        }
    }
    for plan in &calculated {
        sheets::rebuild_merged_view(&plan.name)?;
    }

    let (made_pivots, pivot_names) = import_pivots(book, &plans)?;
    let made_charts = import_charts(book, &plans, &pivot_names)?;

    let mut imported = Vec::new();
    for plan in &mut plans {
        if !plan.area.needs_calculation {
            compare_results(plan)?;
        }
        imported.push(plan.report(book, target_schema));
    }
    Ok(
        json!({ "tables": imported, "names": values, "pivots": made_pivots, "charts": made_charts, "ignored": ignored(book, &areas, &loose) }),
    )
}

// =============================================================================
// Finding the tables
// =============================================================================

/// A table in the file: an Excel Table or a plain range.
pub struct Area<'a> {
    pub sheet: usize,
    /// The Excel Table's name.
    table: Option<&'a str>,
    /// What to call it.
    label: &'a str,
    pub header: usize,
    pub first_column: usize,
    pub last_column: usize,
    /// Rows that hold something.
    pub rows: Vec<usize>,
    /// A totals row that is left out.
    totals: Option<usize>,
    pub cells: HashMap<(usize, usize), &'a ReadCell>,
    /// Results of formulas are missing or placeholders.
    needs_calculation: bool,
}

impl Area<'_> {
    fn describe(&self, book: &Workbook) -> String {
        let sheet = &book.sheets[self.sheet].name;
        match self.table {
            Some(table) => format!("table '{table}' on worksheet '{sheet}'"),
            None => format!(
                "range {}:{} on worksheet '{sheet}'",
                cell_name(self.header, self.first_column),
                cell_name(*self.rows.last().unwrap_or(&self.header), self.last_column)
            ),
        }
    }

    pub fn value(&self, row: usize, column: usize) -> &Value {
        self.cells
            .get(&(row, column))
            .map_or(&Value::Empty, |c| &c.value)
    }

    /// A cell's formula. LibreOffice saves TRUE as TRUE(), which is a value.
    fn formula(&self, row: usize, column: usize) -> Option<&Formula> {
        let formula = self.cells.get(&(row, column))?.formula.as_ref()?;
        (!matches!(formula.text.as_str(), "TRUE()" | "FALSE()")).then_some(formula)
    }
}

fn find_areas(book: &Workbook) -> Vec<Area<'_>> {
    let mut areas = Vec::new();
    for (index, sheet) in book.sheets.iter().enumerate() {
        for table in &sheet.tables {
            let inside = |c: &&ReadCell| {
                (table.first.0..=table.last.0).contains(&c.row)
                    && (table.first.1..=table.last.1).contains(&c.column)
            };
            let cells: HashMap<_, _> = sheet
                .cells
                .iter()
                .filter(inside)
                .map(|c| ((c.row, c.column), c))
                .collect();
            areas.push(Area {
                sheet: index,
                table: Some(&table.name),
                label: &table.name,
                header: table.first.0,
                first_column: table.first.1,
                last_column: table.last.1,
                rows: filled_rows(&cells, table.first.0),
                totals: None,
                cells,
                needs_calculation: false,
            });
        }
        if sheet.tables.is_empty() {
            // The cells of a pivot table are no table
            let cells = sheet.cells.iter().filter(|c| !in_pivot(sheet, c)).collect();
            areas.extend(plain_range(index, &sheet.name, cells));
        }
    }
    areas
}

/// Rows below the header with a value or a formula.
fn filled_rows(cells: &HashMap<(usize, usize), &ReadCell>, header: usize) -> Vec<usize> {
    let mut rows: Vec<usize> = cells.keys().map(|k| k.0).filter(|r| *r > header).collect();
    rows.sort_unstable();
    rows.dedup();
    rows
}

/// The largest range with a header row on a worksheet without Excel Tables.
/// Whether a cell is part of a pivot table, its filters included.
fn in_pivot(sheet: &xlsx_core::Sheet, cell: &ReadCell) -> bool {
    sheet.pivots.iter().any(|p| {
        let top = p
            .first
            .0
            .saturating_sub(p.filter_lines + usize::from(p.filter_lines > 0));
        (top..=p.last.0).contains(&cell.row)
            && (p.first.1..=p.last.1.max(p.first.1 + 1)).contains(&cell.column)
    })
}

fn plain_range<'a>(sheet: usize, name: &'a str, all: Vec<&'a ReadCell>) -> Option<Area<'a>> {
    let mut grid: BTreeMap<usize, BTreeMap<usize, &ReadCell>> = BTreeMap::new();
    for cell in all {
        grid.entry(cell.row).or_default().insert(cell.column, cell);
    }

    // (cells, header row, first column, last column, last row)
    let mut best: Option<(usize, usize, usize, usize, usize)> = None;
    let mut covered: Vec<(usize, usize, usize)> = Vec::new();
    for (&row, cells) in &grid {
        for (first, last) in header_runs(cells) {
            // Data of a range that was already found is not a header
            if covered
                .iter()
                .any(|(a, b, until)| row <= *until && first <= *b && last >= *a)
            {
                continue;
            }
            let (mut count, mut end) = (0, row);
            while let Some(below) = grid.get(&(end + 1)) {
                let filled = below.range(first..=last).count();
                if filled == 0 {
                    break;
                }
                count += filled;
                end += 1;
            }
            if end == row {
                continue;
            }
            covered.push((first, last, end));
            if best.is_none_or(|b| count > b.0) {
                best = Some((count, row, first, last, end));
            }
        }
    }

    let (_, header, first_column, last_column, mut end) = best?;
    let totals = is_totals_row(&grid, header, end, first_column, last_column).then_some(end);
    if totals.is_some() {
        end -= 1;
    }
    let mut cells = HashMap::new();
    for (&row, found) in grid.range(header..=end) {
        for (&column, &cell) in found.range(first_column..=last_column) {
            cells.insert((row, column), cell);
        }
    }
    Some(Area {
        sheet,
        table: None,
        label: name,
        header,
        first_column,
        last_column,
        rows: (header + 1..=end).collect(),
        totals,
        cells,
        needs_calculation: false,
    })
}

/// Runs of two or more different texts next to each other.
fn header_runs(cells: &BTreeMap<usize, &ReadCell>) -> Vec<(usize, usize)> {
    let mut runs = Vec::new();
    let mut run: Vec<(usize, String)> = Vec::new();
    let mut close = |run: &mut Vec<(usize, String)>| {
        let names: HashSet<&String> = run.iter().map(|(_, t)| t).collect();
        if run.len() >= 2 && names.len() == run.len() {
            runs.push((run[0].0, run[run.len() - 1].0));
        }
        run.clear();
    };
    for (&column, cell) in cells {
        let text = match &cell.value {
            Value::Text(t) if !t.trim().is_empty() => Some(t.trim().to_lowercase()),
            _ => None,
        };
        if text.is_none() || run.last().is_some_and(|(c, _)| c + 1 != column) {
            close(&mut run);
        }
        if let Some(text) = text {
            run.push((column, text));
        }
    }
    close(&mut run);
    runs
}

/// Whether the last row adds up the ones above: it has a formula over a range
/// where the row above has none.
fn is_totals_row(
    grid: &BTreeMap<usize, BTreeMap<usize, &ReadCell>>,
    header: usize,
    row: usize,
    first: usize,
    last: usize,
) -> bool {
    let formula = |row: usize, column: usize| {
        let cell = grid.get(&row)?.get(&column)?;
        cell.formula.as_ref()
    };
    row > header + 1
        && (first..=last).any(|column| {
            formula(row, column).is_some_and(|f| f.text.contains(':'))
                && formula(row - 1, column).is_none()
        })
}

fn ignored(book: &Workbook, areas: &[Area], loose: &Loose) -> Vec<String> {
    let mut ignored = Vec::new();
    for (i, sheet) in book.sheets.iter().enumerate() {
        let mine = || areas.iter().filter(|a| a.sheet == i);
        let pivots = sheet.cells.iter().filter(|c| in_pivot(sheet, c)).count();
        let used = mine().map(|a| a.cells.len()).sum::<usize>() + loose.kept(i) + pivots;
        let outside = sheet.cells.len() - used;
        if outside > 0 {
            ignored.push(format!(
                "{outside} cell(s) outside a table on worksheet '{}'",
                sheet.name
            ));
        }
        for row in mine().filter_map(|a| a.totals) {
            ignored.push(format!(
                "totals in row {} of worksheet '{}'",
                row + 1,
                sheet.name
            ));
        }
        if sheet.has_drawing {
            ignored.push(format!("pictures or shapes on worksheet '{}'", sheet.name));
        }
    }
    ignored
}

// =============================================================================
// Names
// =============================================================================

fn table_names(areas: &[Area], name: Option<&str>) -> Result<Vec<String>, String> {
    let mut names: Vec<String> = Vec::new();
    for area in areas {
        let wanted = match name {
            Some(name) if areas.len() == 1 => name.to_string(),
            Some(prefix) => format!("{prefix}_{}", area.label),
            None => area.label.to_string(),
        };
        let name = simple_name(&wanted);
        if names.contains(&name) {
            return Err(format!(
                "Two tables in the file would both be named '{name}'"
            ));
        }
        names.push(name);
    }
    Ok(names)
}

/// Lower case, with single `_` for anything that is not a letter or a digit.
pub fn simple_name(text: &str) -> String {
    let mut name = String::new();
    for c in text.to_lowercase().chars() {
        if c.is_alphanumeric() {
            name.push(c);
        } else if !name.is_empty() && !name.ends_with('_') {
            name.push('_');
        }
    }
    let name = ident::cut(name.trim_end_matches('_'), MAX_TABLE_NAME);
    match name.chars().next() {
        None => "imported".to_string(),
        Some(c) if c.is_numeric() => format!("t_{name}"),
        _ => name.to_string(),
    }
}

/// Column names that Postgres and formulas accept, unique ignoring case.
fn column_names(headers: &[String], notes: &mut Vec<String>) -> Vec<String> {
    let mut taken: HashSet<String> = HashSet::from(["id".to_string()]);
    let mut names = Vec::new();
    for header in headers {
        let clean = header.trim().replace('{', "(").replace('}', ")");
        let clean = ident::cut(&clean.replace('\0', ""), MAX_COLUMN_NAME)
            .trim()
            .to_string();
        let base = match clean.to_lowercase().as_str() {
            "" => "column".to_string(),
            "id" => "file_id".to_string(),
            lower if SYSTEM_COLUMNS.contains(&lower) => format!("{clean}_"),
            _ => clean,
        };
        let mut name = base.clone();
        let mut number = 2;
        while !taken.insert(name.to_lowercase()) {
            let suffix = format!("_{number}");
            name = format!(
                "{}{suffix}",
                ident::cut(&base, MAX_COLUMN_NAME - suffix.len())
            );
            number += 1;
        }
        if name != header.trim() {
            notes.push(format!("column '{}' is named '{name}'", header.trim()));
        }
        names.push(name);
    }
    names
}

// =============================================================================
// One table
// =============================================================================

/// A column of the file, as it will be in the sheet.
#[derive(Clone)]
struct Input {
    /// Worksheet column.
    position: usize,
    /// As in the file.
    header: String,
    name: String,
    sql_type: &'static str,
    /// Set for calculated columns.
    formula: Option<String>,
}

/// A table of the file on its way into the database.
pub struct Plan<'a> {
    pub area: &'a Area<'a>,
    /// Of the table and the sheet.
    name: String,
    /// The worksheet column that is the key, if there is one.
    key: Option<usize>,
    columns: Vec<Input>,
    notes: Vec<String>,
}

impl<'a> Plan<'a> {
    fn new(area: &'a Area, name: String) -> Result<Self, String> {
        if area.last_column - area.first_column >= MAX_COLUMNS {
            return Err(format!("It has more than {MAX_COLUMNS} columns"));
        }
        let mut notes = Vec::new();
        let mut positions: Vec<usize> = (area.first_column..=area.last_column).collect();
        let key = positions.iter().copied().find(|c| is_key(area, *c));
        positions.retain(|c| Some(*c) != key);
        let headers: Vec<String> = positions
            .iter()
            .map(|c| match area.value(area.header, *c) {
                Value::Text(t) => t.clone(),
                Value::Number(n) => n.to_string(),
                _ => String::new(),
            })
            .collect();
        let names = column_names(&headers, &mut notes);
        let columns = positions
            .into_iter()
            .zip(headers)
            .zip(names)
            .map(|((position, header), name)| Input {
                position,
                header,
                name,
                sql_type: "text",
                formula: None,
            })
            .collect();
        Ok(Self {
            area,
            name,
            key,
            columns,
            notes,
        })
    }

    /// Our name for a worksheet column.
    fn at(&self, position: usize) -> Option<String> {
        if Some(position) == self.key {
            return Some("id".to_string());
        }
        let found = self.columns.iter().find(|c| c.position == position)?;
        Some(found.name.clone())
    }

    /// Our names for a table reference.
    fn named(&self, wanted: &refs::Columns) -> Result<Vec<String>, String> {
        let positions = self.area.first_column..=self.area.last_column;
        let headers: Vec<String> = positions
            .clone()
            .map(|p| match self.columns.iter().find(|c| c.position == p) {
                Some(column) => column.header.clone(),
                None => "id".to_string(),
            })
            .collect();
        let names: Vec<String> = positions.filter_map(|p| self.at(p)).collect();
        let found = named_columns(&headers, wanted)?;
        let index = |header: &String| headers.iter().position(|h| h == header);
        Ok(found
            .iter()
            .filter_map(|h| Some(names[index(h)?].clone()))
            .collect())
    }

    fn report(&self, book: &Workbook, schema: &str) -> serde_json::Value {
        let names = |calculated: bool| -> Vec<&String> {
            let wanted = |c: &&Input| c.formula.is_some() == calculated;
            self.columns
                .iter()
                .filter(wanted)
                .map(|c| &c.name)
                .collect()
        };
        json!({
            "from": self.area.describe(book),
            "sheet": self.name,
            "table": format!("{schema}.{}", self.name),
            "rows": self.area.rows.len(),
            "columns": names(false),
            "calculated": names(true),
            "notes": self.notes,
        })
    }
}

/// A pivot table of the file that became a pivot: its worksheet and name in
/// the file, then the pivot and its sheet.
type PivotName = ((String, String), (String, String));

/// Pivots over the new tables, with notes on what was left out.
fn import_pivots(
    book: &Workbook,
    plans: &[Plan],
) -> Result<(Vec<serde_json::Value>, Vec<PivotName>), String> {
    let mut made = Vec::new();
    let mut names = Vec::new();
    for sheet in &book.sheets {
        for pivot in &sheet.pivots {
            let source = &pivot.source;
            let plan = plans
                .iter()
                .find(|p| match (&source.name, &source.range, &source.sheet) {
                    (Some(name), _, _) => {
                        p.area.table.is_some_and(|t| t.eq_ignore_ascii_case(name))
                    }
                    (None, Some((first, last)), Some(worksheet)) => {
                        let area = p.area;
                        book.sheets[area.sheet].name == *worksheet
                            && first.0 == area.header
                            && (area.first_column..=area.last_column).contains(&first.1)
                            && last.1 <= area.last_column
                    }
                    _ => false,
                });
            let Some(plan) = plan else {
                made.push(json!({
                    "name": pivot.name,
                    "notes": ["its data is not a table that was imported, so it is left out"],
                }));
                continue;
            };
            let column_of = |header: &str| {
                let wanted = refs::Columns::List(vec![header.to_string()]);
                Some((plan.named(&wanted).ok()?.pop()?, None))
            };
            let (definition, notes) = pivot_files::from_file(pivot, &plan.name, &column_of)?;
            let wanted = pivot_files::wanted_name(&pivot.name, &sheet.name);
            let mut name = wanted.clone();
            let mut number = 2;
            while pivots::all()?.iter().any(|(n, _, _)| *n == name) {
                name = format!("{wanted} {number}");
                number += 1;
            }
            pivots::put(&name, &plan.name, &definition)?;
            made.push(json!({ "name": name, "sheet": plan.name, "notes": notes }));
            names.push((
                (sheet.name.clone(), pivot.name.clone()),
                (name, plan.name.clone()),
            ));
        }
    }
    Ok((made, names))
}

/// Charts over the new tables and pivots, with notes on what was left out.
fn import_charts(
    book: &Workbook,
    plans: &[Plan],
    pivot_names: &[PivotName],
) -> Result<Vec<serde_json::Value>, String> {
    let column_at = |text: &str| -> Result<(String, String), String> {
        let not_whole = || "its data is not a whole column of a table that was imported";
        let (sheet, first, last) = xlsx_core::chart::range(text).ok_or(not_whole())?;
        let plan = plans.iter().find(|p| {
            let area = p.area;
            let end = area.rows.last().copied().unwrap_or(area.header);
            sheet.as_deref() == Some(&book.sheets[area.sheet].name)
                && first.1 == last.1
                && (area.first_column..=area.last_column).contains(&first.1)
                && (first.0 == area.header || first.0 == area.header + 1)
                && last.0 >= end
        });
        let plan = plan.ok_or(not_whole())?;
        let column = plan.at(first.1).ok_or(not_whole())?;
        Ok((plan.name.clone(), column))
    };
    let pivot_of = |worksheet: &str, table: &str| {
        let found = pivot_names
            .iter()
            .find(|(file, _)| file.0 == worksheet && file.1 == table);
        found.map(|(_, ours)| ours.clone())
    };
    let mut made = Vec::new();
    for sheet in &book.sheets {
        for chart in &sheet.charts {
            let found = match chart_files::from_file(chart, &column_at, &pivot_of) {
                Ok(found) => found,
                Err(why) => {
                    made.push(json!({ "name": chart.name, "notes": [why] }));
                    continue;
                }
            };
            let wanted = chart_files::wanted_name(chart, &sheet.name);
            let mut name = wanted.clone();
            let mut number = 2;
            while charts::all()?.iter().any(|(n, _, _)| *n == name) {
                name = format!("{wanted} {number}");
                number += 1;
            }
            match charts::put(&name, &found.sheet, &found.definition) {
                Ok(()) => {
                    made.push(json!({ "name": name, "sheet": found.sheet, "notes": found.notes }))
                }
                Err(why) => made.push(json!({ "name": chart.name, "notes": [why] })),
            }
        }
    }
    Ok(made)
}

/// A new table must not be in the way of anything.
fn check_free(schema: &str, name: &str) -> Result<(), String> {
    let taken = Spi::get_one_with_args::<bool>(
        "SELECT pg_catalog.to_regclass($1) IS NOT NULL
             OR EXISTS (SELECT 1 FROM pgsheet._sheets WHERE name = $2)",
        &[ident::qualified(schema, name).into(), name.into()],
    );
    if taken.map_err(|e| e.to_string())? != Some(false) {
        return Err(format!(
            "A table or sheet '{name}' already exists. Pass another name to import this \
             next to it"
        ));
    }
    Ok(())
}

/// A column `id` with a different uuid in every row.
fn is_key(area: &Area, column: usize) -> bool {
    let Value::Text(header) = area.value(area.header, column) else {
        return false;
    };
    let mut seen = HashSet::new();
    header.trim().eq_ignore_ascii_case("id")
        && !area.rows.is_empty()
        && area.rows.iter().all(|row| match area.value(*row, column) {
            Value::Text(t) => parse_uuid(t).is_some_and(|key| seen.insert(key)),
            _ => false,
        })
}

/// Decide which columns are calculated, and the types of the others. Returns
/// the columns and the notes of `plans[index]`.
fn classify(
    book: &Workbook,
    plans: &[Plan],
    index: usize,
    loose: &Loose,
) -> Result<(Vec<Input>, Vec<String>), String> {
    let plan = &plans[index];
    let area = plan.area;
    let mut columns = plan.columns.clone();
    let mut notes = plan.notes.clone();
    for column in &mut columns {
        match common_formula(book, plans, index, column.position, loose) {
            Some(Ok(formula)) => column.formula = Some(formula),
            Some(Err(reason)) => import_results(area, column, &reason, &mut notes)?,
            None => column.sql_type = column_type(area, column, &mut notes)?,
        }
    }
    // A formula that cannot be calculated becomes data, which others can use
    while let Some((index, reason)) = first_unusable(&columns) {
        import_results(area, &mut columns[index], &reason, &mut notes)?;
    }
    Ok((columns, notes))
}

/// The index of a worksheet.
pub fn sheet_position(book: &Workbook, name: &str) -> Option<usize> {
    let lower = name.to_lowercase();
    let mut sheets = book.sheets.iter();
    sheets.position(|s| s.name.to_lowercase() == lower)
}

/// The columns that a reference to whole columns means, in `plans[index]`.
pub fn whole_columns(
    book: &Workbook,
    plans: &[Plan],
    index: usize,
    whole: &refs::Whole,
) -> Result<refs::Area, String> {
    let own = plans[index].area;
    let (found, columns) = match whole {
        refs::Whole::Table { table, columns } => {
            let name = table.as_deref().or(own.table);
            let same = |p: &&Plan| match (p.area.table, name) {
                (Some(a), Some(b)) => a.eq_ignore_ascii_case(b),
                _ => false,
            };
            let found = plans.iter().find(same);
            let found = found.ok_or_else(|| match table {
                Some(table) => format!("it uses the unknown table {table}"),
                None => "it is not in a table".to_string(),
            })?;
            (found, found.named(columns)?)
        }
        refs::Whole::Cells {
            sheet,
            rows,
            columns: (first, last),
        } => {
            let position = match sheet {
                None => own.sheet,
                Some(name) => sheet_position(book, name)
                    .ok_or_else(|| format!("there is no worksheet '{name}'"))?,
            };
            let covers = |p: &&Plan| {
                let area = p.area;
                let end = area.rows.last().copied().unwrap_or(area.header);
                area.sheet == position
                    && (area.first_column..=area.last_column).contains(first)
                    && rows.is_none_or(|(from, to)| {
                        (area.header..=area.header + 1).contains(&from) && to >= end
                    })
            };
            let found = plans.iter().find(covers);
            let found = found.ok_or("it does not cover all rows of a table")?;
            // Other numbers in the range would be left out of the result
            let other = book.sheets[position].cells.iter().find(|c| {
                (*first..=*last).contains(&c.column)
                    && rows.is_none_or(|(from, to)| (from..=to).contains(&c.row))
                    && !found.area.cells.contains_key(&(c.row, c.column))
                    && !matches!(c.value, Value::Text(_))
            });
            if let Some(cell) = other {
                return Err(format!(
                    "it includes {}, which is not in the table",
                    cell_name(cell.row, cell.column)
                ));
            }
            let end = (*last).min(found.area.last_column);
            (found, (*first..=end).filter_map(|c| found.at(c)).collect())
        }
    };
    Ok(refs::Area {
        table: (found.name != plans[index].name).then(|| found.name.clone()),
        columns,
    })
}

/// A column whose formula does not compile, and why.
fn first_unusable(columns: &[Input]) -> Option<(usize, String)> {
    let try_with = |usable: &HashSet<usize>, extra: usize| {
        let mut draft = vec![Column {
            name: "id".to_string(),
            sql_type: "uuid".to_string(),
            is_source: true,
            formula: None,
        }];
        for (i, column) in columns.iter().enumerate() {
            if usable.contains(&i) || i == extra {
                draft.push(Column {
                    name: column.name.clone(),
                    sql_type: column.sql_type.to_string(),
                    is_source: column.formula.is_none(),
                    formula: column.formula.clone(),
                });
            }
        }
        Sheet::draft(draft).query().map(|_| ())
    };
    let mut usable: HashSet<usize> = (0..columns.len())
        .filter(|&i| columns[i].formula.is_none())
        .collect();
    loop {
        let mut failed: Vec<(usize, String)> = Vec::new();
        let before = usable.len();
        for (i, column) in columns.iter().enumerate() {
            if usable.contains(&i) {
                continue;
            }
            match try_with(&usable, i) {
                Ok(()) => {
                    usable.insert(i);
                }
                Err(e) => {
                    let prefix = format!("Formula column '{}': ", column.name);
                    failed.push((i, e.strip_prefix(&prefix).unwrap_or(&e).to_string()));
                }
            }
        }
        if usable.len() == before {
            // Not one that only waits for another: that may still work out
            let waits = |reason: &str| reason.contains("not found in sheet ''");
            let cause = failed.iter().position(|(_, reason)| !waits(reason));
            if cause.is_none() && !failed.is_empty() {
                let (index, _) = failed.swap_remove(0);
                return Some((
                    index,
                    "its formulas refer to each other in a circle".to_string(),
                ));
            }
            return cause.map(|i| failed.swap_remove(i));
        }
    }
}

/// The formula of a column if every row has the same one. `None` if the column
/// has no formulas.
fn common_formula(
    book: &Workbook,
    plans: &[Plan],
    index: usize,
    position: usize,
    loose: &Loose,
) -> Option<Result<String, String>> {
    let plan = &plans[index];
    let area = plan.area;
    let at = |column: usize| plan.at(column);
    let named = |header: &str| {
        let wanted = refs::Columns::List(vec![header.to_string()]);
        plan.named(&wanted).ok()?.pop()
    };
    let whole = |whole: &refs::Whole| whole_columns(book, plans, index, whole);

    let mut common: Option<(String, Expr)> = None;
    let mut without = None;
    for &row in &area.rows {
        let Some(formula) = area.formula(row, position) else {
            without = without.or(Some(row));
            continue;
        };
        let context = refs::Context {
            table: area.table.unwrap_or_default(),
            row,
            column: position,
            at: &at,
            named: &named,
            whole: &whole,
            outside: &|outside| loose.value(plans, index, area.sheet, outside),
        };
        let converted = refs::to_columns(formula, &context)
            .and_then(|text| Ok((normalize(&parse_expr(&text)?)?, text)));
        match (converted, &common) {
            (Err(reason), _) => {
                return Some(Err(format!("in {}, {reason}", cell_name(row, position))));
            }
            (Ok((expr, text)), None) => common = Some((text, expr)),
            (Ok((expr, _)), Some((_, first))) if expr == *first => {}
            (Ok(_), Some(_)) => {
                return Some(Err(format!(
                    "the formula in {} differs from the rows above",
                    cell_name(row, position)
                )));
            }
        }
    }
    let (text, _) = common?;
    Some(match without {
        Some(row) => Err(format!("{} has no formula", cell_name(row, position))),
        None => Ok(text),
    })
}

/// Turn a column with formulas into data: the results in the file.
fn import_results(
    area: &Area,
    column: &mut Input,
    reason: &str,
    notes: &mut Vec<String>,
) -> Result<(), String> {
    let missing = area.rows.iter().find(|row| {
        area.formula(**row, column.position).is_some()
            && (area.needs_calculation || *area.value(**row, column.position) == Value::Empty)
    });
    if let Some(row) = missing {
        return Err(format!(
            "The formulas of column '{}' cannot be used ({reason}), and the file has no result \
             for {}. Open and save the file in Excel, then import it again",
            column.name,
            cell_name(*row, column.position)
        ));
    }
    notes.push(format!(
        "column '{}' is imported as data, not as a calculation: {reason}",
        column.name
    ));
    column.formula = None;
    column.sql_type = column_type(area, column, notes)?;
    Ok(())
}

#[derive(Clone, Copy, PartialEq)]
enum Shape {
    Number,
    Date,
    Bool,
    Text,
}

/// The SQL type that holds every value of a column.
fn column_type(
    area: &Area,
    column: &Input,
    notes: &mut Vec<String>,
) -> Result<&'static str, String> {
    let mut shapes: Vec<(Shape, usize, usize)> = Vec::new(); // shape, count, first row
    let (mut errors, mut has_time, mut outside_calendar) = (0, false, false);
    for &row in &area.rows {
        let Some(cell) = area.cells.get(&(row, column.position)) else {
            continue;
        };
        let shape = match &cell.value {
            Value::Empty => continue,
            Value::Text(t) if t.is_empty() => continue,
            Value::Error(_) => {
                errors += 1;
                continue;
            }
            Value::Number(n) if cell.is_date => {
                has_time |= n.fract() != 0.0;
                outside_calendar |= !(FIRST_DATE..2_958_466.0).contains(n);
                Shape::Date
            }
            Value::Number(_) => Shape::Number,
            Value::Bool(_) => Shape::Bool,
            Value::Text(_) => Shape::Text,
        };
        match shapes.iter_mut().find(|s| s.0 == shape) {
            Some(found) => found.1 += 1,
            None => shapes.push((shape, 1, row)),
        }
    }
    let name = &column.name;
    if errors > 0 {
        notes.push(format!(
            "column '{name}' has {errors} error value(s), imported as empty"
        ));
    }
    Ok(match shapes.as_slice() {
        [] | [(Shape::Text, ..)] => "text",
        [(Shape::Number, ..)] => "numeric",
        [(Shape::Bool, ..)] => "boolean",
        [(Shape::Date, ..)] if outside_calendar => {
            notes.push(format!(
                "column '{name}' has times without a date, or dates before March 1900; it has \
                 Excel's day numbers"
            ));
            "numeric"
        }
        [(Shape::Date, ..)] if has_time => "timestamp",
        [(Shape::Date, ..)] => "date",
        mixed => {
            let rarest = mixed
                .iter()
                .min_by_key(|s| (s.1, std::cmp::Reverse(s.2)))
                .map_or(0, |s| s.2);
            notes.push(format!(
                "column '{name}' has different kinds of values, so it is text; see {}",
                cell_name(rarest, column.position)
            ));
            "text"
        }
    })
}

/// A value for an INSERT; [`insert_sql`] casts it.
fn insert_text(cell: &ReadCell, sql_type: &str) -> Result<Option<String>, String> {
    Ok(match &cell.value {
        Value::Empty | Value::Error(_) => None,
        Value::Number(n) if sql_type == "text" && cell.is_date => {
            let kind = if n.fract() == 0.0 {
                Kind::Date
            } else {
                Kind::Timestamp
            };
            // A time of day stays a number
            let is_date = (FIRST_DATE..2_958_466.0).contains(n);
            Some(if is_date {
                date_text(*n, "text", kind)?
            } else {
                n.to_string()
            })
        }
        Value::Number(n) => Some(digits_15(*n).to_string()),
        Value::Bool(b) if sql_type == "text" => Some(b.to_string().to_uppercase()),
        Value::Bool(b) => Some(b.to_string()),
        // Postgres text cannot hold a zero character
        Value::Text(t) => Some(t.replace('\0', "")).filter(|t| !t.is_empty()),
    })
}

fn insert_sql(argument: &str, sql_type: &str) -> String {
    match sql_type {
        "date" => format!("DATE '1899-12-30' + {argument}::int"),
        "timestamp" => format!(
            "TIMESTAMP '1899-12-30'
             + round({argument}::float8 * 86400000)::bigint * INTERVAL '1 millisecond'"
        ),
        _ => format!("{argument}::{sql_type}"),
    }
}

fn create_table(
    area: &Area,
    table: &str,
    key: Option<usize>,
    columns: &[Input],
) -> Result<(), String> {
    let data: Vec<&Input> = columns.iter().filter(|c| c.formula.is_none()).collect();
    // uuidv7 sorts by creation, which keeps the order of the file
    let mut definition = vec!["\"id\" uuid PRIMARY KEY DEFAULT uuidv7()".to_string()];
    for column in &data {
        definition.push(format!(
            "{} {}",
            ident::quote_ident(&column.name),
            column.sql_type
        ));
    }
    Spi::run(&format!("CREATE TABLE {table} ({})", definition.join(", ")))
        .map_err(|e| e.to_string())?;

    // $1 numbers the rows, so that a table without data columns works too
    let mut positions: Vec<(usize, &str)> = data.iter().map(|c| (c.position, c.sql_type)).collect();
    let mut names: Vec<String> = data.iter().map(|c| ident::quote_ident(&c.name)).collect();
    if let Some(key) = key {
        positions.push((key, "uuid"));
        names.push("\"id\"".to_string());
    }
    if names.is_empty() {
        names.push("\"id\"".to_string());
    }
    let mut arguments = vec!["$1::int[]".to_string()];
    let mut aliases = vec!["n".to_string()];
    let mut select = Vec::new();
    for (i, (_, sql_type)) in positions.iter().enumerate() {
        arguments.push(format!("${}::text[]", i + 2));
        aliases.push(format!("c{i}"));
        select.push(insert_sql(&format!("u.c{i}"), sql_type));
    }
    if select.is_empty() {
        select.push("uuidv7()".to_string());
    }
    let insert = format!(
        "INSERT INTO {table} ({}) SELECT {} FROM unnest({}) u({}) ORDER BY u.n",
        names.join(", "),
        select.join(", "),
        arguments.join(", "),
        aliases.join(", ")
    );
    for rows in area.rows.chunks(BATCH) {
        let numbers: Vec<i32> = (0..rows.len() as i32).collect();
        let mut arguments: Vec<pgrx::datum::DatumWithOid> = vec![numbers.into()];
        for (position, sql_type) in &positions {
            let mut values: Vec<Option<String>> = Vec::with_capacity(rows.len());
            for row in rows {
                values.push(match area.cells.get(&(*row, *position)) {
                    Some(cell) => insert_text(cell, sql_type)
                        .map_err(|e| format!("Cell {}: {e}", cell_name(*row, *position)))?,
                    None => None,
                });
            }
            arguments.push(values.into());
        }
        Spi::run_with_args(&insert, &arguments).map_err(|e| e.to_string())?;
    }
    Ok(())
}

/// Note the calculated columns whose results are not the ones in the file.
fn compare_results(plan: &mut Plan) -> Result<(), String> {
    let (area, name, key) = (plan.area, plan.name.as_str(), plan.key);
    let calculated: Vec<&Input> = plan
        .columns
        .iter()
        .filter(|c| c.formula.is_some())
        .collect();
    if calculated.is_empty() {
        return Ok(());
    }
    let mut notes = Vec::new();
    let sheet = Sheet::load(name)?;
    let mut columns = Vec::new();
    for column in &calculated {
        columns.push(sheet.column(&column.name)?);
    }
    let rows = read_rows(name, &sheet, &columns)?;
    let by_key: HashMap<[u8; 16], usize> = match key {
        None => HashMap::new(),
        Some(key) => area
            .rows
            .iter()
            .filter_map(|row| match area.value(*row, key) {
                Value::Text(t) => Some((parse_uuid(t)?, *row)),
                _ => None,
            })
            .collect(),
    };
    for (i, column) in calculated.iter().enumerate() {
        let mut differences = 0;
        let mut first = String::new();
        for (n, row) in rows.iter().enumerate() {
            let line = match key {
                None => area.rows.get(n),
                Some(_) => by_key.get(row.key.as_bytes()),
            };
            let Some(&line) = line else { continue };
            let theirs = area.value(line, column.position);
            let ours = &row.cells[i].value;
            if !same_result(ours, theirs) {
                differences += 1;
                if differences == 1 {
                    first = format!(
                        "{} is {} in the file and {} here",
                        cell_name(line, column.position),
                        shown(theirs),
                        shown(ours)
                    );
                }
            }
        }
        if differences > 0 {
            notes.push(format!(
                "column '{}': {differences} result(s) differ from the file; {first}",
                column.name
            ));
        }
    }
    plan.notes.extend(notes);
    Ok(())
}

fn same_result(ours: &Value, theirs: &Value) -> bool {
    match (ours, theirs) {
        (_, Value::Empty) => true, // saved without a result
        (Value::Empty, Value::Error(_)) => true,
        (Value::Number(a), Value::Number(b)) => {
            (a - b).abs() <= 1e-9 * a.abs().max(b.abs()) || (a - b).abs() < 1e-12
        }
        _ => canonical(ours) == canonical(theirs),
    }
}
