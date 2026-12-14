//! Pivots in Excel files: written as pivot tables, and read back.
//!
//! See design/pg_sheet/pivots.md.

use std::collections::HashSet;

use serde_json::Value as Json;
use xlsx_core::pivot::{date_item, day_number, FieldOut, PivotOut, ReadPivot, ValueOut};
use xlsx_core::{refs, Value};

use crate::pivots::{self, By, Definition, Field, Filter, Measure, Show, Sort};
use crate::sheets::Sheet;
use crate::translate::Kind;

/// A hidden column in the file for grouping by a part of a date.
#[derive(Debug, Clone)]
pub struct Helper {
    pub name: String,
    pub column: String,
    pub by: By,
}

impl Helper {
    /// Excel's formula, with the same labels as pg_sheet.
    pub fn formula(&self, table: &str) -> String {
        let x = refs::this_row(table, &self.column);
        let two = |part: &str| format!("RIGHT(\"0\"&{part}({x}),2)");
        let label = match self.by {
            By::Year => format!("\"\"&YEAR({x})"),
            By::Quarter => format!("YEAR({x})&\" Q\"&ROUNDUP(MONTH({x})/3,0)"),
            By::Month => format!("YEAR({x})&\"-\"&{}", two("MONTH")),
            By::Day => format!("YEAR({x})&\"-\"&{}&\"-\"&{}", two("MONTH"), two("DAY")),
        };
        format!("IF(ISNUMBER({x}),{label},\"\")")
    }
}

/// The hidden columns that the pivots of a sheet need, named so that they do
/// not clash with `taken`.
pub fn helpers(sheet: &str, taken: &[&str]) -> Result<Vec<Helper>, String> {
    let mut taken: HashSet<String> = taken.iter().map(|t| t.to_lowercase()).collect();
    let mut found: Vec<Helper> = Vec::new();
    for (_, definition) in pivots::of_sheet(sheet)? {
        let uses = definition.rows.iter().chain(&definition.columns).cloned();
        let uses = uses.chain(definition.filters.iter().map(|f| Field {
            column: f.column.clone(),
            by: f.by,
        }));
        for field in uses {
            let Some(by) = field.by else { continue };
            if found.iter().any(|h| h.column == field.column && h.by == by) {
                continue;
            }
            let mut name = field.name();
            while !taken.insert(name.to_lowercase()) {
                name.push('_');
            }
            found.push(Helper {
                name,
                column: field.column,
                by,
            });
        }
    }
    Ok(found)
}

/// A pivot for the file. `columns` are the table's columns in the file, with
/// the helpers at the end. `None`, with a warning, if Excel cannot show it.
pub fn to_file(
    name: &str,
    sheet: &Sheet,
    definition: &Definition,
    columns: &[String],
    helpers: &[Helper],
) -> Result<Option<PivotOut>, String> {
    let position = |field: &Field| -> Result<usize, String> {
        let wanted = match field.by {
            None => field.column.clone(),
            Some(by) => helpers
                .iter()
                .find(|h| h.column == field.column && h.by == by)
                .map(|h| h.name.clone())
                .ok_or("missing helper column")?,
        };
        columns
            .iter()
            .position(|c| *c == wanted)
            .ok_or_else(|| format!("column '{wanted}' is not in the file"))
    };
    let kind = |column: &str| sheet.column(column).map(|c| Kind::of_type(&c.sql_type));
    let mut fields: Vec<FieldOut> = columns
        .iter()
        .map(|c| FieldOut {
            name: c.clone(),
            items: Vec::new(),
            is_date: !helpers.iter().any(|h| h.name == *c)
                && matches!(kind(c), Ok(Kind::Date | Kind::Timestamp)),
        })
        .collect();

    let mut rows = Vec::new();
    let mut across = Vec::new();
    let mut used: Vec<usize> = Vec::new();
    for (list, out) in [
        (&definition.rows, &mut rows),
        (&definition.columns, &mut across),
    ] {
        for field in list.iter() {
            let at = position(field)?;
            if used.contains(&at) {
                pgrx::warning!(
                    "Pivot '{name}' is not in the file: Excel cannot use column '{}' twice",
                    field.name()
                );
                return Ok(None);
            }
            used.push(at);
            out.push(at);
        }
    }
    let mut filters = Vec::new();
    for filter in &definition.filters {
        let field = Field {
            column: filter.column.clone(),
            by: filter.by,
        };
        let at = position(&field)?;
        if filters.contains(&at) {
            continue; // two filters on one column: both apply below
        }
        if !used.contains(&at) {
            filters.push(at);
            used.push(at);
        }
    }
    // Items of the fields that group or filter, with what the filters hide
    let all = definition.rows.iter().chain(&definition.columns).cloned();
    let all: Vec<Field> = all
        .chain(definition.filters.iter().map(|f| Field {
            column: f.column.clone(),
            by: f.by,
        }))
        .collect();
    for field in &all {
        let at = position(field)?;
        if !fields[at].items.is_empty() {
            continue;
        }
        let shown = |label: &Option<String>| {
            definition
                .filters
                .iter()
                .filter(|f| f.column == field.column && f.by == field.by)
                .all(|f| f.values.contains(label))
        };
        let column_kind = if field.by.is_some() {
            Kind::Text
        } else {
            kind(&field.column)?
        };
        let mut seen = HashSet::new();
        for label in pivots::label_list(sheet.name(), &field.column, field.by)? {
            // Excel does not tell upper and lower case apart
            if let Some(text) = &label {
                if column_kind == Kind::Text && !seen.insert(text.to_lowercase()) {
                    continue;
                }
            }
            fields[at]
                .items
                .push((item(&label, column_kind), !shown(&label)));
        }
    }

    let mut values = Vec::new();
    let names: HashSet<String> = columns.iter().map(|c| c.to_lowercase()).collect();
    let mut taken = HashSet::new();
    for value in &definition.values {
        let at = position(&Field {
            column: value.column.clone(),
            by: None,
        })?;
        // A value's name may not be that of a column, nor of another value
        let mut shown = value.name();
        while names.contains(&shown.to_lowercase()) || !taken.insert(shown.to_lowercase()) {
            shown.push(' ');
        }
        let is_date = matches!(kind(&value.column)?, Kind::Date | Kind::Timestamp);
        values.push(ValueOut {
            field: at,
            function: match value.show {
                Show::Sum => "sum",
                Show::Count => "count",
                Show::Average => "average",
                Show::Min => "min",
                Show::Max => "max",
            },
            name: shown,
            format: match value.show {
                Show::Count => 3,
                Show::Min | Show::Max if is_date => 14,
                _ => 4,
            },
        });
    }

    let table = pivots::read(name)?;
    let (cells, header_lines, data_lines_start) = paint(definition, &table, &values);
    Ok(Some(PivotOut {
        name: name.to_string(),
        fields,
        rows,
        columns: across,
        filters,
        values,
        largest: definition.sort == Sort::Largest,
        cells,
        header_lines,
        data_lines_start,
    }))
}

/// A label as a value in the pivot's cache.
fn item(label: &Option<String>, kind: Kind) -> Value {
    let Some(label) = label else {
        return Value::Empty;
    };
    match kind {
        Kind::Number => label
            .parse()
            .map_or(Value::Text(label.clone()), Value::Number),
        Kind::Bool => Value::Bool(label == "TRUE"),
        Kind::Date => date_item(&format!("{label}T00:00:00")),
        Kind::Timestamp => date_item(&label.replace(' ', "T")),
        _ => Value::Text(label.clone()),
    }
}

/// The table as Excel lays it out, from `read_pivot`'s result. Returns the
/// cells and the lines above the labels and above the numbers.
fn paint(
    definition: &Definition,
    table: &Json,
    values: &[ValueOut],
) -> (Vec<Vec<Value>>, usize, usize) {
    let text = |t: &str| Value::Text(t.to_string());
    let labels = |key: &str| -> Vec<Vec<Option<String>>> {
        serde_json::from_value(table[key].clone()).unwrap_or_default()
    };
    let (rows, columns) = (labels("rows"), labels("columns"));
    let depth = definition.columns.len();
    let names: Vec<Value> = values.iter().map(|v| text(&v.name)).collect();
    let shown = |label: &Option<String>| text(label.as_deref().unwrap_or("(blank)"));
    let mut cells: Vec<Vec<Value>> = Vec::new();

    let (header_lines, data_lines_start) = if depth == 0 {
        let first = if definition.rows.is_empty() {
            ""
        } else {
            "Row Labels"
        };
        cells.push([vec![text(first)], names.clone()].concat());
        (usize::from(values.len() <= 1), 1)
    } else {
        let corner = match values {
            [one] => text(&one.name),
            _ => Value::Empty,
        };
        cells.push(vec![corner, text("Column Labels")]);
        for level in 0..depth {
            let mut line = vec![if level + 1 == depth && values.len() <= 1 {
                text("Row Labels")
            } else {
                Value::Empty
            }];
            let mut previous: Option<&[Option<String>]> = None;
            for path in &columns {
                let cell = if path.len() == level && level == 0 {
                    text("Grand Total")
                } else if path.len() == level {
                    let mut total = shown(&path[level - 1]);
                    if let Value::Text(t) = &mut total {
                        t.push_str(" Total");
                    }
                    total
                } else if path.len() > level && previous != Some(&path[..=level]) {
                    shown(&path[level])
                } else {
                    Value::Empty
                };
                if path.len() > level {
                    previous = Some(&path[..=level]);
                }
                line.push(cell);
                line.extend(std::iter::repeat_n(Value::Empty, values.len().max(1) - 1));
            }
            cells.push(line);
        }
        if values.len() > 1 {
            let mut line = vec![text("Row Labels")];
            for _ in &columns {
                line.extend(names.iter().cloned());
            }
            cells.push(line);
        }
        (1, 1 + depth + usize::from(values.len() > 1))
    };
    let numbers: Vec<Vec<Vec<Json>>> =
        serde_json::from_value(table["cells"].clone()).unwrap_or_default();
    for (path, line) in rows.iter().zip(numbers) {
        let label = match path.last() {
            None if definition.rows.is_empty() => text(""),
            None => text("Grand Total"),
            Some(label) => shown(label),
        };
        let mut out = vec![label];
        for cell in line {
            for value in cell {
                out.push(match value {
                    Json::Number(n) => Value::Number(n.as_f64().unwrap_or(0.0)),
                    Json::String(s) => match day_number(&s) {
                        Some(n) => Value::Number(n),
                        None => Value::Text(s),
                    },
                    _ => Value::Empty,
                });
            }
        }
        cells.push(out);
    }
    (cells, header_lines, data_lines_start)
}

// =============================================================================
// Reading
// =============================================================================

/// What a field of a file's pivot stands for here: a column, maybe by a part
/// of a date.
pub type ColumnOf<'a> = &'a dyn Fn(&str) -> Option<(String, Option<By>)>;

/// A file's pivot as a definition, with notes on what was left out. `sheet` is
/// the sheet over its table.
pub fn from_file(
    pivot: &ReadPivot,
    sheet: &str,
    column_of: ColumnOf,
) -> Result<(Definition, Vec<String>), String> {
    let mut notes: Vec<String> = Vec::new();
    let fields = &pivot.fields;
    // What each field of the cache is here
    let mut meaning: Vec<Option<(String, Option<By>)>> = Vec::new();
    for field in fields {
        let found = match &field.group {
            Some(group) => {
                let by = match group.by.as_str() {
                    "years" => Some(By::Year),
                    "quarters" => Some(By::Quarter),
                    "months" => Some(By::Month),
                    "days" => Some(By::Day),
                    _ => None,
                };
                let base = fields
                    .get(group.base)
                    .map(|b| b.name.as_str())
                    .unwrap_or_default();
                match (by, column_of(base)) {
                    (Some(by), Some((column, None))) => Ok((column, Some(by))),
                    _ => Err(format!("the grouping of '{}'", field.name)),
                }
            }
            None if !field.from_data || field.formula => {
                Err(format!("the calculated field '{}'", field.name))
            }
            None => column_of(&field.name).ok_or_else(|| format!("the field '{}'", field.name)),
        };
        meaning.push(match found {
            Ok(found) => Some(found),
            Err(what) => {
                if pivot.rows.iter().chain(&pivot.columns).any(|x| {
                    fields
                        .get(*x as usize)
                        .is_some_and(|f| f.name == field.name)
                }) || pivot
                    .values
                    .iter()
                    .any(|v| fields.get(v.field).is_some_and(|f| f.name == field.name))
                {
                    notes.push(format!("{what} is left out"));
                }
                None
            }
        });
    }

    let mut definition = Definition::default();
    for (list, out) in [
        (&pivot.rows, &mut definition.rows),
        (&pivot.columns, &mut definition.columns),
    ] {
        for &x in list.iter().filter(|x| **x >= 0) {
            if let Some(Some((column, by))) = meaning.get(x as usize) {
                out.push(Field {
                    column: column.clone(),
                    by: *by,
                });
            }
        }
    }
    // Quarters and months without the year mean all years together in Excel
    for list in [&definition.rows, &definition.columns] {
        for field in list
            .iter()
            .filter(|f| matches!(f.by, Some(By::Quarter | By::Month | By::Day)))
        {
            let has_year = list
                .iter()
                .any(|f| f.column == field.column && f.by == Some(By::Year));
            let from_helper = column_of(&field.name()).is_some();
            if !has_year && !from_helper {
                notes.push(format!(
                    "'{}' is now per year, not over all years together",
                    field.name()
                ));
            }
        }
    }

    for value in &pivot.values {
        let Some(Some((column, None))) = meaning.get(value.field) else {
            continue;
        };
        let show = match value.function.as_str() {
            "sum" => Show::Sum,
            "count" => Show::Count,
            "countNums" => {
                notes.push(format!(
                    "'{}' counts all filled cells, not only numbers",
                    value.name
                ));
                Show::Count
            }
            "average" => Show::Average,
            "min" => Show::Min,
            "max" => Show::Max,
            other => {
                notes.push(format!("'{}' ({other}) is left out", value.name));
                continue;
            }
        };
        if let Some(show_as) = &value.show_as {
            notes.push(format!(
                "'{}' is shown as plain values, not as {show_as}",
                value.name
            ));
        }
        let measure = Measure {
            column: column.clone(),
            show,
            name: None,
        };
        let name = (value.name != measure.name()).then(|| value.name.clone());
        definition.values.push(Measure { name, ..measure });
    }

    // Filters: hidden items, and a single chosen item of a filter field
    let mut wanted: Vec<(usize, Option<usize>)> = pivot.filters.clone();
    for &x in pivot.rows.iter().chain(&pivot.columns).filter(|x| **x >= 0) {
        wanted.push((x as usize, None));
    }
    for (x, chosen) in wanted {
        let (Some(Some((column, by))), Some(axis)) = (meaning.get(x), pivot.axes.get(x)) else {
            continue;
        };
        let hidden: Vec<usize> = axis.items.iter().filter(|i| i.1).map(|i| i.0).collect();
        if chosen.is_none() && hidden.is_empty() {
            continue;
        }
        let field = &fields[x];
        let file_label = |index: usize| -> Option<Value> {
            match &field.group {
                Some(group) => group.items.get(index).map(|t| Value::Text(t.clone())),
                None => field.items.get(index).cloned(),
            }
        };
        let ours = pivots::label_list(sheet, column, *by)?;
        let kind = match by {
            Some(_) => Kind::Text,
            None => Kind::of_type(&Sheet::load(sheet)?.column(column)?.sql_type),
        };
        let matches = |value: &Value| -> Vec<Option<String>> {
            ours.iter()
                .filter(|label| same(label, value, kind))
                .cloned()
                .collect()
        };
        let values = match chosen {
            Some(index) => file_label(index).map(|v| matches(&v)).unwrap_or_default(),
            None => {
                let hide: Vec<Option<String>> = hidden
                    .iter()
                    .filter_map(|i| file_label(*i))
                    .flat_map(|v| matches(&v))
                    .collect();
                if field.group.is_some() && by.is_some_and(|b| b != By::Year) && hide.is_empty() {
                    notes.push(format!("the filter on '{}' is left out", field.name));
                    continue;
                }
                ours.iter().filter(|l| !hide.contains(l)).cloned().collect()
            }
        };
        definition.filters.push(Filter {
            column: column.clone(),
            by: *by,
            values,
        });
    }

    let row_fields: HashSet<i64> = pivot.rows.iter().copied().collect();
    let by_value = pivot
        .axes
        .iter()
        .enumerate()
        .any(|(i, a)| row_fields.contains(&(i as i64)) && a.descending && a.by_value);
    if by_value {
        definition.sort = Sort::Largest;
    }
    if pivot.has_other_filters {
        notes.push("filters by label or value are left out".to_string());
    }
    Ok((definition, notes))
}

/// Whether a label here is the value in a file.
fn same(label: &Option<String>, value: &Value, kind: Kind) -> bool {
    match (label, value) {
        (None, Value::Empty) => true,
        // An empty text from a helper column is an empty cell here
        (None, Value::Text(t)) => t.is_empty(),
        (None, _) | (_, Value::Empty) => false,
        (Some(label), Value::Number(n)) => match kind {
            Kind::Date | Kind::Timestamp => {
                day_number(&label.replace(' ', "T")).is_some_and(|d| (d - n).abs() < 1e-6)
            }
            _ => label
                .parse::<f64>()
                .is_ok_and(|l| (l - n).abs() <= 1e-9 * n.abs().max(1.0)),
        },
        (Some(label), Value::Bool(b)) => {
            label.eq_ignore_ascii_case(if *b { "TRUE" } else { "FALSE" })
        }
        (Some(label), Value::Text(t)) => label.to_lowercase() == t.to_lowercase(),
        (Some(_), Value::Error(_)) => false,
    }
}

/// A name for a pivot from a file: its own, unless it is Excel's default
/// such as PivotTable1; then the worksheet's.
pub fn wanted_name(pivot: &str, worksheet: &str) -> String {
    let default = !pivot.contains(' ') && pivot.ends_with(|c: char| c.is_ascii_digit());
    let name = if default || pivot.trim().is_empty() {
        worksheet
    } else {
        pivot
    };
    crate::ident::cut(name.trim(), 50).to_string()
}

/// Columns that a definition uses, to compare definitions from a file.
pub fn same_definition(a: &Definition, b: &Definition) -> bool {
    let mut a = a.clone();
    let mut b = b.clone();
    // A filter's labels that no longer occur count as the same
    for filter in a.filters.iter_mut().chain(b.filters.iter_mut()) {
        filter.values.sort();
    }
    let names = |d: &mut Definition| {
        for value in &mut d.values {
            if value.name.as_deref() == Some(&value.name()) {
                value.name = None;
            }
        }
    };
    names(&mut a);
    names(&mut b);
    a == b
}

/// For comparing: only labels that still occur, and no filter that keeps
/// them all, as a file shows that as no filter. Then an unchanged file changes
/// nothing.
pub fn without_gone(definition: &mut Definition, sheet: &str) -> Result<(), String> {
    let mut kept = Vec::new();
    for mut filter in std::mem::take(&mut definition.filters) {
        let ours = pivots::label_list(sheet, &filter.column, filter.by)?;
        filter.values.retain(|v| ours.contains(v));
        if !ours.iter().all(|label| filter.values.contains(label)) {
            kept.push(filter);
        }
    }
    definition.filters = kept;
    Ok(())
}
