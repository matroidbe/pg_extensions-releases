//! Pivots: a sheet's rows grouped by some columns, with totals.
//!
//! See design/pg_sheet/pivots.md.

use std::cmp::Ordering;
use std::collections::{BTreeMap, HashMap, HashSet};

use pgrx::prelude::*;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value as Json};

use crate::ident::{self, quote_ident, quote_literal};
use crate::sheets::{self, Sheet};
use crate::translate::Kind;

/// Leaves room for `_pivot_` in 63 bytes.
const MAX_NAME: usize = 50;
const MAX_FIELDS: usize = 12;
const MAX_VALUES: usize = 20;
/// Results of one pivot, and cells of its table.
const MAX_GROUPS: usize = 200_000;
const MAX_CELLS: usize = 1_000_000;

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Definition {
    pub rows: Vec<Field>,
    pub columns: Vec<Field>,
    pub values: Vec<Measure>,
    pub filters: Vec<Filter>,
    pub sort: Sort,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Field {
    pub column: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub by: Option<By>,
}

/// A part of a date.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum By {
    Year,
    Quarter,
    Month,
    Day,
}

impl By {
    pub fn word(self) -> &'static str {
        match self {
            Self::Year => "year",
            Self::Quarter => "quarter",
            Self::Month => "month",
            Self::Day => "day",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Measure {
    pub column: String,
    pub show: Show,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Show {
    Sum,
    Count,
    Average,
    Min,
    Max,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Filter {
    pub column: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub by: Option<By>,
    /// Labels to keep; `None` is an empty cell.
    pub values: Vec<Option<String>>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Sort {
    #[default]
    Label,
    /// Rows by the first value, at every level.
    Largest,
}

impl Field {
    pub fn name(&self) -> String {
        match self.by {
            None => self.column.clone(),
            Some(by) => format!("{} ({})", self.column, by.word()),
        }
    }
}

impl Measure {
    pub fn name(&self) -> String {
        if let Some(name) = self.name.as_ref().filter(|n| !n.trim().is_empty()) {
            return name.clone();
        }
        let show = match self.show {
            Show::Sum => "Sum",
            Show::Count => "Count",
            Show::Average => "Average",
            Show::Min => "Min",
            Show::Max => "Max",
        };
        format!("{show} of {}", self.column)
    }

    /// The mean of a total of distributions, drawn with the sheet's runs.
    /// See design/pg_sheet/simulation.md.
    fn dist_sql(&self, x: &str, runs: i32, key: &str) -> String {
        let total = match self.show {
            Show::Count => return format!("count({x})"),
            Show::Sum => "pgprob.sum",
            Show::Average => "pgprob.avg",
            Show::Min => "pgprob.min",
            Show::Max => "pgprob.max",
        };
        format!(
            "pgsheet._sim('mean', {total}({x})::text, {runs}, {}, NULL, NULL)",
            quote_literal(key)
        )
    }

    /// SQL over the column `x`, of the given type. A total of distributions
    /// is drawn with `runs` and the seed of `key`.
    fn sql(&self, x: &str, sql_type: &str, runs: i32, key: &str) -> Result<String, String> {
        let kind = Kind::of_type(sql_type);
        let is_date = matches!(kind, Kind::Date | Kind::Timestamp);
        if kind == Kind::Dist {
            return Ok(self.dist_sql(x, runs, key));
        }
        let function = match self.show {
            Show::Count => return Ok(format!("count(NULLIF({x}::text, ''))")),
            Show::Min if is_date => "min",
            Show::Max if is_date => "max",
            _ if kind != Kind::Number => {
                return Err(format!(
                    "'{}' needs numbers, but column '{}' holds {sql_type}; use count",
                    self.name(),
                    self.column
                ))
            }
            Show::Sum => "sum",
            Show::Average => "avg",
            Show::Min => "min",
            Show::Max => "max",
        };
        Ok(format!("{function}({x})"))
    }
}

/// SQL for what rows are grouped by: in its own type, so that it sorts well.
fn group_sql(sheet: &Sheet, column: &str, by: Option<By>) -> Result<String, String> {
    let sql_type = &sheet.column(column)?.sql_type;
    let x = format!("v.{}", quote_ident(column));
    let kind = Kind::of_type(sql_type);
    let Some(by) = by else {
        return Ok(match kind {
            Kind::Text | Kind::Unknown => format!("NULLIF({x}::text, '')"),
            _ => x,
        });
    };
    if !matches!(kind, Kind::Date | Kind::Timestamp) {
        return Err(format!(
            "Column '{column}' cannot be grouped by a part of a date: it holds {sql_type}"
        ));
    }
    let format = match by {
        By::Year => "YYYY",
        By::Quarter => "YYYY \"Q\"Q",
        By::Month => "YYYY-MM",
        By::Day => "YYYY-MM-DD",
    };
    Ok(format!("to_char({x}, '{format}')"))
}

/// SQL for the label of a group.
fn label_sql(sheet: &Sheet, column: &str, by: Option<By>, group: &str) -> Result<String, String> {
    let kind = Kind::of_type(&sheet.column(column)?.sql_type);
    Ok(match kind {
        Kind::Bool if by.is_none() => format!("upper({group}::text)"),
        _ => format!("{group}::text"),
    })
}

/// SQL that is true for rows with one of these labels.
fn has_label(
    sheet: &Sheet,
    column: &str,
    by: Option<By>,
    labels: &[Option<String>],
) -> Result<String, String> {
    let label = label_sql(sheet, column, by, &group_sql(sheet, column, by)?)?;
    let mut tests: Vec<String> = Vec::new();
    if labels.iter().any(Option::is_none) {
        tests.push(format!("{label} IS NULL"));
    }
    let given: Vec<String> = labels.iter().flatten().map(|l| quote_literal(l)).collect();
    if !given.is_empty() {
        tests.push(format!("{label} IN ({})", given.join(", ")));
    }
    Ok(match tests.is_empty() {
        true => "FALSE".to_string(),
        false => format!("({})", tests.join(" OR ")),
    })
}

/// A definition with the sheet it is about.
struct Pivot {
    sheet: Sheet,
    definition: Definition,
}

impl Pivot {
    fn load(name: &str) -> Result<Self, String> {
        let found = Spi::connect(|client| {
            let mut table = client.select(
                "SELECT sheet_name, definition FROM pgsheet._pivots WHERE name = $1",
                None,
                &[name.into()],
            )?;
            match table.next() {
                Some(row) => Ok(row.get::<String>(1)?.zip(row.get::<pgrx::JsonB>(2)?)),
                None => Ok::<_, pgrx::spi::Error>(None),
            }
        })
        .map_err(|e| e.to_string())?;
        let (sheet, definition) =
            found.ok_or_else(|| format!("There is no pivot named '{name}'"))?;
        Ok(Self {
            sheet: Sheet::load(&sheet)?,
            definition: serde_json::from_value(definition.0).map_err(|e| e.to_string())?,
        })
    }

    fn fields(&self) -> impl Iterator<Item = &Field> {
        self.definition.rows.iter().chain(&self.definition.columns)
    }

    /// The rows that count, with the groups as g0, g1... and the columns for
    /// the values as x0, x1...
    fn rows_sql(&self) -> Result<String, String> {
        let mut select = Vec::new();
        for (i, field) in self.fields().enumerate() {
            let group = group_sql(&self.sheet, &field.column, field.by)?;
            select.push(format!("{group} AS g{i}"));
        }
        for (i, value) in self.definition.values.iter().enumerate() {
            let cast = match self.sheet.column(&value.column)?.sql_type.as_str() {
                "money" => "::numeric",
                _ => "",
            };
            let column = quote_ident(&value.column);
            select.push(format!("v.{column}{cast} AS x{i}"));
        }
        if select.is_empty() {
            select.push("1".to_string());
        }
        Ok(format!(
            "SELECT {} FROM {} v{}",
            select.join(", "),
            ident::view_name(self.sheet.name()),
            self.where_sql(&[])?
        ))
    }

    /// The filters, and more conditions.
    fn where_sql(&self, more: &[String]) -> Result<String, String> {
        let mut tests = more.to_vec();
        for filter in &self.definition.filters {
            tests.push(has_label(
                &self.sheet,
                &filter.column,
                filter.by,
                &filter.values,
            )?);
        }
        Ok(match tests.is_empty() {
            true => String::new(),
            false => format!(" WHERE {}", tests.join(" AND ")),
        })
    }

    fn values_sql(&self) -> Result<Vec<String>, String> {
        let values = self.definition.values.iter().enumerate();
        values
            .map(|(i, value)| {
                let sql_type = &self.sheet.column(&value.column)?.sql_type;
                let key = format!("{}/total", self.sheet.name());
                value.sql(&format!("q.x{i}"), sql_type, self.sheet.runs, &key)
            })
            .collect()
    }

    /// The query behind the view. `None` if there is nothing to show.
    fn view_sql(&self) -> Result<Option<String>, String> {
        let names = self.fields().map(Field::name);
        let names = names.chain(self.definition.values.iter().map(Measure::name));
        let names = distinct(names);
        if names.is_empty() {
            return Ok(None);
        }
        let groups: Vec<String> = (0..self.fields().count())
            .map(|i| format!("q.g{i}"))
            .collect();
        let select: Vec<String> = groups
            .iter()
            .cloned()
            .chain(self.values_sql()?)
            .zip(&names)
            .map(|(sql, name)| format!("{sql} AS {}", quote_ident(name)))
            .collect();
        Ok(Some(format!(
            "SELECT {} FROM ({}) q GROUP BY {}",
            select.join(", "),
            self.rows_sql()?,
            match groups.is_empty() {
                true => "()".to_string(),
                false => groups.join(", "),
            }
        )))
    }

    /// All groups: every combination of a level of the rows with one of the
    /// columns, so totals are calculated from the rows themselves.
    fn groups(&self) -> Result<Vec<Group>, String> {
        let (mut labels, mut totals, mut ranks) = (Vec::new(), Vec::new(), Vec::new());
        for (i, field) in self.fields().enumerate() {
            let group = format!("q.g{i}");
            labels.push(label_sql(&self.sheet, &field.column, field.by, &group)?);
            totals.push(format!("GROUPING({group}) = 1"));
            ranks.push(format!("dense_rank() OVER (ORDER BY {group} NULLS LAST)"));
        }
        let rollup = |range: std::ops::Range<usize>| {
            let groups: Vec<String> = range.map(|i| format!("q.g{i}")).collect();
            (!groups.is_empty()).then(|| format!("ROLLUP ({})", groups.join(", ")))
        };
        let depth = self.definition.rows.len();
        let sets: Vec<String> = [rollup(0..depth), rollup(depth..labels.len())]
            .into_iter()
            .flatten()
            .collect();
        let values = self.values_sql()?;
        let values: Vec<String> = values.iter().map(|v| format!("({v})::text")).collect();
        let sql = format!(
            "SELECT ARRAY[{}]::text[], ARRAY[{}]::boolean[], ARRAY[{}]::bigint[], ARRAY[{}]::text[]
             FROM ({}) q GROUP BY {} LIMIT {}",
            labels.join(", "),
            totals.join(", "),
            ranks.join(", "),
            values.join(", "),
            self.rows_sql()?,
            match sets.is_empty() {
                true => "()".to_string(),
                false => sets.join(", "),
            },
            MAX_GROUPS + 1
        );
        let is_number: Vec<bool> = self
            .definition
            .values
            .iter()
            .map(|value| {
                let sql_type = &self.sheet.column(&value.column)?.sql_type;
                let kind = Kind::of_type(sql_type);
                Ok(value.show == Show::Count || matches!(kind, Kind::Number | Kind::Dist))
            })
            .collect::<Result<_, String>>()?;
        let groups = Spi::connect(|client| {
            let mut groups = Vec::new();
            for row in client.select(&sql, None, &[])? {
                let totals: Vec<bool> = row.get(2)?.unwrap_or_default();
                let labels: Vec<Option<String>> = row.get(1)?.unwrap_or_default();
                let ranks: Vec<i64> = row.get(3)?.unwrap_or_default();
                let values: Vec<Option<String>> = row.get(4)?.unwrap_or_default();
                // A label or a rank only means something if it is no total
                let path = |range: std::ops::Range<usize>| -> Path {
                    let used = range.filter(|i| !totals[*i]);
                    used.map(|i| (ranks[i], labels[i].clone())).collect()
                };
                groups.push(Group {
                    row: path(0..depth),
                    column: path(depth..totals.len()),
                    values: values
                        .into_iter()
                        .zip(&is_number)
                        .map(|(text, is_number)| value_json(text, *is_number))
                        .collect(),
                });
            }
            Ok::<_, pgrx::spi::Error>(groups)
        })
        .map_err(|e| e.to_string())?;
        if groups.len() > MAX_GROUPS {
            return Err(too_large());
        }
        Ok(groups)
    }
}

fn too_large() -> String {
    "The pivot is too large to show. Add a filter, or use fewer columns or ones with fewer \
     different values"
        .to_string()
}

fn value_json(text: Option<String>, is_number: bool) -> Json {
    match text {
        None => Json::Null,
        // NaN and infinity have no place in JSON
        Some(text) if is_number => text.parse::<f64>().map_or(Json::Null, |n| json!(n)),
        Some(text) => json!(text),
    }
}

/// Names for the columns of a view: not too long, and no two the same.
fn distinct(names: impl Iterator<Item = String>) -> Vec<String> {
    let mut taken = HashSet::new();
    names
        .map(|name| {
            let mut unique = ident::cut(&name, 63).to_string();
            let mut number = 2;
            while !taken.insert(unique.clone()) {
                let suffix = format!("_{number}");
                unique = format!("{}{suffix}", ident::cut(&name, 63 - suffix.len()));
                number += 1;
            }
            unique
        })
        .collect()
}

// =============================================================================
// Layout
// =============================================================================

/// Labels from the outer field in, each with its place among its siblings.
/// Shorter than the number of fields for a total.
type Path = Vec<(i64, Option<String>)>;

struct Group {
    row: Path,
    column: Path,
    values: Vec<Json>,
}

fn key(path: &Path) -> Vec<i64> {
    path.iter().map(|p| p.0).collect()
}

fn unique<'a>(paths: impl Iterator<Item = &'a Path>) -> Vec<&'a Path> {
    let by_key: BTreeMap<Vec<i64>, &Path> = paths.map(|p| (key(p), p)).collect();
    by_key.into_values().collect()
}

/// The table, as `read_pivot` describes it.
fn layout(groups: Vec<Group>, sort: Sort) -> Result<Json, String> {
    let mut first_value: HashMap<&[(i64, Option<String>)], f64> = HashMap::new();
    if sort == Sort::Largest {
        for group in groups.iter().filter(|g| g.column.is_empty()) {
            if let Some(n) = group.values.first().and_then(Json::as_f64) {
                first_value.insert(&group.row, n);
            }
        }
    }
    let size = |path: &[(i64, Option<String>)]| first_value.get(path).copied();
    let by_row = |a: &&Path, b: &&Path| -> Ordering {
        let shared = a
            .iter()
            .zip(b.iter())
            .take_while(|(a, b)| a.0 == b.0)
            .count();
        if shared == a.len() || shared == b.len() {
            return match (a.is_empty(), b.is_empty()) {
                // The grand total goes last, other totals before their parts
                (false, false) | (true, true) => a.len().cmp(&b.len()),
                (a, _) => {
                    if a {
                        Ordering::Greater
                    } else {
                        Ordering::Less
                    }
                }
            };
        }
        // Empty values go last
        let larger = match (size(&a[..=shared]), size(&b[..=shared])) {
            (Some(a), Some(b)) => b.total_cmp(&a),
            (a, b) => b.is_some().cmp(&a.is_some()),
        };
        larger.then(a[shared].0.cmp(&b[shared].0))
    };
    let by_column = |a: &&Path, b: &&Path| -> Ordering {
        let shared = a
            .iter()
            .zip(b.iter())
            .take_while(|(a, b)| a.0 == b.0)
            .count();
        match (a.get(shared), b.get(shared)) {
            (Some(a), Some(b)) => a.0.cmp(&b.0),
            // Totals after their parts
            (a, b) => a.is_none().cmp(&b.is_none()),
        }
    };
    let mut rows = unique(groups.iter().map(|g| &g.row));
    let mut columns = unique(groups.iter().map(|g| &g.column));
    rows.sort_by(by_row);
    columns.sort_by(by_column);

    let values = groups.first().map_or(0, |g| g.values.len());
    if rows.len() * columns.len() * values.max(1) > MAX_CELLS {
        return Err(too_large());
    }
    let index = |paths: &[&Path]| -> HashMap<Vec<i64>, usize> {
        paths.iter().enumerate().map(|(i, p)| (key(p), i)).collect()
    };
    let (row_index, column_index) = (index(&rows), index(&columns));
    let mut cells = vec![vec![json!(vec![Json::Null; values]); columns.len()]; rows.len()];
    for group in &groups {
        let (row, column) = (
            row_index[&key(&group.row)],
            column_index[&key(&group.column)],
        );
        cells[row][column] = json!(group.values);
    }
    let labels = |paths: Vec<&Path>| -> Vec<Vec<Option<String>>> {
        let labels = |p: &Path| p.iter().map(|(_, label)| label.clone()).collect();
        paths.into_iter().map(labels).collect()
    };
    Ok(json!({ "rows": labels(rows), "columns": labels(columns), "cells": cells }))
}

// =============================================================================
// Functions
// =============================================================================

pub fn set(name: &str, sheet: &str, definition: Json) -> Result<(), String> {
    crate::governance::require_owner(sheet)?;
    if name.trim() != name || name.is_empty() || name.len() > MAX_NAME {
        return Err(format!(
            "Invalid pivot name '{name}': use 1 to {MAX_NAME} bytes without surrounding spaces"
        ));
    }
    let definition: Definition =
        serde_json::from_value(definition).map_err(|e| format!("The pivot is not valid: {e}"))?;
    if definition.rows.len() + definition.columns.len() > MAX_FIELDS
        || definition.values.len() > MAX_VALUES
    {
        return Err(format!(
            "A pivot has at most {MAX_FIELDS} columns to group by and {MAX_VALUES} values"
        ));
    }
    if let Some((chart, of)) = crate::charts::user_of_pivot(name)? {
        if of != sheet {
            return Err(format!(
                "Pivot '{name}' is shown by chart '{chart}' of sheet '{of}', so it stays with \
                 that sheet"
            ));
        }
    }
    let pivot = Pivot {
        sheet: Sheet::load(sheet)?,
        definition,
    };
    // Finds columns that do not exist or do not fit
    pivot.view_sql()?;
    Spi::run_with_args(
        "INSERT INTO pgsheet._pivots (name, sheet_name, definition) VALUES ($1, $2, $3)
         ON CONFLICT (name) DO UPDATE SET sheet_name = $2, definition = $3",
        &[
            name.into(),
            sheet.into(),
            pgrx::JsonB(json!(pivot.definition)).into(),
        ],
    )
    .map_err(|e| e.to_string())?;
    create_view(name, &pivot)
}

fn create_view(name: &str, pivot: &Pivot) -> Result<(), String> {
    let view = ident::pivot_view(name);
    Spi::run(&format!("DROP VIEW IF EXISTS {view} CASCADE")).map_err(|e| e.to_string())?;
    let Some(query) = pivot.view_sql()? else {
        return Ok(());
    };
    Spi::run(&format!(
        "CREATE VIEW {view} WITH (security_invoker = true) AS {query}"
    ))
    .map_err(|e| e.to_string())?;
    sheets::grant_to_app_user("SELECT", &view)
}

pub fn drop(name: &str) -> Result<(), String> {
    crate::governance::require_owner_of("_pivots", name)?;
    if let Some((chart, _)) = crate::charts::user_of_pivot(name)? {
        return Err(format!(
            "Pivot '{name}' is shown by chart '{chart}'; drop that first"
        ));
    }
    let found = Spi::get_one_with_args::<i64>(
        "WITH gone AS (DELETE FROM pgsheet._pivots WHERE name = $1 RETURNING 1)
         SELECT count(*) FROM gone",
        &[name.into()],
    );
    if found.map_err(|e| e.to_string())? != Some(1) {
        return Err(format!("There is no pivot named '{name}'"));
    }
    let view = ident::pivot_view(name);
    Spi::run(&format!("DROP VIEW IF EXISTS {view} CASCADE")).map_err(|e| e.to_string())
}

pub fn all() -> Result<Vec<(String, String, pgrx::JsonB)>, String> {
    Spi::connect(|client| {
        let table = client.select(
            "SELECT name, sheet_name, definition FROM pgsheet._pivots ORDER BY name",
            None,
            &[],
        )?;
        let mut found = Vec::new();
        for row in table {
            if let (Some(name), Some(sheet), Some(definition)) =
                (row.get(1)?, row.get(2)?, row.get(3)?)
            {
                found.push((name, sheet, definition));
            }
        }
        Ok::<_, pgrx::spi::Error>(found)
    })
    .map_err(|e| e.to_string())
}

pub fn read(name: &str) -> Result<Json, String> {
    let pivot = Pivot::load(name)?;
    let mut table = layout(pivot.groups()?, pivot.definition.sort)?;
    let values = pivot.definition.values.iter().map(Measure::name);
    table["values"] = json!(values.collect::<Vec<_>>());
    Ok(table)
}

/// Rows of the sheet behind one cell of the table.
pub fn rows_behind(
    name: &str,
    row_labels: Json,
    column_labels: Json,
    max_rows: i32,
) -> Result<Json, String> {
    let pivot = Pivot::load(name)?;
    let mut tests = Vec::new();
    let definition = &pivot.definition;
    for (fields, labels) in [
        (&definition.rows, row_labels),
        (&definition.columns, column_labels),
    ] {
        let labels: Vec<Option<String>> = serde_json::from_value(labels)
            .map_err(|_| "Labels are a JSON array of texts and nulls".to_string())?;
        if labels.len() > fields.len() {
            return Err("There are more labels than columns to group by".to_string());
        }
        for (field, label) in fields.iter().zip(labels) {
            tests.push(has_label(&pivot.sheet, &field.column, field.by, &[label])?);
        }
    }
    let sql = format!(
        "SELECT jsonb_build_object('total', count(*), 'rows',
                    COALESCE(jsonb_agg(r.row ORDER BY r.n) FILTER (WHERE r.n <= $1), '[]'))
         FROM (SELECT row_number() OVER (ORDER BY v.\"id\") AS n, to_jsonb(v) AS row
               FROM {} v{}) r",
        ident::view_name(pivot.sheet.name()),
        pivot.where_sql(&tests)?
    );
    Spi::get_one_with_args::<pgrx::JsonB>(&sql, &[max_rows.into()])
        .map_err(|e| e.to_string())?
        .map(|found| found.0)
        .ok_or_else(|| "Failed to read the rows".to_string())
}

/// The labels of a column with the number of rows of each, to choose a filter
/// from.
pub fn labels(sheet: &str, column: &str, by: Option<&str>, limit: i32) -> Result<Json, String> {
    let by: Option<By> = serde_json::from_value(json!(by))
        .map_err(|_| "Dates can be grouped by year, quarter, month or day".to_string())?;
    let sheet = Sheet::load(sheet)?;
    let group = group_sql(&sheet, column, by)?;
    let label = label_sql(&sheet, column, by, "g")?;
    let sql = format!(
        "SELECT COALESCE(jsonb_agg(jsonb_build_array(label, n) ORDER BY i), '[]') FROM (
             SELECT {label} AS label, count(*) AS n, row_number() OVER (ORDER BY g NULLS LAST) AS i
             FROM (SELECT {group} AS g FROM {} v) q GROUP BY g ORDER BY g NULLS LAST LIMIT $1) r",
        ident::view_name(sheet.name())
    );
    Spi::get_one_with_args::<pgrx::JsonB>(&sql, &[limit.into()])
        .map_err(|e| e.to_string())?
        .map(|found| found.0)
        .ok_or_else(|| "Failed to read the labels".to_string())
}

/// Labels of a column in the order of a pivot, without their counts.
pub fn label_list(
    sheet: &str,
    column: &str,
    by: Option<By>,
) -> Result<Vec<Option<String>>, String> {
    let found = labels(sheet, column, by.map(By::word), MAX_GROUPS as i32)?;
    let pairs: Vec<(Option<String>, i64)> =
        serde_json::from_value(found).map_err(|e| e.to_string())?;
    Ok(pairs.into_iter().map(|(label, _)| label).collect())
}

/// The label of every row of a sheet, by its key.
pub fn row_labels(
    sheet: &str,
    column: &str,
    by: Option<By>,
) -> Result<HashMap<[u8; 16], Option<String>>, String> {
    let loaded = Sheet::load(sheet)?;
    let label = label_sql(&loaded, column, by, &group_sql(&loaded, column, by)?)?;
    let sql = format!(
        "SELECT v.\"id\", {label} FROM {} v",
        ident::view_name(sheet)
    );
    Spi::connect(|client| {
        let mut found = HashMap::new();
        for row in client.select(&sql, None, &[])? {
            if let Some(key) = row.get::<pgrx::Uuid>(1)? {
                found.insert(*key.as_bytes(), row.get::<String>(2)?);
            }
        }
        Ok::<_, pgrx::spi::Error>(found)
    })
    .map_err(|e| e.to_string())
}

/// Store a definition that came from a file.
pub fn put(name: &str, sheet: &str, definition: &Definition) -> Result<(), String> {
    set(name, sheet, json!(definition))
}

// =============================================================================
// In step with the sheet
// =============================================================================

/// The definition of one pivot.
pub fn of_name(name: &str) -> Result<Definition, String> {
    Ok(Pivot::load(name)?.definition)
}

pub fn of_sheet(sheet: &str) -> Result<Vec<(String, Definition)>, String> {
    let mut found = Vec::new();
    for (name, of, definition) in all()? {
        if of == sheet {
            let definition = serde_json::from_value(definition.0).map_err(|e| e.to_string())?;
            found.push((name, definition));
        }
    }
    Ok(found)
}

/// Make the views again after the sheet's own view was.
pub fn rebuild_views(sheet: &str) -> Result<(), String> {
    for (name, definition) in of_sheet(sheet)? {
        let pivot = Pivot {
            sheet: Sheet::load(sheet)?,
            definition,
        };
        // A column can have another type now, such as text instead of numbers
        match pivot.view_sql() {
            Ok(_) => create_view(&name, &pivot)?,
            Err(e) => pgrx::warning!("Pivot '{name}' cannot be shown any more: {e}"),
        }
    }
    Ok(())
}

impl Definition {
    fn columns_mut(&mut self) -> impl Iterator<Item = &mut String> {
        let fields = self.rows.iter_mut().chain(&mut self.columns);
        fields
            .map(|f| &mut f.column)
            .chain(self.values.iter_mut().map(|v| &mut v.column))
            .chain(self.filters.iter_mut().map(|f| &mut f.column))
    }
}

/// The first pivot that uses a column.
pub fn user_of(sheet: &str, column: &str) -> Result<Option<String>, String> {
    let mut pivots = of_sheet(sheet)?.into_iter();
    let uses = |(_, d): &mut (String, Definition)| d.columns_mut().any(|c| c == column);
    Ok(pivots.find_map(|mut p| uses(&mut p).then_some(p.0)))
}

/// Follow a renamed column. The views follow when the sheet's view is made
/// again.
pub fn rename_column(sheet: &str, old: &str, new: &str) -> Result<(), String> {
    for (name, mut definition) in of_sheet(sheet)? {
        for column in definition.columns_mut().filter(|c| *c == old) {
            *column = new.to_string();
        }
        Spi::run_with_args(
            "UPDATE pgsheet._pivots SET definition = $2 WHERE name = $1 AND definition <> $2",
            &[name.into(), pgrx::JsonB(json!(definition)).into()],
        )
        .map_err(|e| e.to_string())?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn path(text: &str) -> Path {
        // "b/y" with a letter's place in the alphabet as its rank
        let labels = text.split('/').filter(|l| !l.is_empty());
        labels
            .map(|l| (i64::from(l.as_bytes()[0]), Some(l.to_string())))
            .collect()
    }

    fn table(groups: &[(&str, &str, f64)], sort: Sort) -> Json {
        let groups = groups.iter().map(|(row, column, value)| Group {
            row: path(row),
            column: path(column),
            values: vec![json!(value)],
        });
        layout(groups.collect(), sort).unwrap()
    }

    const GROUPS: &[(&str, &str, f64)] = &[
        ("", "", 10.0),
        ("", "q", 10.0),
        ("a", "", 3.0),
        ("a/x", "", 3.0),
        ("a/x", "q", 3.0),
        ("b", "", 7.0),
        ("b/x", "", 1.0),
        ("b/y", "", 6.0),
        ("b/y", "q", 6.0),
    ];

    #[test]
    fn totals_go_with_their_parts() {
        let shown = table(GROUPS, Sort::Label);
        assert_eq!(
            shown["rows"],
            json!([["a"], ["a", "x"], ["b"], ["b", "x"], ["b", "y"], []])
        );
        assert_eq!(shown["columns"], json!([["q"], []]));
        assert_eq!(shown["cells"][3], json!([[null], [1.0]]));
        assert_eq!(shown["cells"][5], json!([[10.0], [10.0]]));
    }

    #[test]
    fn largest_first_at_every_level() {
        let shown = table(GROUPS, Sort::Largest);
        assert_eq!(
            shown["rows"],
            json!([["b"], ["b", "y"], ["b", "x"], ["a"], ["a", "x"], []])
        );
    }

    #[test]
    fn column_totals_come_after() {
        let groups = &[
            ("", "", 1.0),
            ("", "a", 1.0),
            ("", "a/p", 1.0),
            ("", "a/q", 1.0),
            ("", "b", 1.0),
            ("", "b/p", 1.0),
        ];
        let shown = table(groups, Sort::Label);
        assert_eq!(
            shown["columns"],
            json!([["a", "p"], ["a", "q"], ["a"], ["b", "p"], ["b"], []])
        );
        assert_eq!(shown["rows"], json!([[]]));
    }

    #[test]
    fn names_are_distinct() {
        let long = "x".repeat(80);
        let names = ["a", "a", "b", "a_2", &long, &long].map(String::from);
        let names = distinct(names.into_iter());
        assert_eq!(names[..4], ["a", "a_2", "b", "a_2_2"]);
        assert_eq!((names[4].len(), names[5].len()), (63, 63));
        assert_ne!(names[4], names[5]);
    }

    #[test]
    fn definitions_are_checked() {
        let parse = |text: &str| serde_json::from_str::<Definition>(text);
        assert!(parse("{}").is_ok());
        let full = r#"{"rows":[{"column":"a","by":"month"}],"columns":[],
            "values":[{"column":"b","show":"sum"}],
            "filters":[{"column":"c","values":["x",null]}],"sort":"largest"}"#;
        assert_eq!(parse(full).unwrap().values[0].name(), "Sum of b");
        for bad in [
            r#"{"row":[]}"#,
            r#"{"values":[{"column":"b"}]}"#,
            r#"{"values":[{"column":"b","show":"drop"}]}"#,
            r#"{"rows":[{"column":"a","by":"week"}]}"#,
        ] {
            assert!(parse(bad).is_err(), "{bad}");
        }
    }
}
