//! Charts: a saved picture of a sheet or of a pivot.
//!
//! See design/pg_sheet/charts.md.

use pgrx::prelude::*;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value as Json};

use crate::ident::{self, quote_ident};
use crate::pivots;
use crate::sheets::Sheet;
use crate::translate::Kind;

const MAX_NAME: usize = 100;
const MAX_TITLE: usize = 255;
/// Series over a sheet: as many as there are colours.
pub const MAX_SERIES: usize = 8;
/// Points of a chart over a sheet. More is a job for a pivot.
pub const MAX_POINTS: usize = 10_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ChartKind {
    Column,
    Bar,
    Line,
    Area,
    Pie,
    Scatter,
}

impl ChartKind {
    pub fn to_file(self) -> xlsx_core::chart::Kind {
        use xlsx_core::chart::Kind as K;
        match self {
            Self::Column => K::Column,
            Self::Bar => K::Bar,
            Self::Line => K::Line,
            Self::Area => K::Area,
            Self::Pie => K::Pie,
            Self::Scatter => K::Scatter,
        }
    }

    pub fn of_file(kind: xlsx_core::chart::Kind) -> Self {
        use xlsx_core::chart::Kind as K;
        match kind {
            K::Column => Self::Column,
            K::Bar => Self::Bar,
            K::Line => Self::Line,
            K::Area => Self::Area,
            K::Pie => Self::Pie,
            K::Scatter => Self::Scatter,
        }
    }

    fn word(self) -> &'static str {
        self.to_file().word()
    }
}

fn is_false(b: &bool) -> bool {
    !b
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Definition {
    pub kind: ChartKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pivot: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub categories: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub series: Vec<String>,
    #[serde(default, skip_serializing_if = "is_false")]
    pub stacked: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub x_title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub y_title: Option<String>,
}

impl Definition {
    /// Empty titles are no titles.
    fn tidy(&mut self) {
        for title in [&mut self.title, &mut self.x_title, &mut self.y_title] {
            if title.as_deref().is_some_and(|t| t.trim().is_empty()) {
                *title = None;
            }
        }
    }

    /// Checks that need no sheet.
    fn check_shape(&self) -> Result<(), String> {
        let kind = self.kind.word();
        if self.stacked
            && !matches!(
                self.kind,
                ChartKind::Column | ChartKind::Bar | ChartKind::Area
            )
        {
            return Err(format!("A {kind} chart cannot be stacked"));
        }
        for title in [&self.title, &self.x_title, &self.y_title]
            .into_iter()
            .flatten()
        {
            if title.chars().count() > MAX_TITLE {
                return Err(format!("A title has at most {MAX_TITLE} characters"));
            }
        }
        if self.pivot.is_some() {
            if self.categories.is_some() || !self.series.is_empty() {
                return Err(
                    "A chart over a pivot takes its categories and series from the pivot"
                        .to_string(),
                );
            }
            return Ok(());
        }
        if self.series.is_empty() || self.series.len() > MAX_SERIES {
            return Err(format!(
                "A chart over a sheet has 1 to {MAX_SERIES} series, or a pivot"
            ));
        }
        if self.kind == ChartKind::Pie && self.series.len() > 1 {
            return Err("A pie shows one series".to_string());
        }
        if self.kind == ChartKind::Scatter && self.categories.is_none() {
            return Err("A scatter chart needs categories: the column of its x axis".to_string());
        }
        Ok(())
    }

    fn check(&self, sheet: &Sheet) -> Result<(), String> {
        self.check_shape()?;
        if let Some(pivot) = &self.pivot {
            let of = pivots::of_sheet(sheet.name())?;
            if !of.iter().any(|(name, _)| name == pivot) {
                return Err(format!(
                    "Sheet '{}' has no pivot named '{pivot}'",
                    sheet.name()
                ));
            }
            return Ok(());
        }
        for column in &self.series {
            let sql_type = &sheet.column(column)?.sql_type;
            if Kind::of_type(sql_type) != Kind::Number {
                return Err(format!(
                    "Column '{column}' cannot be a series: it holds {sql_type}, not numbers"
                ));
            }
        }
        if let Some(column) = &self.categories {
            let sql_type = &sheet.column(column)?.sql_type;
            let fits = matches!(
                Kind::of_type(sql_type),
                Kind::Number | Kind::Date | Kind::Timestamp
            );
            if self.kind == ChartKind::Scatter && !fits {
                return Err(format!(
                    "Column '{column}' cannot be the x axis of a scatter chart: it holds \
                     {sql_type}, not numbers or dates"
                ));
            }
        }
        Ok(())
    }

    pub fn columns_mut(&mut self) -> impl Iterator<Item = &mut String> {
        self.categories.iter_mut().chain(self.series.iter_mut())
    }
}

// =============================================================================
// Functions
// =============================================================================

pub fn set(name: &str, sheet: &str, definition: Json) -> Result<(), String> {
    crate::governance::require_owner(sheet)?;
    crate::governance::require_owner_of("_charts", name)?;
    if name.trim() != name || name.is_empty() || name.len() > MAX_NAME {
        return Err(format!(
            "Invalid chart name '{name}': use 1 to {MAX_NAME} bytes without surrounding spaces"
        ));
    }
    let mut definition: Definition =
        serde_json::from_value(definition).map_err(|e| format!("The chart is not valid: {e}"))?;
    definition.tidy();
    definition.check(&Sheet::load(sheet)?)?;
    Spi::run_with_args(
        "INSERT INTO pgsheet._charts (name, sheet_name, definition) VALUES ($1, $2, $3)
         ON CONFLICT (name) DO UPDATE SET sheet_name = $2, definition = $3",
        &[
            name.into(),
            sheet.into(),
            pgrx::JsonB(json!(definition)).into(),
        ],
    )
    .map_err(|e| e.to_string())
}

/// Store a definition that came from a file.
pub fn put(name: &str, sheet: &str, definition: &Definition) -> Result<(), String> {
    set(name, sheet, json!(definition))
}

pub fn drop(name: &str) -> Result<(), String> {
    crate::governance::require_owner_of("_charts", name)?;
    let found = Spi::get_one_with_args::<i64>(
        "WITH gone AS (DELETE FROM pgsheet._charts WHERE name = $1 RETURNING 1)
         SELECT count(*) FROM gone",
        &[name.into()],
    );
    if found.map_err(|e| e.to_string())? != Some(1) {
        return Err(format!("There is no chart named '{name}'"));
    }
    Ok(())
}

pub fn all() -> Result<Vec<(String, String, pgrx::JsonB)>, String> {
    Spi::connect(|client| {
        let table = client.select(
            "SELECT name, sheet_name, definition FROM pgsheet._charts ORDER BY name",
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

fn load(name: &str) -> Result<(String, Definition), String> {
    let found = all()?.into_iter().find(|(n, _, _)| n == name);
    let (_, sheet, definition) =
        found.ok_or_else(|| format!("There is no chart named '{name}'"))?;
    let definition = serde_json::from_value(definition.0).map_err(|e| e.to_string())?;
    Ok((sheet, definition))
}

/// The categories and series from the current data.
pub fn read(name: &str) -> Result<Json, String> {
    let (sheet, definition) = load(name)?;
    let (categories, series) = match &definition.pivot {
        Some(pivot) => over_pivot(pivot)?,
        None => over_sheet(&Sheet::load(&sheet)?, &definition)?,
    };
    Ok(json!({
        "kind": definition.kind,
        "stacked": definition.stacked,
        "title": definition.title,
        "x_title": definition.x_title,
        "y_title": definition.y_title,
        "pivot": definition.pivot,
        "categories": categories,
        "series": series,
    }))
}

/// One point per row, in the order of the sheet.
fn over_sheet(sheet: &Sheet, definition: &Definition) -> Result<(Json, Json), String> {
    let category = match &definition.categories {
        Some(column) => {
            sheet.column(column)?;
            format!("to_jsonb(v.{})", quote_ident(column))
        }
        None => "to_jsonb(row_number() OVER (ORDER BY v.\"id\"))".to_string(),
    };
    let mut select = vec![format!("{category} AS c")];
    let mut lists = Vec::new();
    for (i, column) in definition.series.iter().enumerate() {
        sheet.column(column)?;
        select.push(format!("(v.{})::float8 AS s{i}", quote_ident(column)));
        lists.push(format!(
            "COALESCE(jsonb_agg(to_jsonb(q.s{i}) ORDER BY q.n), '[]')"
        ));
    }
    let sql = format!(
        "SELECT jsonb_build_array(count(*),
                    COALESCE(jsonb_agg(jsonb_build_array(q.c) ORDER BY q.n), '[]'),
                    jsonb_build_array({}))
         FROM (SELECT row_number() OVER (ORDER BY v.\"id\") AS n, {}
               FROM {} v ORDER BY v.\"id\" LIMIT {}) q",
        lists.join(", "),
        select.join(", "),
        ident::view_name(sheet.name()),
        MAX_POINTS + 1
    );
    let found = Spi::get_one::<pgrx::JsonB>(&sql)
        .map_err(|e| e.to_string())?
        .ok_or_else(|| "Failed to read the chart".to_string())?
        .0;
    if found[0].as_u64().unwrap_or(0) > MAX_POINTS as u64 {
        return Err(format!(
            "Sheet '{}' has more than {MAX_POINTS} rows, too many to chart one by one; \
             chart a pivot of it instead",
            sheet.name()
        ));
    }
    let series: Vec<Json> = definition
        .series
        .iter()
        .zip(found[2].as_array().cloned().unwrap_or_default())
        .map(|(name, values)| json!({ "name": name, "values": values }))
        .collect();
    Ok((found[1].clone(), json!(series)))
}

fn label(value: &Json) -> String {
    match value {
        Json::Null => "(blank)".to_string(),
        Json::String(s) => s.clone(),
        other => other.to_string(),
    }
}

/// The pivot's rows without subtotals, and a series per column and value.
fn over_pivot(pivot: &str) -> Result<(Json, Json), String> {
    let definition = pivots::of_name(pivot)?;
    let table = pivots::read(pivot)?;
    let depth = |key: &str, fields: usize| -> Vec<(usize, Vec<String>)> {
        let paths = table[key].as_array().cloned().unwrap_or_default();
        paths
            .iter()
            .enumerate()
            .filter_map(|(i, path)| {
                let path = path.as_array()?;
                (path.len() == fields).then(|| (i, path.iter().map(label).collect()))
            })
            .collect()
    };
    let rows = depth("rows", definition.rows.len());
    let columns = depth("columns", definition.columns.len());
    let values: Vec<String> = definition.values.iter().map(|v| v.name()).collect();
    let mut series = Vec::new();
    for (c, labels) in &columns {
        for (v, value) in values.iter().enumerate() {
            let mut name = labels.clone();
            if values.len() > 1 || name.is_empty() {
                name.push(value.clone());
            }
            let points: Vec<Json> = rows
                .iter()
                .map(|(r, _)| table["cells"][r][c][v].clone())
                .collect();
            series.push(json!({ "name": name.join(" - "), "values": points }));
        }
    }
    let categories: Vec<Json> = rows
        .iter()
        .map(|(_, labels)| match labels.is_empty() {
            true => json!(["Total"]),
            false => json!(labels),
        })
        .collect();
    Ok((json!(categories), json!(series)))
}

// =============================================================================
// In step with the sheet
// =============================================================================

/// The first chart that uses a column.
pub fn user_of(sheet: &str, column: &str) -> Result<Option<String>, String> {
    for (name, mut definition) in of_sheet(sheet)? {
        if definition.columns_mut().any(|c| c == column) {
            return Ok(Some(name));
        }
    }
    Ok(None)
}

/// The first chart that shows a pivot.
pub fn user_of_pivot(pivot: &str) -> Result<Option<(String, String)>, String> {
    for (name, sheet, definition) in all()? {
        let definition: Definition =
            serde_json::from_value(definition.0).map_err(|e| e.to_string())?;
        if definition.pivot.as_deref() == Some(pivot) {
            return Ok(Some((name, sheet)));
        }
    }
    Ok(None)
}

pub fn rename_column(sheet: &str, old: &str, new: &str) -> Result<(), String> {
    for (name, mut definition) in of_sheet(sheet)? {
        for column in definition.columns_mut().filter(|c| *c == old) {
            *column = new.to_string();
        }
        Spi::run_with_args(
            "UPDATE pgsheet._charts SET definition = $2 WHERE name = $1 AND definition <> $2",
            &[name.into(), pgrx::JsonB(json!(definition)).into()],
        )
        .map_err(|e| e.to_string())?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn definition(text: &str) -> Definition {
        serde_json::from_str(text).unwrap()
    }

    #[test]
    fn shapes_are_checked() {
        let fails = |text: &str| definition(text).check_shape().unwrap_err();
        assert!(
            fails(r#"{"kind": "line", "series": ["a"], "stacked": true}"#)
                .contains("cannot be stacked")
        );
        assert!(fails(r#"{"kind": "pie", "series": ["a", "b"]}"#).contains("one series"));
        assert!(fails(r#"{"kind": "scatter", "series": ["a"]}"#).contains("x axis"));
        assert!(fails(r#"{"kind": "bar"}"#).contains("1 to 8 series"));
        assert!(
            fails(r#"{"kind": "bar", "pivot": "p", "series": ["a"]}"#).contains("from the pivot")
        );
        assert!(
            definition(r#"{"kind": "area", "pivot": "p", "stacked": true}"#)
                .check_shape()
                .is_ok()
        );
        assert!(serde_json::from_str::<Definition>(r#"{"kind": "donut"}"#).is_err());
    }

    #[test]
    fn empty_titles_go() {
        let mut found = definition(r#"{"kind": "bar", "series": ["a"], "title": " "}"#);
        found.tidy();
        assert_eq!(found.title, None);
        assert_eq!(
            json!(found),
            json!({"kind": "bar", "series": ["a"]}),
            "defaults are left out"
        );
    }
}
