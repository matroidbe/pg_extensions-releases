//! Filters: conditions on a sheet's rows, written as JSON, checked and compiled
//! to SQL here. See design/pg_sheet/filters.md.

use serde_json::{json, Map, Value as Json};

use crate::ident::{quote_ident, quote_literal};
use crate::translate::Kind;

/// A filter: one condition, or all or any of filters.
#[derive(Debug, Clone, PartialEq)]
pub enum Filter {
    All(Vec<Filter>),
    Any(Vec<Filter>),
    Is(Condition),
}

/// One condition on one column. Only the parts its test needs are set.
#[derive(Debug, Clone, PartialEq)]
pub struct Condition {
    pub column: String,
    pub is: Test,
    pub value: Option<Json>,
    pub values: Option<Vec<Json>>,
    pub from: Option<Json>,
    pub to: Option<Json>,
    pub n: Option<i64>,
    pub period: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Test {
    In,
    NotIn,
    Blank,
    NotBlank,
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
    Between,
    Contains,
    NotContains,
    Begins,
    Ends,
    Top,
    Bottom,
    AboveAverage,
    BelowAverage,
    InPeriod,
    NotInPeriod,
}

const TESTS: &[(&str, Test)] = &[
    ("in", Test::In),
    ("not in", Test::NotIn),
    ("blank", Test::Blank),
    ("not blank", Test::NotBlank),
    ("=", Test::Eq),
    ("<>", Test::Ne),
    ("<", Test::Lt),
    ("<=", Test::Le),
    (">", Test::Gt),
    (">=", Test::Ge),
    ("between", Test::Between),
    ("contains", Test::Contains),
    ("not contains", Test::NotContains),
    ("begins", Test::Begins),
    ("ends", Test::Ends),
    ("top", Test::Top),
    ("bottom", Test::Bottom),
    ("above average", Test::AboveAverage),
    ("below average", Test::BelowAverage),
    ("in period", Test::InPeriod),
    ("not in period", Test::NotInPeriod),
];

/// Periods around today; each is a range of dates, from included, to not.
pub const PERIODS: &[&str] = &[
    "today",
    "yesterday",
    "tomorrow",
    "this week",
    "last week",
    "next week",
    "this month",
    "last month",
    "next month",
    "this quarter",
    "last quarter",
    "next quarter",
    "this year",
    "last year",
    "next year",
    "year to date",
    "last days",
    "next days",
];

impl Test {
    pub fn word(self) -> &'static str {
        TESTS
            .iter()
            .find(|(_, t)| *t == self)
            .map(|(w, _)| *w)
            .unwrap_or("")
    }

    /// The keys a condition with this test has, besides column and is.
    fn keys(self, period: Option<&str>) -> &'static [&'static str] {
        match self {
            Self::In | Self::NotIn => &["values"],
            Self::Blank | Self::NotBlank | Self::AboveAverage | Self::BelowAverage => &[],
            Self::Between => &["from", "to"],
            Self::Top | Self::Bottom => &["n"],
            Self::InPeriod | Self::NotInPeriod => match period {
                Some("last days" | "next days") => &["period", "n"],
                _ => &["period"],
            },
            _ => &["value"],
        }
    }
}

impl Filter {
    pub fn parse(json: &Json) -> Result<Self, String> {
        let Some(object) = json.as_object() else {
            return Err(
                "A filter is an object: a condition, or {\"all\": […]} or {\"any\": […]}"
                    .to_string(),
            );
        };
        let group = |key: &str| -> Result<Option<Vec<Filter>>, String> {
            match object.get(key) {
                None => Ok(None),
                Some(Json::Array(parts)) => parts
                    .iter()
                    .map(Filter::parse)
                    .collect::<Result<_, _>>()
                    .map(Some),
                Some(_) => Err(format!("\"{key}\" takes a list of filters")),
            }
        };
        if object.contains_key("all") || object.contains_key("any") {
            if object.len() != 1 {
                return Err(
                    "A group of filters has only \"all\" or only \"any\", and nothing else"
                        .to_string(),
                );
            }
            if let Some(parts) = group("all")? {
                return Ok(Self::All(parts));
            }
            return Ok(Self::Any(group("any")?.unwrap_or_default()));
        }
        Condition::parse(object).map(Self::Is)
    }

    pub fn to_json(&self) -> Json {
        match self {
            Self::All(parts) => {
                json!({"all": parts.iter().map(Filter::to_json).collect::<Vec<_>>()})
            }
            Self::Any(parts) => {
                json!({"any": parts.iter().map(Filter::to_json).collect::<Vec<_>>()})
            }
            Self::Is(condition) => condition.to_json(),
        }
    }

    /// The columns it uses, to rename them.
    pub fn columns_mut(&mut self) -> Box<dyn Iterator<Item = &mut String> + '_> {
        match self {
            Self::All(parts) | Self::Any(parts) => {
                Box::new(parts.iter_mut().flat_map(Filter::columns_mut))
            }
            Self::Is(condition) => Box::new(std::iter::once(&mut condition.column)),
        }
    }
}

impl Condition {
    fn parse(object: &Map<String, Json>) -> Result<Self, String> {
        let column = match object.get("column") {
            Some(Json::String(c)) => c.clone(),
            _ => return Err("A condition needs \"column\": the name of a column".to_string()),
        };
        let word = match object.get("is") {
            Some(Json::String(w)) => w.as_str(),
            _ => {
                return Err(format!(
                    "The condition on '{column}' needs \"is\", such as \"in\" or \">\""
                ))
            }
        };
        let Some(&(_, is)) = TESTS.iter().find(|(w, _)| *w == word) else {
            let known: Vec<&str> = TESTS.iter().map(|(w, _)| *w).collect();
            return Err(format!(
                "Unknown test '{word}'; use one of: {}",
                known.join(", ")
            ));
        };
        let period = object.get("period").and_then(Json::as_str);
        let keys = is.keys(period);
        for key in object.keys() {
            if key != "column" && key != "is" && !keys.contains(&key.as_str()) {
                return Err(format!("A condition '{word}' has no '{key}'"));
            }
        }
        for key in keys {
            if !object.contains_key(*key) {
                return Err(format!("A condition '{word}' on '{column}' needs '{key}'"));
            }
        }
        let n = match object.get("n") {
            None => None,
            Some(n) => match n.as_i64() {
                Some(n) if n >= 1 => Some(n),
                _ => {
                    return Err(format!(
                        "'n' of the condition on '{column}' must be a whole number, at least 1"
                    ))
                }
            },
        };
        let values = match object.get("values") {
            None => None,
            Some(Json::Array(values)) => Some(values.clone()),
            Some(_) => return Err(format!("'values' of the condition on '{column}' is a list")),
        };
        if let Some(p) = object.get("period") {
            if !p.as_str().is_some_and(|p| PERIODS.contains(&p)) {
                let given = text_of(p).unwrap_or_else(|| p.to_string());
                return Err(format!(
                    "Unknown period '{given}'; use one of: {}",
                    PERIODS.join(", ")
                ));
            }
        }
        Ok(Self {
            column,
            is,
            value: object.get("value").cloned(),
            values,
            from: object.get("from").cloned(),
            to: object.get("to").cloned(),
            n,
            period: period.map(str::to_string),
        })
    }

    fn to_json(&self) -> Json {
        let mut object = Map::new();
        object.insert("column".into(), json!(self.column));
        object.insert("is".into(), json!(self.is.word()));
        let parts = [
            ("value", self.value.clone()),
            ("values", self.values.clone().map(Json::Array)),
            ("from", self.from.clone()),
            ("to", self.to.clone()),
            ("n", self.n.map(|n| json!(n))),
            ("period", self.period.clone().map(Json::String)),
        ];
        for (key, value) in parts {
            if let Some(value) = value {
                object.insert(key.into(), value);
            }
        }
        Json::Object(object)
    }
}

/// What compiling needs to know of a sheet: its view and its columns' types.
pub struct Shape<'a> {
    pub view: &'a str,
    pub columns: &'a [(String, String)],
}

/// A boolean SQL expression over the columns of the sheet's view.
pub fn compile(filter: &Filter, shape: &Shape) -> Result<String, String> {
    match filter {
        Filter::All(parts) => group(parts, " AND ", "true", shape),
        Filter::Any(parts) => group(parts, " OR ", "false", shape),
        Filter::Is(condition) => condition_sql(condition, shape),
    }
}

fn group(parts: &[Filter], join: &str, empty: &str, shape: &Shape) -> Result<String, String> {
    if parts.is_empty() {
        return Ok(empty.to_string());
    }
    let parts: Vec<String> = parts
        .iter()
        .map(|p| {
            compile(p, shape).map(|sql| match p {
                Filter::Is(_) => format!("({sql})"),
                _ => sql,
            })
        })
        .collect::<Result<_, _>>()?;
    Ok(format!("({})", parts.join(join)))
}

/// A value as text, as the user gave it.
fn text_of(value: &Json) -> Option<String> {
    match value {
        Json::String(s) => Some(s.clone()),
        Json::Number(n) => Some(n.to_string()),
        Json::Bool(b) => Some(b.to_string()),
        _ => None,
    }
}

fn is_date(text: &str) -> bool {
    let parts: Vec<&str> = text.split('-').collect();
    parts.len() == 3
        && [4, 2, 2]
            .iter()
            .zip(&parts)
            .all(|(len, p)| p.len() == *len && p.bytes().all(|b| b.is_ascii_digit()))
}

/// A literal of the column's type, checked as far as can be here.
fn literal(value: &Json, column: &str, sql_type: &str, kind: Kind) -> Result<String, String> {
    let Some(text) = text_of(value) else {
        return Err(format!(
            "The value for '{column}' must be a number, text or true/false"
        ));
    };
    let fits = match kind {
        Kind::Number => text.trim().parse::<f64>().is_ok_and(f64::is_finite),
        Kind::Bool => matches!(text.as_str(), "true" | "false"),
        Kind::Date => is_date(&text),
        Kind::Timestamp => is_date(text.get(..10).unwrap_or("")),
        _ => true,
    };
    if !fits {
        return Err(match kind {
            Kind::Number => {
                format!("'{text}' is not a number, and column '{column}' holds numbers")
            }
            Kind::Bool => format!("Column '{column}' is true or false, not '{text}'"),
            _ => format!("'{text}' is not a date (YYYY-MM-DD), and column '{column}' holds dates"),
        });
    }
    Ok(match kind {
        Kind::Text | Kind::Unknown => quote_literal(&text),
        Kind::Number if is_whole_type(sql_type) => match whole_text(&text) {
            Some(whole) => format!("{}::{sql_type}", quote_literal(&whole)),
            // A fraction against whole numbers: compare as numeric
            None => format!("{}::numeric", quote_literal(text.trim())),
        },
        _ => format!("{}::{sql_type}", quote_literal(&text)),
    })
}

fn is_whole_type(sql_type: &str) -> bool {
    matches!(
        sql_type,
        "smallint" | "integer" | "bigint" | "int2" | "int4" | "int8"
    )
}

/// A number as a whole-number column reads it: 100.0 and 1e2 are 100;
/// None for a fraction.
fn whole_text(text: &str) -> Option<String> {
    let text = text.trim();
    if let Ok(n) = text.parse::<i64>() {
        return Some(n.to_string());
    }
    let x = text.parse::<f64>().ok()?;
    (x.is_finite() && x.fract() == 0.0 && x.abs() < 9.0e18).then(|| format!("{}", x as i64))
}

fn condition_sql(c: &Condition, shape: &Shape) -> Result<String, String> {
    let Some((_, sql_type)) = shape.columns.iter().find(|(name, _)| *name == c.column) else {
        return Err(format!("The sheet has no column '{}'", c.column));
    };
    let kind = Kind::of_type(sql_type);
    let col = quote_ident(&c.column);
    let word = c.is.word();
    let text = format!("lower({col}::text)");
    let blank = format!("NULLIF({col}::text, '') IS NULL");
    let not_blank = format!("NULLIF({col}::text, '') IS NOT NULL");
    let refuse = |what: &str| {
        Err(format!(
            "'{word}' works on {what}; column '{}' does not hold them",
            c.column
        ))
    };
    if kind == Kind::Dist && !matches!(c.is, Test::Blank | Test::NotBlank) {
        return Err(format!(
            "Column '{}' is a distribution: filter it on blank or not blank, or on SIM.MEAN of it in another column",
            c.column
        ));
    }
    let typed = |value: &Json| literal(value, &c.column, sql_type, kind);
    let lit = |value: &Option<Json>| {
        let value = value.as_ref().cloned().unwrap_or(Json::Null);
        text_of(&value)
            .map(|t| quote_literal(&t))
            .ok_or_else(|| format!("The value for '{}' must be text or a number", c.column))
    };
    let compared = matches!(kind, Kind::Number | Kind::Date | Kind::Timestamp);
    Ok(match c.is {
        Test::In | Test::NotIn => {
            let values = c.values.as_deref().unwrap_or_default();
            let blanks = values.iter().any(Json::is_null);
            let listed: Vec<String> = values
                .iter()
                .filter(|v| !v.is_null())
                .map(|v| match kind {
                    // Each checked, then one array of the column's type
                    Kind::Text | Kind::Unknown => typed(v).map(Some),
                    _ => typed(v).map(|_| {
                        let text = text_of(v).unwrap_or_default();
                        if kind == Kind::Number && is_whole_type(sql_type) {
                            // No whole number equals a fraction: it ticks nothing
                            whole_text(&text).map(|w| quote_literal(&w))
                        } else {
                            Some(quote_literal(&text))
                        }
                    }),
                })
                .collect::<Result<Vec<_>, _>>()?
                .into_iter()
                .flatten()
                .collect();
            let array_type = match kind {
                Kind::Text | Kind::Unknown => "text",
                _ => sql_type.as_str(),
            };
            let target = match kind {
                Kind::Text | Kind::Unknown if sql_type != "text" => format!("{col}::text"),
                _ => col.clone(),
            };
            let any = (!listed.is_empty()).then(|| {
                format!(
                    "{target} = ANY (ARRAY[{}]::{array_type}[])",
                    listed.join(", ")
                )
            });
            match (c.is, any, blanks) {
                (Test::In, None, false) => "false".to_string(),
                (Test::In, None, true) => blank,
                (Test::In, Some(any), false) => format!("({any})"),
                (Test::In, Some(any), true) => format!("({any} OR {blank})"),
                (_, None, false) => "true".to_string(),
                (_, None, true) => not_blank,
                (_, Some(any), false) => format!("COALESCE(NOT ({any}), true)"),
                (_, Some(any), true) => format!("(COALESCE(NOT ({any}), true) AND {not_blank})"),
            }
        }
        Test::Blank => blank,
        Test::NotBlank => not_blank,
        Test::Eq | Test::Ne | Test::Lt | Test::Le | Test::Gt | Test::Ge => {
            let op = word;
            let value = c.value.as_ref().cloned().unwrap_or(Json::Null);
            match kind {
                Kind::Bool if !matches!(c.is, Test::Eq | Test::Ne) => {
                    return Err(format!(
                        "'{op}' does not compare true and false; use = or <>"
                    ))
                }
                Kind::Text | Kind::Unknown => format!("{text} {op} lower({})", lit(&c.value)?),
                _ => format!("{col} {op} {}", typed(&value)?),
            }
        }
        Test::Between => {
            let (from, to) = (
                c.from.clone().unwrap_or(Json::Null),
                c.to.clone().unwrap_or(Json::Null),
            );
            match kind {
                Kind::Bool => return refuse("numbers, dates or text"),
                Kind::Text | Kind::Unknown => {
                    format!(
                        "{text} BETWEEN lower({}) AND lower({})",
                        lit(&c.from)?,
                        lit(&c.to)?
                    )
                }
                _ => format!("{col} BETWEEN {} AND {}", typed(&from)?, typed(&to)?),
            }
        }
        Test::Contains => format!("strpos({text}, lower({})) > 0", lit(&c.value)?),
        Test::NotContains => format!(
            "COALESCE(strpos({text}, lower({})) = 0, true)",
            lit(&c.value)?
        ),
        Test::Begins => format!("starts_with({text}, lower({}))", lit(&c.value)?),
        Test::Ends => {
            let v = lit(&c.value)?;
            format!("right({text}, length(lower({v}))) = lower({v})")
        }
        Test::Top | Test::Bottom => {
            if !compared {
                return refuse("numbers or dates");
            }
            let (op, edge, order) = match c.is {
                Test::Top => (">=", "min", "DESC"),
                _ => ("<=", "max", "ASC"),
            };
            format!(
                "{col} {op} (SELECT {edge}(x) FROM (SELECT {col} AS x FROM {} WHERE {col} IS NOT NULL \
                 ORDER BY 1 {order} LIMIT {}) t)",
                shape.view,
                c.n.unwrap_or(10)
            )
        }
        Test::AboveAverage | Test::BelowAverage => {
            if kind != Kind::Number {
                return refuse("numbers");
            }
            let op = if c.is == Test::AboveAverage { ">" } else { "<" };
            format!("{col} {op} (SELECT avg({col}) FROM {})", shape.view)
        }
        Test::InPeriod | Test::NotInPeriod => {
            if !matches!(kind, Kind::Date | Kind::Timestamp) {
                return refuse("dates");
            }
            let (from, to) = period_range(c.period.as_deref().unwrap_or(""), c.n.unwrap_or(1));
            let inside = format!("{col} >= {from} AND {col} < {to}");
            match c.is {
                Test::InPeriod => format!("({inside})"),
                _ => format!("COALESCE(NOT ({inside}), true)"),
            }
        }
    })
}

/// A period as SQL dates: from (included) and to (not).
pub fn period_range(period: &str, n: i64) -> (String, String) {
    let day = |k: i64| match k {
        0 => "current_date".to_string(),
        k if k > 0 => format!("current_date + {k}"),
        k => format!("current_date - {}", -k),
    };
    let (unit, step, offset) = match period {
        "today" => return (day(0), day(1)),
        "yesterday" => return (day(-1), day(0)),
        "tomorrow" => return (day(1), day(2)),
        "year to date" => return ("date_trunc('year', current_date)::date".to_string(), day(1)),
        "last days" => return (day(1 - n), day(1)),
        "next days" => return (day(0), day(n)),
        _ => {
            let (which, unit) = period.split_once(' ').unwrap_or(("this", "day"));
            let offset = match which {
                "last" => -1,
                "next" => 1,
                _ => 0,
            };
            let step = match unit {
                "week" => "1 week",
                "month" => "1 month",
                "quarter" => "3 months",
                _ => "1 year",
            };
            (unit.to_string(), step, offset)
        }
    };
    let edge =
        |k: i64| format!("(date_trunc('{unit}', current_date) + {k} * interval '{step}')::date");
    (edge(offset), edge(offset + 1))
}

// --- In the database -------------------------------------------------------

const MAX_NAME: usize = 63;
const SUGGESTIONS: usize = 12;

/// The condition of a filter on a sheet, checked: SQL over its view.
pub fn sql_for(sheet: &str, filter: &Json) -> Result<String, String> {
    let filter = Filter::parse(filter)?;
    compile_on(sheet, &filter)
}

fn compile_on(sheet: &str, filter: &Filter) -> Result<String, String> {
    let loaded = crate::sheets::Sheet::load(sheet)?;
    let columns: Vec<(String, String)> = loaded
        .columns
        .iter()
        .map(|c| (c.name.clone(), c.sql_type.clone()))
        .collect();
    let view = crate::ident::view_name(sheet);
    compile(
        filter,
        &Shape {
            view: &view,
            columns: &columns,
        },
    )
}

/// A saved filter of a sheet.
pub fn saved(sheet: &str, name: &str) -> Result<Json, String> {
    let found = pgrx::Spi::get_one_with_args::<pgrx::JsonB>(
        "SELECT (SELECT definition FROM pgsheet._filters WHERE name = $1 AND sheet_name = $2)",
        &[name.into(), sheet.into()],
    )
    .map_err(|e| e.to_string())?;
    found
        .map(|d| d.0)
        .ok_or_else(|| format!("Sheet '{sheet}' has no filter named '{name}'"))
}

/// A filter given as a definition or as the name of a saved one.
pub fn resolve(sheet: &str, filter: &Json) -> Result<String, String> {
    match filter {
        Json::String(name) => sql_for(sheet, &saved(sheet, name)?),
        other => sql_for(sheet, other),
    }
}

pub fn set(name: &str, sheet: &str, definition: Json) -> Result<(), String> {
    crate::governance::require_owner(sheet)?;
    crate::governance::require_owner_of("_filters", name)?;
    if name.trim() != name || name.is_empty() || name.len() > MAX_NAME {
        return Err(format!(
            "Invalid filter name '{name}': use 1 to {MAX_NAME} bytes without surrounding spaces"
        ));
    }
    let filter = Filter::parse(&definition)?;
    compile_on(sheet, &filter)?;
    pgrx::Spi::run_with_args(
        "INSERT INTO pgsheet._filters (name, sheet_name, definition) VALUES ($1, $2, $3)
         ON CONFLICT (name) DO UPDATE SET sheet_name = $2, definition = $3",
        &[
            name.into(),
            sheet.into(),
            pgrx::JsonB(filter.to_json()).into(),
        ],
    )
    .map_err(|e| e.to_string())
}

pub fn drop(name: &str) -> Result<(), String> {
    crate::governance::require_owner_of("_filters", name)?;
    if let Some(simulation) = crate::simulations::using_filter(name)? {
        return Err(format!(
            "Filter '{name}' is used by simulation '{simulation}'; change or drop that first"
        ));
    }
    if let Some(model) = crate::models::using_filter(name)? {
        return Err(format!(
            "Filter '{name}' is used by model '{model}'; change or drop that first"
        ));
    }
    let found = pgrx::Spi::get_one_with_args::<i64>(
        "WITH gone AS (DELETE FROM pgsheet._filters WHERE name = $1 RETURNING 1)
         SELECT count(*) FROM gone",
        &[name.into()],
    );
    if found.map_err(|e| e.to_string())? != Some(1) {
        return Err(format!("There is no filter named '{name}'"));
    }
    Ok(())
}

pub fn all() -> Result<Vec<(String, String, pgrx::JsonB)>, String> {
    pgrx::Spi::connect(|client| {
        let table = client.select(
            "SELECT name, sheet_name, definition FROM pgsheet._filters ORDER BY name",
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

fn of_sheet(sheet: &str) -> Result<Vec<(String, Filter)>, String> {
    let mut found = Vec::new();
    for (name, of, definition) in all()? {
        if of == sheet {
            found.push((name, Filter::parse(&definition.0)?));
        }
    }
    Ok(found)
}

/// The first saved filter that uses a column.
pub fn user_of(sheet: &str, column: &str) -> Result<Option<String>, String> {
    for (name, mut filter) in of_sheet(sheet)? {
        if filter.columns_mut().any(|c| c == column) {
            return Ok(Some(name));
        }
    }
    Ok(None)
}

pub fn rename_column(sheet: &str, old: &str, new: &str) -> Result<(), String> {
    for (name, mut filter) in of_sheet(sheet)? {
        for column in filter.columns_mut().filter(|c| *c == old) {
            *column = new.to_string();
        }
        pgrx::Spi::run_with_args(
            "UPDATE pgsheet._filters SET definition = $2 WHERE name = $1 AND definition <> $2",
            &[name.into(), pgrx::JsonB(filter.to_json()).into()],
        )
        .map_err(|e| e.to_string())?;
    }
    Ok(())
}

/// A filter given as JSON in another definition, with a column renamed.
pub fn renamed(filter: &Json, old: &str, new: &str) -> Result<Json, String> {
    if filter.is_string() {
        return Ok(filter.clone());
    }
    let mut parsed = Filter::parse(filter)?;
    for column in parsed.columns_mut().filter(|c| *c == old) {
        *column = new.to_string();
    }
    Ok(parsed.to_json())
}

/// Whether a filter given as JSON in another definition uses a column.
pub fn uses(filter: &Json, column: &str) -> bool {
    !filter.is_string()
        && Filter::parse(filter).is_ok_and(|mut f| f.columns_mut().any(|c| c == column))
}

/// A number rounded to two significant digits, for the edge of a range.
fn nice(x: f64) -> f64 {
    if x == 0.0 || !x.is_finite() {
        return 0.0;
    }
    let step = 10f64.powf(x.abs().log10().floor() - 1.0);
    (x / step).round() * step
}

/// A whole number as JSON 100, not 100.0.
fn number(x: f64) -> Json {
    if x.fract() == 0.0 && x.abs() < 9.0e15 {
        json!(x as i64)
    } else {
        json!(x)
    }
}

/// A number as people read it: 12,000 or 0.25.
fn shown(x: f64) -> String {
    let rounded = (x * 100.0).round() / 100.0;
    let whole = rounded.trunc();
    let mut digits = format!("{}", whole.abs() as u64);
    let mut i = digits.len() as isize - 3;
    while i > 0 {
        digits.insert(i as usize, ',');
        i -= 3;
    }
    let sign = if rounded < 0.0 { "-" } else { "" };
    let fraction = rounded.abs().fract();
    if fraction < 1e-9 {
        format!("{sign}{digits}")
    } else {
        let text = format!("{fraction:.2}");
        format!(
            "{sign}{digits}{}",
            text.trim_start_matches('0').trim_end_matches('0')
        )
    }
}

/// Filters worth offering for a column, with the rows each keeps.
pub fn suggest(sheet: &str, column: &str) -> Result<Json, String> {
    let loaded = crate::sheets::Sheet::load(sheet)?;
    let found = loaded.column(column)?;
    let kind = Kind::of_type(&found.sql_type);
    let view = crate::ident::view_name(sheet);
    let col = quote_ident(column);
    let condition = |is: &str, more: Json| {
        let mut object = json!({"column": column, "is": is});
        if let (Some(o), Json::Object(more)) = (object.as_object_mut(), more) {
            o.extend(more);
        }
        object
    };
    let mut candidates: Vec<(String, Json)> = Vec::new();
    match kind {
        Kind::Number => {
            let sql = format!(
                "SELECT percentile_cont(ARRAY[0.25, 0.5, 0.75]) WITHIN GROUP (ORDER BY {col}::float8)
                 FROM {view}"
            );
            let quartiles = pgrx::Spi::get_one::<Vec<Option<f64>>>(&sql)
                .map_err(|e| e.to_string())?
                .unwrap_or_default();
            candidates.push(("Top 10".into(), condition("top", json!({"n": 10}))));
            candidates.push(("Bottom 10".into(), condition("bottom", json!({"n": 10}))));
            candidates.push((
                "Above average".into(),
                condition("above average", json!({})),
            ));
            candidates.push((
                "Below average".into(),
                condition("below average", json!({})),
            ));
            let mut edges: Vec<f64> = quartiles.into_iter().flatten().map(nice).collect();
            edges.dedup();
            if let (Some(first), Some(last)) = (edges.first().copied(), edges.last().copied()) {
                candidates.push((
                    format!("Under {}", shown(first)),
                    condition("<", json!({"value": number(first)})),
                ));
                for pair in edges.windows(2) {
                    let range = json!({"all": [
                        condition(">=", json!({"value": number(pair[0])})),
                        condition("<", json!({"value": number(pair[1])}))
                    ]});
                    candidates.push((format!("{} to {}", shown(pair[0]), shown(pair[1])), range));
                }
                candidates.push((
                    format!("{} and over", shown(last)),
                    condition(">=", json!({"value": number(last)})),
                ));
            }
        }
        Kind::Date | Kind::Timestamp => {
            for period in [
                "this month",
                "last month",
                "next month",
                "this quarter",
                "last quarter",
                "next quarter",
                "this year",
                "last year",
                "year to date",
            ] {
                let label = format!("{}{}", period[..1].to_uppercase(), &period[1..]);
                candidates.push((label, condition("in period", json!({"period": period}))));
            }
            candidates.push((
                "Last 30 days".into(),
                condition("in period", json!({"period": "last days", "n": 30})),
            ));
            candidates.push((
                "Next 30 days".into(),
                condition("in period", json!({"period": "next days", "n": 30})),
            ));
        }
        Kind::Dist => {
            candidates.push(("Not blank".into(), condition("not blank", json!({}))));
        }
        _ => {
            let sql = format!(
                "SELECT {col}::text AS v, count(*), count(*) OVER () FROM {view}
                 WHERE NULLIF({col}::text, '') IS NOT NULL
                 GROUP BY 1 ORDER BY 2 DESC, 1 LIMIT 8"
            );
            let values = pgrx::Spi::connect(|client| {
                let mut found = Vec::new();
                for row in client.select(&sql, None, &[])? {
                    let rows = row.get::<i64>(2)?.unwrap_or(0);
                    let different = row.get::<i64>(3)?.unwrap_or(0);
                    // A value of one row is worth a button only among few
                    if rows < 2 && different > 8 {
                        continue;
                    }
                    if let Some(v) = row.get::<String>(1)? {
                        found.push(v);
                    }
                }
                Ok::<_, pgrx::spi::Error>(found)
            })
            .map_err(|e| e.to_string())?;
            for value in values {
                candidates.push((value.clone(), condition("in", json!({"values": [value]}))));
            }
        }
    }
    candidates.push(("Blank".into(), condition("blank", json!({}))));

    // How many rows each keeps, in one pass
    let columns: Vec<(String, String)> = loaded
        .columns
        .iter()
        .map(|c| (c.name.clone(), c.sql_type.clone()))
        .collect();
    let shape = Shape {
        view: &view,
        columns: &columns,
    };
    let mut counts = vec!["count(*)".to_string()];
    for (_, filter) in &candidates {
        counts.push(format!(
            "count(*) FILTER (WHERE {})",
            compile(&Filter::parse(filter)?, &shape)?
        ));
    }
    let sql = format!("SELECT ARRAY[{}]::int8[] FROM {view}", counts.join(", "));
    let rows = pgrx::Spi::get_one::<Vec<Option<i64>>>(&sql)
        .map_err(|e| e.to_string())?
        .unwrap_or_default();
    let total = rows.first().copied().flatten().unwrap_or(0);
    let kept: Vec<Json> = candidates
        .into_iter()
        .zip(rows.into_iter().skip(1))
        .filter_map(|((label, filter), rows)| {
            let rows = rows.unwrap_or(0);
            (rows > 0 && rows < total)
                .then(|| json!({"label": label, "filter": filter, "rows": rows}))
        })
        .take(SUGGESTIONS)
        .collect();
    Ok(Json::Array(kept))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn columns() -> Vec<(String, String)> {
        [
            ("id", "uuid"),
            ("name", "text"),
            ("revenue", "numeric"),
            ("due", "date"),
            ("seen", "timestamp with time zone"),
            ("won", "boolean"),
            ("amount", "pgprob.dist"),
            ("seats", "integer"),
        ]
        .iter()
        .map(|(n, t)| (n.to_string(), t.to_string()))
        .collect()
    }

    fn sql(filter: Json) -> Result<String, String> {
        let columns = columns();
        let shape = Shape {
            view: "pgsheet.\"_view_deals\"",
            columns: &columns,
        };
        compile(&Filter::parse(&filter)?, &shape)
    }

    fn ok(filter: Json) -> String {
        sql(filter).unwrap()
    }

    fn refused(filter: Json) -> String {
        sql(filter).unwrap_err()
    }

    #[test]
    fn values_from_a_list() {
        assert_eq!(
            ok(json!({"column": "name", "is": "in", "values": ["Acme", "O'Hara"]})),
            r#"("name" = ANY (ARRAY['Acme', 'O''Hara']::text[]))"#
        );
        // Blanks are a value to tick, as in Excel
        assert_eq!(
            ok(json!({"column": "revenue", "is": "in", "values": [100, null]})),
            r#"("revenue" = ANY (ARRAY['100']::numeric[]) OR NULLIF("revenue"::text, '') IS NULL)"#
        );
        assert_eq!(
            ok(json!({"column": "name", "is": "in", "values": []})),
            "false"
        );
        // Not in keeps blanks, unless they are listed
        assert_eq!(
            ok(json!({"column": "name", "is": "not in", "values": ["Acme"]})),
            r#"COALESCE(NOT ("name" = ANY (ARRAY['Acme']::text[])), true)"#
        );
        assert_eq!(
            ok(json!({"column": "name", "is": "not in", "values": ["Acme", null]})),
            r#"(COALESCE(NOT ("name" = ANY (ARRAY['Acme']::text[])), true) AND NULLIF("name"::text, '') IS NOT NULL)"#
        );
    }

    #[test]
    fn blanks() {
        assert_eq!(
            ok(json!({"column": "due", "is": "blank"})),
            r#"NULLIF("due"::text, '') IS NULL"#
        );
        assert_eq!(
            ok(json!({"column": "amount", "is": "not blank"})),
            r#"NULLIF("amount"::text, '') IS NOT NULL"#
        );
    }

    #[test]
    fn whole_number_columns_take_numbers_written_with_a_point() {
        // Suggestions and charts send 100.0; Postgres refuses '100.0'::integer
        assert_eq!(
            ok(json!({"column": "seats", "is": "<", "value": 100.0})),
            r#""seats" < '100'::integer"#
        );
        assert_eq!(
            ok(json!({"column": "seats", "is": ">=", "value": "1e3"})),
            r#""seats" >= '1000'::integer"#
        );
        // A fraction stays a fraction: 4 seats are under 4.5
        assert_eq!(
            ok(json!({"column": "seats", "is": "<", "value": 4.5})),
            r#""seats" < '4.5'::numeric"#
        );
        // No whole number equals 4.5, so it ticks nothing
        assert_eq!(
            ok(json!({"column": "seats", "is": "in", "values": [4.0, 4.5]})),
            r#"("seats" = ANY (ARRAY['4']::integer[]))"#
        );
    }

    #[test]
    fn comparisons_in_the_columns_type() {
        assert_eq!(
            ok(json!({"column": "revenue", "is": ">=", "value": "1e3"})),
            r#""revenue" >= '1e3'::numeric"#
        );
        assert_eq!(
            ok(json!({"column": "revenue", "is": "<", "value": 5.5})),
            r#""revenue" < '5.5'::numeric"#
        );
        assert_eq!(
            ok(json!({"column": "due", "is": "=", "value": "2026-03-01"})),
            r#""due" = '2026-03-01'::date"#
        );
        assert_eq!(
            ok(json!({"column": "won", "is": "=", "value": true})),
            r#""won" = 'true'::boolean"#
        );
        // Text is compared as Excel does: case ignored
        assert_eq!(
            ok(json!({"column": "name", "is": "<>", "value": "Acme"})),
            r#"lower("name"::text) <> lower('Acme')"#
        );
        assert_eq!(
            ok(json!({"column": "revenue", "is": "between", "from": 10, "to": "20"})),
            r#""revenue" BETWEEN '10'::numeric AND '20'::numeric"#
        );
    }

    #[test]
    fn text_conditions() {
        assert_eq!(
            ok(json!({"column": "name", "is": "contains", "value": "ac%"})),
            r#"strpos(lower("name"::text), lower('ac%')) > 0"#
        );
        assert_eq!(
            ok(json!({"column": "name", "is": "not contains", "value": "x"})),
            r#"COALESCE(strpos(lower("name"::text), lower('x')) = 0, true)"#
        );
        assert_eq!(
            ok(json!({"column": "revenue", "is": "begins", "value": "1"})),
            r#"starts_with(lower("revenue"::text), lower('1'))"#
        );
        assert_eq!(
            ok(json!({"column": "name", "is": "ends", "value": "BV"})),
            r#"right(lower("name"::text), length(lower('BV'))) = lower('BV')"#
        );
    }

    #[test]
    fn top_bottom_and_average_over_all_rows() {
        assert_eq!(
            ok(json!({"column": "revenue", "is": "top", "n": 3})),
            r#""revenue" >= (SELECT min(x) FROM (SELECT "revenue" AS x FROM pgsheet."_view_deals" WHERE "revenue" IS NOT NULL ORDER BY 1 DESC LIMIT 3) t)"#
        );
        assert_eq!(
            ok(json!({"column": "due", "is": "bottom", "n": 1})),
            r#""due" <= (SELECT max(x) FROM (SELECT "due" AS x FROM pgsheet."_view_deals" WHERE "due" IS NOT NULL ORDER BY 1 ASC LIMIT 1) t)"#
        );
        assert_eq!(
            ok(json!({"column": "revenue", "is": "above average"})),
            r#""revenue" > (SELECT avg("revenue") FROM pgsheet."_view_deals")"#
        );
    }

    #[test]
    fn periods() {
        assert_eq!(
            ok(json!({"column": "due", "is": "in period", "period": "this quarter"})),
            r#"("due" >= (date_trunc('quarter', current_date) + 0 * interval '3 months')::date AND "due" < (date_trunc('quarter', current_date) + 1 * interval '3 months')::date)"#
        );
        assert_eq!(
            ok(json!({"column": "seen", "is": "in period", "period": "yesterday"})),
            r#"("seen" >= current_date - 1 AND "seen" < current_date)"#
        );
        assert_eq!(
            ok(json!({"column": "due", "is": "in period", "period": "last days", "n": 30})),
            r#"("due" >= current_date - 29 AND "due" < current_date + 1)"#
        );
        assert_eq!(
            ok(json!({"column": "due", "is": "not in period", "period": "year to date"})),
            r#"COALESCE(NOT ("due" >= date_trunc('year', current_date)::date AND "due" < current_date + 1), true)"#
        );
    }

    #[test]
    fn all_and_any() {
        assert_eq!(
            ok(json!({"all": [
                {"column": "won", "is": "=", "value": "true"},
                {"any": [{"column": "name", "is": "blank"}, {"column": "revenue", "is": ">", "value": 1}]}
            ]})),
            r#"(("won" = 'true'::boolean) AND ((NULLIF("name"::text, '') IS NULL) OR ("revenue" > '1'::numeric)))"#
        );
        assert_eq!(ok(json!({"all": []})), "true");
        assert_eq!(ok(json!({"any": []})), "false");
    }

    #[test]
    fn what_is_refused() {
        assert!(refused(json!({"column": "nope", "is": "blank"})).contains("no column 'nope'"));
        assert!(refused(json!({"column": "name", "is": "like"})).contains("'like'"));
        assert!(
            refused(json!({"column": "revenue", "is": ">", "value": "lots"}))
                .contains("'lots' is not a number")
        );
        assert!(
            refused(json!({"column": "due", "is": ">", "value": "soon"}))
                .contains("'soon' is not a date")
        );
        assert!(
            refused(json!({"column": "won", "is": "=", "value": "maybe"}))
                .contains("true or false")
        );
        assert!(refused(json!({"column": "won", "is": ">", "value": true})).contains("'>'"));
        assert!(
            refused(json!({"column": "name", "is": "top", "n": 3})).contains("numbers or dates")
        );
        assert!(refused(json!({"column": "due", "is": "above average"})).contains("numbers"));
        assert!(refused(json!({"column": "revenue", "is": "top", "n": 0})).contains("at least 1"));
        assert!(refused(json!({"column": "revenue", "is": "between", "from": 1})).contains("'to'"));
        assert!(
            refused(json!({"column": "name", "is": "in period", "period": "this month"}))
                .contains("dates")
        );
        assert!(
            refused(json!({"column": "due", "is": "in period", "period": "someday"}))
                .contains("'someday'")
        );
        assert!(
            refused(json!({"column": "due", "is": "in period", "period": "last days"}))
                .contains("'n'")
        );
        assert!(
            refused(json!({"column": "amount", "is": ">", "value": 1})).contains("distribution")
        );
        assert!(
            refused(json!({"column": "name", "is": "=", "value": "x", "extra": 1}))
                .contains("'extra'")
        );
        assert!(
            refused(json!({"column": "name", "is": "blank", "value": "x"})).contains("'value'")
        );
        assert!(refused(json!({"all": [], "any": []})).contains("all"));
        assert!(refused(json!("Stage")).contains("object"));
    }

    #[test]
    fn columns_of_a_filter() {
        let mut filter = Filter::parse(&json!({"all": [
            {"column": "name", "is": "blank"},
            {"any": [{"column": "due", "is": "blank"}, {"column": "name", "is": "not blank"}]}
        ]}))
        .unwrap();
        let names: Vec<String> = filter.columns_mut().map(|c| c.clone()).collect();
        assert_eq!(names, ["name", "due", "name"]);
        for c in filter.columns_mut().filter(|c| *c == "name") {
            *c = "who".to_string();
        }
        assert_eq!(
            filter.to_json(),
            json!({"all": [
                {"column": "who", "is": "blank"},
                {"any": [{"column": "due", "is": "blank"}, {"column": "who", "is": "not blank"}]}
            ]})
        );
    }
}
