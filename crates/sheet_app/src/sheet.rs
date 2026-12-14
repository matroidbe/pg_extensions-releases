//! A sheet's columns and values, as the grid needs them.

use serde::Serialize;
use serde_json::{json, Value};
use tokio_postgres::{Client, Row};
use uuid::Uuid;
use xlsx_core::{refs, Formula};

/// Rows shown. The grid holds them all in memory.
pub const MAX_ROWS: i64 = 100_000;

#[derive(Debug, Serialize, Clone, PartialEq)]
#[serde(rename_all = "lowercase")]
pub enum Kind {
    /// From the source table, read-only.
    Source,
    Input,
    Calculated,
}

#[derive(Debug, Serialize, Clone)]
pub struct Column {
    pub name: String,
    #[serde(rename = "type")]
    pub sql_type: String,
    pub kind: Kind,
    /// In Excel's notation.
    pub formula: Option<String>,
}

#[derive(Serialize)]
pub struct Sheet {
    pub name: String,
    pub source: String,
    /// The role that may change what the sheet is.
    pub owner: String,
    /// Whether every change needs a reason.
    pub require_reason: bool,
    /// Whether the database user may change what the sheet is.
    pub may_change: bool,
    /// Without `id`.
    pub columns: Vec<Column>,
    pub rows: Vec<Line>,
    /// Rows in the sheet; more than in `rows` if it is large.
    pub total: i64,
    /// With a filter: the rows it keeps, of `total`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub kept: Option<i64>,
}

#[derive(Serialize)]
pub struct Line {
    pub id: Uuid,
    /// One per column: null, a number, a boolean or text.
    pub values: Vec<Value>,
    /// Formulas of single cells, by column name.
    #[serde(skip_serializing_if = "Value::is_null")]
    pub formulas: Value,
}

type Result<T> = std::result::Result<T, tokio_postgres::Error>;

pub fn ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

pub async fn columns(client: &Client, sheet: &str) -> Result<Vec<Column>> {
    // Source columns in the order of their table, then the sheet's own
    let rows = client
        .query(
            "SELECT c.col_name, c.col_type, c.is_source, c.is_formula, c.formula_expr
             FROM pgsheet._columns c
             JOIN pgsheet._sheets s ON s.name = c.sheet_name
             LEFT JOIN pg_attribute a
                    ON c.is_source AND a.attname = c.col_name
                   AND a.attrelid = to_regclass(format('%I.%I', s.source_schema, s.source_table))
             WHERE c.sheet_name = $1 AND c.col_name <> 'id'
             ORDER BY NOT c.is_source, a.attnum, c.is_formula, c.col_name",
            &[&sheet],
        )
        .await?;
    Ok(rows
        .iter()
        .map(|row| Column {
            name: row.get(0),
            sql_type: row.get(1),
            kind: match (row.get(2), row.get(3)) {
                (true, _) => Kind::Source,
                (_, true) => Kind::Calculated,
                _ => Kind::Input,
            },
            formula: row
                .get::<_, Option<String>>(4)
                .map(|formula| refs::to_short(&formula)),
        })
        .collect())
}

/// Rows of the sheet: all of them, or those with the given ids.
pub async fn lines(
    client: &Client,
    sheet: &str,
    columns: &[Column],
    ids: Option<&[Uuid]>,
    // A condition from pgsheet.filter_sql: checked SQL over the view
    condition: Option<&str>,
) -> Result<Vec<Line>> {
    let mut select = String::from("v.\"id\"");
    for column in columns {
        select.push_str(&format!(
            ", {}::text",
            shown(&column.name, &column.sql_type)
        ));
    }
    let filter = if ids.is_some() {
        "WHERE v.\"id\" = ANY($2)"
    } else {
        "WHERE $2::uuid[] IS NULL"
    };
    let head = format!(
        "SELECT {select},
                (SELECT jsonb_object_agg(o.col_name, o.formula) FROM pgsheet.{} o
                 WHERE o.entity_id = v.\"id\" AND o.formula IS NOT NULL)
         FROM pgsheet.{} v {filter}",
        ident(&format!("_overlay_{sheet}")),
        ident(&format!("_view_{sheet}")),
    )
    .replace("$sheet", &literal(sheet));
    // Added after the replace, so that nothing in its literals is changed
    let sql = format!(
        "{head} AND ({}) ORDER BY v.\"id\" LIMIT $1",
        condition.unwrap_or("true")
    );
    let rows = client.query(&sql, &[&MAX_ROWS, &ids]).await?;
    Ok(rows.iter().map(|row| line(row, columns)).collect())
}

fn line(row: &Row, columns: &[Column]) -> Line {
    let values = columns
        .iter()
        .enumerate()
        .map(|(i, column)| match row.get::<_, Option<String>>(i + 1) {
            Some(text) => cell(&text, &column.sql_type),
            None => Value::Null,
        })
        .collect();
    let mut formulas = row
        .get::<_, Option<Value>>(columns.len() + 1)
        .unwrap_or_default();
    if let Some(map) = formulas.as_object_mut() {
        for formula in map.values_mut() {
            *formula = json!(refs::to_short(formula.as_str().unwrap_or_default()));
        }
    }
    Line {
        id: row.get(0),
        values,
        formulas,
    }
}

/// A value for the grid. Numbers that a double cannot hold stay text, so that
/// nobody sees a rounded account number.
fn cell(text: &str, sql_type: &str) -> Value {
    let is_number = matches!(
        sql_type.split('(').next().unwrap_or_default(),
        "smallint" | "integer" | "bigint" | "numeric" | "real" | "double precision" | DIST
    );
    if is_number {
        let digits = text.trim_start_matches('-').trim_end_matches('0');
        let long = digits.len() > 15 && digits.bytes().all(|b| b.is_ascii_digit());
        return match text.parse::<f64>() {
            Ok(n) if n.is_finite() && !long => json!(n),
            _ => json!(text),
        };
    }
    match (sql_type, text) {
        ("boolean", "true" | "t") => json!(true),
        ("boolean", _) => json!(false),
        _ => json!(text),
    }
}

/// pg_prob's distribution, shown as its mean.
pub const DIST: &str = "pgprob.dist";

pub fn literal(text: &str) -> String {
    format!("'{}'", text.replace('\'', "''"))
}

/// What the grid shows of a column of the view `v`: a distribution as its
/// mean, from the same draws as the sheet's own (see pg_sheet's
/// design/pg_sheet/simulation.md). `$sheet` stands for the sheet's name.
pub fn shown(name: &str, sql_type: &str) -> String {
    let column = format!("v.{}", ident(name));
    if sql_type != DIST {
        return column;
    }
    format!(
        "pgsheet._sim('mean', {column}::text, \
           (SELECT simulation_runs FROM pgsheet._sheets WHERE name = $sheet), \
           $sheet || '/' || v.\"id\"::text, NULL, NULL)"
    )
}

/// Bars in the distribution of a number column.
const BINS: i32 = 24;

/// Figures about a column, over all its rows.
pub async fn insight(client: &Client, sheet: &str, column: &Column) -> Result<Value> {
    let view = format!("pgsheet.{}", ident(&format!("_view_{sheet}")));
    let name = ident(&column.name);
    let number = match column.sql_type.as_str() {
        DIST => shown(&column.name, DIST).replace("$sheet", &literal(sheet)),
        _ => format!("{name}::numeric::float8"),
    };
    let sql = match base_type(&column.sql_type) {
        Base::Number => format!(
            "WITH v AS (SELECT {number} AS x FROM {view} v),
                  f AS (SELECT x FROM v WHERE x > '-Infinity' AND x < 'Infinity'),
                  s AS (SELECT min(x) AS lo, max(x) AS hi FROM f),
                  b AS (SELECT least(width_bucket(x, lo, hi, {BINS}), {BINS}) AS bin, count(*) AS n
                        FROM f, s WHERE hi > lo GROUP BY 1)
             SELECT jsonb_build_object('kind', 'number',
                 'rows', (SELECT count(*) FROM v), 'filled', (SELECT count(x) FROM v),
                 'sum', sum(x), 'average', avg(x), 'min', min(x), 'max', max(x),
                 'median', percentile_cont(0.5) WITHIN GROUP (ORDER BY x),
                 'bins', (SELECT jsonb_agg(COALESCE(b.n, 0) ORDER BY i)
                          FROM generate_series(1, {BINS}) i LEFT JOIN b ON b.bin = i
                          WHERE EXISTS (SELECT 1 FROM b)))
             FROM f"
        ),
        Base::Date => format!(
            "SELECT jsonb_build_object('kind', 'date', 'rows', count(*), 'filled', count({name}),
                 'distinct', count(DISTINCT {name}), 'min', min({name})::text, 'max', max({name})::text)
             FROM {view}"
        ),
        Base::Other => format!(
            "WITH v AS (SELECT {name}::text AS x FROM {view}),
                  t AS (SELECT x, count(*) AS n FROM v WHERE x IS NOT NULL
                        GROUP BY x ORDER BY n DESC, x LIMIT 5)
             SELECT jsonb_build_object('kind', 'text', 'rows', count(*), 'filled', count(x),
                 'distinct', count(DISTINCT x),
                 'top', (SELECT jsonb_agg(jsonb_build_array(left(x, 80), n) ORDER BY n DESC, x) FROM t))
             FROM v"
        ),
    };
    Ok(client.query_one(&sql, &[]).await?.get(0))
}

enum Base {
    Number,
    Date,
    Other,
}

fn base_type(sql_type: &str) -> Base {
    match sql_type.split('(').next().unwrap_or_default().trim() {
        "smallint" | "integer" | "bigint" | "numeric" | "real" | "double precision" | "money"
        | DIST => Base::Number,
        "date" => Base::Date,
        name if name.starts_with("timestamp") => Base::Date,
        _ => Base::Other,
    }
}

/// What formulas can use.
pub struct Known {
    /// The columns of all sheets, by sheet, in the order of the grid.
    pub sheets: Vec<(String, Vec<String>)>,
    /// Named values.
    pub names: Vec<String>,
}

pub async fn known(client: &Client) -> Result<Known> {
    let rows = client
        .query("SELECT name FROM pgsheet._sheets ORDER BY name", &[])
        .await?;
    let mut sheets = Vec::with_capacity(rows.len());
    for row in rows {
        let name: String = row.get(0);
        let columns = columns(client, &name).await?;
        sheets.push((name, columns.into_iter().map(|c| c.name).collect()));
    }
    let names = client
        .query("SELECT name FROM pgsheet.list_names()", &[])
        .await?;
    Ok(Known {
        sheets,
        names: names.iter().map(|row| row.get(0)).collect(),
    })
}

/// `21%` as `0.21`, exactly; any other text as it is.
pub fn without_percent(text: &str) -> String {
    let number = text.trim().strip_suffix('%').map(str::trim);
    let shifted = number.and_then(|number| {
        let digits = number.trim_start_matches('-');
        let (whole, fraction) = digits.split_once('.').unwrap_or((digits, ""));
        let valid = !whole.is_empty()
            && (whole.to_string() + fraction)
                .bytes()
                .all(|b| b.is_ascii_digit());
        let sign = if number.starts_with('-') { "-" } else { "" };
        valid.then(|| {
            let whole = format!("{whole:0>3}");
            let (whole, cents) = whole.split_at(whole.len() - 2);
            let fraction = format!("{cents}{fraction}");
            let fraction = fraction.trim_end_matches('0');
            let dot = if fraction.is_empty() { "" } else { "." };
            format!("{sign}{whole}{dot}{fraction}")
        })
    });
    shifted.unwrap_or_else(|| text.to_string())
}

/// A formula as typed, in pg_sheet's notation. `row` is the worksheet row it
/// was typed in, counted from 0 with the header.
pub fn formula(
    typed: &str,
    sheet: &str,
    known: &Known,
    row: usize,
) -> std::result::Result<String, String> {
    let text = typed
        .trim()
        .strip_prefix('=')
        .ok_or("A formula starts with =")?;
    if text.contains('{') && !text.contains('[') {
        return Ok(format!("={text}")); // already pg_sheet's notation
    }
    let sheets = &known.sheets;
    let find = |name: &str| {
        let lower = name.to_lowercase();
        let same = |s: &&(String, Vec<String>)| s.0.to_lowercase() == lower;
        sheets
            .iter()
            .find(same)
            .ok_or_else(|| format!("there is no sheet {name}"))
    };
    let own = &find(sheet)?.1;
    let position = |all: &[String], name: &str| {
        let lower = name.to_lowercase();
        let found = all.iter().position(|c| c.to_lowercase() == lower);
        found.ok_or_else(|| format!("it uses the unknown column {name}"))
    };
    let whole = |whole: &refs::Whole| -> std::result::Result<refs::Area, String> {
        let (table, all, columns) = match whole {
            refs::Whole::Table { table, columns } => {
                let (name, all) = find(table.as_deref().unwrap_or(sheet))?;
                (name, all, columns.clone())
            }
            // C:C, or C2:C90 whatever the last row is: the column
            refs::Whole::Cells {
                sheet: other,
                rows,
                columns: (first, last),
            } => {
                let (name, all) = find(other.as_deref().unwrap_or(sheet))?;
                if rows.is_some() {
                    return Err("use the whole column, such as C:C or [name]".to_string());
                }
                let names = all.get(*first..=*last).ok_or("there are no such columns")?;
                (name, all, refs::Columns::List(names.to_vec()))
            }
        };
        let columns = match columns {
            refs::Columns::All => all.clone(),
            refs::Columns::List(names) => {
                let found = names.iter().map(|n| Ok(all[position(all, n)?].clone()));
                found.collect::<std::result::Result<_, String>>()?
            }
            refs::Columns::Span(first, last) => {
                let (a, b) = (position(all, &first)?, position(all, &last)?);
                all[a.min(b)..=a.max(b)].to_vec()
            }
        };
        Ok(refs::Area {
            table: (table != sheet).then(|| table.clone()),
            columns,
        })
    };
    let context = refs::Context {
        table: sheet,
        row,
        column: 0,
        at: &|column| own.get(column).cloned(),
        named: &|name| Some(own[position(own, name).ok()?].clone()),
        whole: &whole,
        outside: &|outside| match outside {
            refs::Outside::Name { name, .. } => {
                let lower = name.trim_start_matches('$').to_lowercase();
                match known.names.contains(&lower) {
                    true => Ok(format!("${lower}")),
                    false => Err("which is not a sheet or a value".to_string()),
                }
            }
            refs::Outside::Cell { .. } => {
                Err("which is not in its own row. For a single value, use Add value".to_string())
            }
        },
    };
    let formula = Formula {
        text: text.to_string(),
        written_for: (row, 0),
    };
    refs::to_columns(&formula, &context).map_err(|e| format!("The formula cannot be used: {e}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn values() {
        assert_eq!(cell("1.50", "numeric"), json!(1.5));
        assert_eq!(cell("100000000000000000", "bigint"), json!(1e17));
        assert_eq!(
            cell("9007199254740993", "bigint"),
            json!("9007199254740993")
        );
        assert_eq!(
            cell("0.1234567890123456789", "numeric(30,20)"),
            json!(0.12345678901234568)
        );
        assert_eq!(cell("NaN", "numeric"), json!("NaN"));
        assert_eq!(cell("true", "boolean"), json!(true));
        assert_eq!(cell("=1+1", "text"), json!("=1+1"));
        assert_eq!(cell("2026-01-31", "date"), json!("2026-01-31"));
    }

    #[test]
    fn formulas_as_typed() {
        let names = |list: &[&str]| list.iter().map(|n| n.to_string()).collect::<Vec<_>>();
        let sheets = vec![
            ("Deals".to_string(), names(&["name", "Unit price", "qty"])),
            ("prices".to_string(), names(&["sku", "label", "price"])),
        ];
        let known = Known {
            sheets,
            names: names(&["vat_rate"]),
        };
        let typed = |text: &str| formula(text, "Deals", &known, 4);
        for (text, stored) in [
            ("=[@[unit price]]*C5", "={Unit price}*{qty}"),
            (" ={qty} * 2", "={qty} * 2"),
            ("=SUM([qty])", "=SUM({{qty}})"),
            ("=[@qty]*(1+VAT_rate)", "={qty}*(1+$vat_rate)"),
            ("=[@qty]*$vat_rate", "={qty}*$vat_rate"),
            ("=SUM(deals[qty])/SUM(C:C)", "=SUM({{qty}})/SUM({{qty}})"),
            ("=SUM(B5:C5)", "=SUM({Unit price},{qty})"),
            (
                "=XLOOKUP(A5,prices[sku],Prices[price])",
                "=XLOOKUP({name},{{prices}{sku}},{{prices}{price}})",
            ),
            (
                "=VLOOKUP([@name],prices,3,0)",
                "=VLOOKUP({name},{{prices}{sku}{label}{price}},3,0)",
            ),
            (
                "=VLOOKUP(A5,prices!A:C,3,0)",
                "=VLOOKUP({name},{{prices}{sku}{label}{price}},3,0)",
            ),
        ] {
            assert_eq!(typed(text).as_deref(), Ok(stored), "{text}");
        }
        assert!(typed("=C6*2").unwrap_err().contains("own row"));
        assert!(typed("=$H$1*2").unwrap_err().contains("Add value"));
        assert!(typed("=discount*2")
            .unwrap_err()
            .contains("not a sheet or a value"));
        assert!(typed("=[@price]")
            .unwrap_err()
            .contains("unknown column price"));
        assert!(typed("=SUM(other[x])")
            .unwrap_err()
            .contains("no sheet other"));
        assert!(typed("=SUM(C2:C9)").unwrap_err().contains("whole column"));
        assert!(typed("qty").is_err());
        // What is shown can be typed again
        let shown = refs::to_short("=VLOOKUP({name},{{prices}{sku}{price}},2)+SUM({{Unit price}})");
        assert_eq!(
            shown,
            "=VLOOKUP([@name],prices[[sku],[price]],2)+SUM([Unit price])"
        );
        assert!(typed(&shown).unwrap().contains("{{prices}{sku}{price}}"));
    }

    #[test]
    fn percentages() {
        for (typed, value) in [
            ("21%", "0.21"),
            (" 6 %", "0.06"),
            ("100%", "1"),
            ("-2.50%", "-0.025"),
            ("1234.5%", "12.345"),
            ("0.21", "0.21"),
            ("%", "%"),
            ("x%", "x%"),
            ("1-2%", "1-2%"),
            ("0%", "0"),
        ] {
            assert_eq!(without_percent(typed), value, "{typed}");
        }
    }

    #[test]
    fn names_are_quoted() {
        assert_eq!(ident("a\"; DROP"), "\"a\"\"; DROP\"");
    }
}
