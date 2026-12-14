//! Excel's functions beyond what SQL expresses, calculated by IronCalc.
//!
//! See design/pg_sheet/engine.md. The view calls `_calc` for every row. Its
//! state lives as long as the query: the whole columns that the formula uses,
//! and the results so far, as equal inputs give equal results.

use std::cell::{Cell, RefCell};
use std::collections::{HashMap, HashSet};
use std::panic::AssertUnwindSafe;
use std::time::{Duration, Instant};

use ironcalc_base::cell::CellValue;
use ironcalc_base::types::CellType;
use ironcalc_base::Model;
use pgrx::prelude::*;

use crate::excel_formula::{normalize, render, Notation};
use crate::formulas::{parse_expr, Area, BinaryOp, Expr};
use crate::ident::{self, quote_literal};
use crate::sheets::Sheet;
use crate::translate::{Kind, Resolver, Value};

/// Functions that are refused, and why. The engine runs in the server process,
/// so nothing may reach it that can end the process or fill its memory.
const REFUSED: &[(&str, &[&str])] = &[
    (
        "could take down the database server",
        &[
            "LAMBDA",
            "LET",
            "MAP",
            "REDUCE",
            "SCAN",
            "BYROW",
            "BYCOL",
            "MAKEARRAY",
            "ISOMITTED",
            "EXPAND",
            "SEQUENCE",
            "RANDARRAY",
            "WRAPROWS",
            "WRAPCOLS",
        ],
    ),
    (
        "depends on the position of a cell, and rows of a table have none",
        &[
            "ROW",
            "COLUMN",
            "OFFSET",
            "INDIRECT",
            "CELL",
            "FORMULATEXT",
            "ISFORMULA",
            "SHEET",
            "SHEETS",
            "INFO",
        ],
    ),
    (
        "gives another value every time the sheet is read",
        &["RAND", "RANDBETWEEN"],
    ),
];

/// Functions that calculate for ever when a number is huge, with the largest
/// number they get. A query cannot be cancelled during one calculation. Found
/// by trying every function with extreme values.
const LIMITED: &[(f64, &[&str])] = &[
    // As in Excel: larger results do not fit in a number
    (170.0, &["FACT"]),
    (300.0, &["FACTDOUBLE"]),
    // These show a wrong number from 2^64 on
    (1e15, &["DOLLAR", "FIXED"]),
    (
        100_000.0,
        &[
            "COMBIN",
            "COMBINA",
            "PERMUT",
            "MULTINOMIAL",
            "DB",
            "BESSELI",
            "BESSELJ",
            "BESSELK",
            "BESSELY",
            "BETAINV",
            "BETA.INV",
            "CONFIDENCE.T",
            "F.INV",
            "F.INV.RT",
            "FINV",
            "GAMMA.INV",
            "GAMMAINV",
            "T.INV",
            "T.INV.2T",
            "TINV",
            "POISSON",
            "POISSON.DIST",
        ],
    ),
];

/// Functions that are slow with a long text to look for, and which argument
/// that is.
const PATTERNS: &[(&str, usize)] = &[
    ("SEARCH", 0),
    ("SEARCHB", 0),
    ("REGEXTEST", 1),
    ("REGEXEXTRACT", 1),
    ("REGEXREPLACE", 1),
    ("TEXTSPLIT", 1),
    ("TEXTSPLIT", 2),
    ("TEXTBEFORE", 1),
    ("TEXTAFTER", 1),
];
const MAX_PATTERN: f64 = 500.0;

/// Excel's limit on the length of BASE, which the engine does not check.
const MAX_BASE_LENGTH: f64 = 255.0;

/// Sheets that use each other's columns may be nested this deep.
const MAX_NESTING: u32 = 16;

/// Single calculations before all rows are calculated at once.
const SINGLE: usize = 4;

/// A batch grows while it takes less than this. A query can be cancelled
/// between batches.
const BATCH_TIME: Duration = Duration::from_millis(200);

/// The worksheet with the inputs and the formula; whole columns are on others.
const ROWS: u32 = 0;
/// The worksheet with the parts of the formula that are the same in every row.
const FIXED: u32 = 1;

/// Functions that turn whole columns into one value.
const TOTALS: &[&str] = &[
    "SUM",
    "SUMIF",
    "SUMIFS",
    "SUMPRODUCT",
    "SUMSQ",
    "PRODUCT",
    "COUNT",
    "COUNTA",
    "COUNTBLANK",
    "COUNTIF",
    "COUNTIFS",
    "AVERAGE",
    "AVERAGEA",
    "AVERAGEIF",
    "AVERAGEIFS",
    "MIN",
    "MINA",
    "MINIFS",
    "MAX",
    "MAXA",
    "MAXIFS",
    "MEDIAN",
    "STDEV",
    "STDEV.S",
    "STDEV.P",
    "STDEVP",
    "VAR",
    "VAR.S",
    "VAR.P",
    "VARP",
    "GEOMEAN",
    "HARMEAN",
    "AVEDEV",
    "DEVSQ",
    "SKEW",
    "KURT",
    "LARGE",
    "SMALL",
    "PERCENTILE",
    "PERCENTILE.INC",
    "PERCENTILE.EXC",
    "QUARTILE",
    "QUARTILE.INC",
    "QUARTILE.EXC",
    "MODE.SNGL",
    "CORREL",
    "SLOPE",
    "INTERCEPT",
    "ROWS",
    "COLUMNS",
];

// =============================================================================
// The plan: what a formula needs
// =============================================================================

/// What the engine needs to know about a formula, derived from its text only,
/// so that the view and `_calc` agree on the order of the inputs.
struct Plan {
    /// Cells of the own row, and values that are the same in every row:
    /// [`TODAY`], [`NOW`] and named values.
    inputs: Vec<String>,
    areas: Vec<Area>,
    /// The whole formula, with [`fixed_name`] for each of the fixed parts.
    expr: Expr,
    /// Totals that are the same in every row. Calculated once for all rows:
    /// in `{revenue}/SUM({{revenue}})` the sum would otherwise be added up
    /// again for every different revenue.
    fixed: Vec<Expr>,
}

fn fixed_name(index: usize) -> String {
    format!("{{fixed{index}")
}

/// Whether an input has the same value in every row of a query. No column name
/// contains a brace.
fn is_constant(input: &str) -> bool {
    input.starts_with('{')
}

const TODAY: &str = "{today";
const NOW: &str = "{now";

fn plan(expr: &Expr) -> Result<Plan, String> {
    let mut plan = Plan {
        inputs: Vec::new(),
        areas: Vec::new(),
        expr: Expr::Grid,
        fixed: Vec::new(),
    };
    let expr = clock_as_input(&normalize(expr)?);
    collect(&expr, &mut plan)?;
    let expr = guarded(&expr, false)?;
    plan.expr = take_fixed(&expr, &mut plan.fixed);
    Ok(plan)
}

/// Put a check before functions that cannot take every value:
/// `IF(ABS(x)>170,1/0,FACT(x))`.
fn guarded(expr: &Expr, inside: bool) -> Result<Expr, String> {
    let boxed = |e: &Expr| guarded(e, inside).map(Box::new);
    let Expr::Call(name, args) = expr else {
        return Ok(match expr {
            Expr::Negate(e) => Expr::Negate(boxed(e)?),
            Expr::Percent(e) => Expr::Percent(boxed(e)?),
            Expr::Binary(op, a, b) => Expr::Binary(*op, boxed(a)?, boxed(b)?),
            other => other.clone(),
        });
    };
    let limit = LIMITED
        .iter()
        .find(|(_, names)| names.contains(&name.as_str()));
    let patterns = PATTERNS.iter().filter(|(n, _)| n == name);
    let checks: Vec<(&str, &Expr, f64)> = match limit {
        Some((limit, _)) => args.iter().map(|a| ("ABS", a, *limit)).collect(),
        None => patterns
            .filter_map(|(_, index)| Some(("LEN", args.get(*index)?, MAX_PATTERN)))
            .collect(),
    };
    // Numbers and texts in the formula itself need no check
    let is_fine = |(check, value, limit): &(&str, &Expr, f64)| match value {
        Expr::Number(n) => *check == "ABS" && n.abs() <= *limit,
        Expr::Text(t) => *check == "LEN" && t.len() as f64 <= *limit,
        _ => false,
    };
    let checks: Vec<_> = checks.into_iter().filter(|c| !is_fine(c)).collect();
    // The arguments appear twice, so nesting would double them at every level
    if inside && !checks.is_empty() {
        return Err(format!(
            "{name} cannot be used inside a function of the same kind"
        ));
    }
    if checks.iter().any(|(_, value, _)| has_area(value)) {
        return Err(format!(
            "{name} takes single values here, not whole columns"
        ));
    }
    let inner = inside || !checks.is_empty();
    let args: Result<Vec<Expr>, String> = args.iter().map(|a| guarded(a, inner)).collect();
    let call = Expr::Call(name.clone(), args?);
    if checks.is_empty() {
        return Ok(call);
    }
    let too_large = checks
        .into_iter()
        .map(|(check, value, limit)| {
            let size = Expr::Call(check.to_string(), vec![value.clone()]);
            Expr::Binary(BinaryOp::Gt, Box::new(size), Box::new(Expr::Number(limit)))
        })
        .collect();
    let one = || Box::new(Expr::Number(1.0));
    let error = Expr::Binary(BinaryOp::Div, one(), Box::new(Expr::Number(0.0)));
    let test = Expr::Call("OR".to_string(), too_large);
    Ok(Expr::Call("IF".to_string(), vec![test, error, call]))
}

fn has_area(expr: &Expr) -> bool {
    match expr {
        Expr::Area(_) => true,
        Expr::Negate(e) | Expr::Percent(e) => has_area(e),
        Expr::Binary(_, a, b) => has_area(a) || has_area(b),
        Expr::Call(_, args) => args.iter().any(has_area),
        _ => false,
    }
}

/// Replace totals that do not use the own row by a name.
fn take_fixed(expr: &Expr, fixed: &mut Vec<Expr>) -> Expr {
    if let Expr::Call(name, _) = expr {
        if TOTALS.contains(&name.as_str()) && !uses_row(expr) {
            let index = fixed.iter().position(|f| f == expr).unwrap_or_else(|| {
                fixed.push(expr.clone());
                fixed.len() - 1
            });
            return Expr::Column(fixed_name(index));
        }
    }
    let mut boxed = |e: &Expr| Box::new(take_fixed(e, fixed));
    match expr {
        Expr::Negate(e) => Expr::Negate(boxed(e)),
        Expr::Percent(e) => Expr::Percent(boxed(e)),
        Expr::Binary(op, a, b) => {
            let a = boxed(a);
            Expr::Binary(*op, a, boxed(b))
        }
        Expr::Call(name, args) => Expr::Call(
            name.clone(),
            args.iter().map(|a| take_fixed(a, fixed)).collect(),
        ),
        other => other.clone(),
    }
}

fn uses_row(expr: &Expr) -> bool {
    match expr {
        Expr::Column(name) => !is_constant(name),
        Expr::Negate(e) | Expr::Percent(e) => uses_row(e),
        Expr::Binary(_, a, b) => uses_row(a) || uses_row(b),
        Expr::Call(_, args) => args.iter().any(uses_row),
        _ => false,
    }
}

/// TODAY() and NOW() come from Postgres, with the session's time zone.
fn clock_as_input(expr: &Expr) -> Expr {
    let boxed = |e: &Expr| Box::new(clock_as_input(e));
    match expr {
        Expr::Call(name, args) if args.is_empty() && name == "TODAY" => Expr::Column(TODAY.into()),
        Expr::Call(name, args) if args.is_empty() && name == "NOW" => Expr::Column(NOW.into()),
        Expr::Call(name, args) => {
            Expr::Call(name.clone(), args.iter().map(clock_as_input).collect())
        }
        Expr::Negate(e) => Expr::Negate(boxed(e)),
        Expr::Percent(e) => Expr::Percent(boxed(e)),
        Expr::Binary(op, a, b) => Expr::Binary(*op, boxed(a), boxed(b)),
        other => other.clone(),
    }
}

fn collect(expr: &Expr, plan: &mut Plan) -> Result<(), String> {
    match expr {
        Expr::Column(name) if !plan.inputs.contains(name) => plan.inputs.push(name.clone()),
        Expr::Area(area) if !plan.areas.contains(area) => plan.areas.push(area.clone()),
        Expr::Negate(e) | Expr::Percent(e) => collect(e, plan)?,
        Expr::Binary(_, a, b) => {
            collect(a, plan)?;
            collect(b, plan)?;
        }
        Expr::Call(name, args) => {
            check_function(name, args)?;
            for arg in args {
                collect(arg, plan)?;
            }
        }
        _ => {}
    }
    Ok(())
}

fn check_function(name: &str, args: &[Expr]) -> Result<(), String> {
    for (reason, names) in REFUSED {
        if names.contains(&name) {
            return Err(format!("{name} is not supported: it {reason}"));
        }
    }
    if name == "BASE" {
        if let Some(length) = args.get(2) {
            if !matches!(length, Expr::Number(n) if *n <= MAX_BASE_LENGTH) {
                return Err("the length in BASE must be a number up to 255".to_string());
            }
        }
    }
    if !is_known(name) {
        return Err(format!("{name} is not supported"));
    }
    Ok(())
}

fn is_known(name: &str) -> bool {
    thread_local!(static KNOWN: RefCell<HashMap<String, bool>> = RefCell::default());
    KNOWN.with_borrow_mut(|known| {
        if let Some(found) = known.get(name) {
            return *found;
        }
        let found = empty_model().is_ok_and(|mut model| {
            // Without arguments: known functions give another error, or a value
            let formula = format!("={name}()");
            model.update_cell_with_formula(ROWS, 1, 1, formula).is_ok() && {
                model.evaluate();
                let shown = model.get_formatted_cell_value(ROWS, 1, 1);
                !matches!(shown.as_deref(), Ok("#NAME?" | "#N/IMPL!") | Err(_))
            }
        });
        known.insert(name.to_string(), found);
        found
    })
}

fn empty_model() -> Result<Model<'static>, String> {
    Model::new_empty("sheet", "en", "UTC", "en")
}

// =============================================================================
// In the view
// =============================================================================

/// SQL that calculates `formula` with the engine.
///
/// `otherwise` is the type of the result if the formula does not tell.
/// Without a sheet this is a draft: other sheets may not exist yet.
pub fn compile(
    sheet: Option<&str>,
    formula: &str,
    resolve: Resolver,
    otherwise: Kind,
) -> Result<Value, String> {
    let plan = plan(&parse_expr(formula)?)?;
    check_areas(&plan.areas, resolve, sheet.is_some())?;
    thread_local!(static TRIED: RefCell<HashSet<String>> = RefCell::default());
    if !TRIED.with_borrow(|tried| tried.contains(formula)) {
        try_out(&plan)?;
        TRIED.with_borrow_mut(|tried| tried.insert(formula.to_string()));
    }

    let mut inputs = Vec::new();
    for name in &plan.inputs {
        inputs.push(input_sql(name, resolve)?);
    }
    let kind = match result_kind(&parse_expr(formula)?, resolve).unwrap_or(otherwise) {
        Kind::Unknown => Kind::Number,
        kind => kind,
    };
    let call = format!(
        "pgsheet._calc({}, {}, '{}', ARRAY[{}]::text[])",
        quote_literal(sheet.unwrap_or_default()),
        quote_literal(formula),
        letter(kind),
        inputs.join(", ")
    );
    let sql = match kind {
        Kind::Text => call,
        Kind::Bool => format!("{call}::boolean"),
        _ => format!("{call}::float8"),
    };
    Ok(Value {
        sql,
        kind,
        empty_is_null: false,
    })
}

/// A value of the own row, as `_calc` takes it: a letter for its type, then
/// the value. An empty cell is NULL, an error `e`.
fn input_sql(name: &str, resolve: Resolver) -> Result<String, String> {
    let value = match name {
        TODAY => Value::column("CURRENT_DATE", "date"),
        NOW => Value::column("LOCALTIMESTAMP", "timestamp"),
        _ => resolve(name)?,
    };
    Ok(encoded(&value))
}

fn encoded(value: &Value) -> String {
    let letter = letter(value.kind);
    let otherwise = if value.empty_is_null { "NULL" } else { "'e'" };
    format!("COALESCE('{letter}' || ({})::text, {otherwise})", value.sql)
}

fn letter(kind: Kind) -> char {
    match kind {
        Kind::Text | Kind::Unknown => 't',
        Kind::Bool => 'b',
        _ => 'n',
    }
}

fn check_areas(areas: &[Area], resolve: Resolver, others_exist: bool) -> Result<(), String> {
    for area in areas {
        match &area.sheet {
            None => {
                for column in &area.columns {
                    resolve(column)?;
                }
            }
            Some(_) if !others_exist => {}
            Some(name) => {
                let sheet = Sheet::load(name)?;
                for column in &area.columns {
                    sheet.column(column)?;
                }
            }
        }
    }
    Ok(())
}

/// Calculate once without data, to find what the engine does not accept.
fn try_out(plan: &Plan) -> Result<(), String> {
    let blank = Data::new();
    let data = plan.areas.iter().map(|_| &blank).collect::<Vec<_>>();
    let mut engine = Engine::new(plan, &data)?;
    engine.put(1, &vec![None; plan.inputs.len()])?;
    if !engine.evaluate() {
        return Ok(()); // empty cells are no problem in real rows
    }
    let shown = engine
        .model
        .get_formatted_cell_value(ROWS, 1, engine.formula_column)?;
    match shown.as_str() {
        "#ERROR!" | "#NAME?" | "#N/IMPL!" => Err(
            "Excel would not accept it; check the number and order of the arguments".to_string(),
        ),
        _ => Ok(()),
    }
}

// =============================================================================
// Types
// =============================================================================

const TEXT: &[&str] = &[
    "TEXT",
    "PROPER",
    "MID",
    "REPLACE",
    "REPT",
    "TEXTJOIN",
    "TEXTBEFORE",
    "TEXTAFTER",
    "CHAR",
    "UNICHAR",
    "CLEAN",
    "DOLLAR",
    "FIXED",
    "UPPER",
    "LOWER",
    "TRIM",
    "LEFT",
    "RIGHT",
    "CONCAT",
    "CONCATENATE",
    "SUBSTITUTE",
    "ADDRESS",
    "ROMAN",
    "BASE",
    "DEC2BIN",
    "DEC2HEX",
    "DEC2OCT",
    "HEX2BIN",
    "HEX2OCT",
    "BIN2HEX",
    "BIN2OCT",
    "OCT2BIN",
    "OCT2HEX",
    "HYPERLINK",
    "COMPLEX",
    "REGEXEXTRACT",
    "REGEXREPLACE",
    "ENCODEURL",
    "ARRAYTOTEXT",
    "VALUETOTEXT",
    "T",
];
const BOOL: &[&str] = &[
    "AND",
    "OR",
    "XOR",
    "NOT",
    "EXACT",
    "ISNUMBER",
    "ISTEXT",
    "ISNONTEXT",
    "ISLOGICAL",
    "ISBLANK",
    "ISERROR",
    "ISERR",
    "ISNA",
    "ISEVEN",
    "ISODD",
    "ISREF",
    "REGEXTEST",
];
const DATE: &[&str] = &[
    "DATE",
    "DATEVALUE",
    "EDATE",
    "EOMONTH",
    "WORKDAY",
    "WORKDAY.INTL",
];
/// The result is one of the values that go in, or of the values in a column.
const PICKS: &[&str] = &[
    "VLOOKUP",
    "HLOOKUP",
    "LOOKUP",
    "XLOOKUP",
    "INDEX",
    "CHOOSE",
    "SWITCH",
    "FILTER",
    "SORT",
    "SORTBY",
    "UNIQUE",
    "TAKE",
    "DROP",
    "CHOOSECOLS",
    "CHOOSEROWS",
    "TOCOL",
    "TOROW",
    "HSTACK",
    "VSTACK",
    "TEXTSPLIT",
    "TRIMRANGE",
    "N",
];

/// Whether the results have to tell the type of a formula.
pub fn needs_results(formula: &str, resolve: Resolver) -> bool {
    parse_expr(formula).is_ok_and(|expr| result_kind(&expr, resolve).is_none())
}

/// The type of a result, if the formula tells.
pub fn result_kind(expr: &Expr, resolve: Resolver) -> Option<Kind> {
    let kind = |e: &Expr| result_kind(e, resolve);
    let first = |list: &[Expr]| list.iter().find_map(kind);
    // Of one column of an area
    let column = |e: &Expr, index: usize| -> Option<Kind> {
        let Expr::Area(area) = e else { return None };
        let name = area.columns.get(index)?;
        match &area.sheet {
            None => resolve(name).ok().map(|v| v.kind),
            Some(sheet) => {
                let sheet = Sheet::load(sheet).ok()?;
                let found = sheet.column(name).ok()?;
                Some(Kind::of_type(&found.sql_type))
            }
        }
    };
    let number = |e: Option<&Expr>| match e {
        Some(Expr::Number(n)) if *n >= 1.0 => Some(*n as usize - 1),
        _ => None,
    };
    match expr {
        Expr::Number(_) | Expr::Percent(_) | Expr::Negate(_) => Some(Kind::Number),
        Expr::Text(_) => Some(Kind::Text),
        Expr::Bool(_) => Some(Kind::Bool),
        Expr::Column(name) => resolve(name).ok().map(|v| v.kind),
        Expr::Area(_) | Expr::Grid => None,
        Expr::Binary(op, a, b) => Some(match op {
            BinaryOp::Concat => Kind::Text,
            // A date plus or minus days is a date; the rest are numbers
            BinaryOp::Add | BinaryOp::Sub => match (kind(a), kind(b)) {
                (Some(date @ (Kind::Date | Kind::Timestamp)), Some(Kind::Number)) => date,
                _ => Kind::Number,
            },
            BinaryOp::Mul | BinaryOp::Div | BinaryOp::Pow => Kind::Number,
            _ => Kind::Bool,
        }),
        Expr::Call(name, args) => match name.as_str() {
            "TODAY" => Some(Kind::Date),
            "NOW" => Some(Kind::Timestamp),
            "IF" => first(args.get(1..)?),
            "IFERROR" | "IFNA" => first(args),
            "IFS" => args.iter().skip(1).step_by(2).find_map(kind),
            "XLOOKUP" => column(args.get(2)?, 0),
            "VLOOKUP" => column(args.get(1)?, number(args.get(2))?),
            "INDEX" => match args.get(2) {
                Some(index) => column(args.first()?, number(Some(index))?),
                None => match args.first()? {
                    Expr::Area(area) if area.columns.len() == 1 => column(args.first()?, 0),
                    _ => None,
                },
            },
            "MIN" | "MAX" | "MINIFS" | "MAXIFS" | "SMALL" | "LARGE" | "MEDIAN" => {
                let of = args.first()?;
                match column(of, 0).or_else(|| kind(of)) {
                    Some(date @ (Kind::Date | Kind::Timestamp)) => Some(date),
                    _ => Some(Kind::Number),
                }
            }
            name if TEXT.contains(&name) => Some(Kind::Text),
            name if BOOL.contains(&name) => Some(Kind::Bool),
            name if DATE.contains(&name) => Some(Kind::Date),
            name if PICKS.contains(&name) => None,
            _ => Some(Kind::Number),
        },
    }
}

/// The type of a column's results, for a formula that does not tell: that of
/// most results on the current rows. `None` if there are none.
pub fn kind_of_results(sheet: &Sheet, formula: &str) -> Result<Option<Kind>, String> {
    let (query, types) = sheet.query()?;
    let resolve = |name: &str| sheet.shown(name, &types);
    let plan = plan(&parse_expr(formula)?)?;
    let mut inputs = Vec::new();
    for name in &plan.inputs {
        inputs.push(input_sql(name, &resolve)?);
    }
    let sql = format!(
        "SELECT left(x, 1) FROM (
             SELECT pgsheet._calc({}, {}, 'x', ARRAY[{}]::text[]) AS x FROM ({query}) v
         ) r WHERE x IS NOT NULL GROUP BY 1 ORDER BY count(*) DESC LIMIT 1",
        quote_literal(sheet.name()),
        quote_literal(formula),
        inputs.join(", ")
    );
    let found = match Spi::get_one::<String>(&sql) {
        Ok(found) => found,
        Err(pgrx::spi::Error::InvalidPosition) => None,
        Err(e) => return Err(e.to_string()),
    };
    Ok(found.map(|letter| match letter.as_str() {
        "t" => Kind::Text,
        "b" => Kind::Bool,
        _ => Kind::Number,
    }))
}

// =============================================================================
// Calculating
// =============================================================================

/// Cells of one row, as [`encoded`] values.
type Inputs = Vec<Option<String>>;
/// Rows of whole columns.
type Data = Vec<Inputs>;

/// A model with the whole columns in it and room for rows of inputs.
struct Engine {
    model: Model<'static>,
    /// Excel's text of the formula for a row, around the row number.
    formula: Vec<String>,
    formula_column: i32,
    /// Rows in use.
    used: i32,
}

impl Engine {
    fn new(plan: &Plan, data: &[&Data]) -> Result<Self, String> {
        let mut model = empty_model()?;
        model.add_sheet("Fixed")?;
        for (i, data) in data.iter().enumerate() {
            let sheet = i as u32 + FIXED + 1;
            model.add_sheet(&format!("Range_{sheet}"))?;
            for (r, row) in data.iter().enumerate() {
                for (c, value) in row.iter().enumerate() {
                    put(
                        &mut model,
                        sheet,
                        r as i32 + 1,
                        c as i32 + 1,
                        value.as_deref(),
                    )?;
                }
            }
        }
        // The row number is filled in for each row
        let row = |name: &str| {
            if let Some(i) = (0..plan.fixed.len()).find(|i| fixed_name(*i) == name) {
                return format!("Fixed!$A${}", i + 1);
            }
            let index = plan.inputs.iter().position(|n| n == name).unwrap_or(0);
            let column = xlsx_core::column_letters(index);
            // The first row is always in use
            if is_constant(name) {
                return format!("Sheet1!${column}$1");
            }
            format!("${column}\0")
        };
        let area = |area: &Area| {
            let index = plan.areas.iter().position(|a| a == area).unwrap_or(0);
            format!(
                "Range_{}!$A$1:${}${}",
                index as u32 + FIXED + 1,
                xlsx_core::column_letters(area.columns.len() - 1),
                data[index].len().max(1)
            )
        };
        let notation = Notation {
            row: &row,
            area: &area,
            prefixes: false,
        };
        for (i, part) in plan.fixed.iter().enumerate() {
            let text = format!("={}", render(part, &notation));
            model.update_cell_with_formula(FIXED, i as i32 + 1, 1, text)?;
        }
        let text = render(&plan.expr, &notation);
        Ok(Self {
            model,
            formula: text.split('\0').map(str::to_string).collect(),
            formula_column: plan.inputs.len() as i32 + 1,
            used: 0,
        })
    }

    /// Put a row of inputs with the formula next to it.
    fn put(&mut self, row: i32, inputs: &[Option<String>]) -> Result<(), String> {
        for (i, value) in inputs.iter().enumerate() {
            put(&mut self.model, ROWS, row, i as i32 + 1, value.as_deref())?;
        }
        if row > self.used {
            let text = format!("={}", self.formula.join(&row.to_string()));
            self.model
                .update_cell_with_formula(ROWS, row, self.formula_column, text)?;
            self.used = row;
        }
        Ok(())
    }

    fn calculate(&mut self, rows: &[&Inputs]) -> Result<Vec<Option<String>>, String> {
        for (i, inputs) in rows.iter().enumerate() {
            self.put(i as i32 + 1, inputs)?;
        }
        if self.evaluate() {
            return (1..=rows.len() as i32)
                .map(|row| result(&self.model, row, self.formula_column))
                .collect();
        }
        // One of the rows cannot be calculated: find it, and keep the others
        self.clear()?;
        if rows.len() == 1 {
            return Ok(vec![None]);
        }
        let mut results = Vec::with_capacity(rows.len());
        for row in rows {
            pgrx::check_for_interrupts!();
            results.extend(self.calculate(&[row])?);
        }
        Ok(results)
    }

    /// Returns false if the engine panicked, which it does for some values. It
    /// starts every evaluation afresh, so the model can be used again.
    fn evaluate(&mut self) -> bool {
        let evaluate = AssertUnwindSafe(|| self.model.evaluate());
        std::panic::catch_unwind(evaluate).is_ok()
    }

    /// Remove all rows of inputs.
    fn clear(&mut self) -> Result<(), String> {
        let height = std::mem::take(&mut self.used);
        if height == 0 {
            return Ok(());
        }
        self.model
            .range_clear_contents(&ironcalc_base::expressions::types::Area {
                sheet: ROWS,
                row: 1,
                column: 1,
                width: self.formula_column,
                height,
            })
    }
}

fn put(
    model: &mut Model,
    sheet: u32,
    row: i32,
    column: i32,
    value: Option<&str>,
) -> Result<(), String> {
    let Some(value) = value else {
        return match model.is_empty_cell(sheet, row, column) {
            Ok(false) => model.range_clear_contents(&ironcalc_base::expressions::types::Area {
                sheet,
                row,
                column,
                width: 1,
                height: 1,
            }),
            _ => Ok(()),
        };
    };
    let (letter, text) = value.split_at(1);
    match letter {
        "n" => match text.parse::<f64>() {
            Ok(n) if n.is_finite() => model.update_cell_with_number(sheet, row, column, n),
            _ => model.update_cell_with_formula(sheet, row, column, "=#NUM!".to_string()),
        },
        "b" => model.update_cell_with_bool(sheet, row, column, text == "true"),
        "t" => model.update_cell_with_text(sheet, row, column, text),
        _ => model.update_cell_with_formula(sheet, row, column, "=#VALUE!".to_string()),
    }
}

/// A result as an [`encoded`] value; an error is `None`.
fn result(model: &Model, row: i32, column: i32) -> Result<Option<String>, String> {
    if model.get_cell_type(ROWS, row, column)? == CellType::ErrorValue {
        return Ok(None);
    }
    Ok(match model.get_cell_value_by_index(ROWS, row, column)? {
        // A reference to an empty cell is 0 in Excel
        CellValue::None => Some("n0".to_string()),
        // + 0.0 makes 0 of -0
        CellValue::Number(n) if n.is_finite() => Some(format!("n{:?}", n + 0.0)),
        CellValue::Number(_) => None,
        CellValue::Boolean(b) => Some(format!("b{b}")),
        CellValue::String(s) => Some(format!("t{}", s.replace('\0', ""))),
    })
}

/// The state of `_calc` during one query.
pub struct Calculator {
    sheet: String,
    formula: String,
    plan: Plan,
    engine: Engine,
    results: HashMap<Inputs, Option<String>>,
    single: usize,
    has_data: bool,
}

thread_local!(static NESTING: Cell<u32> = const { Cell::new(0) });

/// Sheets can use each other's columns; a circle that got past the checks must
/// not recurse for ever.
struct Nested;

impl Nested {
    fn enter() -> Result<Self, String> {
        let depth = NESTING.get();
        // After an error in a query, Drop may not have run
        if depth >= MAX_NESTING {
            NESTING.set(0);
            return Err("Circular reference between sheets".to_string());
        }
        NESTING.set(depth + 1);
        Ok(Self)
    }
}

impl Drop for Nested {
    fn drop(&mut self) {
        NESTING.set(NESTING.get().saturating_sub(1));
    }
}

impl Calculator {
    pub fn new(sheet: &str, formula: &str) -> Result<Self, String> {
        let plan = plan(&parse_expr(formula)?)?;
        let _nested = Nested::enter()?;
        let mut data = Vec::new();
        for area in &plan.areas {
            data.push(load(sheet, area)?);
        }
        let engine = Engine::new(&plan, &data.iter().collect::<Vec<_>>())?;
        Ok(Self {
            sheet: sheet.to_string(),
            formula: formula.to_string(),
            has_data: !plan.areas.is_empty(),
            plan,
            engine,
            results: HashMap::new(),
            single: 0,
        })
    }

    pub fn is_for(&self, sheet: &str, formula: &str) -> bool {
        self.sheet == sheet && self.formula == formula
    }

    pub fn calculate(&mut self, inputs: Inputs) -> Result<Option<String>, String> {
        if inputs.len() != self.plan.inputs.len() {
            return Err("wrong number of inputs for the formula".to_string());
        }
        if let Some(result) = self.results.get(&inputs) {
            return Ok(result.clone());
        }
        // With whole columns in the model every calculation is slow, so do the
        // other rows along with this one
        if self.has_data && self.single == SINGLE {
            let rows = self.distinct_inputs()?;
            self.batches(rows)?;
            if let Some(result) = self.results.get(&inputs) {
                return Ok(result.clone());
            }
        }
        self.single += 1;
        let result = self.engine.calculate(&[&inputs])?.pop().flatten();
        self.results.insert(inputs, result.clone());
        Ok(result)
    }

    fn batches(&mut self, rows: Vec<Inputs>) -> Result<(), String> {
        let rows: Vec<Inputs> = rows
            .into_iter()
            .filter(|r| !self.results.contains_key(r))
            .collect();
        let (mut done, mut size) = (0, 1);
        while done < rows.len() {
            pgrx::check_for_interrupts!();
            let batch = &rows[done..(done + size).min(rows.len())];
            let start = Instant::now();
            let results = self.engine.calculate(&batch.iter().collect::<Vec<_>>())?;
            for (inputs, result) in batch.iter().zip(results) {
                self.results.insert(inputs.clone(), result);
            }
            done += batch.len();
            let time = start.elapsed();
            if time < BATCH_TIME / 2 {
                size *= 2;
            } else if time > BATCH_TIME {
                size = (size / 2).max(1);
            }
        }
        // Single rows from here on should not calculate a whole batch again
        self.engine.clear()?;
        Ok(())
    }

    /// The inputs of all rows of the sheet.
    fn distinct_inputs(&self) -> Result<Vec<Inputs>, String> {
        let _nested = Nested::enter()?;
        let sheet = Sheet::load(&self.sheet)?;
        let (query, types) = sheet.query()?;
        let resolve = |name: &str| sheet.shown(name, &types);
        let mut select = Vec::new();
        for name in &self.plan.inputs {
            select.push(input_sql(name, &resolve)?);
        }
        if select.is_empty() {
            return Ok(Vec::new());
        }
        rows(&format!(
            "SELECT DISTINCT {} FROM ({query}) v",
            select.join(", ")
        ))
    }
}

/// Load whole columns, through the query of their sheet.
fn load(own: &str, area: &Area) -> Result<Data, String> {
    let sheet = Sheet::load(area.sheet.as_deref().unwrap_or(own))?;
    let (query, types) = sheet.query()?;
    let mut select = Vec::new();
    for column in &area.columns {
        select.push(encoded(&sheet.shown(column, &types)?));
    }
    let rows = rows(&format!(
        "SELECT {} FROM ({query}) v ORDER BY v.{}",
        select.join(", "),
        ident::quote_ident("id")
    ))?;
    if rows.len() > xlsx_core::MAX_ROWS {
        return Err(format!(
            "Sheet '{}' has more rows than Excel allows, so formulas cannot use its whole columns",
            sheet.name()
        ));
    }
    Ok(rows)
}

fn rows(sql: &str) -> Result<Vec<Inputs>, String> {
    Spi::connect(|client| {
        let table = client.select(sql, None, &[])?;
        let columns = table.columns()?;
        let mut rows = Vec::with_capacity(table.len());
        for row in table {
            let mut values = Vec::with_capacity(columns);
            for i in 1..=columns {
                values.push(row.get::<String>(i)?);
            }
            rows.push(values);
        }
        Ok::<_, pgrx::spi::Error>(rows)
    })
    .map_err(|e| e.to_string())
}

/// A result for a column of the given kind. `x` keeps the letter.
pub fn as_kind(result: Option<String>, kind: &str) -> Option<String> {
    let result = result?;
    let (letter, value) = result.split_at(1);
    match (kind, letter) {
        ("x", _) => Some(result),
        ("t", "b") => Some(value.to_uppercase()),
        ("t", "n") => value.parse().ok().and_then(crate::excel::number_to_text),
        (kind, letter) if kind == letter => Some(value.to_string()),
        // Excel counts TRUE as 1 in a calculation
        ("n", "b") => Some(if value == "true" { "1" } else { "0" }.to_string()),
        _ => None,
    }
}
