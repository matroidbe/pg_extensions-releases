//! Compiles a formula's syntax tree to a SQL expression.
//!
//! The rule is: the SQL gives the same answer as Excel, or the formula is
//! refused. Three conventions make that work:
//!
//! - Every expression has a [`Kind`]. Dates are Excel serial numbers until the
//!   view turns them back into dates.
//! - NULL means "error" (`#DIV/0!` and friends) and propagates.
//! - An empty cell is not an error: it counts as 0, "" or FALSE, so plain
//!   column references are wrapped in COALESCE.

use crate::excel::{MAX_SERIAL, MIN_SERIAL, UNIX_EPOCH_SERIAL};
use crate::formulas::{BinaryOp, Expr};
use crate::ident::{quote_ident, quote_literal};
use crate::names;

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Kind {
    Number,
    Text,
    Bool,
    Date,
    Timestamp,
    /// A pg_prob distribution: `pgprob.dist`. See design/pg_sheet/simulation.md.
    Dist,
    /// The type of a column when there is no sheet to look it up in.
    Unknown,
}

impl Kind {
    /// The kind a SQL type (as `format_type` names it) is treated as.
    pub fn of_type(sql_type: &str) -> Self {
        let base = sql_type.split('(').next().unwrap_or("").trim();
        match base {
            "smallint" | "integer" | "bigint" | "numeric" | "real" | "double precision"
            | "money" => Self::Number,
            "boolean" => Self::Bool,
            "date" => Self::Date,
            "timestamp" | "timestamptz" => Self::Timestamp,
            "dist" | "pgprob.dist" => Self::Dist,
            // A precision sits in the middle: timestamp(3) without time zone
            _ if base.starts_with("timestamp ") => Self::Timestamp,
            _ => Self::Text,
        }
    }

    /// The SQL type of a formula column of this kind.
    pub fn sql_type(self) -> &'static str {
        match self {
            Self::Number | Self::Unknown => "double precision",
            Self::Text => "text",
            Self::Bool => "boolean",
            Self::Date => "date",
            Self::Timestamp => "timestamp without time zone",
            Self::Dist => "pgprob.dist",
        }
    }

    fn is_numeric(self) -> bool {
        matches!(self, Self::Number | Self::Date | Self::Timestamp)
    }

    fn name(self) -> &'static str {
        match self {
            Self::Number => "a number",
            Self::Text => "text",
            Self::Bool => "TRUE/FALSE",
            Self::Date | Self::Timestamp => "a date",
            Self::Dist => "a distribution",
            Self::Unknown => "a value",
        }
    }
}

/// A compiled expression.
#[derive(Debug, Clone)]
pub struct Value {
    pub sql: String,
    pub kind: Kind,
    /// NULL means an empty cell, not an error.
    pub empty_is_null: bool,
}

impl Value {
    fn new(kind: Kind, sql: impl Into<String>) -> Self {
        Self {
            sql: sql.into(),
            kind,
            empty_is_null: false,
        }
    }

    fn number(sql: impl Into<String>) -> Self {
        Self::new(Kind::Number, sql)
    }

    /// A column of SQL type `sql_type`, read through `reference`.
    pub fn column(reference: &str, sql_type: &str) -> Self {
        let kind = Kind::of_type(sql_type);
        let sql = match kind {
            Kind::Number if sql_type == "money" => format!("{reference}::numeric::float8"),
            Kind::Number => format!("{reference}::float8"),
            // EXTRACT rather than subtraction, which fails on 'infinity'
            Kind::Date => {
                format!("(EXTRACT(EPOCH FROM {reference}) / 86400 + {UNIX_EPOCH_SERIAL})::float8")
            }
            Kind::Timestamp => format!(
                "(EXTRACT(EPOCH FROM {reference}::timestamp) / 86400 + {UNIX_EPOCH_SERIAL})::float8"
            ),
            Kind::Bool | Kind::Dist => reference.to_string(),
            Kind::Text | Kind::Unknown => format!("{reference}::text"),
        };
        Self {
            sql,
            kind,
            empty_is_null: true,
        }
    }

    /// The same value with empty cells counted as 0, "" or FALSE.
    fn filled(self) -> Self {
        if !self.empty_is_null {
            return self;
        }
        let empty = match self.kind {
            Kind::Text => "''",
            Kind::Bool => "FALSE",
            Kind::Unknown => return self, // filled when its kind is decided
            Kind::Dist => "pgprob.literal(0::float8)",
            _ => "0::float8",
        };
        Self::new(self.kind, format!("COALESCE({}, {empty})", self.sql))
    }

    /// Treat a column of unknown type as `kind`.
    fn assume(self, kind: Kind) -> Self {
        if self.kind != Kind::Unknown || kind == Kind::Unknown {
            return self;
        }
        let sql_type = match kind {
            Kind::Text => "text",
            Kind::Bool => "boolean",
            _ => "float8",
        };
        Self {
            sql: format!("{}::{sql_type}", self.sql),
            kind,
            empty_is_null: self.empty_is_null,
        }
    }

    fn into_number(self) -> Result<String, String> {
        let value = self.assume(Kind::Number).filled();
        match value.kind {
            Kind::Bool => Ok(format!("({})::int::float8", value.sql)),
            Kind::Text => Err("text cannot be used as a number".to_string()),
            Kind::Dist => Err(NOT_ONE_NUMBER.to_string()),
            _ => Ok(value.sql),
        }
    }

    fn into_text(self) -> Result<String, String> {
        let value = self.assume(Kind::Text).filled();
        Ok(match value.kind {
            Kind::Text => value.sql,
            Kind::Bool => format!(
                "CASE {} WHEN TRUE THEN 'TRUE' WHEN FALSE THEN 'FALSE' END",
                value.sql
            ),
            Kind::Dist => return Err(NOT_ONE_NUMBER.to_string()),
            _ => format!("pgsheet._fx_text({})", value.sql),
        })
    }

    /// As a distribution: a number becomes a certain one.
    fn into_dist(self) -> Result<String, String> {
        if self.kind == Kind::Dist {
            return Ok(self.filled().sql);
        }
        Ok(format!("pgprob.literal(({})::float8)", self.into_number()?))
    }

    fn into_bool(self) -> Result<String, String> {
        let value = self.assume(Kind::Bool).filled();
        match value.kind {
            Kind::Bool => Ok(value.sql),
            Kind::Text => Err("text cannot be used as a condition".to_string()),
            Kind::Dist => Err(NOT_A_CONDITION.to_string()),
            _ => Ok(format!("({} <> 0)", value.sql)),
        }
    }

    /// Expression for a view column of type [`Kind::sql_type`]. `sql` must be
    /// a plain column, as it appears more than once.
    pub fn output(&self) -> String {
        let day = format!("DATE '1899-12-30' + floor({})::int", self.sql);
        let range = format!(
            "{0} >= {MIN_SERIAL} AND {0} < {1}",
            self.sql,
            MAX_SERIAL + 1
        );
        match self.kind {
            Kind::Date => format!("CASE WHEN {range} THEN {day} END"),
            Kind::Timestamp => format!(
                "CASE WHEN {range} THEN TIMESTAMP '1899-12-30' + {} * INTERVAL '1 day' END",
                self.sql
            ),
            _ => self.sql.clone(),
        }
    }

    /// Expression for this value stored in a column of type `sql_type`, as
    /// text.
    pub fn stored_as(self, sql_type: &str) -> Result<String, String> {
        let sql = match Kind::of_type(sql_type) {
            Kind::Number => format!("({})::numeric", self.into_number()?),
            Kind::Bool => self.into_bool()?,
            Kind::Text | Kind::Unknown => self.into_text()?,
            // Checked when it is made; pg_prob's text form
            Kind::Dist => return Ok(format!("({})::text", self.into_dist()?)),
            kind => {
                if self.kind == Kind::Bool {
                    return Err("TRUE/FALSE cannot be used as a date".to_string());
                }
                let serial = format!("({})", self.into_number()?);
                Self::new(kind, serial).output()
            }
        };
        let base = sql_type.split('(').next().unwrap_or_default();
        if matches!(base, "text" | "varchar" | "char") {
            return Ok(format!("({sql})::{sql_type}::text"));
        }
        // A result that does not fit the type (say, too large for an integer)
        // is an error in this cell, not in the query.
        let input = match sql_type {
            "smallint" | "integer" | "bigint" => "round(r.v)",
            _ => "r.v",
        };
        Ok(format!(
            "(SELECT CASE WHEN pg_catalog.pg_input_is_valid({input}::text, {}) \
             THEN r.v::{sql_type}::text END FROM (SELECT {sql} AS v) r)",
            quote_literal(sql_type)
        ))
    }
}

const NOT_ONE_NUMBER: &str = "a distribution is not one number: \
    use SIM.MEAN, SIM.PERCENTILE or SIM.PROB_ABOVE to get one";
const NOT_A_CONDITION: &str = "a distribution is not TRUE or FALSE: \
    ask for the chance with SIM.PROB_ABOVE or SIM.PROB_BELOW";

/// A resolver answers this name with the key of the row's draws, a text
/// expression; see [`sim_seed`].
pub const ROW_KEY: &str = "#row";
/// A resolver answers this name with the sheet's number of runs.
pub const RUNS: &str = "#runs";
/// Resolved with a model's name after it: the alias of the sheet view's join
/// to that model's stored predictions (`pgsheet._scores`). Only a sheet's
/// view has it; elsewhere PREDICT looks a row up in a function.
pub const SCORES: &str = "#scores:";
/// Resolved in a sheet's view whose source is a table: the source row's
/// version, `xmin:ctid` (an update in the same transaction keeps the xmin but
/// not the ctid), which a stored prediction records.
pub const ROW_VERSION: &str = "#rowver";

/// The version of row `alias` of a table, as `ROW_VERSION` gives it.
pub fn row_version(alias: &str) -> String {
    format!("({alias}.xmin::text || ':' || {alias}.ctid::text)")
}
pub const DEFAULT_RUNS: i32 = 10_000;

/// Finds a column by name.
pub type Resolver<'a> = &'a dyn Fn(&str) -> Result<Value, String>;

/// Compile a formula. Errors say what is not supported.
pub fn compile(expr: &Expr, resolve: Resolver) -> Result<Value, String> {
    Ok(compile_cell(expr, resolve)?.filled())
}

/// Compile without a sheet: column types are assumed from how they are used.
pub fn preview(expr: &Expr) -> Result<String, String> {
    let resolve = |name: &str| {
        if let Some(name) = names::of_column(name) {
            return Ok(names::preview(name));
        }
        Ok(Value {
            sql: quote_ident(name),
            kind: Kind::Unknown,
            empty_is_null: true,
        })
    };
    compile(expr, &resolve).map(|value| value.sql)
}

/// Like [`compile`], but a plain column reference keeps its empty cells.
fn compile_cell(expr: &Expr, resolve: Resolver) -> Result<Value, String> {
    Ok(match expr {
        Expr::Number(n) => Value::number(format!("{n:?}::float8")),
        Expr::Text(s) => Value::new(Kind::Text, quote_literal(s)),
        Expr::Bool(b) => Value::new(Kind::Bool, if *b { "TRUE" } else { "FALSE" }),
        Expr::Column(name) => resolve(name)?,
        Expr::Area(_) => return Err("whole columns need the engine".to_string()),
        Expr::Grid => {
            return Err(
                "cell references such as A1 or A1:A10 are not supported here; \
                        use {column_name}"
                    .to_string(),
            )
        }
        Expr::Negate(x) => match compile(x, resolve)? {
            d if d.kind == Kind::Dist => dist_value(format!("pgprob.dist_neg({})", d.into_dist()?)),
            v => Value::number(format!("(- {})", v.into_number()?)),
        },
        Expr::Percent(x) => match compile(x, resolve)? {
            d if d.kind == Kind::Dist => dist_value(format!(
                "pgprob.dist_div_scalar({}, 100::float8)",
                d.into_dist()?
            )),
            v => Value::number(fx2("div", &v.into_number()?, "100")),
        },
        Expr::Binary(op, a, b) => binary(*op, a, b, resolve)?,
        Expr::Call(name, args) => call(name, args, resolve)?,
    })
}

fn fx1(op: &str, x: &str) -> String {
    format!("pgsheet._fx1('{op}', {x})")
}

fn fx2(op: &str, a: &str, b: &str) -> String {
    format!("pgsheet._fx2('{op}', {a}, {b})")
}

fn binary(op: BinaryOp, a: &Expr, b: &Expr, resolve: Resolver) -> Result<Value, String> {
    let name = match op {
        BinaryOp::Add => "add",
        BinaryOp::Sub => "sub",
        BinaryOp::Mul => "mul",
        BinaryOp::Div => "div",
        BinaryOp::Pow => "pow",
        BinaryOp::Concat => {
            let (a, b) = (compile(a, resolve)?, compile(b, resolve)?);
            let sql = format!("({} || {})", a.into_text()?, b.into_text()?);
            return Ok(Value::new(Kind::Text, sql));
        }
        _ => return compare(op, a, b, resolve),
    };
    let (a, b) = (compile(a, resolve)?, compile(b, resolve)?);
    if a.kind == Kind::Dist || b.kind == Kind::Dist {
        return dist_arithmetic(op, a, b);
    }
    // A date plus or minus a number is a date; a date minus a date is not.
    let is_date = |k: Kind| matches!(k, Kind::Date | Kind::Timestamp);
    let kind = match op {
        BinaryOp::Add if is_date(a.kind) && !is_date(b.kind) => a.kind,
        BinaryOp::Add if is_date(b.kind) && !is_date(a.kind) => b.kind,
        BinaryOp::Sub if is_date(a.kind) && !is_date(b.kind) => a.kind,
        _ => Kind::Number,
    };
    let sql = fx2(name, &a.into_number()?, &b.into_number()?);
    Ok(Value::new(kind, sql))
}

fn compare(op: BinaryOp, a: &Expr, b: &Expr, resolve: Resolver) -> Result<Value, String> {
    let symbol = match op {
        BinaryOp::Eq => "=",
        BinaryOp::Ne => "<>",
        BinaryOp::Lt => "<",
        BinaryOp::Le => "<=",
        BinaryOp::Gt => ">",
        _ => ">=",
    };
    let equality = matches!(op, BinaryOp::Eq | BinaryOp::Ne);
    let bool_value = |sql: String| Ok(Value::new(Kind::Bool, sql));

    // {confidence} = "" asks whether the cell is empty, whatever its type.
    let is_empty_text = |e: &Expr| matches!(e, Expr::Text(s) if s.is_empty());
    if equality && (is_empty_text(a) || is_empty_text(b)) {
        let cell = compile_cell(if is_empty_text(a) { b } else { a }, resolve)?;
        if cell.kind != Kind::Text {
            return bool_value(match (cell.empty_is_null, op) {
                (true, BinaryOp::Eq) => format!("({} IS NULL)", cell.sql),
                (true, _) => format!("({} IS NOT NULL)", cell.sql),
                // An error stays an error; any other value is not "".
                (false, _) => format!(
                    "CASE WHEN {} IS NOT NULL THEN {} END",
                    cell.sql,
                    op == BinaryOp::Ne
                ),
            });
        }
    }

    let (a, b) = (compile(a, resolve)?, compile(b, resolve)?);
    if a.kind == Kind::Dist || b.kind == Kind::Dist {
        return Err(NOT_A_CONDITION.to_string());
    }
    let (a, b) = match (a.kind, b.kind) {
        (Kind::Unknown, Kind::Unknown) => (a.assume(Kind::Number), b.assume(Kind::Number)),
        (ka, kb) => (a.assume(kb), b.assume(ka)),
    };
    let (a, b) = (a.filled(), b.filled());
    match (a.kind, b.kind) {
        (x, y) if x.is_numeric() && y.is_numeric() => {
            bool_value(format!("({} {symbol} 0)", fx2("cmp", &a.sql, &b.sql)))
        }
        (Kind::Text, Kind::Text) if equality => {
            bool_value(format!("(lower({}) {symbol} lower({}))", a.sql, b.sql))
        }
        (Kind::Text, Kind::Text) => Err(format!(
            "text can only be compared with = and <>, not {symbol}"
        )),
        (Kind::Bool, Kind::Bool) if equality => {
            bool_value(format!("(({}) {symbol} ({}))", a.sql, b.sql))
        }
        (x, y) => Err(format!("{} cannot be compared with {}", x.name(), y.name())),
    }
}

/// Bring the possible results of IF and friends to one kind.
fn unify(values: Vec<Value>) -> Result<(Kind, Vec<String>), String> {
    if values.iter().any(|v| v.kind == Kind::Dist) {
        return Err("a choice between distributions is not supported: \
                    a distribution cannot be a result of IF and its kind"
            .to_string());
    }
    let mut kind = Kind::Unknown;
    for value in &values {
        kind = match (kind, value.kind) {
            (a, Kind::Unknown) => a,
            (Kind::Unknown, b) => b,
            (a, b) if a == b => a,
            (Kind::Timestamp, b) | (b, Kind::Timestamp) if b.is_numeric() => Kind::Timestamp,
            (Kind::Date, b) | (b, Kind::Date) if b.is_numeric() => Kind::Date,
            (Kind::Text, Kind::Number | Kind::Bool) | (Kind::Number | Kind::Bool, Kind::Text) => {
                Kind::Text
            }
            (a, b) => {
                return Err(format!(
                    "the possible results are {} and {}, which do not fit in one column",
                    a.name(),
                    b.name()
                ))
            }
        };
    }
    if kind == Kind::Unknown {
        kind = Kind::Number;
    }
    let sqls = values
        .into_iter()
        .map(|v| match kind {
            Kind::Text => v.into_text(),
            Kind::Bool => v.into_bool(),
            _ => v.into_number(),
        })
        .collect::<Result<_, _>>()?;
    Ok((kind, sqls))
}

/// `CASE c WHEN TRUE THEN a WHEN FALSE THEN b END`: an error in the condition
/// matches neither branch and stays an error.
fn case(condition: &str, yes: &str, no: &str) -> String {
    format!("CASE {condition} WHEN TRUE THEN {yes} WHEN FALSE THEN {no} END")
}

fn call(name: &str, args: &[Expr], resolve: Resolver) -> Result<Value, String> {
    let arity = |min: usize, max: usize| {
        if (min..=max).contains(&args.len()) {
            Ok(())
        } else {
            Err(format!("wrong number of arguments for {name}"))
        }
    };
    let arg = |i: usize| compile(&args[i], resolve);
    let number = |i: usize| arg(i)?.into_number();
    let number_or = |i: usize, default: &str| {
        if i < args.len() {
            number(i)
        } else {
            Ok(default.to_string())
        }
    };
    let text = |i: usize| arg(i)?.into_text();
    let condition = |i: usize| arg(i)?.into_bool();

    let one = |op: &str| {
        arity(1, 1)?;
        Ok::<_, String>(Value::number(fx1(op, &number(0)?)))
    };
    if let Some(result) = sim_call(name, args, resolve) {
        return result;
    }
    if name == "PREDICT" || name == "PREDICT.PROBA" {
        return predict_call(name, args, resolve);
    }
    let two = |op: &str, required: usize, default: &str| {
        arity(required, 2)?;
        Ok::<_, String>(Value::number(fx2(op, &number(0)?, &number_or(1, default)?)))
    };
    let as_text = |sql: String| Ok(Value::new(Kind::Text, sql));
    let as_bool = |sql: String| Ok(Value::new(Kind::Bool, sql));

    match name {
        // Math
        "ABS" => one("abs"),
        "SIGN" => one("sign"),
        "SQRT" => one("sqrt"),
        "EXP" => one("exp"),
        "LN" => one("ln"),
        "LOG10" => one("log10"),
        "INT" => one("int"),
        "MOD" => two("mod", 2, ""),
        "POWER" | "POW" => two("pow", 2, ""),
        "LOG" => two("log", 1, "10"),
        "ROUND" => two("round", 1, "0"),
        "TRUNC" => two("trunc", 1, "0"),
        "FLOOR" => two("floor", 1, "1"),
        "CEILING" | "CEIL" => two("ceiling", 1, "1"),
        "PI" => {
            arity(0, 0)?;
            Ok(Value::number("pi()"))
        }
        "SUM" | "MIN" | "MAX" | "AVERAGE" | "AVG" | "COUNT" => row_aggregate(name, args, resolve),

        // Logic
        "IF" => {
            arity(2, 3)?;
            let no = if args.len() == 3 {
                arg(2)?
            } else {
                Value::new(Kind::Bool, "FALSE")
            };
            let (kind, sqls) = unify(vec![arg(1)?, no])?;
            Ok(Value::new(kind, case(&condition(0)?, &sqls[0], &sqls[1])))
        }
        "IFS" => {
            if args.is_empty() || !args.len().is_multiple_of(2) {
                return Err("wrong number of arguments for IFS".to_string());
            }
            let results = (1..args.len())
                .step_by(2)
                .map(arg)
                .collect::<Result<_, _>>()?;
            let (kind, sqls) = unify(results)?;
            let mut sql = "NULL".to_string(); // no match is #N/A
            for (i, result) in sqls.iter().enumerate().rev() {
                sql = case(&condition(i * 2)?, result, &sql);
            }
            Ok(Value::new(kind, sql))
        }
        "AND" | "OR" => {
            arity(1, usize::MAX)?;
            // Integers rather than SQL's AND, where FALSE hides an error
            let (op, test) = if name == "AND" {
                (" * ", "= 1")
            } else {
                (" + ", "> 0")
            };
            let parts = (0..args.len())
                .map(|i| Ok(format!("({})::int", condition(i)?)))
                .collect::<Result<Vec<_>, String>>()?;
            as_bool(format!("({} {test})", parts.join(op)))
        }
        "NOT" => {
            arity(1, 1)?;
            as_bool(format!("(NOT {})", condition(0)?))
        }
        "IFERROR" => {
            arity(2, 2)?;
            let (kind, sqls) = unify(vec![arg(0)?, arg(1)?])?;
            Ok(Value::new(
                kind,
                format!("COALESCE({}, {})", sqls[0], sqls[1]),
            ))
        }
        "ISERROR" => {
            arity(1, 1)?;
            as_bool(format!("({} IS NULL)", arg(0)?.sql))
        }
        "ISBLANK" => {
            arity(1, 1)?;
            let cell = compile_cell(&args[0], resolve)?;
            as_bool(if cell.empty_is_null {
                format!("({} IS NULL)", cell.sql)
            } else {
                "FALSE".to_string()
            })
        }
        // Not an Excel function: the first cell that is not empty
        "COALESCE" => {
            arity(1, usize::MAX)?;
            let cells = args
                .iter()
                .map(|a| compile_cell(a, resolve))
                .collect::<Result<Vec<_>, _>>()?;
            let (kind, _) = unify(cells.clone())?;
            let cells = cells
                .into_iter()
                .map(|c| c.assume(kind))
                .collect::<Vec<_>>();
            if cells.iter().any(|c| c.kind != kind) {
                return Err("all arguments of COALESCE must have the same type".to_string());
            }
            let sqls: Vec<_> = cells.into_iter().map(|c| c.sql).collect();
            Ok(Value {
                sql: format!("COALESCE({})", sqls.join(", ")),
                kind,
                empty_is_null: true,
            })
        }

        // Text
        "UPPER" | "LOWER" => {
            arity(1, 1)?;
            as_text(format!("{}({})", name.to_lowercase(), text(0)?))
        }
        "TRIM" => {
            arity(1, 1)?;
            as_text(format!(
                "regexp_replace(btrim({}, ' '), ' +', ' ', 'g')",
                text(0)?
            ))
        }
        "LEN" | "LENGTH" => {
            arity(1, 1)?;
            Ok(Value::number(format!("length({})::float8", text(0)?)))
        }
        "LEFT" | "RIGHT" => {
            arity(1, 2)?;
            as_text(format!(
                "pgsheet._fx_substring('{}', {}, {})",
                name.to_lowercase(),
                text(0)?,
                number_or(1, "1")?
            ))
        }
        "CONCATENATE" | "CONCAT" => {
            arity(1, usize::MAX)?;
            let parts = (0..args.len()).map(text).collect::<Result<Vec<_>, _>>()?;
            as_text(format!("({})", parts.join(" || ")))
        }
        "SUBSTITUTE" => {
            arity(3, 3)?;
            as_text(format!("replace({}, {}, {})", text(0)?, text(1)?, text(2)?))
        }

        // Dates
        "TODAY" => {
            arity(0, 0)?;
            let today = Value::column("CURRENT_DATE", "date");
            Ok(Value::new(Kind::Date, today.sql))
        }
        "NOW" => {
            arity(0, 0)?;
            let now = Value::column("LOCALTIMESTAMP", "timestamp");
            Ok(Value::new(Kind::Timestamp, now.sql))
        }
        "YEAR" => one("year"),
        "MONTH" => one("month"),
        "DAY" => one("day"),

        _ => Err(format!("{name} is not supported here")),
    }
}

/// SUM({a}, {b}): the cells of one row.
fn row_aggregate(name: &str, args: &[Expr], resolve: Resolver) -> Result<Value, String> {
    if args.len() < 2 {
        return Err(format!(
            "{name} over a whole column is not supported in a formula column; \
             with two or more arguments it works on the cells of one row"
        ));
    }
    let op = match name {
        "AVG" | "AVERAGE" => "average".to_string(),
        _ => name.to_lowercase(),
    };
    let compiled = args
        .iter()
        .map(|a| compile(a, resolve))
        .collect::<Result<Vec<_>, _>>()?;
    if compiled.iter().any(|v| v.kind == Kind::Dist) {
        return dist_aggregate(name, compiled);
    }
    let (mut cells, mut values) = (Vec::new(), Vec::new());
    for arg in args {
        let value = compile_cell(arg, resolve)?.assume(Kind::Number);
        if value.empty_is_null {
            if !value.kind.is_numeric() {
                // Excel skips such cells, which is never what was meant
                return Err(format!("{name} needs numbers, not {}", value.kind.name()));
            }
            cells.push(value.sql);
        } else {
            values.push(value.into_number()?);
        }
    }
    Ok(Value::number(format!(
        "pgsheet._fxn('{op}', ARRAY[{}]::float8[], ARRAY[{}]::float8[])",
        cells.join(", "),
        values.join(", ")
    )))
}

// ---- Distributions (pg_prob) ----

fn dist_value(sql: String) -> Value {
    Value::new(Kind::Dist, sql)
}

/// `+ - * /` with at least one distribution. Arguments that are not valid
/// leave the cell empty: pg_prob raises an error, which would fail the query.
fn dist_arithmetic(op: BinaryOp, a: Value, b: Value) -> Result<Value, String> {
    let name = match op {
        BinaryOp::Add => "add",
        BinaryOp::Sub => "sub",
        BinaryOp::Mul => "mul",
        BinaryOp::Div => "div",
        _ => return Err("^ is not supported on distributions".to_string()),
    };
    let (a, b) = (a.into_dist()?, b.into_dist()?);
    let sql = if name == "div" {
        // A certain 0 is the only divisor pg_prob refuses
        format!(
            "CASE WHEN ({b})::text LIKE '{{\"t\":\"literal\"%' AND pgprob.sample({b}) = 0 \
             THEN NULL ELSE pgprob.dist_div({a}, {b}) END"
        )
    } else {
        format!("pgprob.dist_{name}({a}, {b})")
    };
    Ok(dist_value(sql))
}

/// SUM({a}, {b}) and friends over the own row, with a distribution among them.
fn dist_aggregate(name: &str, values: Vec<Value>) -> Result<Value, String> {
    let n = values.len();
    let dists = values
        .into_iter()
        .map(Value::into_dist)
        .collect::<Result<Vec<_>, _>>()?;
    let fold = |f: &str| {
        let mut sql = dists[0].clone();
        for d in &dists[1..] {
            sql = format!("pgprob.{f}({sql}, {d})");
        }
        sql
    };
    Ok(dist_value(match name {
        "SUM" => fold("dist_add"),
        "MIN" => fold("dist_min_op"),
        "MAX" => fold("dist_max_op"),
        "AVERAGE" | "AVG" => format!("pgprob.dist_div_scalar({}, {n}::float8)", fold("dist_add")),
        _ => return Err(format!("{name} does not work on distributions")),
    }))
}

/// The key and number of runs of a summary, from the resolver.
fn sim_context(resolve: Resolver) -> (String, String) {
    let key = resolve(ROW_KEY)
        .map(|v| v.sql)
        .unwrap_or_else(|_| "''".to_string());
    let runs = resolve(RUNS)
        .map(|v| v.sql)
        .unwrap_or_else(|_| DEFAULT_RUNS.to_string());
    (key, runs)
}

/// `SIM.*` and the math functions on a distribution; `None` for anything else.
fn sim_call(name: &str, args: &[Expr], resolve: Resolver) -> Option<Result<Value, String>> {
    let math = matches!(name, "ABS" | "SQRT" | "EXP" | "LN");
    if !name.starts_with("SIM.") && !math {
        return None;
    }
    Some(sim_compile(name, args, resolve, math))
}

fn sim_compile(name: &str, args: &[Expr], resolve: Resolver, math: bool) -> Result<Value, String> {
    let arity = |n: usize| {
        if args.len() == n {
            Ok(())
        } else {
            Err(format!(
                "{name} needs {n} argument{}",
                if n == 1 { "" } else { "s" }
            ))
        }
    };
    let compiled = |i: usize| compile(&args[i], resolve);
    let number = |i: usize| compiled(i)?.into_number();
    if math {
        arity(1)?;
        let x = compiled(0)?;
        if x.kind != Kind::Dist {
            return Ok(Value::number(fx1(&name.to_lowercase(), &x.into_number()?)));
        }
        return Ok(dist_value(format!(
            "pgprob.dist_{}({})",
            name.to_lowercase(),
            x.into_dist()?
        )));
    }
    require_pg_prob()?;

    // A distribution, when its arguments are valid; otherwise an empty cell
    let make = |n: usize, function: &str, valid: &dyn Fn(&[String]) -> String| {
        arity(n)?;
        let xs = (0..n).map(number).collect::<Result<Vec<_>, _>>()?;
        let args = xs.join(", ");
        Ok(dist_value(format!(
            "CASE WHEN {} THEN pgprob.{function}({args}) END",
            valid(&xs)
        )))
    };
    // A summary of a distribution, with the row's draws
    let summary = |op: &str, numbers: usize| {
        arity(1 + numbers)?;
        let d = compiled(0)?.into_dist()?;
        let (key, runs) = sim_context(resolve);
        let mut extra = (1..=numbers).map(number).collect::<Result<Vec<_>, _>>()?;
        extra.resize(2, "NULL".to_string());
        Ok(Value::number(format!(
            "pgsheet._sim('{op}', ({d})::text, {runs}, {key}, {}, {})",
            extra[0], extra[1]
        )))
    };
    match name {
        "SIM.NORMAL" => make(2, "normal", &|x| format!("{} >= 0", x[1])),
        "SIM.LOGNORMAL" => make(2, "lognormal", &|x| format!("{} >= 0", x[1])),
        "SIM.UNIFORM" => make(2, "uniform", &|x| format!("{} <= {}", x[0], x[1])),
        "SIM.TRIANGULAR" => make(3, "triangular", &|x| {
            format!("{0} <= {1} AND {1} <= {2}", x[0], x[1], x[2])
        }),
        "SIM.PERT" => make(3, "pert", &|x| {
            format!("{0} <= {1} AND {1} <= {2}", x[0], x[1], x[2])
        }),
        "SIM.BETA" => make(4, "beta", &|x| {
            format!("{} > 0 AND {} > 0 AND {} < {}", x[0], x[1], x[2], x[3])
        }),
        "SIM.POISSON" => make(1, "poisson", &|x| format!("{} > 0", x[0])),
        "SIM.EXPONENTIAL" => make(1, "exponential", &|x| format!("{} > 0", x[0])),
        "SIM.CHANCE" => {
            arity(1)?;
            let p = number(0)?;
            Ok(dist_value(format!(
                "CASE WHEN {p} BETWEEN 0 AND 1 THEN pgprob.if_then({p}, \
                 pgprob.literal(1::float8), pgprob.literal(0::float8)) END"
            )))
        }
        "SIM.MEAN" => summary("mean", 0),
        "SIM.SD" => summary("sd", 0),
        "SIM.PERCENTILE" => summary("percentile", 1),
        "SIM.PROB_ABOVE" => summary("above", 1),
        "SIM.PROB_BELOW" => summary("below", 1),
        "SIM.PROB_BETWEEN" => summary("between", 2),
        _ => Err(format!("{name} is not a SIM function")),
    }
}

// ---- Predictions (pg_augur) ----

/// `PREDICT(model, [feature, value]...)` and
/// `PREDICT.PROBA(model, [class], [feature, value]...)`.
fn predict_call(name: &str, args: &[Expr], resolve: Resolver) -> Result<Value, String> {
    let Some(Expr::Text(model)) = args.first() else {
        return Err(format!(
            "{name} needs the model's name as text in quotes first"
        ));
    };
    let proba = name == "PREDICT.PROBA";
    let project = augur_project(model)?;
    if proba && !project.classification {
        return Err(format!(
            "'{model}' predicts a number: PREDICT.PROBA is for classification models"
        ));
    }
    // PREDICT.PROBA(model, class, ...) has an even number of arguments
    let (class, pairs) = match (proba, args.len().is_multiple_of(2)) {
        (true, true) => match &args[1] {
            Expr::Text(class) => (Some(class.clone()), &args[2..]),
            _ => return Err("the class of PREDICT.PROBA must be text in quotes".to_string()),
        },
        (false, true) => {
            return Err(format!("{name} needs a value after each feature's name"));
        }
        _ => (None, &args[1..]),
    };
    let mut mapped = Vec::new();
    for pair in pairs.chunks(2) {
        let Expr::Text(feature) = &pair[0] else {
            return Err(format!("the features of {name} are named in quotes"));
        };
        mapped.push((feature.clone(), compile_cell(&pair[1], resolve)?));
    }
    let mut fields = Vec::new();
    for feature in &project.features {
        let value = match mapped.iter().find(|(f, _)| f == feature) {
            Some((_, value)) => value.clone(),
            None => resolve(feature).map_err(|_| {
                format!(
                    "the model '{model}' needs '{feature}', which the sheet does not have: \
                     PREDICT(\"{model}\", \"{feature}\", {{column}}) gives it another column"
                )
            })?,
        };
        fields.push((feature.clone(), value));
    }
    let row = features_json(&fields)?;
    let model_sql = quote_literal(model);
    // The stored prediction of the row, when its inputs are unchanged: the
    // row's id, and the deployed version (an InitPlan, looked up once)
    let row_id = match resolve("id") {
        Ok(id) if id.kind != Kind::Dist => format!("({})::uuid", id.sql),
        _ => "NULL::uuid".to_string(),
    };
    let version = format!(
        "(SELECT m.id FROM pgaugur.models m JOIN pgaugur.projects p ON p.id = m.project_id \
         WHERE p.name = {model_sql} AND m.deployed)"
    );
    // Joined to the stored predictions: a hit is a column of the join
    let stored = resolve(&format!("{SCORES}{model}")).ok().map(|v| v.sql);
    // A stored prediction stands while the model's stored predictions are
    // checked against the sheet's formulas and the row's version is the same;
    // otherwise while the row's inputs hash the same
    let row_version = resolve(ROW_VERSION).ok().map(|v| v.sql);
    let checked = format!(
        "(SELECT m.scores_state IS NOT NULL FROM pgsheet._models m WHERE m.name = {model_sql})"
    );
    let stands = |a: &str, json_type: &str, then: &str, otherwise: &str| {
        let by_version = match &row_version {
            Some(v) => format!("WHEN {checked} AND {a}.rowver = {v} THEN {then} "),
            None => String::new(),
        };
        format!(
            "(CASE WHEN {a}.model_id = {version} AND jsonb_typeof({a}.prediction) = '{json_type}' \
             THEN CASE {by_version}WHEN {a}.inputs = md5(({row})::text) THEN {then} ELSE {otherwise} END \
             ELSE {otherwise} END)"
        )
    };
    let (row_id, version_arg) = match &stored {
        // Looked up already: on a miss, ask pg_augur at once
        Some(_) => ("NULL::uuid".to_string(), "NULL::bigint".to_string()),
        None => (row_id, version.clone()),
    };
    if !proba {
        let prediction = format!("pgsheet._predicted({model_sql}, {row_id}, {version_arg}, {row})");
        return Ok(if project.classification {
            // A class comes as its place in the deployed model's classes
            let asked = format!(
                "(SELECT CASE jsonb_typeof(r.p) WHEN 'number' THEN COALESCE(\
                 (SELECT m.label_classes[(r.p #>> '{{}}')::float8::int + 1] FROM pgaugur.models m \
                  JOIN pgaugur.projects p ON p.id = m.project_id \
                  WHERE p.name = {model_sql} AND m.deployed), r.p #>> '{{}}') \
                 ELSE r.p #>> '{{}}' END FROM (SELECT {prediction} AS p) r)"
            );
            // Stored as the class itself
            let sql = match &stored {
                Some(a) => stands(a, "string", &format!("{a}.prediction #>> '{{}}'"), &asked),
                None => asked,
            };
            Value::new(Kind::Text, sql)
        } else {
            let asked = format!(
                "(SELECT CASE jsonb_typeof(r.p) WHEN 'number' THEN (r.p #>> '{{}}')::float8 END \
                 FROM (SELECT {prediction} AS p) r)"
            );
            let sql = match &stored {
                Some(a) => stands(
                    a,
                    "number",
                    &format!("({a}.prediction #>> '{{}}')::float8"),
                    &asked,
                ),
                None => asked,
            };
            Value::number(sql)
        });
    }
    // The class's place is looked up when the row is read: a model deployed
    // later may order its classes otherwise.
    let place = match class {
        Some(class) => {
            if !project.classes.is_empty() && !project.classes.contains(&class) {
                return Err(format!(
                    "the model '{model}' has no class '{class}'; it has {}",
                    project.classes.join(", ")
                ));
            }
            format!(
                "(SELECT array_position(m.label_classes, {}) FROM pgaugur.models m \
                 JOIN pgaugur.projects p ON p.id = m.project_id \
                 WHERE p.name = {model_sql} AND m.deployed)",
                quote_literal(&class)
            )
        }
        // No class: the last one's
        None => String::new(),
    };
    let asked = format!("pgsheet._predicted_proba({model_sql}, {row_id}, {version_arg}, {row})");
    let probabilities = match &stored {
        Some(a) => {
            let by_version = match &row_version {
                Some(v) => format!("WHEN {checked} AND {a}.rowver = {v} THEN {a}.probabilities "),
                None => String::new(),
            };
            format!(
                "(CASE WHEN {a}.model_id = {version} AND {a}.probabilities IS NOT NULL \
                 THEN CASE {by_version}WHEN {a}.inputs = md5(({row})::text) THEN {a}.probabilities \
                 ELSE {asked} END ELSE {asked} END)"
            )
        }
        None => format!("({asked})"),
    };
    let place = if place.is_empty() {
        format!("cardinality({probabilities})")
    } else {
        place
    };
    Ok(Value::number(format!("{probabilities}[{place}]")))
}

/// The features of a row as PREDICT gives them to a model: a JSON object of
/// each feature's value, numbers as float8 and dates as dates. Stored
/// predictions are found by the md5 of this object, so the rows a training
/// scores are built by the same function.
pub fn features_json(fields: &[(String, Value)]) -> Result<String, String> {
    let mut parts = Vec::new();
    for (feature, value) in fields {
        let sql = match value.kind {
            Kind::Dist => return Err(format!("'{feature}' is a distribution; {NOT_ONE_NUMBER}")),
            Kind::Date | Kind::Timestamp => value.output(),
            Kind::Number => format!("({})::float8", value.sql),
            _ => value.sql.clone(),
        };
        parts.push(format!("{}, {sql}", quote_literal(feature)));
    }
    Ok(format!("jsonb_build_object({})", parts.join(", ")))
}

#[cfg(not(test))]
fn augur_project(name: &str) -> Result<crate::predict::Project, String> {
    crate::predict::project(name)
}

#[cfg(test)]
fn augur_project(name: &str) -> Result<crate::predict::Project, String> {
    Err(format!("no pg_augur in unit tests: {name}"))
}

/// pg_prob must be installed for its type and functions.
#[cfg(not(test))]
fn require_pg_prob() -> Result<(), String> {
    crate::simulation::require_pg_prob()
}

#[cfg(test)]
fn require_pg_prob() -> Result<(), String> {
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::formulas::parse_expr;

    fn resolve(name: &str) -> Result<Value, String> {
        let sql_type = match name {
            "qty" => "integer",
            "price" => "numeric(10,2)",
            "name" => "character varying(40)",
            "ok" => "boolean",
            "due" => "date",
            "at" => "timestamp(3) with time zone",
            "evil\" , (select 1" => "numeric",
            _ => return Err(format!("unknown column '{name}'")),
        };
        Ok(Value::column(&format!("b.{}", quote_ident(name)), sql_type))
    }

    fn compiled(formula: &str) -> Result<Value, String> {
        compile(&parse_expr(formula).unwrap(), &resolve)
    }

    fn kind(formula: &str) -> Kind {
        compiled(formula)
            .unwrap_or_else(|e| panic!("{formula}: {e}"))
            .kind
    }

    #[test]
    fn column_names_are_quoted() {
        let sql = compiled("={evil\" , (select 1} * 2").unwrap().sql;
        assert!(sql.contains("b.\"evil\"\" , (select 1\""), "{sql}");
        let sql = preview(&parse_expr("={x\" , (select 1) as \"y}").unwrap()).unwrap();
        assert!(sql.contains("\"x\"\" , (select 1) as \"\"y\""), "{sql}");
    }

    #[test]
    fn text_is_quoted() {
        let sql = compiled("=\"it's\" & \"a\\\"").unwrap().sql;
        assert!(sql.contains("'it''s'") && sql.contains("E'a\\\\'"), "{sql}");
    }

    #[test]
    fn kinds_follow_excel() {
        assert_eq!(kind("={qty} * {price}"), Kind::Number);
        assert_eq!(kind("={due} + 30"), Kind::Date);
        assert_eq!(kind("={due} - {due}"), Kind::Number);
        assert_eq!(kind("={at} - 1"), Kind::Timestamp);
        assert_eq!(kind("={name} & {qty}"), Kind::Text);
        assert_eq!(kind("={qty} > 1"), Kind::Bool);
        assert_eq!(kind("=IF({qty} > 1, {price}, \"none\")"), Kind::Text);
        assert_eq!(kind("=IF({qty}, {due}, 0)"), Kind::Date);
        assert_eq!(kind("=COALESCE({price}, {qty})"), Kind::Number);
    }

    #[test]
    fn empty_cells_can_be_tested() {
        assert!(compiled("={price} = \"\"").unwrap().sql.contains("IS NULL"));
        assert!(compiled("=ISBLANK({due})").unwrap().sql.contains("IS NULL"));
        assert_eq!(compiled("=ISBLANK({qty} + 1)").unwrap().sql, "FALSE");
    }

    #[test]
    fn anything_that_would_differ_from_excel_is_refused() {
        for formula in [
            "={name} * 2",
            "={name} = 1",
            "={name} > \"a\"",
            "=IF({name}, 1, 2)",
            "=IF({qty} > 1, {due}, \"none\")",
            "=SUM({qty})",
            "=SUM({name}, {qty})",
            "=SUM(A1:A10)",
            "=VLOOKUP({qty}, {price}, 2)",
            "=ROUND()",
            "=IFS({ok})",
            "={missing}",
        ] {
            assert!(compiled(formula).is_err(), "{formula} should be refused");
        }
    }

    #[test]
    fn sql_types_map_to_kinds() {
        assert_eq!(Kind::of_type("numeric(10,2)"), Kind::Number);
        assert_eq!(
            Kind::of_type("timestamp without time zone"),
            Kind::Timestamp
        );
        assert_eq!(
            Kind::of_type("timestamp(3) with time zone"),
            Kind::Timestamp
        );
        assert_eq!(Kind::of_type("jsonb"), Kind::Text);
        assert_eq!(Kind::of_type("sales.status"), Kind::Text);
        assert_eq!(Kind::of_type("integer[]"), Kind::Text);
    }
}
