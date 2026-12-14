//! Formulas as Excel writes them.

use xlsx_core::refs;

use crate::formulas::{Area, BinaryOp, Expr};
use crate::names;

/// The same formula with only functions that Excel has, and all the arguments
/// Excel wants. Two formulas mean the same if this is equal.
pub fn normalize(expr: &Expr) -> Result<Expr, String> {
    let all = |args: &[Expr]| args.iter().map(normalize).collect::<Result<Vec<_>, _>>();
    let boxed = |e: &Expr| normalize(e).map(Box::new);
    Ok(match expr {
        Expr::Grid => return Err("it uses cells by position".to_string()),
        Expr::Negate(e) => Expr::Negate(boxed(e)?),
        Expr::Percent(e) => Expr::Percent(boxed(e)?),
        Expr::Binary(op, a, b) => Expr::Binary(*op, boxed(a)?, boxed(b)?),
        Expr::Call(name, args) if name == "COALESCE" => coalesce(&all(args)?)?,
        Expr::Call(name, args) => {
            let mut args = all(args)?;
            let name = match name.as_str() {
                "TRUE" if args.is_empty() => return Ok(Expr::Bool(true)),
                "FALSE" if args.is_empty() => return Ok(Expr::Bool(false)),
                "AVG" => "AVERAGE",
                "POW" => "POWER",
                "CEIL" => "CEILING",
                "LENGTH" => "LEN",
                other => other,
            };
            let default = match name {
                "ROUND" => Some(0.0),
                "FLOOR" | "CEILING" => Some(1.0),
                _ => None,
            };
            if let (Some(default), 1) = (default, args.len()) {
                args.push(Expr::Number(default));
            }
            Expr::Call(name.to_string(), args)
        }
        other => other.clone(),
    })
}

/// COALESCE is not an Excel function: `IF(ISBLANK(a), b, a)`.
fn coalesce(args: &[Expr]) -> Result<Expr, String> {
    let call = |name: &str, args: Vec<Expr>| Expr::Call(name.to_string(), args);
    match args {
        [] => Err("COALESCE needs an argument".to_string()),
        [last] => Ok(last.clone()),
        [column @ Expr::Column(_), rest @ ..] => Ok(call(
            "IF",
            vec![
                call("ISBLANK", vec![column.clone()]),
                coalesce(rest)?,
                column.clone(),
            ],
        )),
        _ => Err("Excel has no COALESCE over calculated values; use IFERROR or IF".to_string()),
    }
}

/// Excel's text for a normalized formula in a file, without `=`. `order` is
/// the order of the table's columns.
pub fn for_file(expr: &Expr, table: &str, order: &[&str]) -> Result<String, String> {
    let problem = std::cell::RefCell::new(None);
    let area = |area: &Area| {
        let first = order.iter().position(|c| *c == area.columns[0]);
        let in_order = first.is_some_and(|first| {
            let part = order.get(first..first + area.columns.len());
            part.is_some_and(|part| part.iter().zip(&area.columns).all(|(a, b)| a == b))
        });
        if area.sheet.is_some() || !in_order {
            let reason = match &area.sheet {
                Some(sheet) => format!("it uses sheet '{sheet}', which is not in the file"),
                None => "it uses columns that are not next to each other in the file".to_string(),
            };
            problem.replace(Some(reason));
        }
        refs::whole(table, &area.columns)
    };
    let text = render(
        expr,
        &Notation {
            row: &|column| match names::of_column(column) {
                Some(name) => name.to_string(),
                None => refs::this_row(table, column),
            },
            area: &area,
            prefixes: true,
        },
    );
    match problem.into_inner() {
        Some(reason) => Err(reason),
        None => Ok(text),
    }
}

/// How references are written.
pub struct Notation<'a> {
    pub row: &'a dyn Fn(&str) -> String,
    pub area: &'a dyn Fn(&Area) -> String,
    /// Mark newer functions as files do.
    pub prefixes: bool,
}

/// Functions newer than the file format. Without this prefix Excel shows
/// `#NAME?` until the cell is edited.
#[rustfmt::skip]
const NEWER: &[&str] = &[
    "ACOT", "ACOTH", "AGGREGATE", "ARABIC", "ARRAYTOTEXT", "BASE", "BETA.DIST", "BETA.INV",
    "BINOM.DIST", "BINOM.DIST.RANGE", "BINOM.INV", "BITAND", "BITLSHIFT", "BITOR", "BITRSHIFT",
    "BITXOR", "BYCOL", "BYROW", "CEILING.MATH", "CEILING.PRECISE", "CHISQ.DIST",
    "CHISQ.DIST.RT", "CHISQ.INV", "CHISQ.INV.RT", "CHISQ.TEST", "CHOOSECOLS", "CHOOSEROWS",
    "COMBINA", "CONCAT", "CONFIDENCE.NORM", "CONFIDENCE.T", "COT", "COTH", "COVARIANCE.P",
    "COVARIANCE.S", "CSC", "CSCH", "DAYS", "DECIMAL", "DROP", "ERF.PRECISE", "ERFC.PRECISE",
    "EXPAND", "EXPON.DIST", "F.DIST", "F.DIST.RT", "F.INV", "F.INV.RT", "F.TEST", "FILTERXML",
    "FLOOR.MATH", "FLOOR.PRECISE", "FORECAST.ETS", "FORECAST.ETS.CONFINT",
    "FORECAST.ETS.SEASONALITY", "FORECAST.ETS.STAT", "FORECAST.LINEAR", "FORMULATEXT", "GAMMA",
    "GAMMA.DIST", "GAMMA.INV", "GAMMALN.PRECISE", "GAUSS", "HSTACK", "HYPGEOM.DIST", "IFNA",
    "IFS", "IMAGE", "IMCOSH", "IMCOT", "IMCSC", "IMCSCH", "IMSEC", "IMSECH", "IMSINH", "IMTAN",
    "ISFORMULA", "ISOWEEKNUM", "LAMBDA", "LET", "LOGNORM.DIST", "LOGNORM.INV", "MAKEARRAY",
    "MAP", "MAXIFS", "MINIFS", "MODE.MULT", "MODE.SNGL", "MUNIT", "NEGBINOM.DIST", "NORM.DIST",
    "NORM.INV", "NORM.S.DIST", "NORM.S.INV", "NUMBERVALUE", "PDURATION", "PERCENTILE.EXC",
    "PERCENTILE.INC", "PERCENTRANK.EXC", "PERCENTRANK.INC", "PERMUTATIONA", "PHI",
    "POISSON.DIST", "QUARTILE.EXC", "QUARTILE.INC", "QUERYSTRING", "RANDARRAY", "RANK.AVG",
    "RANK.EQ", "REDUCE", "REGEXEXTRACT", "REGEXREPLACE", "REGEXTEST", "RRI", "SCAN", "SEC",
    "SECH", "SEQUENCE", "SHEET", "SHEETS", "SKEW.P", "SORTBY", "STDEV.P", "STDEV.S", "SWITCH",
    "T.DIST", "T.DIST.2T", "T.DIST.RT", "T.INV", "T.INV.2T", "T.TEST", "TAKE", "TEXTAFTER",
    "TEXTBEFORE", "TEXTJOIN", "TEXTSPLIT", "TOCOL", "TOROW", "TRIMRANGE", "UNICHAR", "UNICODE",
    "UNIQUE", "VALUETOTEXT", "VAR.P", "VAR.S", "VSTACK", "WEBSERVICE", "WEIBULL.DIST",
    "WRAPCOLS", "WRAPROWS", "XLOOKUP", "XMATCH", "XOR", "Z.TEST",
];

fn prefix(name: &str) -> &'static str {
    match name {
        "FILTER" | "SORT" => "_xlfn._xlws.",
        _ if NEWER.contains(&name) => "_xlfn.",
        _ => "",
    }
}

/// Excel's text for a normalized formula, without `=`.
pub fn render(expr: &Expr, notation: &Notation) -> String {
    let primary = |e: &Expr| match e {
        Expr::Negate(_) | Expr::Percent(_) | Expr::Binary(..) => {
            format!("({})", render(e, notation))
        }
        _ => render(e, notation),
    };
    match expr {
        Expr::Number(n) => format!("{n:?}").trim_end_matches(".0").to_string(),
        Expr::Text(s) => format!("\"{}\"", s.replace('"', "\"\"")),
        Expr::Bool(b) => if *b { "TRUE" } else { "FALSE" }.to_string(),
        Expr::Column(name) => (notation.row)(name),
        Expr::Area(area) => (notation.area)(area),
        Expr::Grid => "#REF!".to_string(), // normalize() refuses it
        Expr::Negate(e) => format!("-{}", primary(e)),
        Expr::Percent(e) => format!("{}%", primary(e)),
        Expr::Binary(op, a, b) => {
            let side = |e: &Expr, parens: bool| match parens {
                true => format!("({})", render(e, notation)),
                false => render(e, notation),
            };
            let level = |e: &Expr| match e {
                Expr::Binary(op, ..) => op.precedence(),
                _ => u8::MAX,
            };
            format!(
                "{}{}{}",
                side(a, level(a) < op.precedence()),
                symbol(*op),
                side(b, level(b) <= op.precedence())
            )
        }
        Expr::Call(name, args) => {
            let prefix = if notation.prefixes { prefix(name) } else { "" };
            let args: Vec<String> = args.iter().map(|a| render(a, notation)).collect();
            format!("{prefix}{name}({})", args.join(","))
        }
    }
}

fn symbol(op: BinaryOp) -> &'static str {
    match op {
        BinaryOp::Add => "+",
        BinaryOp::Sub => "-",
        BinaryOp::Mul => "*",
        BinaryOp::Div => "/",
        BinaryOp::Pow => "^",
        BinaryOp::Concat => "&",
        BinaryOp::Eq => "=",
        BinaryOp::Ne => "<>",
        BinaryOp::Lt => "<",
        BinaryOp::Le => "<=",
        BinaryOp::Gt => ">",
        BinaryOp::Ge => ">=",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::formulas::parse_expr;
    use xlsx_core::Formula;

    fn excel(formula: &str) -> Result<String, String> {
        for_file(
            &normalize(&parse_expr(formula).unwrap())?,
            "T",
            &["a", "b", "c"],
        )
    }

    #[test]
    fn excel_text() {
        for (ours, file) in [
            ("={revenue} * 0.9", "T[[#This Row],[revenue]]*0.9"),
            ("=(1+2)*3-(4-5)", "(1+2)*3-(4-5)"),
            ("=-(1+2)^2", "-(1+2)^2"),
            ("=2^(3^2)", "2^(3^2)"),
            ("=AVG(1, 2)", "AVERAGE(1,2)"),
            ("=ROUND(1.5)+CEIL(2)", "ROUND(1.5,0)+CEILING(2,1)"),
            ("=IFS({a}>1, \"a\"\"b\")", "_xlfn.IFS(T[[#This Row],[a]]>1,\"a\"\"b\")"),
            (
                "=COALESCE({a}, {b}, 0)",
                "IF(ISBLANK(T[[#This Row],[a]]),IF(ISBLANK(T[[#This Row],[b]]),0,T[[#This Row],[b]]),T[[#This Row],[a]])",
            ),
            ("=1e-10", "1e-10"),
            ("={a}*(1+$VAT)", "T[[#This Row],[a]]*(1+vat)"),
            ("={a}/SUM({{b}})", "T[[#This Row],[a]]/SUM(T[b])"),
            ("=STDEV.S({{}{b}{c}})", "_xlfn.STDEV.S(T[[b]:[c]])"),
            ("=XLOOKUP({a}, {{b}}, {{c}})", "_xlfn.XLOOKUP(T[[#This Row],[a]],T[b],T[c])"),
        ] {
            assert_eq!(excel(ours).as_deref(), Ok(file), "{ours}");
        }
        assert!(excel("=SUM(A1:A3)").is_err());
        assert!(excel("=SUM({{}{c}{a}})")
            .unwrap_err()
            .contains("next to each other"));
        assert!(excel("=SUM({{prices}{a}})")
            .unwrap_err()
            .contains("sheet 'prices'"));
        assert!(excel("=COALESCE({a}+1, 2)").is_err());
    }

    /// What is written reads back as the same formula.
    #[test]
    fn round_trip() {
        for formula in [
            "=-2^2",
            "=-(2^2)",
            "=1-(2-3)-4",
            "=(1-2)-3",
            "=2*(3+4)%",
            "=-5%",
            "=(-5)%",
            "=-(5%)",
            "=1&2=3",
            "=1&(2=3)",
            "=(1<2)=TRUE",
            "=\"a {b} [c] \"\"\"",
            "={it's [a] #1 @x}*2",
            "=IF(AND({a}, NOT({b})), TODAY(), 1E+300)",
            "=2^-3",
            "=1--1",
            "=LOG10(100)+LOG(8, 2)",
            "=$vat*(2-$vat)",
        ] {
            let expr = normalize(&parse_expr(formula).unwrap()).unwrap();
            let text = for_file(&expr, "T", &["a", "b", "c"]).unwrap();
            let back = refs::to_columns(
                &Formula {
                    text: text.clone(),
                    written_for: (1, 1),
                },
                &refs::Context {
                    table: "T",
                    row: 1,
                    column: 1,
                    at: &|_| None,
                    named: &|n| Some(n.to_string()),
                    whole: &|_| Err(String::new()),
                    outside: &|_| Ok("$vat".to_string()),
                },
            )
            .unwrap();
            assert_eq!(
                parse_expr(&back).unwrap(),
                expr,
                "{formula} as {text} as {back}"
            );
        }
    }
}
