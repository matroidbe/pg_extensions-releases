//! Excel's arithmetic, for formulas that run as SQL.
//!
//! SQL and Excel disagree on rounding, modulo, float comparison and what an
//! error does: SQL aborts the query, Excel puts `#DIV/0!` in one cell. These
//! functions follow Excel. `None` (SQL NULL) is an Excel error value; it
//! propagates because the SQL wrappers are STRICT.
//!
//! The wrappers take the operation as text so that a new function does not
//! change the extension's catalog.

use pgrx::prelude::*;

/// Days between 1970-01-01 and Excel's day zero, 1899-12-30.
pub const UNIX_EPOCH_SERIAL: i32 = 25569;

/// The last serial Excel knows: 9999-12-31.
pub const MAX_SERIAL: i32 = 2_958_465;

/// The first serial where Excel and the real calendar agree. Excel believes in
/// 29 February 1900 (serial 60).
pub const MIN_SERIAL: i32 = 61;

/// Excel works with 15 significant digits.
fn snap(x: f64) -> f64 {
    format!("{x:.14e}").parse().unwrap_or(x)
}

fn finite(x: f64) -> Option<f64> {
    x.is_finite().then_some(x)
}

/// Round to `digits` decimals, half away from zero.
fn round(x: f64, digits: f64, half_up: bool) -> Option<f64> {
    let digits = digits.trunc();
    if digits > 300.0 {
        return Some(x);
    }
    if digits < -308.0 {
        return Some(0.0);
    }
    let scale = 10f64.powi(digits.abs() as i32);
    let scaled = if digits >= 0.0 { x * scale } else { x / scale };
    if !scaled.is_finite() || scaled.abs() >= 1e15 {
        return Some(x);
    }
    let scaled = snap(scaled).abs();
    let whole = if half_up {
        (scaled + 0.5).floor()
    } else {
        scaled.floor()
    };
    let result = if digits >= 0.0 {
        whole / scale
    } else {
        whole * scale
    };
    finite(result.copysign(x) + 0.0)
}

/// FLOOR and CEILING to a multiple of `step`.
fn to_multiple(x: f64, step: f64, up: bool) -> Option<f64> {
    if x == 0.0 {
        return Some(0.0);
    }
    if step == 0.0 {
        return up.then_some(0.0);
    }
    if x > 0.0 && step < 0.0 {
        return None;
    }
    let quotient = snap(x / step);
    let whole = if up {
        quotient.ceil()
    } else {
        quotient.floor()
    };
    finite(whole * step + 0.0)
}

/// Year, month and day of an Excel serial number.
fn civil(serial: f64) -> Option<(i64, i64, i64)> {
    if (0.0..1.0).contains(&serial) {
        return Some((1900, 1, 0)); // what Excel makes of an empty cell
    }
    if !(f64::from(MIN_SERIAL)..f64::from(MAX_SERIAL) + 1.0).contains(&serial) {
        return None;
    }
    // Howard Hinnant's days-to-civil algorithm.
    let z = serial.floor() as i64 - i64::from(UNIX_EPOCH_SERIAL) + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    Some((yoe + era * 400 + i64::from(month <= 2), month, day))
}

pub fn unary(op: &str, x: f64) -> Option<f64> {
    if !x.is_finite() {
        return None;
    }
    let result = match op {
        "abs" => x.abs(),
        "sign" if x == 0.0 => 0.0,
        "sign" => x.signum(),
        "sqrt" if x >= 0.0 => x.sqrt(),
        "exp" => x.exp(),
        "ln" if x > 0.0 => x.ln(),
        "log10" if x > 0.0 => x.log10(),
        "int" => x.floor(),
        "year" => civil(x)?.0 as f64,
        "month" => civil(x)?.1 as f64,
        "day" => civil(x)?.2 as f64,
        _ => return None,
    };
    finite(result)
}

pub fn binary(op: &str, a: f64, b: f64) -> Option<f64> {
    if !a.is_finite() || !b.is_finite() {
        return None;
    }
    let result = match op {
        "add" => a + b,
        "sub" => a - b,
        "mul" => a * b,
        "div" if b != 0.0 => a / b,
        "pow" if a == 0.0 && b <= 0.0 => return None,
        // Excel finds odd roots of negative numbers: (-8)^(1/3) is -2
        "pow" if a < 0.0 && b.fract() != 0.0 && snap(1.0 / b) % 2.0 != 0.0 => {
            if snap(1.0 / b).fract() != 0.0 {
                return None;
            }
            -(-a).powf(b)
        }
        "pow" => a.powf(b),
        "mod" if b != 0.0 => a - b * (a / b).floor(),
        "log" if a > 0.0 && b > 0.0 && b != 1.0 => snap(a.ln() / b.ln()),
        "round" => round(a, b, true)?,
        "trunc" => round(a, b, false)?,
        "floor" => to_multiple(a, b, false)?,
        "ceiling" => to_multiple(a, b, true)?,
        "cmp" => snap(a).partial_cmp(&snap(b))? as i32 as f64,
        _ => return None,
    };
    finite(result)
}

/// SUM, MIN, MAX, AVERAGE and COUNT over the cells of one row.
///
/// Excel skips empty cells but not errors, so `cells` (plain references, NULL
/// is empty) and `values` (expressions, NULL is an error) come separately.
pub fn aggregate(op: &str, cells: &[Option<f64>], values: &[Option<f64>]) -> Option<f64> {
    let mut all: Vec<f64> = cells.iter().copied().flatten().collect();
    for value in values {
        all.push((*value)?);
    }
    if all.iter().any(|x| !x.is_finite()) {
        return None;
    }
    let sum: f64 = all.iter().sum();
    let result = match op {
        "count" => all.len() as f64,
        "sum" => sum,
        "average" if !all.is_empty() => sum / all.len() as f64,
        "min" => all.iter().copied().reduce(f64::min).unwrap_or(0.0),
        "max" => all.iter().copied().reduce(f64::max).unwrap_or(0.0),
        _ => return None,
    };
    finite(result)
}

/// A number as Excel's `&` writes it.
pub fn number_to_text(x: f64) -> Option<String> {
    if !x.is_finite() {
        return None;
    }
    let x = snap(x) + 0.0;
    let size = x.abs();
    if size == 0.0 || (1e-9..1e21).contains(&size) {
        return Some(format!("{x}"));
    }
    let text = format!("{x:E}");
    let (mantissa, exponent) = text.split_once('E')?;
    let exponent: i32 = exponent.parse().ok()?;
    let sign = if exponent < 0 { '-' } else { '+' };
    Some(format!("{mantissa}E{sign}{:02}", exponent.abs()))
}

/// LEFT and RIGHT.
pub fn substring(op: &str, text: &str, count: f64) -> Option<String> {
    if !count.is_finite() || count < 0.0 {
        return None;
    }
    let count = count as usize;
    match op {
        "left" => Some(text.chars().take(count).collect()),
        "right" => {
            let skip = text.chars().count().saturating_sub(count);
            Some(text.chars().skip(skip).collect())
        }
        _ => None,
    }
}

/// Excel's one-argument number functions. Internal: used by generated views.
#[pg_extern(immutable, parallel_safe)]
fn _fx1(op: &str, x: f64) -> Option<f64> {
    unary(op, x)
}

/// Excel's two-argument number functions. Internal: used by generated views.
#[pg_extern(immutable, parallel_safe)]
fn _fx2(op: &str, a: f64, b: f64) -> Option<f64> {
    binary(op, a, b)
}

/// Excel's row-wise aggregates. Internal: used by generated views.
#[pg_extern(immutable, parallel_safe)]
fn _fxn(op: &str, cells: Vec<Option<f64>>, vals: Vec<Option<f64>>) -> Option<f64> {
    aggregate(op, &cells, &vals)
}

/// A number as text. Internal: used by generated views.
#[pg_extern(immutable, parallel_safe)]
fn _fx_text(x: f64) -> Option<String> {
    number_to_text(x)
}

/// LEFT and RIGHT. Internal: used by generated views.
#[pg_extern(immutable, parallel_safe)]
fn _fx_substring(op: &str, t: &str, n: f64) -> Option<String> {
    substring(op, t, n)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn errors_are_none() {
        assert_eq!(binary("div", 1.0, 0.0), None);
        assert_eq!(binary("mod", 1.0, 0.0), None);
        assert_eq!(binary("pow", 0.0, 0.0), None);
        assert_eq!(binary("pow", -8.0, 0.5), None);
        assert_eq!(binary("mul", 1e200, 1e200), None);
        assert_eq!(unary("sqrt", -1.0), None);
        assert_eq!(unary("ln", 0.0), None);
        assert_eq!(unary("abs", f64::NAN), None);
        assert_eq!(unary("nonsense", 1.0), None);
    }

    #[test]
    fn odd_roots_of_negative_numbers_exist() {
        assert_eq!(binary("pow", -8.0, 1.0 / 3.0), Some(-2.0));
        assert_eq!(binary("pow", -8.0, 2.0 / 3.0), None);
        assert_eq!(binary("pow", -8.0, 0.25), None);
        assert_eq!(binary("pow", -2.0, 3.0), Some(-8.0));
        assert_eq!(binary("pow", -2.0, -1.0), Some(-0.5));
    }

    #[test]
    fn modulo_takes_the_sign_of_the_divisor() {
        assert_eq!(binary("mod", -3.0, 2.0), Some(1.0));
        assert_eq!(binary("mod", 3.0, -2.0), Some(-1.0));
    }

    #[test]
    fn rounding_is_decimal_and_half_away_from_zero() {
        assert_eq!(binary("round", 2.675, 2.0), Some(2.68));
        assert_eq!(binary("round", 1.005, 2.0), Some(1.01));
        assert_eq!(binary("round", -2.5, 0.0), Some(-3.0));
        assert_eq!(binary("round", 1250.0, -2.0), Some(1300.0));
        assert_eq!(binary("round", 1.5, 400.0), Some(1.5));
        assert_eq!(binary("trunc", -2.79, 1.0), Some(-2.7));
        assert_eq!(unary("int", -2.5), Some(-3.0));
    }

    #[test]
    fn floor_and_ceiling_use_multiples() {
        assert_eq!(binary("floor", 0.3, 0.1), Some(3.0 * 0.1));
        assert_eq!(binary("floor", -2.5, 1.0), Some(-3.0));
        assert_eq!(binary("floor", -2.5, -1.0), Some(-2.0));
        assert_eq!(binary("ceiling", -2.5, -1.0), Some(-3.0));
        assert_eq!(binary("ceiling", 2.1, 2.0), Some(4.0));
        assert_eq!(binary("floor", 2.5, -1.0), None);
    }

    #[test]
    fn comparison_ignores_float_noise() {
        assert_eq!(binary("cmp", 0.1 + 0.2, 0.3), Some(0.0));
        assert_eq!(binary("cmp", 1.0, 2.0), Some(-1.0));
    }

    #[test]
    fn dates_from_serials() {
        let ymd = |s| {
            (
                unary("year", s).unwrap(),
                unary("month", s).unwrap(),
                unary("day", s).unwrap(),
            )
        };
        assert_eq!(ymd(46024.0), (2026.0, 1.0, 2.0));
        assert_eq!(ymd(61.0), (1900.0, 3.0, 1.0));
        assert_eq!(ymd(45351.5), (2024.0, 2.0, 29.0));
        assert_eq!(ymd(0.0), (1900.0, 1.0, 0.0));
        assert_eq!(unary("year", -5.0), None);
        assert_eq!(unary("year", 30.0), None);
    }

    #[test]
    fn aggregates_skip_empty_cells_but_not_errors() {
        assert_eq!(
            aggregate("sum", &[Some(1.0), None], &[Some(2.0)]),
            Some(3.0)
        );
        assert_eq!(aggregate("average", &[Some(4.0), None], &[]), Some(4.0));
        assert_eq!(aggregate("average", &[None], &[]), None);
        assert_eq!(aggregate("max", &[None], &[]), Some(0.0));
        assert_eq!(aggregate("count", &[Some(1.0), None], &[]), Some(1.0));
        assert_eq!(aggregate("sum", &[Some(1.0)], &[None]), None);
    }

    #[test]
    fn numbers_as_text() {
        assert_eq!(number_to_text(5.0).unwrap(), "5");
        assert_eq!(number_to_text(0.1 + 0.2).unwrap(), "0.3");
        assert_eq!(number_to_text(-1234.5).unwrap(), "-1234.5");
        assert_eq!(number_to_text(1e22).unwrap(), "1E+22");
        assert_eq!(number_to_text(-0.0).unwrap(), "0");
    }

    #[test]
    fn substrings_count_characters() {
        assert_eq!(substring("left", "héllo", 2.0).unwrap(), "hé");
        assert_eq!(substring("right", "héllo", 9.0).unwrap(), "héllo");
        assert_eq!(substring("left", "x", -1.0), None);
    }
}
