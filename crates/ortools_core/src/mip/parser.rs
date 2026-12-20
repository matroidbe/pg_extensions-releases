//! Parser for the linear expressions of pg_ortools' string constraints.

use crate::error::OrtoolsCoreError;
use crate::model::{Cmp, LinExpr, Model, Rule};

/// Parse a term like "42", "x", "2*x", or "x*2" into a linear expression.
pub(crate) fn parse_term(term: &str, vars: &Model) -> Result<LinExpr, OrtoolsCoreError> {
    let term = term.trim();

    if term.is_empty() {
        return Err(OrtoolsCoreError::InvalidExpression(
            "empty term".to_string(),
        ));
    }

    // Single variable
    if let Some(var) = vars.var(term) {
        return Ok(LinExpr::term(var, 1.0));
    }

    // Single number
    if let Ok(n) = term.parse::<f64>() {
        return Ok(LinExpr::constant(n));
    }

    // Multiplication: coeff*var or var*coeff
    if let Some(pos) = term.find('*') {
        let left = term[..pos].trim();
        let right = term[pos + 1..].trim();

        if let (Ok(coeff), Some(var)) = (left.parse::<f64>(), vars.var(right)) {
            return Ok(LinExpr::term(var, coeff));
        }
        if let (Some(var), Ok(coeff)) = (vars.var(left), right.parse::<f64>()) {
            return Ok(LinExpr::term(var, coeff));
        }

        return Err(OrtoolsCoreError::InvalidExpression(format!(
            "cannot parse multiplication: {}",
            term
        )));
    }

    Err(OrtoolsCoreError::InvalidExpression(format!(
        "cannot parse term: {}",
        term
    )))
}

/// Parse an arithmetic expression like "2*x + 3*y - z + 5" into a linear expression.
pub(crate) fn parse_expression(expr: &str, vars: &Model) -> Result<LinExpr, OrtoolsCoreError> {
    let expr = expr.trim();

    if expr.is_empty() {
        return Ok(LinExpr::default());
    }

    let mut result = LinExpr::default();
    let mut current = String::new();
    let mut sign: f64 = 1.0;

    for (i, ch) in expr.chars().enumerate() {
        match ch {
            '+' => {
                let trimmed = current.trim().to_string();
                if !trimmed.is_empty() {
                    let term = parse_term(&trimmed, vars)?;
                    result.add_scaled(&term, sign);
                }
                current.clear();
                sign = 1.0;
            }
            '-' if i > 0 && !current.trim().is_empty() => {
                let trimmed = current.trim().to_string();
                let term = parse_term(&trimmed, vars)?;
                result.add_scaled(&term, sign);
                current.clear();
                sign = -1.0;
            }
            '-' if i > 0 && current.trim().is_empty() => {
                // Double sign or sign after operator
                sign = -sign;
            }
            '-' if i == 0 => {
                sign = -1.0;
            }
            _ => {
                current.push(ch);
            }
        }
    }

    // Handle last term
    let trimmed = current.trim().to_string();
    if !trimmed.is_empty() {
        let term = parse_term(&trimmed, vars)?;
        result.add_scaled(&term, sign);
    }

    Ok(result)
}

/// Parse a constraint string like "x + y <= 10" into a rule.
pub(crate) fn parse_constraint(expr: &str, vars: &Model) -> Result<Rule, OrtoolsCoreError> {
    let expr = expr.trim();

    // Try operators in order (longest first to avoid ambiguity)
    for op in &["<=", ">=", "!=", "==", "<", ">", "="] {
        if let Some(pos) = expr.find(op) {
            let left_str = &expr[..pos];
            let right_str = &expr[pos + op.len()..];

            let mut expr = parse_expression(left_str, vars)?;
            expr.add_scaled(&parse_expression(right_str, vars)?, -1.0);
            // Everything on the left, the constant on the right.
            let constant = std::mem::take(&mut expr.constant);
            let rule = |cmp, bound: f64| {
                Ok(Rule::Linear {
                    expr,
                    cmp,
                    rhs: bound - constant,
                })
            };

            return match *op {
                "<=" => rule(Cmp::Le, 0.0),
                ">=" => rule(Cmp::Ge, 0.0),
                "==" | "=" => rule(Cmp::Eq, 0.0),
                "!=" => Err(OrtoolsCoreError::InvalidConstraint(
                    "!= (not-equal) constraints are not supported by MIP solvers. \
                     Use two separate < and > constraints instead."
                        .to_string(),
                )),
                // For integer variables: x < y is equivalent to x <= y - 1
                "<" => rule(Cmp::Le, -1.0),
                // For integer variables: x > y is equivalent to x >= y + 1
                ">" => rule(Cmp::Ge, 1.0),
                _ => Err(OrtoolsCoreError::InvalidConstraint(format!(
                    "unknown operator: {}",
                    op
                ))),
            };
        }
    }

    Err(OrtoolsCoreError::InvalidConstraint(format!(
        "no comparison operator found in: {}",
        expr
    )))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::Domain;

    fn xy() -> Model {
        let mut m = Model::new();
        m.add_var("x", Domain::Bool).unwrap();
        m.add_var("y", Domain::Bool).unwrap();
        m
    }

    /// (coefficient of x, of y, constant)
    fn coefficients(e: &LinExpr) -> (f64, f64, f64) {
        (
            e.eval(&[1.0, 0.0]) - e.constant,
            e.eval(&[0.0, 1.0]) - e.constant,
            e.constant,
        )
    }

    #[test]
    fn expressions_keep_every_term_and_sign() {
        for (text, expected) in [
            ("", (0.0, 0.0, 0.0)),
            ("42", (0.0, 0.0, 42.0)),
            ("x", (1.0, 0.0, 0.0)),
            ("2*x + y*3", (2.0, 3.0, 0.0)),
            ("-x + y - 1.5", (-1.0, 1.0, -1.5)),
            ("x - 0.5*y + x", (2.0, -0.5, 0.0)),
            ("x + -2*y", (1.0, -2.0, 0.0)),
        ] {
            let e = parse_expression(text, &xy()).unwrap();
            assert_eq!(coefficients(&e), expected, "{text}");
        }
        assert!(parse_expression("z", &xy()).is_err());
        assert!(parse_expression("x*y", &xy()).is_err());
    }

    #[test]
    fn constraints_gather_variables_left_and_constants_right() {
        for (text, cmp, rhs) in [
            ("2*x + 1 <= y + 5", Cmp::Le, 4.0),
            ("2*x - y >= 4", Cmp::Ge, 4.0),
            ("2*x - y == 4", Cmp::Eq, 4.0),
            ("2*x = y + 4", Cmp::Eq, 4.0),
            ("2*x - y < 5", Cmp::Le, 4.0),
            ("2*x - y > 3", Cmp::Ge, 4.0),
        ] {
            let Rule::Linear {
                expr,
                cmp: c,
                rhs: r,
            } = parse_constraint(text, &xy()).unwrap()
            else {
                panic!("{text}: not linear")
            };
            assert_eq!((c, r), (cmp, rhs), "{text}");
            assert_eq!(coefficients(&expr), (2.0, -1.0, 0.0), "{text}");
        }
        for wrong in ["x != y", "x + y"] {
            assert!(parse_constraint(wrong, &xy()).is_err(), "{wrong}");
        }
    }
}
