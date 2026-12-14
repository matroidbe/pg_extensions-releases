//! Lazy arithmetic operations and aggregate state transitions.
//!
//! Operations build expression trees evaluated during sampling. Literal
//! operands are folded eagerly (matching pg_prob's operator functions).

use crate::dist::{Dist, DistParams, DistType};
use crate::error::ProbError;
use serde::{Deserialize, Serialize};

fn lit(value: f64) -> Dist {
    Dist {
        dist_type: DistType::Literal,
        params: DistParams::Literal { value },
    }
}

// =============================================================================
// Distribution OP Distribution
// =============================================================================

/// Add two distributions (lazy; literals fold)
pub fn dist_add(left: Dist, right: Dist) -> Dist {
    if let (Some(l), Some(r)) = (left.as_literal(), right.as_literal()) {
        return lit(l + r);
    }

    Dist {
        dist_type: DistType::Add,
        params: DistParams::BinaryOp {
            left: Box::new(left),
            right: Box::new(right),
        },
    }
}

/// Subtract two distributions (lazy; literals fold)
pub fn dist_sub(left: Dist, right: Dist) -> Dist {
    if let (Some(l), Some(r)) = (left.as_literal(), right.as_literal()) {
        return lit(l - r);
    }

    Dist {
        dist_type: DistType::Sub,
        params: DistParams::BinaryOp {
            left: Box::new(left),
            right: Box::new(right),
        },
    }
}

/// Multiply two distributions (lazy; literals fold)
pub fn dist_mul(left: Dist, right: Dist) -> Dist {
    if let (Some(l), Some(r)) = (left.as_literal(), right.as_literal()) {
        return lit(l * r);
    }

    Dist {
        dist_type: DistType::Mul,
        params: DistParams::BinaryOp {
            left: Box::new(left),
            right: Box::new(right),
        },
    }
}

/// Divide two distributions (lazy; literals fold, literal 0/0 errors)
pub fn dist_div(left: Dist, right: Dist) -> Result<Dist, ProbError> {
    if let (Some(l), Some(r)) = (left.as_literal(), right.as_literal()) {
        if r == 0.0 {
            return Err(ProbError::new("division by zero"));
        }
        return Ok(lit(l / r));
    }

    Ok(Dist {
        dist_type: DistType::Div,
        params: DistParams::BinaryOp {
            left: Box::new(left),
            right: Box::new(right),
        },
    })
}

// =============================================================================
// Distribution OP Scalar (and vice versa)
// =============================================================================

/// Multiply distribution by scalar
pub fn dist_mul_scalar(dist: Dist, scalar: f64) -> Dist {
    if let Some(v) = dist.as_literal() {
        return lit(v * scalar);
    }

    Dist {
        dist_type: DistType::Mul,
        params: DistParams::ScalarOp {
            dist: Box::new(dist),
            scalar,
        },
    }
}

/// Divide distribution by scalar
pub fn dist_div_scalar(dist: Dist, scalar: f64) -> Result<Dist, ProbError> {
    if scalar == 0.0 {
        return Err(ProbError::new("division by zero"));
    }

    if let Some(v) = dist.as_literal() {
        return Ok(lit(v / scalar));
    }

    Ok(Dist {
        dist_type: DistType::Div,
        params: DistParams::ScalarOp {
            dist: Box::new(dist),
            scalar,
        },
    })
}

/// Divide scalar by distribution
pub fn scalar_div_dist(scalar: f64, dist: Dist) -> Result<Dist, ProbError> {
    if let Some(v) = dist.as_literal() {
        if v == 0.0 {
            return Err(ProbError::new("division by zero"));
        }
        return Ok(lit(scalar / v));
    }

    // Represented as a binary op with a literal on the left
    Ok(Dist {
        dist_type: DistType::Div,
        params: DistParams::BinaryOp {
            left: Box::new(lit(scalar)),
            right: Box::new(dist),
        },
    })
}

/// Add scalar to distribution
pub fn dist_add_scalar(dist: Dist, scalar: f64) -> Dist {
    if let Some(v) = dist.as_literal() {
        return lit(v + scalar);
    }

    Dist {
        dist_type: DistType::Add,
        params: DistParams::ScalarOp {
            dist: Box::new(dist),
            scalar,
        },
    }
}

/// Subtract scalar from distribution
pub fn dist_sub_scalar(dist: Dist, scalar: f64) -> Dist {
    if let Some(v) = dist.as_literal() {
        return lit(v - scalar);
    }

    Dist {
        dist_type: DistType::Sub,
        params: DistParams::ScalarOp {
            dist: Box::new(dist),
            scalar,
        },
    }
}

/// Subtract distribution from scalar
pub fn scalar_sub_dist(scalar: f64, dist: Dist) -> Dist {
    if let Some(v) = dist.as_literal() {
        return lit(scalar - v);
    }

    Dist {
        dist_type: DistType::Sub,
        params: DistParams::BinaryOp {
            left: Box::new(lit(scalar)),
            right: Box::new(dist),
        },
    }
}

// =============================================================================
// Unary operations
// =============================================================================

/// Negate a distribution
pub fn dist_neg(dist: Dist) -> Dist {
    if let Some(v) = dist.as_literal() {
        return lit(-v);
    }

    Dist {
        dist_type: DistType::Neg,
        params: DistParams::UnaryOp {
            operand: Box::new(dist),
        },
    }
}

/// Absolute value of a distribution
pub fn dist_abs(dist: Dist) -> Dist {
    if let Some(v) = dist.as_literal() {
        return lit(v.abs());
    }

    Dist {
        dist_type: DistType::Abs,
        params: DistParams::UnaryOp {
            operand: Box::new(dist),
        },
    }
}

/// Square root of a distribution
pub fn dist_sqrt(dist: Dist) -> Result<Dist, ProbError> {
    if let Some(v) = dist.as_literal() {
        if v < 0.0 {
            return Err(ProbError::new("cannot take square root of negative number"));
        }
        return Ok(lit(v.sqrt()));
    }

    Ok(Dist {
        dist_type: DistType::Sqrt,
        params: DistParams::UnaryOp {
            operand: Box::new(dist),
        },
    })
}

/// Exponential of a distribution
pub fn dist_exp(dist: Dist) -> Dist {
    if let Some(v) = dist.as_literal() {
        return lit(v.exp());
    }

    Dist {
        dist_type: DistType::Exp,
        params: DistParams::UnaryOp {
            operand: Box::new(dist),
        },
    }
}

/// Natural log of a distribution
pub fn dist_ln(dist: Dist) -> Result<Dist, ProbError> {
    if let Some(v) = dist.as_literal() {
        if v <= 0.0 {
            return Err(ProbError::new("cannot take log of non-positive number"));
        }
        return Ok(lit(v.ln()));
    }

    Ok(Dist {
        dist_type: DistType::Ln,
        params: DistParams::UnaryOp {
            operand: Box::new(dist),
        },
    })
}

// =============================================================================
// Min / Max binary operations
// =============================================================================

/// Binary min operation on two distributions (lazy; literals fold)
pub fn dist_min_op(left: Dist, right: Dist) -> Dist {
    if let (Some(l), Some(r)) = (left.as_literal(), right.as_literal()) {
        return lit(l.min(r));
    }
    Dist {
        dist_type: DistType::Min,
        params: DistParams::BinaryOp {
            left: Box::new(left),
            right: Box::new(right),
        },
    }
}

/// Binary max operation on two distributions (lazy; literals fold)
pub fn dist_max_op(left: Dist, right: Dist) -> Dist {
    if let (Some(l), Some(r)) = (left.as_literal(), right.as_literal()) {
        return lit(l.max(r));
    }
    Dist {
        dist_type: DistType::Max,
        params: DistParams::BinaryOp {
            left: Box::new(left),
            right: Box::new(right),
        },
    }
}

// =============================================================================
// Aggregate state transitions (SUM / MIN / MAX / AVG over dist)
// =============================================================================

/// The same draw wherever it appears in one run: `x - x` is 0.
///
/// `id` names the input; two nodes with the same id in one tree are the same
/// input and must hold the same distribution. A literal is returned as it is.
pub fn shared(id: impl Into<String>, dist: Dist) -> Dist {
    if dist.is_literal() {
        return dist;
    }
    Dist {
        dist_type: DistType::Shared,
        params: DistParams::Shared {
            id: id.into(),
            dist: Box::new(dist),
        },
    }
}

/// Terms of an n-ary node of `kind`, flattening nested nodes of the same kind.
fn push_term(terms: &mut Vec<Dist>, kind: &DistType, d: Dist) {
    match d {
        Dist {
            dist_type,
            params: DistParams::Terms { terms: inner },
        } if &dist_type == kind => terms.extend(inner),
        d => terms.push(d),
    }
}

fn n_ary(kind: DistType, terms: Vec<Dist>) -> Dist {
    Dist {
        dist_type: kind,
        params: DistParams::Terms { terms },
    }
}

/// One node adding all terms: drawn without recursion per term, and stored
/// flat, however many rows a total has. Literals fold.
pub fn sum_of(terms: Vec<Dist>) -> Dist {
    let mut flat = Vec::with_capacity(terms.len());
    for t in terms {
        push_term(&mut flat, &DistType::Sum, t);
    }
    let constant: f64 = flat.iter().filter_map(Dist::as_literal).sum();
    let mut rest: Vec<Dist> = flat.into_iter().filter(|t| !t.is_literal()).collect();
    if rest.is_empty() {
        return lit(constant);
    }
    if constant != 0.0 {
        rest.push(lit(constant));
    }
    if rest.len() == 1 {
        return rest.pop().expect("one term");
    }
    n_ary(DistType::Sum, rest)
}

fn extend(kind: DistType, state: Dist, value: Dist) -> Dist {
    if let (Some(a), Some(b)) = (state.as_literal(), value.as_literal()) {
        return lit(match kind {
            DistType::Min => a.min(b),
            DistType::Max => a.max(b),
            _ => a + b,
        });
    }
    let mut terms = match state {
        Dist {
            dist_type,
            params: DistParams::Terms { terms },
        } if dist_type == kind => terms,
        s => vec![s],
    };
    push_term(&mut terms, &kind, value);
    n_ary(kind, terms)
}

/// State transition for SUM(dist): one flat node
pub fn sum_state(state: Option<Dist>, value: Option<Dist>) -> Option<Dist> {
    match (state, value) {
        (None, None) => None,
        (Some(s), None) => Some(s),
        (None, Some(v)) => Some(v),
        (Some(s), Some(v)) => Some(extend(DistType::Sum, s, v)),
    }
}

/// State transition for MIN(dist): one flat node
pub fn min_state(state: Option<Dist>, value: Option<Dist>) -> Option<Dist> {
    match (state, value) {
        (None, None) => None,
        (Some(s), None) => Some(s),
        (None, Some(v)) => Some(v),
        (Some(s), Some(v)) => Some(extend(DistType::Min, s, v)),
    }
}

/// State transition for MAX(dist): one flat node
pub fn max_state(state: Option<Dist>, value: Option<Dist>) -> Option<Dist> {
    match (state, value) {
        (None, None) => None,
        (Some(s), None) => Some(s),
        (None, Some(v)) => Some(v),
        (Some(s), Some(v)) => Some(extend(DistType::Max, s, v)),
    }
}

/// State for the AVG(dist) aggregate — tracks sum and count.
/// Serde shape matches pg_prob's `DistAvgState` on-disk format.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AvgState {
    pub sum: Dist,
    pub count: i64,
}

/// State transition for AVG(dist)
pub fn avg_state(state: Option<AvgState>, value: Option<Dist>) -> Option<AvgState> {
    match (state, value) {
        (None, None) => None,
        (Some(s), None) => Some(s),
        (None, Some(v)) => Some(AvgState { sum: v, count: 1 }),
        (Some(s), Some(v)) => Some(AvgState {
            sum: extend(DistType::Sum, s.sum, v),
            count: s.count + 1,
        }),
    }
}

/// Final function for AVG(dist) — divides sum by count
pub fn avg_final(state: Option<AvgState>) -> Option<Dist> {
    state.map(|s| {
        if s.count <= 1 {
            s.sum
        } else {
            // count > 1 is never zero, so the division cannot fail
            dist_div_scalar(s.sum, s.count as f64).expect("count > 1 cannot divide by zero")
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::constructors::{literal, normal, uniform};
    use crate::sample;

    #[test]
    fn test_add_literals_fold() {
        let result = dist_add(literal(10.0), literal(5.0));
        assert!(result.is_literal());
        assert_eq!(result.as_literal(), Some(15.0));
    }

    #[test]
    fn test_add_distributions_creates_add_type() {
        let result = dist_add(normal(100.0, 10.0).unwrap(), normal(50.0, 5.0).unwrap());
        assert!(!result.is_literal());
        assert_eq!(result.dist_type, DistType::Add);
    }

    #[test]
    fn test_sub_mul_literals_fold() {
        assert_eq!(
            dist_sub(literal(10.0), literal(4.0)).as_literal(),
            Some(6.0)
        );
        assert_eq!(
            dist_mul(literal(10.0), literal(4.0)).as_literal(),
            Some(40.0)
        );
    }

    #[test]
    fn test_div_by_zero_literal_errors() {
        assert!(dist_div(literal(10.0), literal(0.0)).is_err());
        assert!(dist_div_scalar(literal(10.0), 0.0).is_err());
        assert!(scalar_div_dist(1.0, literal(0.0)).is_err());
    }

    #[test]
    fn test_scalar_ops() {
        assert_eq!(dist_mul_scalar(literal(10.0), 3.0).as_literal(), Some(30.0));
        assert_eq!(dist_add_scalar(literal(10.0), 3.0).as_literal(), Some(13.0));
        assert_eq!(dist_sub_scalar(literal(10.0), 3.0).as_literal(), Some(7.0));
        assert_eq!(scalar_sub_dist(3.0, literal(10.0)).as_literal(), Some(-7.0));
        assert_eq!(
            scalar_div_dist(10.0, literal(4.0)).unwrap().as_literal(),
            Some(2.5)
        );
    }

    #[test]
    fn test_unary_ops() {
        assert_eq!(dist_neg(literal(42.0)).as_literal(), Some(-42.0));
        assert_eq!(dist_abs(literal(-42.0)).as_literal(), Some(42.0));
        assert_eq!(dist_sqrt(literal(9.0)).unwrap().as_literal(), Some(3.0));
        assert!(dist_sqrt(literal(-1.0)).is_err());
        assert!(dist_ln(literal(0.0)).is_err());
        assert_eq!(dist_exp(literal(0.0)).as_literal(), Some(1.0));
    }

    #[test]
    fn test_min_max_ops() {
        assert_eq!(
            dist_min_op(literal(10.0), literal(5.0)).as_literal(),
            Some(5.0)
        );
        assert_eq!(
            dist_max_op(literal(10.0), literal(5.0)).as_literal(),
            Some(10.0)
        );
    }

    #[test]
    fn test_sum_state() {
        let s = sum_state(None, Some(literal(10.0)));
        let s = sum_state(s, Some(literal(20.0)));
        let s = sum_state(s, None);
        assert_eq!(s.unwrap().as_literal(), Some(30.0));
    }

    #[test]
    fn test_min_max_state() {
        let s = min_state(None, Some(literal(10.0)));
        let s = min_state(s, Some(literal(5.0)));
        let s = min_state(s, Some(literal(8.0)));
        assert_eq!(s.unwrap().as_literal(), Some(5.0));

        let s = max_state(None, Some(literal(10.0)));
        let s = max_state(s, Some(literal(5.0)));
        let s = max_state(s, Some(literal(8.0)));
        assert_eq!(s.unwrap().as_literal(), Some(10.0));
    }

    #[test]
    fn test_avg_state_and_final() {
        let s = avg_state(None, Some(literal(10.0)));
        let s = avg_state(s, Some(literal(20.0)));
        let s = avg_state(s, Some(literal(30.0)));
        let avg = avg_final(s).unwrap();
        assert_eq!(avg.as_literal(), Some(20.0));
    }

    #[test]
    fn test_avg_state_skips_nulls() {
        let s = avg_state(None, Some(literal(10.0)));
        let s = avg_state(s, None);
        let s = avg_state(s, Some(literal(30.0)));
        let avg = avg_final(s).unwrap();
        assert_eq!(avg.as_literal(), Some(20.0));
    }

    #[test]
    fn test_lazy_tree_samples_correctly() {
        // (normal(100, 0) + 5) * 2 = 210 (sigma 0 → deterministic)
        let tree = dist_mul_scalar(dist_add_scalar(normal(100.0, 0.0).unwrap(), 5.0), 2.0);
        assert_eq!(sample::sample(&tree, None), 210.0);
    }

    // ---- shared draws and flat totals ----

    fn many(n: usize) -> Vec<Dist> {
        (0..n).map(|_| normal(10.0, 1.0).unwrap()).collect()
    }

    #[test]
    fn a_shared_input_is_drawn_once_per_run() {
        let x = shared("deals/amount/1", normal(100.0, 15.0).unwrap());
        let zero = dist_sub(x.clone(), x.clone());
        for v in sample::samples(&zero, 1000, Some(7)) {
            assert_eq!(v, 0.0);
        }
        // the same id in another tree is a new run: still varies between runs
        let runs = sample::samples(&x, 100, Some(7));
        assert!(runs.iter().any(|v| (v - runs[0]).abs() > 1e-9));
    }

    #[test]
    fn different_ids_are_independent() {
        let a = shared("a", normal(0.0, 1.0).unwrap());
        let b = shared("b", normal(0.0, 1.0).unwrap());
        let diff = dist_sub(a, b);
        assert!(sample::stddev(&diff, 20000, Some(3)).unwrap() > 1.3);
    }

    #[test]
    fn a_shared_input_keeps_its_draw_inside_a_total() {
        // margin = x - 0.5x summed with x itself: (x - 0.5x) + x == 1.5x
        let x = shared("x", uniform(0.0, 10.0).unwrap());
        let total = sum_of(vec![
            dist_sub(x.clone(), dist_mul_scalar(x.clone(), 0.5)),
            x.clone(),
        ]);
        let check = dist_sub(total, dist_mul_scalar(x, 1.5));
        for v in sample::samples(&check, 200, Some(1)) {
            assert!(v.abs() < 1e-9);
        }
    }

    #[test]
    fn totals_stay_flat_however_many_rows() {
        let mut s = None;
        for d in many(10_000) {
            s = sum_state(s, Some(d));
        }
        let total = s.unwrap();
        let json = serde_json::to_string(&total).unwrap();
        let back: Dist = serde_json::from_str(&json).expect("readable after 10,000 rows");
        let mean = sample::mean(&back, 200, Some(1));
        assert!((mean - 100_000.0).abs() < 500.0, "{mean}");
    }

    #[test]
    fn min_max_and_average_stay_flat() {
        let (mut lo, mut hi, mut avg) = (None, None, None);
        for d in many(1000) {
            lo = min_state(lo, Some(d.clone()));
            hi = max_state(hi, Some(d.clone()));
            avg = avg_state(avg, Some(d));
        }
        for d in [lo.unwrap(), hi.unwrap(), avg_final(avg).unwrap()] {
            let json = serde_json::to_string(&d).unwrap();
            assert!(serde_json::from_str::<Dist>(&json).is_ok());
        }
    }

    #[test]
    fn sum_of_terms_collects_into_one_node() {
        let total = sum_of(many(3));
        assert_eq!(total.dist_type, DistType::Sum);
        let more = sum_state(Some(total), Some(normal(1.0, 1.0).unwrap())).unwrap();
        match more.params {
            DistParams::Terms { terms } => assert_eq!(terms.len(), 4),
            other => panic!("{other:?}"),
        }
        assert_eq!(sum_of(vec![]).as_literal(), Some(0.0));
        assert_eq!(sum_of(vec![lit(2.0), lit(3.0)]).as_literal(), Some(5.0));
    }

    #[test]
    fn old_nested_totals_still_sample() {
        let nested = dist_add(dist_add(lit(1.0), normal(1.0, 0.0).unwrap()), lit(1.0));
        assert_eq!(sample::sample(&nested, Some(1)), 3.0);
    }

    #[test]
    fn the_terms_of_a_total_in_one_run() {
        let x = shared("x", uniform(0.0, 10.0).unwrap());
        let terms = vec![x.clone(), dist_mul_scalar(x, 2.0), literal(1.0)];
        let total = Dist {
            dist_type: DistType::Sum,
            params: DistParams::Terms { terms },
        };
        let mut sampler = sample::Sampler::new(&total);
        let mut rng = sample::make_rng(Some(5));
        let mut values = Vec::new();
        for _ in 0..50 {
            sampler.draw_terms(&mut *rng, &mut values);
            assert_eq!(values.len(), 3);
            assert!((values[1] - 2.0 * values[0]).abs() < 1e-12, "{values:?}");
            assert_eq!(values[2], 1.0);
        }
        // A tree that is no total is one term
        let one = normal(1.0, 0.0).unwrap();
        sample::Sampler::new(&one).draw_terms(&mut *rng, &mut values);
        assert_eq!(values, vec![1.0]);
    }
}
