//! Arithmetic operators for distributions
//!
//! These operators build lazy expression trees that are evaluated
//! during sampling. All math delegates to `prob_core::ops`; this module
//! only carries the pgrx wrappers and the SQL operator/aggregate DDL.

use crate::distribution::{ok_or_pg, Dist, DistAvgState};
use pgrx::prelude::*;
use pgrx::{Internal, PgMemoryContexts};
use prob_core::ops;

// =============================================================================
// Distribution + Distribution
// =============================================================================

/// Add two distributions (lazy)
#[pg_extern(immutable, parallel_safe)]
pub fn dist_add(left: Dist, right: Dist) -> Dist {
    Dist(ops::dist_add(left.0, right.0))
}

/// Subtract two distributions (lazy)
#[pg_extern(immutable, parallel_safe)]
pub fn dist_sub(left: Dist, right: Dist) -> Dist {
    Dist(ops::dist_sub(left.0, right.0))
}

/// Multiply two distributions (lazy)
#[pg_extern(immutable, parallel_safe)]
pub fn dist_mul(left: Dist, right: Dist) -> Dist {
    Dist(ops::dist_mul(left.0, right.0))
}

/// Divide two distributions (lazy)
#[pg_extern(immutable, parallel_safe)]
pub fn dist_div(left: Dist, right: Dist) -> Dist {
    Dist(ok_or_pg(ops::dist_div(left.0, right.0)))
}

// =============================================================================
// Distribution OP Scalar (and vice versa)
// =============================================================================

/// Multiply distribution by scalar
#[pg_extern(immutable, parallel_safe)]
pub fn dist_mul_scalar(dist: Dist, scalar: f64) -> Dist {
    Dist(ops::dist_mul_scalar(dist.0, scalar))
}

/// Multiply scalar by distribution
#[pg_extern(immutable, parallel_safe)]
pub fn scalar_mul_dist(scalar: f64, dist: Dist) -> Dist {
    dist_mul_scalar(dist, scalar)
}

/// Divide distribution by scalar
#[pg_extern(immutable, parallel_safe)]
pub fn dist_div_scalar(dist: Dist, scalar: f64) -> Dist {
    Dist(ok_or_pg(ops::dist_div_scalar(dist.0, scalar)))
}

/// Divide scalar by distribution
#[pg_extern(immutable, parallel_safe)]
pub fn scalar_div_dist(scalar: f64, dist: Dist) -> Dist {
    Dist(ok_or_pg(ops::scalar_div_dist(scalar, dist.0)))
}

/// Add scalar to distribution
#[pg_extern(immutable, parallel_safe)]
pub fn dist_add_scalar(dist: Dist, scalar: f64) -> Dist {
    Dist(ops::dist_add_scalar(dist.0, scalar))
}

/// Add distribution to scalar
#[pg_extern(immutable, parallel_safe)]
pub fn scalar_add_dist(scalar: f64, dist: Dist) -> Dist {
    dist_add_scalar(dist, scalar)
}

/// Subtract scalar from distribution
#[pg_extern(immutable, parallel_safe)]
pub fn dist_sub_scalar(dist: Dist, scalar: f64) -> Dist {
    Dist(ops::dist_sub_scalar(dist.0, scalar))
}

/// Subtract distribution from scalar
#[pg_extern(immutable, parallel_safe)]
pub fn scalar_sub_dist(scalar: f64, dist: Dist) -> Dist {
    Dist(ops::scalar_sub_dist(scalar, dist.0))
}

// =============================================================================
// Unary operations
// =============================================================================

/// Negate a distribution
#[pg_extern(immutable, parallel_safe)]
pub fn dist_neg(dist: Dist) -> Dist {
    Dist(ops::dist_neg(dist.0))
}

/// Absolute value of a distribution
#[pg_extern(immutable, parallel_safe)]
pub fn dist_abs(dist: Dist) -> Dist {
    Dist(ops::dist_abs(dist.0))
}

/// Square root of a distribution
#[pg_extern(immutable, parallel_safe)]
pub fn dist_sqrt(dist: Dist) -> Dist {
    Dist(ok_or_pg(ops::dist_sqrt(dist.0)))
}

/// Exponential of a distribution
#[pg_extern(immutable, parallel_safe)]
pub fn dist_exp(dist: Dist) -> Dist {
    Dist(ops::dist_exp(dist.0))
}

/// Natural log of a distribution
#[pg_extern(immutable, parallel_safe)]
pub fn dist_ln(dist: Dist) -> Dist {
    Dist(ok_or_pg(ops::dist_ln(dist.0)))
}

// =============================================================================
// SQL Operator Definitions
// =============================================================================

pgrx::extension_sql!(
    r#"
-- Distribution + Distribution
CREATE OPERATOR @extschema@.+ (
    LEFTARG = @extschema@.dist,
    RIGHTARG = @extschema@.dist,
    FUNCTION = @extschema@.dist_add,
    COMMUTATOR = +
);

-- Distribution - Distribution
CREATE OPERATOR @extschema@.- (
    LEFTARG = @extschema@.dist,
    RIGHTARG = @extschema@.dist,
    FUNCTION = @extschema@.dist_sub
);

-- Distribution * Distribution
CREATE OPERATOR @extschema@.* (
    LEFTARG = @extschema@.dist,
    RIGHTARG = @extschema@.dist,
    FUNCTION = @extschema@.dist_mul,
    COMMUTATOR = *
);

-- Distribution / Distribution
CREATE OPERATOR @extschema@./ (
    LEFTARG = @extschema@.dist,
    RIGHTARG = @extschema@.dist,
    FUNCTION = @extschema@.dist_div
);

-- Distribution * float8
CREATE OPERATOR @extschema@.* (
    LEFTARG = @extschema@.dist,
    RIGHTARG = float8,
    FUNCTION = @extschema@.dist_mul_scalar,
    COMMUTATOR = *
);

-- float8 * Distribution
CREATE OPERATOR @extschema@.* (
    LEFTARG = float8,
    RIGHTARG = @extschema@.dist,
    FUNCTION = @extschema@.scalar_mul_dist,
    COMMUTATOR = *
);

-- Distribution / float8
CREATE OPERATOR @extschema@./ (
    LEFTARG = @extschema@.dist,
    RIGHTARG = float8,
    FUNCTION = @extschema@.dist_div_scalar
);

-- float8 / Distribution
CREATE OPERATOR @extschema@./ (
    LEFTARG = float8,
    RIGHTARG = @extschema@.dist,
    FUNCTION = @extschema@.scalar_div_dist
);

-- Distribution + float8
CREATE OPERATOR @extschema@.+ (
    LEFTARG = @extschema@.dist,
    RIGHTARG = float8,
    FUNCTION = @extschema@.dist_add_scalar,
    COMMUTATOR = +
);

-- float8 + Distribution
CREATE OPERATOR @extschema@.+ (
    LEFTARG = float8,
    RIGHTARG = @extschema@.dist,
    FUNCTION = @extschema@.scalar_add_dist,
    COMMUTATOR = +
);

-- Distribution - float8
CREATE OPERATOR @extschema@.- (
    LEFTARG = @extschema@.dist,
    RIGHTARG = float8,
    FUNCTION = @extschema@.dist_sub_scalar
);

-- float8 - Distribution
CREATE OPERATOR @extschema@.- (
    LEFTARG = float8,
    RIGHTARG = @extschema@.dist,
    FUNCTION = @extschema@.scalar_sub_dist
);

-- Unary minus
CREATE OPERATOR @extschema@.- (
    RIGHTARG = @extschema@.dist,
    FUNCTION = @extschema@.dist_neg
);
"#,
    name = "dist_operators",
    requires = [
        dist_add,
        dist_sub,
        dist_mul,
        dist_div,
        dist_mul_scalar,
        scalar_mul_dist,
        dist_div_scalar,
        scalar_div_dist,
        dist_add_scalar,
        scalar_add_dist,
        dist_sub_scalar,
        scalar_sub_dist,
        dist_neg
    ]
);

// =============================================================================
// Coalesce / NULL handling
// =============================================================================

/// Return the first non-NULL distribution (2 args)
#[pg_extern(immutable, parallel_safe, name = "coalesce")]
fn coalesce2(a: Option<Dist>, b: Option<Dist>) -> Option<Dist> {
    a.or(b)
}

/// Return the first non-NULL distribution (3 args)
#[pg_extern(immutable, parallel_safe, name = "coalesce")]
fn coalesce3(a: Option<Dist>, b: Option<Dist>, c: Option<Dist>) -> Option<Dist> {
    a.or(b).or(c)
}

/// Return the first non-NULL distribution (4 args)
#[pg_extern(immutable, parallel_safe, name = "coalesce")]
fn coalesce4(a: Option<Dist>, b: Option<Dist>, c: Option<Dist>, d: Option<Dist>) -> Option<Dist> {
    a.or(b).or(c).or(d)
}

/// Return the distribution if non-NULL, else the default
#[pg_extern(immutable, parallel_safe)]
fn nvl(dist: Option<Dist>, default: Dist) -> Dist {
    dist.unwrap_or(default)
}

// =============================================================================
// Aggregate Functions
// =============================================================================

/// The input `id`: drawn once per run, wherever it appears (`x - x` is 0)
#[pg_extern(immutable, parallel_safe)]
fn shared(id: &str, dist: Dist) -> Dist {
    Dist(ops::shared(id, dist.0))
}

/// The distinct uncertain inputs of a distribution: one row per input, with
/// the places that hold it (`uses`) and its independent draws per run
/// (`draws`). `draws > 1` is an input written more than once without `shared`.
// pgrx reads the column names from the signature, so no type alias
#[allow(clippy::type_complexity)]
#[pg_extern(immutable, parallel_safe)]
fn inputs(
    dist: Dist,
) -> TableIterator<
    'static,
    (
        name!(kind, String),
        name!(params, pgrx::JsonB),
        name!(shared_id, Option<String>),
        name!(correlated, Option<String>),
        name!(uses, i32),
        name!(draws, i32),
    ),
> {
    let rows = prob_core::inspect::inputs(&dist.0);
    TableIterator::new(rows.into_iter().map(|r| {
        (
            r.kind,
            pgrx::JsonB(r.params),
            r.shared_id,
            r.correlated,
            r.uses as i32,
            r.draws as i32,
        )
    }))
}

// The aggregates collect their rows in memory and build one flat node at the
// end. A `dist` state would be decoded and encoded again for every row.

/// The rows an aggregate over `dist` has seen.
#[derive(Default)]
struct Rows {
    terms: Vec<prob_core::Dist>,
}

fn rows(state: &Internal) -> Option<&Rows> {
    // SAFETY: the state of these aggregates is only ever `Rows`, see `dist_rows_acc`
    unsafe { state.get::<Rows>() }.filter(|r| !r.terms.is_empty())
}

/// State function of SUM, MIN, MAX and AVG over `dist`
#[pg_extern(immutable, parallel_safe)]
fn dist_rows_acc(
    mut state: Internal,
    value: Option<Dist>,
    fcinfo: pg_sys::FunctionCallInfo,
) -> Internal {
    let mut context: pg_sys::MemoryContext = std::ptr::null_mut();
    // SAFETY: fcinfo is the call's own; the state must live in the aggregate's context
    let in_aggregate = unsafe { pg_sys::AggCheckCallContext(fcinfo, &mut context) } != 0;
    if !in_aggregate {
        pgrx::error!("dist_rows_acc called outside an aggregate");
    }
    unsafe {
        PgMemoryContexts::For(context).switch_to(|_| {
            let rows = state.get_or_insert_default::<Rows>();
            if let Some(v) = value {
                rows.terms.push(v.0);
            }
        });
    }
    state
}

#[pg_extern(immutable, parallel_safe)]
fn dist_rows_sum(state: Internal) -> Option<Dist> {
    rows(&state).map(|r| Dist(ops::sum_of(r.terms.clone())))
}

#[pg_extern(immutable, parallel_safe)]
fn dist_rows_min(state: Internal) -> Option<Dist> {
    rows(&state).and_then(|r| {
        r.terms
            .iter()
            .cloned()
            .fold(None, |s, v| ops::min_state(s, Some(v)))
            .map(Dist)
    })
}

#[pg_extern(immutable, parallel_safe)]
fn dist_rows_max(state: Internal) -> Option<Dist> {
    rows(&state).and_then(|r| {
        r.terms
            .iter()
            .cloned()
            .fold(None, |s, v| ops::max_state(s, Some(v)))
            .map(Dist)
    })
}

#[pg_extern(immutable, parallel_safe)]
fn dist_rows_avg(state: Internal) -> Option<Dist> {
    rows(&state).map(|r| {
        let n = r.terms.len() as f64;
        let sum = ops::sum_of(r.terms.clone());
        Dist(ok_or_pg(ops::dist_div_scalar(sum, n)))
    })
}

/// State function for SUM(dist) - uses dist as the state type
#[pg_extern(immutable, parallel_safe)]
fn dist_sum_state(state: Option<Dist>, value: Option<Dist>) -> Option<Dist> {
    ops::sum_state(state.map(|d| d.0), value.map(|d| d.0)).map(Dist)
}

pgrx::extension_sql!(
    r#"
CREATE AGGREGATE @extschema@.sum(@extschema@.dist) (
    SFUNC = @extschema@.dist_rows_acc,
    STYPE = internal,
    FINALFUNC = @extschema@.dist_rows_sum
);
"#,
    name = "dist_sum_aggregate",
    requires = [dist_sum_state, dist_rows_acc, dist_rows_sum]
);

// =============================================================================
// MIN aggregate
// =============================================================================

/// Binary min operation on two distributions (lazy)
#[pg_extern(immutable, parallel_safe)]
fn dist_min_op(left: Dist, right: Dist) -> Dist {
    Dist(ops::dist_min_op(left.0, right.0))
}

/// State function for MIN(dist)
#[pg_extern(immutable, parallel_safe)]
fn dist_min_state(state: Option<Dist>, value: Option<Dist>) -> Option<Dist> {
    ops::min_state(state.map(|d| d.0), value.map(|d| d.0)).map(Dist)
}

pgrx::extension_sql!(
    r#"
CREATE AGGREGATE @extschema@.min(@extschema@.dist) (
    SFUNC = @extschema@.dist_rows_acc,
    STYPE = internal,
    FINALFUNC = @extschema@.dist_rows_min
);
"#,
    name = "dist_min_aggregate",
    requires = [dist_min_state, dist_rows_acc, dist_rows_min]
);

// =============================================================================
// MAX aggregate
// =============================================================================

/// Binary max operation on two distributions (lazy)
#[pg_extern(immutable, parallel_safe)]
fn dist_max_op(left: Dist, right: Dist) -> Dist {
    Dist(ops::dist_max_op(left.0, right.0))
}

/// State function for MAX(dist)
#[pg_extern(immutable, parallel_safe)]
fn dist_max_state(state: Option<Dist>, value: Option<Dist>) -> Option<Dist> {
    ops::max_state(state.map(|d| d.0), value.map(|d| d.0)).map(Dist)
}

pgrx::extension_sql!(
    r#"
CREATE AGGREGATE @extschema@.max(@extschema@.dist) (
    SFUNC = @extschema@.dist_rows_acc,
    STYPE = internal,
    FINALFUNC = @extschema@.dist_rows_max
);
"#,
    name = "dist_max_aggregate",
    requires = [dist_max_state, dist_rows_acc, dist_rows_max]
);

// =============================================================================
// AVG aggregate
// =============================================================================

/// State function for AVG(dist) - tracks sum and count
#[pg_extern(immutable, parallel_safe)]
fn dist_avg_state(state: Option<DistAvgState>, value: Option<Dist>) -> Option<DistAvgState> {
    ops::avg_state(state.map(|s| s.0), value.map(|d| d.0)).map(DistAvgState)
}

/// Final function for AVG(dist) - divides sum by count
#[pg_extern(immutable, parallel_safe)]
fn dist_avg_final(state: Option<DistAvgState>) -> Option<Dist> {
    ops::avg_final(state.map(|s| s.0)).map(Dist)
}

pgrx::extension_sql!(
    r#"
CREATE AGGREGATE @extschema@.avg(@extschema@.dist) (
    SFUNC = @extschema@.dist_rows_acc,
    STYPE = internal,
    FINALFUNC = @extschema@.dist_rows_avg
);
"#,
    name = "dist_avg_aggregate",
    requires = [dist_avg_state, dist_avg_final, dist_rows_acc, dist_rows_avg]
);

// =============================================================================
// Unit Tests (run inside PostgreSQL via pgrx)
// =============================================================================

#[cfg(any(test, feature = "pg_test"))]
#[pgrx::pg_schema]
mod tests {
    use super::*;
    use crate::distribution::{literal_f64 as literal, normal, DistType};

    fn one(sql: &str) -> f64 {
        Spi::get_one::<f64>(sql).unwrap().unwrap()
    }

    #[pg_test]
    fn totals_work_over_many_rows() {
        let mean = one(
            "SELECT pgprob.mean(pgprob.sum(pgprob.normal(10, 1)), 500, 1)
               FROM generate_series(1, 10000)",
        );
        assert!((mean - 100_000.0).abs() < 500.0, "{mean}");
        let avg = one(
            "SELECT pgprob.mean(pgprob.avg(pgprob.normal(10, 1)), 500, 1)
               FROM generate_series(1, 2000)",
        );
        assert!((avg - 10.0).abs() < 0.1, "{avg}");
        let lo = one(
            "SELECT pgprob.mean(pgprob.min(pgprob.uniform(0, 1)), 200, 1)
               FROM generate_series(1, 2000)",
        );
        let hi = one(
            "SELECT pgprob.mean(pgprob.max(pgprob.uniform(0, 1)), 200, 1)
               FROM generate_series(1, 2000)",
        );
        assert!(lo < 0.01 && hi > 0.99, "{lo} {hi}");
    }

    #[pg_test]
    fn totals_of_literals_and_nulls() {
        assert_eq!(
            one("SELECT pgprob.sample(pgprob.sum(pgprob.literal(x::float8))) FROM generate_series(1, 4) x"),
            10.0
        );
        assert_eq!(
            Spi::get_one::<bool>(
                "SELECT pgprob.sum(NULL::pgprob.dist) IS NULL FROM generate_series(1, 3)"
            ),
            Ok(Some(true))
        );
        assert_eq!(
            Spi::get_one::<bool>("SELECT pgprob.sum(NULL::pgprob.dist) IS NULL WHERE false"),
            Ok(Some(true))
        );
        assert_eq!(
            one("SELECT pgprob.sample(pgprob.avg(pgprob.literal(x::float8))) FROM generate_series(1, 3) x"),
            2.0
        );
    }

    #[pg_test]
    fn a_shared_input_is_one_draw() {
        let sd = one(
            "WITH x AS (SELECT pgprob.shared('deals/amount/1', pgprob.normal(100, 15)) d)
             SELECT pgprob.stddev(pgprob.dist_sub(d, d), 1000, 1) FROM x",
        );
        assert_eq!(sd, 0.0);
        let same = one(
            "WITH r AS (SELECT pgprob.shared('row' || i, pgprob.normal(10, 1)) d
                          FROM generate_series(1, 100) i)
             SELECT pgprob.stddev(pgprob.dist_sub(pgprob.sum(d), pgprob.sum(d)), 500, 1) FROM r",
        );
        assert_eq!(same, 0.0, "the same rows in two totals are the same draws");
        let spread = one(
            "WITH r AS (SELECT pgprob.shared('row' || i, pgprob.normal(10, 1)) d
                          FROM generate_series(1, 100) i)
             SELECT pgprob.stddev(pgprob.sum(d), 4000, 1) FROM r",
        );
        assert!(
            (spread - 10.0).abs() < 1.0,
            "rows are separate inputs: {spread}"
        );
    }

    #[pg_test]
    fn test_add_literals() {
        let result = dist_add(literal(10.0), literal(5.0));
        assert!(result.is_literal());
        assert_eq!(result.as_literal(), Some(15.0));
    }

    #[pg_test]
    fn test_add_distributions_creates_add_type() {
        let result = dist_add(normal(100.0, 10.0), normal(50.0, 5.0));
        assert!(!result.is_literal());
        assert_eq!(result.0.dist_type, DistType::Add);
    }

    #[pg_test]
    fn test_mul_scalar() {
        let result = dist_mul_scalar(literal(10.0), 3.0);
        assert!(result.is_literal());
        assert_eq!(result.as_literal(), Some(30.0));
    }

    #[pg_test]
    fn test_neg() {
        let result = dist_neg(literal(42.0));
        assert_eq!(result.as_literal(), Some(-42.0));
    }

    #[pg_test]
    fn test_coalesce_first_non_null() {
        let result = Spi::get_one::<f64>(
            "SELECT pgprob.sample(pgprob.coalesce(NULL::pgprob.dist, pgprob.literal(42.0)))",
        );
        assert_eq!(result.unwrap().unwrap(), 42.0);
    }

    #[pg_test]
    fn test_coalesce_returns_first() {
        let result = Spi::get_one::<f64>(
            "SELECT pgprob.sample(pgprob.coalesce(pgprob.literal(10.0), pgprob.literal(20.0)))",
        );
        assert_eq!(result.unwrap().unwrap(), 10.0);
    }

    #[pg_test]
    fn test_coalesce_all_null() {
        let result = Spi::get_one::<bool>(
            "SELECT pgprob.coalesce(NULL::pgprob.dist, NULL::pgprob.dist) IS NULL",
        );
        assert!(result.unwrap().unwrap());
    }

    #[pg_test]
    fn test_coalesce3_cascading() {
        let result = Spi::get_one::<f64>(
            "SELECT pgprob.sample(pgprob.coalesce(NULL::pgprob.dist, NULL::pgprob.dist, pgprob.literal(99.0)))",
        );
        assert_eq!(result.unwrap().unwrap(), 99.0);
    }

    #[pg_test]
    fn test_nvl_with_null() {
        let result = Spi::get_one::<f64>(
            "SELECT pgprob.sample(pgprob.nvl(NULL::pgprob.dist, pgprob.literal(7.0)))",
        );
        assert_eq!(result.unwrap().unwrap(), 7.0);
    }

    #[pg_test]
    fn test_nvl_with_value() {
        let result = Spi::get_one::<f64>(
            "SELECT pgprob.sample(pgprob.nvl(pgprob.literal(5.0), pgprob.literal(7.0)))",
        );
        assert_eq!(result.unwrap().unwrap(), 5.0);
    }

    #[pg_test]
    fn test_min_aggregate_literals() -> Result<(), spi::Error> {
        Spi::run("CREATE TABLE test_min (d pgprob.dist)")?;
        Spi::run("INSERT INTO test_min VALUES (pgprob.literal(10)), (pgprob.literal(5)), (pgprob.literal(8))")?;
        let result = Spi::get_one::<f64>("SELECT pgprob.sample(pgprob.min(d)) FROM test_min");
        assert_eq!(result.unwrap().unwrap(), 5.0);
        Ok(())
    }

    #[pg_test]
    fn test_max_aggregate_literals() -> Result<(), spi::Error> {
        Spi::run("CREATE TABLE test_max (d pgprob.dist)")?;
        Spi::run("INSERT INTO test_max VALUES (pgprob.literal(10)), (pgprob.literal(5)), (pgprob.literal(8))")?;
        let result = Spi::get_one::<f64>("SELECT pgprob.sample(pgprob.max(d)) FROM test_max");
        assert_eq!(result.unwrap().unwrap(), 10.0);
        Ok(())
    }

    #[pg_test]
    fn test_avg_aggregate_literals() -> Result<(), spi::Error> {
        Spi::run("CREATE TABLE test_avg (d pgprob.dist)")?;
        Spi::run("INSERT INTO test_avg VALUES (pgprob.literal(10)), (pgprob.literal(20)), (pgprob.literal(30))")?;
        let result = Spi::get_one::<f64>("SELECT pgprob.sample(pgprob.avg(d)) FROM test_avg");
        assert_eq!(result.unwrap().unwrap(), 20.0);
        Ok(())
    }

    #[pg_test]
    fn test_avg_aggregate_with_null() -> Result<(), spi::Error> {
        Spi::run("CREATE TABLE test_avg_null (d pgprob.dist)")?;
        Spi::run(
            "INSERT INTO test_avg_null VALUES (pgprob.literal(10)), (NULL), (pgprob.literal(30))",
        )?;
        let result = Spi::get_one::<f64>("SELECT pgprob.sample(pgprob.avg(d)) FROM test_avg_null");
        assert_eq!(result.unwrap().unwrap(), 20.0);
        Ok(())
    }

    #[pg_test]
    fn test_if_above_true() {
        let result = Spi::get_one::<f64>(
            "SELECT pgprob.sample(pgprob.if_above(pgprob.literal(100), 50.0, pgprob.literal(1), pgprob.literal(0)))",
        );
        assert_eq!(result.unwrap().unwrap(), 1.0);
    }

    #[pg_test]
    fn test_if_above_false() {
        let result = Spi::get_one::<f64>(
            "SELECT pgprob.sample(pgprob.if_above(pgprob.literal(10), 50.0, pgprob.literal(1), pgprob.literal(0)))",
        );
        assert_eq!(result.unwrap().unwrap(), 0.0);
    }

    #[pg_test]
    fn test_if_below_true() {
        let result = Spi::get_one::<f64>(
            "SELECT pgprob.sample(pgprob.if_below(pgprob.literal(10), 50.0, pgprob.literal(1), pgprob.literal(0)))",
        );
        assert_eq!(result.unwrap().unwrap(), 1.0);
    }

    #[pg_test]
    fn test_if_then_always_true() {
        let result = Spi::get_one::<f64>(
            "SELECT pgprob.sample(pgprob.if_then(1.0, pgprob.literal(42), pgprob.literal(0)))",
        );
        assert_eq!(result.unwrap().unwrap(), 42.0);
    }

    #[pg_test]
    fn test_if_then_always_false() {
        let result = Spi::get_one::<f64>(
            "SELECT pgprob.sample(pgprob.if_then(0.0, pgprob.literal(42), pgprob.literal(0)))",
        );
        assert_eq!(result.unwrap().unwrap(), 0.0);
    }

    #[pg_test]
    fn test_if_then_probabilistic() {
        // 50% chance → mean should be ~0.5
        let result = Spi::get_one::<f64>(
            "SELECT pgprob.mean(pgprob.if_then(0.5, pgprob.literal(1), pgprob.literal(0)), 10000, 42)",
        );
        let m = result.unwrap().unwrap();
        assert!((m - 0.5).abs() < 0.05, "mean was {}", m);
    }

    #[pg_test]
    fn test_inputs_shows_an_input_written_twice() -> Result<(), spi::Error> {
        Spi::run("SET LOCAL search_path TO pgprob, public")?;
        // units written twice without shared: two draws per run
        let (kind, draws) = Spi::get_two::<String, i32>(
            "SELECT kind, draws FROM pgprob.inputs(
                 poisson(1000) * normal(20, 2) - poisson(1000) * normal(12, 1))
             LIMIT 1",
        )?;
        assert_eq!((kind.as_deref(), draws), (Some("poisson"), Some(2)));
        // shared: one draw, wherever it appears
        let row = Spi::get_three::<String, i32, i32>(
            "WITH v AS (SELECT shared('units', poisson(1000)) AS u)
             SELECT shared_id, uses, draws FROM v,
                    pgprob.inputs(u * normal(20, 2) - u * normal(12, 1))
             WHERE kind = 'poisson'",
        )?;
        assert_eq!(row, (Some("units".to_string()), Some(2), Some(1)));
        let lambda = Spi::get_one::<f64>(
            "SELECT (params->>'lambda')::float8 FROM pgprob.inputs(poisson(7))",
        )?;
        assert_eq!(lambda, Some(7.0));
        Ok(())
    }

    #[pg_test]
    fn test_inputs_of_a_literal_is_empty() -> Result<(), spi::Error> {
        let n = Spi::get_one::<i64>("SELECT count(*) FROM pgprob.inputs(pgprob.literal(3))")?;
        assert_eq!(n, Some(0));
        Ok(())
    }

    #[pg_test]
    fn test_inputs_names_correlated_elements() -> Result<(), spi::Error> {
        let names = Spi::get_one::<String>(
            "SELECT string_agg(i.correlated, ',' ORDER BY i.correlated)
             FROM (SELECT pgprob.correlate('d', ARRAY[pgprob.normal(0, 1), pgprob.uniform(0, 1)],
                                           ARRAY[1, 0.3, 0.3, 1]) AS c) s,
                  pgprob.inputs(pgprob.dist_add(c[1], c[2])) i",
        )?;
        assert_eq!(names.as_deref(), Some("d[1],d[2]"));
        Ok(())
    }
}
