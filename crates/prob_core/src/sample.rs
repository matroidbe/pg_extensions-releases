//! Monte Carlo sampling and summarization.

use crate::dist::{Dist, DistParams, DistType};
use crate::error::ProbError;
use rand::prelude::*;
use rand::Rng;
use rand::SeedableRng;
use rand_distr::{Beta, Exp, LogNormal, Normal, Poisson, StandardNormal, Triangular, Uniform};
use serde_json::json;
use std::collections::{HashMap, HashSet};

/// Create an RNG from an optional seed
pub fn make_rng(seed: Option<i64>) -> Box<dyn RngCore> {
    match seed {
        Some(s) => Box::new(rand::rngs::StdRng::seed_from_u64(s as u64)),
        None => Box::new(rand::thread_rng()),
    }
}

/// Sample a single value from a distribution
pub fn sample(dist: &Dist, seed: Option<i64>) -> f64 {
    let mut rng = make_rng(seed);
    let mut sampler = Sampler::new(dist);
    sampler.draw(&mut *rng)
}

/// Recursive sampling over the distribution / expression tree.
///
/// Unsupported (type, params) combinations return NaN — the pgrx wrapper adds
/// a `pgrx::warning!` on top of this for the SQL surface.
///
/// One call is one run: a `Shared` input is drawn once in it, wherever it
/// appears in the tree.
pub fn sample_dist(dist: &Dist, rng: &mut dyn RngCore) -> f64 {
    Sampler::new(dist).draw(rng)
}

/// Draws runs of one tree, or of several trees together (`try_joint`).
/// Remembers, per run, the draws of the `Shared` inputs that appear more than
/// once (in any of the trees), and the normals of each correlated group.
pub struct Sampler<'a> {
    roots: Vec<&'a Dist>,
    ctx: Ctx<'a>,
}

struct Ctx<'a> {
    repeated: HashSet<&'a str>,
    run: HashMap<&'a str, f64>,
    groups: HashMap<&'a str, Group<'a>>,
}

/// A correlated group: its matrix, Cholesky factor and this run's normals
struct Group<'a> {
    corr: &'a [f64],
    chol: Vec<f64>,
    z: Vec<f64>,
    w: Vec<f64>,
    drawn: bool,
    /// Defined twice with different matrices: its elements draw NaN
    poisoned: bool,
}

impl<'a> Sampler<'a> {
    /// A sampler for one tree. A malformed correlated group draws NaN; use
    /// `try_new` to get the error instead.
    pub fn new(dist: &'a Dist) -> Self {
        Self::build(vec![dist]).0
    }

    /// A sampler for one tree, or the error of a malformed correlated group
    pub fn try_new(dist: &'a Dist) -> Result<Self, ProbError> {
        Self::try_joint(&[dist])
    }

    /// A sampler that draws all `roots` in the same run: a shared input or a
    /// correlated group used by several of them is drawn once per run.
    pub fn try_joint(roots: &[&'a Dist]) -> Result<Self, ProbError> {
        match Self::build(roots.to_vec()) {
            (s, None) => Ok(s),
            (_, Some(e)) => Err(e),
        }
    }

    fn build(roots: Vec<&'a Dist>) -> (Self, Option<ProbError>) {
        let mut seen: HashSet<&'a str> = HashSet::new();
        let mut repeated = HashSet::new();
        let mut groups: HashMap<&'a str, Group<'a>> = HashMap::new();
        let mut error = None;
        let mut stack = roots.clone();
        while let Some(d) = stack.pop() {
            match &d.params {
                DistParams::Shared { id, dist } => {
                    if !seen.insert(id.as_str()) {
                        repeated.insert(id.as_str());
                    }
                    stack.push(dist);
                }
                DistParams::Correlated {
                    group,
                    index,
                    corr,
                    marginal,
                } => {
                    stack.push(marginal);
                    let g = groups
                        .entry(group.as_str())
                        .or_insert_with(|| new_group(corr));
                    let k = g.w.len();
                    let problem = if g.chol.is_empty() {
                        Some("its matrix is not a positive definite correlation matrix")
                    } else if g.corr != corr.as_slice() {
                        Some("is defined twice with different matrices")
                    } else if *index >= k {
                        Some("has an element index past its matrix")
                    } else {
                        None
                    };
                    if let Some(p) = problem {
                        g.poisoned = true;
                        error.get_or_insert_with(|| {
                            ProbError::new(format!("correlated group \"{group}\" {p}"))
                        });
                    }
                }
                DistParams::BinaryOp { left, right } => {
                    stack.push(left);
                    stack.push(right);
                }
                DistParams::ScalarOp { dist, .. } => stack.push(dist),
                DistParams::UnaryOp { operand } => stack.push(operand),
                DistParams::Conditional {
                    test,
                    then_dist,
                    else_dist,
                    ..
                } => {
                    stack.push(test);
                    stack.push(then_dist);
                    stack.push(else_dist);
                }
                DistParams::ProbBranch {
                    then_dist,
                    else_dist,
                    ..
                } => {
                    stack.push(then_dist);
                    stack.push(else_dist);
                }
                DistParams::Terms { terms } => stack.extend(terms.iter()),
                _ => {}
            }
        }
        let sampler = Sampler {
            roots,
            ctx: Ctx {
                repeated,
                run: HashMap::new(),
                groups,
            },
        };
        (sampler, error)
    }

    fn start_run(&mut self) {
        self.ctx.run.clear();
        for g in self.ctx.groups.values_mut() {
            g.drawn = false;
        }
    }

    /// One run of each term of the first tree if it is a `Sum`, into `out`;
    /// a tree that is no `Sum` is one term. The terms share the run: an input
    /// in two of them has one draw, and so does a correlated group.
    pub fn draw_terms(&mut self, rng: &mut dyn RngCore, out: &mut Vec<f64>) {
        self.start_run();
        out.clear();
        let Some(root) = self.roots.first().copied() else {
            return;
        };
        match (&root.dist_type, &root.params) {
            (DistType::Sum, DistParams::Terms { terms }) => {
                for term in terms {
                    out.push(draw(term, rng, &mut self.ctx));
                }
            }
            _ => out.push(draw(root, rng, &mut self.ctx)),
        }
    }

    /// One run of the first tree
    pub fn draw(&mut self, rng: &mut dyn RngCore) -> f64 {
        self.start_run();
        match self.roots.first() {
            Some(root) => draw(root, rng, &mut self.ctx),
            None => f64::NAN,
        }
    }

    /// One run of every tree, in order, into `out`
    pub fn draw_joint(&mut self, rng: &mut dyn RngCore, out: &mut Vec<f64>) {
        self.start_run();
        out.clear();
        for root in &self.roots {
            out.push(draw(root, rng, &mut self.ctx));
        }
    }
}

fn new_group(corr: &[f64]) -> Group<'_> {
    let k = (corr.len() as f64).sqrt().round() as usize;
    let chol = if k * k == corr.len() {
        crate::copula::cholesky(corr, k).unwrap_or_default()
    } else {
        Vec::new()
    };
    Group {
        corr,
        chol,
        z: vec![0.0; k],
        w: vec![0.0; k],
        drawn: false,
        poisoned: false,
    }
}

/// Beta shape (α, β) of PERT(min, mode, max, λ); needs min < max
pub(crate) fn pert_shape(min: f64, mode: f64, max: f64, lambda: f64) -> (f64, f64) {
    let range = max - min;
    (
        1.0 + lambda * (mode - min) / range,
        1.0 + lambda * (max - mode) / range,
    )
}

fn draw<'a>(dist: &'a Dist, rng: &mut dyn RngCore, ctx: &mut Ctx<'a>) -> f64 {
    match (&dist.dist_type, &dist.params) {
        // Literal: return the value
        (DistType::Literal, DistParams::Literal { value }) => *value,

        // Normal distribution
        (DistType::Normal, DistParams::Normal { mu, sigma }) => {
            if *sigma == 0.0 {
                *mu
            } else {
                let normal = Normal::new(*mu, *sigma).expect("invalid normal params");
                normal.sample(rng)
            }
        }

        // Uniform distribution
        (DistType::Uniform, DistParams::Uniform { min, max }) => {
            if min == max {
                *min
            } else {
                let uniform = Uniform::new(*min, *max);
                uniform.sample(rng)
            }
        }

        // Triangular distribution
        (DistType::Triangular, DistParams::Triangular { min, mode, max }) => {
            if min == max {
                *min
            } else {
                let tri = Triangular::new(*min, *max, *mode).expect("invalid triangular params");
                tri.sample(rng)
            }
        }

        // Beta distribution scaled to [min, max]
        (
            DistType::Beta,
            DistParams::Beta {
                alpha,
                beta,
                min,
                max,
            },
        ) => {
            let b = Beta::new(*alpha, *beta).expect("invalid beta params");
            let sample = b.sample(rng);
            min + sample * (max - min)
        }

        // Log-normal distribution
        (DistType::LogNormal, DistParams::LogNormal { mu, sigma }) => {
            if *sigma == 0.0 {
                mu.exp()
            } else {
                let ln = LogNormal::new(*mu, *sigma).expect("invalid lognormal params");
                ln.sample(rng)
            }
        }

        // PERT distribution (modified beta)
        (
            DistType::Pert,
            DistParams::Pert {
                min,
                mode,
                max,
                lambda,
            },
        ) => {
            if min == max {
                *min
            } else {
                // PERT is Beta(alpha, beta) on [min, max] with
                //   alpha = 1 + lambda (mode - min) / (max - min)
                //   beta  = 1 + lambda (max - mode) / (max - min)
                // (mean (min + lambda mode + max) / (lambda + 2)). The form derived
                // from the mean divides 0 by 0 when the mode is the midpoint.
                let range = max - min;
                let (alpha, beta_param) = pert_shape(*min, *mode, *max, *lambda);
                let b =
                    Beta::new(alpha, beta_param).unwrap_or_else(|_| Beta::new(1.0, 1.0).unwrap());
                let sample = b.sample(rng);
                min + sample * range
            }
        }

        // Poisson distribution
        (DistType::Poisson, DistParams::Poisson { lambda }) => {
            let pois = Poisson::new(*lambda).expect("invalid poisson params");
            pois.sample(rng)
        }

        // Exponential distribution
        (DistType::Exponential, DistParams::Exponential { lambda }) => {
            let exp = Exp::new(*lambda).expect("invalid exponential params");
            exp.sample(rng)
        }

        // Binary operations
        (DistType::Add, DistParams::BinaryOp { left, right }) => {
            draw(left, rng, ctx) + draw(right, rng, ctx)
        }
        (DistType::Add, DistParams::ScalarOp { dist, scalar }) => draw(dist, rng, ctx) + scalar,

        (DistType::Sub, DistParams::BinaryOp { left, right }) => {
            draw(left, rng, ctx) - draw(right, rng, ctx)
        }
        (DistType::Sub, DistParams::ScalarOp { dist, scalar }) => draw(dist, rng, ctx) - scalar,

        (DistType::Mul, DistParams::BinaryOp { left, right }) => {
            draw(left, rng, ctx) * draw(right, rng, ctx)
        }
        (DistType::Mul, DistParams::ScalarOp { dist, scalar }) => draw(dist, rng, ctx) * scalar,

        (DistType::Div, DistParams::BinaryOp { left, right }) => {
            let r = draw(right, rng, ctx);
            if r == 0.0 {
                f64::NAN
            } else {
                draw(left, rng, ctx) / r
            }
        }
        (DistType::Div, DistParams::ScalarOp { dist, scalar }) => {
            if *scalar == 0.0 {
                f64::NAN
            } else {
                draw(dist, rng, ctx) / scalar
            }
        }

        // Unary operations
        (DistType::Neg, DistParams::UnaryOp { operand }) => -draw(operand, rng, ctx),
        (DistType::Abs, DistParams::UnaryOp { operand }) => draw(operand, rng, ctx).abs(),
        (DistType::Sqrt, DistParams::UnaryOp { operand }) => {
            let v = draw(operand, rng, ctx);
            if v < 0.0 {
                f64::NAN
            } else {
                v.sqrt()
            }
        }
        (DistType::Exp, DistParams::UnaryOp { operand }) => draw(operand, rng, ctx).exp(),
        (DistType::Ln, DistParams::UnaryOp { operand }) => {
            let v = draw(operand, rng, ctx);
            if v <= 0.0 {
                f64::NAN
            } else {
                v.ln()
            }
        }

        // Min/Max operations
        (DistType::Min, DistParams::BinaryOp { left, right }) => {
            let l = draw(left, rng, ctx);
            let r = draw(right, rng, ctx);
            l.min(r)
        }
        (DistType::Max, DistParams::BinaryOp { left, right }) => {
            let l = draw(left, rng, ctx);
            let r = draw(right, rng, ctx);
            l.max(r)
        }

        // Conditional operations
        (
            DistType::IfAbove,
            DistParams::Conditional {
                test,
                threshold,
                then_dist,
                else_dist,
            },
        ) => {
            let test_val = draw(test, rng, ctx);
            if test_val > *threshold {
                draw(then_dist, rng, ctx)
            } else {
                draw(else_dist, rng, ctx)
            }
        }
        (
            DistType::IfBelow,
            DistParams::Conditional {
                test,
                threshold,
                then_dist,
                else_dist,
            },
        ) => {
            let test_val = draw(test, rng, ctx);
            if test_val < *threshold {
                draw(then_dist, rng, ctx)
            } else {
                draw(else_dist, rng, ctx)
            }
        }
        (
            DistType::IfThen,
            DistParams::ProbBranch {
                probability,
                then_dist,
                else_dist,
            },
        ) => {
            let u: f64 = rng.gen();
            if u < *probability {
                draw(then_dist, rng, ctx)
            } else {
                draw(else_dist, rng, ctx)
            }
        }

        // n-ary nodes
        (DistType::Sum, DistParams::Terms { terms }) => {
            terms.iter().map(|t| draw(t, rng, ctx)).sum()
        }
        (DistType::Min, DistParams::Terms { terms }) => terms
            .iter()
            .map(|t| draw(t, rng, ctx))
            .fold(f64::INFINITY, f64::min),
        (DistType::Max, DistParams::Terms { terms }) => terms
            .iter()
            .map(|t| draw(t, rng, ctx))
            .fold(f64::NEG_INFINITY, f64::max),

        // One draw per run
        (DistType::Shared, DistParams::Shared { id, dist }) => {
            if !ctx.repeated.contains(id.as_str()) {
                draw(dist, rng, ctx)
            } else if let Some(v) = ctx.run.get(id.as_str()) {
                *v
            } else {
                let v = draw(dist, rng, ctx);
                ctx.run.insert(id.as_str(), v);
                v
            }
        }

        // Element of a correlated group: the group's normals once per run
        (
            DistType::Correlated,
            DistParams::Correlated {
                group,
                index,
                marginal,
                ..
            },
        ) => {
            let Some(g) = ctx.groups.get_mut(group.as_str()) else {
                return f64::NAN;
            };
            if g.poisoned || *index >= g.w.len() {
                return f64::NAN;
            }
            if !g.drawn {
                let k = g.w.len();
                for z in g.z.iter_mut() {
                    *z = rng.sample(StandardNormal);
                }
                for row in 0..k {
                    g.w[row] = (0..=row).map(|c| g.chol[row * k + c] * g.z[c]).sum();
                }
                g.drawn = true;
            }
            crate::copula::marginal_at(marginal, g.w[*index])
        }

        // Fallback: unsupported combination
        _ => f64::NAN,
    }
}

/// Sample multiple values from a distribution
pub fn samples(dist: &Dist, n: i32, seed: Option<i64>) -> Vec<f64> {
    if n <= 0 {
        return vec![];
    }

    let mut rng = make_rng(seed);
    let mut sampler = Sampler::new(dist);
    (0..n).map(|_| sampler.draw(&mut *rng)).collect()
}

/// n runs of several trees drawn together: one `Vec` per run, one value per
/// tree. Shared inputs and correlated groups are drawn once per run.
pub fn samples_joint(
    dists: &[Dist],
    n: i32,
    seed: Option<i64>,
) -> Result<Vec<Vec<f64>>, ProbError> {
    check_n(n)?;
    let roots: Vec<&Dist> = dists.iter().collect();
    let mut sampler = Sampler::try_joint(&roots)?;
    let mut rng = make_rng(seed);
    let mut out = Vec::with_capacity(n as usize);
    for _ in 0..n {
        let mut run = Vec::with_capacity(dists.len());
        sampler.draw_joint(&mut *rng, &mut run);
        out.push(run);
    }
    Ok(out)
}

fn check_n(n: i32) -> Result<(), ProbError> {
    if n <= 0 {
        Err(ProbError::new("n must be positive"))
    } else {
        Ok(())
    }
}

/// n runs with the undefined (NaN) ones left out, and how many those were
fn defined_runs(dist: &Dist, n: i32, seed: Option<i64>) -> Result<(Vec<f64>, usize), ProbError> {
    check_n(n)?;
    let mut sampler = Sampler::try_new(dist)?;
    let mut rng = make_rng(seed);
    let mut xs = Vec::with_capacity(n as usize);
    let mut nan = 0;
    for _ in 0..n {
        let v = sampler.draw(&mut *rng);
        if v.is_nan() {
            nan += 1;
        } else {
            xs.push(v);
        }
    }
    Ok((xs, nan))
}

/// Value at quantile p of sorted values (nearest rank); NaN if empty
fn quantile_sorted(sorted: &[f64], p: f64) -> f64 {
    if sorted.is_empty() {
        return f64::NAN;
    }
    let idx = (p * (sorted.len() - 1) as f64).round() as usize;
    sorted[idx.min(sorted.len() - 1)]
}

fn mean_of(xs: &[f64]) -> f64 {
    xs.iter().sum::<f64>() / xs.len() as f64
}

fn variance_of(xs: &[f64]) -> f64 {
    let m = mean_of(xs);
    xs.iter().map(|x| (x - m).powi(2)).sum::<f64>() / xs.len() as f64
}

/// Compute summary statistics for a distribution via Monte Carlo sampling.
/// Returns `{mean, std, min, max, p5, p10, p25, p50, p75, p90, p95, n, nan}`:
/// the statistics leave out undefined (NaN) runs, `nan` counts them.
pub fn summarize(dist: &Dist, n: i32, seed: Option<i64>) -> Result<serde_json::Value, ProbError> {
    let (mut xs, nan) = defined_runs(dist, n, seed)?;
    xs.sort_by(f64::total_cmp);

    Ok(json!({
        "mean": mean_of(&xs),
        "std": variance_of(&xs).sqrt(),
        "min": xs.first().copied().unwrap_or(f64::NAN),
        "max": xs.last().copied().unwrap_or(f64::NAN),
        "p5": quantile_sorted(&xs, 0.05),
        "p10": quantile_sorted(&xs, 0.10),
        "p25": quantile_sorted(&xs, 0.25),
        "p50": quantile_sorted(&xs, 0.50),
        "p75": quantile_sorted(&xs, 0.75),
        "p90": quantile_sorted(&xs, 0.90),
        "p95": quantile_sorted(&xs, 0.95),
        "n": n,
        "nan": nan
    }))
}

/// Fraction of the defined runs for which `pred` holds
fn fraction(
    dist: &Dist,
    n: i32,
    seed: Option<i64>,
    pred: impl Fn(f64) -> bool,
) -> Result<f64, ProbError> {
    let (xs, _) = defined_runs(dist, n, seed)?;
    Ok(xs.iter().filter(|v| pred(**v)).count() as f64 / xs.len() as f64)
}

/// Probability that the distribution is below a threshold (among defined runs)
pub fn prob_below(
    dist: &Dist,
    threshold: f64,
    n: i32,
    seed: Option<i64>,
) -> Result<f64, ProbError> {
    fraction(dist, n, seed, |v| v < threshold)
}

/// Probability that the distribution is above a threshold (among defined runs)
pub fn prob_above(
    dist: &Dist,
    threshold: f64,
    n: i32,
    seed: Option<i64>,
) -> Result<f64, ProbError> {
    fraction(dist, n, seed, |v| v > threshold)
}

/// Probability that the distribution is between two thresholds (inclusive)
pub fn prob_between(
    dist: &Dist,
    lower: f64,
    upper: f64,
    n: i32,
    seed: Option<i64>,
) -> Result<f64, ProbError> {
    if lower > upper {
        return Err(ProbError::new("lower must be <= upper"));
    }
    fraction(dist, n, seed, |v| v >= lower && v <= upper)
}

/// Mean of a distribution via sampling (literals short-circuit). NaN when
/// `n` is not positive, no run is defined or the tree is malformed.
pub fn mean(dist: &Dist, n: i32, seed: Option<i64>) -> f64 {
    if let Some(v) = dist.as_literal() {
        return v;
    }
    match defined_runs(dist, n, seed) {
        Ok((xs, _)) => mean_of(&xs),
        Err(_) => f64::NAN,
    }
}

/// A specific percentile of a distribution (p in [0, 1])
pub fn percentile(dist: &Dist, p: f64, n: i32, seed: Option<i64>) -> Result<f64, ProbError> {
    if !(0.0..=1.0).contains(&p) {
        return Err(ProbError::new("percentile must be between 0 and 1"));
    }
    if let Some(v) = dist.as_literal() {
        return Ok(v);
    }
    let (mut xs, _) = defined_runs(dist, n, seed)?;
    xs.sort_by(f64::total_cmp);
    Ok(quantile_sorted(&xs, p))
}

/// Variance of a distribution via Monte Carlo sampling
pub fn variance(dist: &Dist, n: i32, seed: Option<i64>) -> Result<f64, ProbError> {
    check_n(n)?;
    if dist.as_literal().is_some() {
        return Ok(0.0);
    }
    let (xs, _) = defined_runs(dist, n, seed)?;
    Ok(variance_of(&xs))
}

/// Standard deviation of a distribution via Monte Carlo sampling
pub fn stddev(dist: &Dist, n: i32, seed: Option<i64>) -> Result<f64, ProbError> {
    variance(dist, n, seed).map(|v| v.sqrt())
}

/// Running means and centred co-moments of two dists drawn together
struct CoMoments {
    count: f64,
    m2_1: f64,
    m2_2: f64,
    c12: f64,
}

fn co_moments(
    dist1: &Dist,
    dist2: &Dist,
    n: i32,
    seed: Option<i64>,
) -> Result<CoMoments, ProbError> {
    check_n(n)?;
    let mut sampler = Sampler::try_joint(&[dist1, dist2])?;
    let mut rng = make_rng(seed);
    let mut run = Vec::with_capacity(2);
    let (mut count, mut mean1, mut mean2) = (0.0, 0.0, 0.0);
    let (mut m2_1, mut m2_2, mut c12) = (0.0, 0.0, 0.0);
    for _ in 0..n {
        sampler.draw_joint(&mut *rng, &mut run);
        let (x, y) = (run[0], run[1]);
        if x.is_nan() || y.is_nan() {
            continue;
        }
        count += 1.0;
        let dx = x - mean1;
        mean1 += dx / count;
        let dy = y - mean2;
        mean2 += dy / count;
        m2_1 += dx * (x - mean1);
        m2_2 += dy * (y - mean2);
        c12 += dx * (y - mean2);
    }
    Ok(CoMoments {
        count,
        m2_1,
        m2_2,
        c12,
    })
}

/// Covariance of two distributions, drawn in the same runs: a shared input
/// or a correlated group used by both is one draw per run. Undefined runs
/// are left out.
pub fn covariance(dist1: &Dist, dist2: &Dist, n: i32, seed: Option<i64>) -> Result<f64, ProbError> {
    let m = co_moments(dist1, dist2, n, seed)?;
    Ok(m.c12 / m.count)
}

/// Pearson correlation of two distributions, drawn in the same runs (see
/// `covariance`). 0 when either is constant.
pub fn correlation(
    dist1: &Dist,
    dist2: &Dist,
    n: i32,
    seed: Option<i64>,
) -> Result<f64, ProbError> {
    let m = co_moments(dist1, dist2, n, seed)?;
    if m.count == 0.0 {
        return Ok(f64::NAN);
    }
    let denom = (m.m2_1 * m.m2_2).sqrt();
    if denom == 0.0 {
        Ok(0.0)
    } else {
        Ok(m.c12 / denom)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::constructors::{literal, normal, uniform};

    /// Mean and standard deviation of n seeded samples.
    fn moments(d: &Dist, n: usize) -> (f64, f64, Vec<f64>) {
        let mut rng = rand::rngs::StdRng::seed_from_u64(11);
        let xs: Vec<f64> = (0..n).map(|_| sample_dist(d, &mut rng)).collect();
        let mean = xs.iter().sum::<f64>() / n as f64;
        let var = xs.iter().map(|x| (x - mean).powi(2)).sum::<f64>() / n as f64;
        (mean, var.sqrt(), xs)
    }

    #[test]
    fn test_pert_symmetric_is_beta_3_3() {
        // PERT(20, 30, 40), lambda 4: Beta(3, 3) on [20, 40], mean 30,
        // sd 20 * sqrt(9 / (36 * 7)) = 3.78, bell-shaped (no mass at the ends)
        let d = crate::constructors::pert(20.0, 30.0, 40.0, 4.0).unwrap();
        let (mean, sd, xs) = moments(&d, 20_000);
        assert!((mean - 30.0).abs() < 0.1, "mean {mean}");
        assert!((sd - 3.780).abs() < 0.05, "sd {sd}");
        let tails = xs.iter().filter(|x| **x < 21.0 || **x > 39.0).count();
        assert!(tails < 20_000 / 100, "{tails} samples within 1 of the ends");
    }

    #[test]
    fn test_pert_skewed_matches_the_standard_parameters() {
        // PERT(0, 2, 10): alpha = 1 + 4 * 0.2 = 1.8, beta = 1 + 4 * 0.8 = 4.2,
        // mean (0 + 4 * 2 + 10) / 6 = 3, sd 10 * sqrt(1.8 * 4.2 / (36 * 7)) = 1.732
        let d = crate::constructors::pert(0.0, 2.0, 10.0, 4.0).unwrap();
        let (mean, sd, _) = moments(&d, 20_000);
        assert!((mean - 3.0).abs() < 0.05, "mean {mean}");
        assert!((sd - 1.732).abs() < 0.03, "sd {sd}");
    }

    #[test]
    fn test_pert_mode_at_an_end() {
        // PERT(0, 0, 1): Beta(1, 5), mean 1/6
        let d = crate::constructors::pert(0.0, 0.0, 1.0, 4.0).unwrap();
        let (mean, _, _) = moments(&d, 20_000);
        assert!((mean - 1.0 / 6.0).abs() < 0.01, "mean {mean}");
    }

    #[test]
    fn test_sample_dist_literal() {
        let d = literal(42.0);
        let mut rng = rand::thread_rng();
        assert_eq!(sample_dist(&d, &mut rng), 42.0);
    }

    #[test]
    fn test_sample_dist_normal_reproducible() {
        let d = normal(100.0, 10.0).unwrap();
        let mut rng1 = rand::rngs::StdRng::seed_from_u64(42);
        let mut rng2 = rand::rngs::StdRng::seed_from_u64(42);

        let s1 = sample_dist(&d, &mut rng1);
        let s2 = sample_dist(&d, &mut rng2);
        assert_eq!(s1, s2);
    }

    #[test]
    fn test_seeded_sample_matches_seeded_rng() {
        let d = normal(100.0, 10.0).unwrap();
        let mut rng = rand::rngs::StdRng::seed_from_u64(7);
        assert_eq!(sample(&d, Some(7)), sample_dist(&d, &mut rng));
    }

    #[test]
    fn test_sample_dist_uniform_range() {
        let d = uniform(10.0, 20.0).unwrap();
        let mut rng = rand::thread_rng();

        for _ in 0..100 {
            let s = sample_dist(&d, &mut rng);
            assert!((10.0..20.0).contains(&s));
        }
    }

    #[test]
    fn test_samples_len_and_empty() {
        let d = normal(0.0, 1.0).unwrap();
        assert_eq!(samples(&d, 5, Some(1)).len(), 5);
        assert!(samples(&d, 0, Some(1)).is_empty());
        assert!(samples(&d, -3, Some(1)).is_empty());
    }

    #[test]
    fn test_summarize_normal() {
        let d = normal(100.0, 10.0).unwrap();
        let s = summarize(&d, 10000, Some(42)).unwrap();
        let mean = s["mean"].as_f64().unwrap();
        let std = s["std"].as_f64().unwrap();
        assert!((mean - 100.0).abs() < 1.0, "mean was {}", mean);
        assert!((std - 10.0).abs() < 1.0, "std was {}", std);
    }

    #[test]
    fn test_summarize_literal() {
        let s = summarize(&literal(42.0), 1000, None).unwrap();
        assert_eq!(s["mean"].as_f64().unwrap(), 42.0);
        assert_eq!(s["p50"].as_f64().unwrap(), 42.0);
    }

    #[test]
    fn test_summarize_rejects_nonpositive_n() {
        assert!(summarize(&literal(1.0), 0, None).is_err());
    }

    #[test]
    fn test_prob_below_above() {
        let d = normal(0.0, 1.0).unwrap();
        let below = prob_below(&d, 0.0, 20000, Some(42)).unwrap();
        assert!((below - 0.5).abs() < 0.02, "prob_below was {}", below);
        let above = prob_above(&d, 0.0, 20000, Some(42)).unwrap();
        assert!((above - 0.5).abs() < 0.02, "prob_above was {}", above);
    }

    #[test]
    fn test_prob_between_validation() {
        let d = literal(5.0);
        assert!(prob_between(&d, 10.0, 0.0, 100, None).is_err());
        assert_eq!(prob_between(&d, 0.0, 10.0, 100, None).unwrap(), 1.0);
    }

    #[test]
    fn test_mean_literal_short_circuit() {
        assert_eq!(mean(&literal(42.0), 10, None), 42.0);
    }

    #[test]
    fn test_percentile_validation_and_literal() {
        let d = literal(7.0);
        assert!(percentile(&d, 1.5, 100, None).is_err());
        assert_eq!(percentile(&d, 0.9, 100, None).unwrap(), 7.0);
    }

    #[test]
    fn test_variance_and_stddev_normal() {
        let d = normal(0.0, 10.0).unwrap();
        let var = variance(&d, 100000, Some(42)).unwrap();
        assert!((var - 100.0).abs() < 5.0, "variance was {}", var);
        let std = stddev(&d, 100000, Some(42)).unwrap();
        assert!((std - 10.0).abs() < 1.0, "stddev was {}", std);
    }

    #[test]
    fn test_variance_literal_is_zero() {
        assert_eq!(variance(&literal(42.0), 1000, None).unwrap(), 0.0);
    }

    #[test]
    fn test_correlation_independent_near_zero() {
        let d1 = normal(100.0, 10.0).unwrap();
        let d2 = normal(100.0, 10.0).unwrap();
        let cor = correlation(&d1, &d2, 50000, Some(42)).unwrap();
        assert!(cor.abs() < 0.05, "correlation was {}", cor);
    }

    #[test]
    fn test_covariance_literals_zero() {
        let c = covariance(&literal(5.0), &literal(10.0), 10000, None).unwrap();
        assert_eq!(c, 0.0);
    }

    #[test]
    fn test_expression_tree_sampling() {
        // normal(100, 10) + literal(50) → mean ~150
        let tree = crate::ops::dist_add(normal(100.0, 10.0).unwrap(), literal(50.0));
        let m = mean(&tree, 20000, Some(42));
        assert!((m - 150.0).abs() < 1.0, "mean was {}", m);
    }

    #[test]
    fn test_conditional_sampling() {
        let d = crate::constructors::if_above(literal(100.0), 50.0, literal(1.0), literal(0.0));
        assert_eq!(sample(&d, Some(1)), 1.0);
        let d = crate::constructors::if_below(literal(10.0), 50.0, literal(1.0), literal(0.0));
        assert_eq!(sample(&d, Some(1)), 1.0);
    }

    /// 25% of runs undefined (sqrt of a negative), the rest N(10, 1)
    fn quarter_undefined() -> Dist {
        let bad = crate::ops::dist_sqrt(uniform(-2.0, -1.0).unwrap()).unwrap();
        crate::constructors::if_then(0.25, bad, normal(10.0, 1.0).unwrap()).unwrap()
    }

    #[test]
    fn test_statistics_leave_out_undefined_draws() {
        let d = quarter_undefined();
        let s = summarize(&d, 20_000, Some(3)).unwrap();
        let nan = s["nan"].as_u64().unwrap() as f64;
        assert!((nan / 20_000.0 - 0.25).abs() < 0.02, "nan {nan}");
        assert!((s["mean"].as_f64().unwrap() - 10.0).abs() < 0.05, "{s}");
        assert!((s["std"].as_f64().unwrap() - 1.0).abs() < 0.05, "{s}");
        assert!((s["p50"].as_f64().unwrap() - 10.0).abs() < 0.05, "{s}");
        assert!((s["p5"].as_f64().unwrap() - 8.355).abs() < 0.1, "{s}");
        assert!((s["max"].as_f64().unwrap() - 10.0).abs() < 6.0, "{s}");
        assert_eq!(s["n"].as_i64().unwrap(), 20_000);

        assert!((mean(&d, 20_000, Some(3)) - 10.0).abs() < 0.05);
        assert!((percentile(&d, 0.5, 20_000, Some(3)).unwrap() - 10.0).abs() < 0.05);
        assert!((variance(&d, 20_000, Some(3)).unwrap() - 1.0).abs() < 0.1);
        // P(X > 9) among defined runs: Φ(1) = 0.841
        let above = prob_above(&d, 9.0, 20_000, Some(3)).unwrap();
        assert!((above - 0.841).abs() < 0.02, "{above}");
        let below = prob_below(&d, 9.0, 20_000, Some(3)).unwrap();
        assert!((above + below - 1.0).abs() < 1e-9, "{above} + {below}");
    }

    #[test]
    fn test_summarize_reports_zero_nan_for_a_defined_dist() {
        let s = summarize(&normal(0.0, 1.0).unwrap(), 100, Some(1)).unwrap();
        assert_eq!(s["nan"].as_u64(), Some(0));
    }

    #[test]
    fn test_percentile_rejects_nonpositive_n() {
        assert!(percentile(&normal(0.0, 1.0).unwrap(), 0.5, 0, None).is_err());
    }

    #[test]
    fn test_covariance_sees_a_shared_input_in_both() {
        let x = crate::ops::shared("x", normal(0.0, 10.0).unwrap());
        let y = normal(0.0, 5.0).unwrap();
        let xy = crate::ops::dist_add(x.clone(), y);
        let cov = covariance(&x, &xy, 50_000, Some(5)).unwrap();
        assert!((cov - 100.0).abs() < 4.0, "cov {cov}");
        let cor = correlation(&x, &xy, 50_000, Some(5)).unwrap();
        // 10 / sqrt(125)
        assert!((cor - 0.894).abs() < 0.01, "cor {cor}");
        let same = correlation(&x, &x, 1_000, Some(5)).unwrap();
        assert!((same - 1.0).abs() < 1e-9, "cor {same}");
    }

    #[test]
    fn test_covariance_is_stable_far_from_zero() {
        // Sums of squares lose everything here; a centred update does not
        let x = crate::ops::shared("x", normal(1e9, 1.0).unwrap());
        let cov = covariance(&x, &x, 20_000, Some(2)).unwrap();
        assert!((cov - 1.0).abs() < 0.05, "cov {cov}");
    }

    #[test]
    fn test_covariance_leaves_out_undefined_runs() {
        let d = quarter_undefined();
        let cov = covariance(&d, &normal(0.0, 1.0).unwrap(), 10_000, Some(1)).unwrap();
        assert!(cov.is_finite() && cov.abs() < 0.1, "cov {cov}");
    }

    #[test]
    fn test_samples_joint_draws_shared_inputs_once_per_run() {
        let x = crate::ops::shared("x", normal(0.0, 1.0).unwrap());
        let twice = crate::ops::dist_mul_scalar(x.clone(), 2.0);
        let other = normal(0.0, 1.0).unwrap();
        let runs = samples_joint(&[x, twice, other], 100, Some(4)).unwrap();
        assert_eq!(runs.len(), 100);
        for r in &runs {
            assert_eq!(r.len(), 3);
            assert_eq!(r[1], 2.0 * r[0]);
        }
        assert!(runs.iter().any(|r| r[2] != r[0]));
        assert!(samples_joint(&[], 10, None)
            .unwrap()
            .iter()
            .all(|r| r.is_empty()));
        assert!(samples_joint(&[literal(1.0)], 0, None).is_err());
    }

    #[test]
    fn test_if_then_probabilistic() {
        let d = crate::constructors::if_then(0.5, literal(1.0), literal(0.0)).unwrap();
        let m = mean(&d, 10000, Some(42));
        assert!((m - 0.5).abs() < 0.05, "mean was {}", m);
    }
}
