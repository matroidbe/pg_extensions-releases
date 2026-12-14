//! Correlated inputs: a Gaussian copula over parametric marginals.
//!
//! `correlate(id, dists, corr)` returns one `Correlated` node per input. The
//! sampler draws the group once per run (`w = L z`, L the Cholesky factor of
//! `corr`) and maps element i through its marginal's quantile at Φ(w_i).

use crate::dist::{Dist, DistParams, DistType};
use crate::error::ProbError;
use crate::special::{beta_inc_inv, norm_cdf, poisson_quantile};

/// The inputs `dists` as the correlated group `id`: element i keeps the
/// distribution of `dists[i]`; `corr` (k×k, row-major) is the correlation of
/// the underlying normals.
pub fn correlate(
    id: impl Into<String>,
    dists: Vec<Dist>,
    corr: &[f64],
) -> Result<Vec<Dist>, ProbError> {
    let k = dists.len();
    if k == 0 {
        return Err(ProbError::new("correlate needs at least one distribution"));
    }
    if corr.len() != k * k {
        return Err(ProbError::new(format!(
            "correlations must be a {k}x{k} matrix ({} numbers), got {}",
            k * k,
            corr.len()
        )));
    }
    for i in 0..k {
        if corr[i * k + i] != 1.0 {
            return Err(ProbError::new("correlations must have 1 on the diagonal"));
        }
    }
    if corr.iter().any(|c| !(-1.0..=1.0).contains(c)) {
        return Err(ProbError::new("correlations must be between -1 and 1"));
    }
    for i in 0..k {
        for j in 0..i {
            if (corr[i * k + j] - corr[j * k + i]).abs() > 1e-12 {
                return Err(ProbError::new("correlations must be symmetric"));
            }
        }
    }
    cholesky(corr, k)?;
    for (i, d) in dists.iter().enumerate() {
        if !is_parametric(d) {
            return Err(ProbError::new(format!(
                "correlate: dists[{}] must be a parametric distribution, not an expression",
                i + 1
            )));
        }
    }
    let id = id.into();
    Ok(dists
        .into_iter()
        .enumerate()
        .map(|(index, marginal)| Dist {
            dist_type: DistType::Correlated,
            params: DistParams::Correlated {
                group: id.clone(),
                index,
                corr: corr.to_vec(),
                marginal: Box::new(marginal),
            },
        })
        .collect())
}

fn is_parametric(d: &Dist) -> bool {
    matches!(
        (&d.dist_type, &d.params),
        (DistType::Literal, DistParams::Literal { .. })
            | (DistType::Normal, DistParams::Normal { .. })
            | (DistType::Uniform, DistParams::Uniform { .. })
            | (DistType::Triangular, DistParams::Triangular { .. })
            | (DistType::Beta, DistParams::Beta { .. })
            | (DistType::LogNormal, DistParams::LogNormal { .. })
            | (DistType::Pert, DistParams::Pert { .. })
            | (DistType::Poisson, DistParams::Poisson { .. })
            | (DistType::Exponential, DistParams::Exponential { .. })
    )
}

/// Lower-triangular Cholesky factor (row-major) of a k×k matrix
pub fn cholesky(matrix: &[f64], k: usize) -> Result<Vec<f64>, ProbError> {
    let not_pd = || {
        ProbError::new(
            "correlations must be positive definite (a correlation of 1 or -1 is the same input: use shared)",
        )
    };
    let mut l = vec![0.0; k * k];
    for i in 0..k {
        for j in 0..=i {
            let sum: f64 = (0..j).map(|c| l[i * k + c] * l[j * k + c]).sum();
            if i == j {
                let diag = matrix[i * k + i] - sum;
                // Below ~1e-10 the factor amplifies rounding into nonsense
                if diag.is_nan() || diag <= 1e-10 {
                    return Err(not_pd());
                }
                l[i * k + i] = diag.sqrt();
            } else {
                l[i * k + j] = (matrix[i * k + j] - sum) / l[j * k + j];
            }
        }
    }
    Ok(l)
}

/// Beta(α, β) quantile at Φ(w), taken from the nearer tail for precision
fn beta_at(alpha: f64, beta: f64, w: f64) -> f64 {
    if w > 0.0 {
        1.0 - beta_inc_inv(beta, alpha, norm_cdf(-w))
    } else {
        beta_inc_inv(alpha, beta, norm_cdf(w))
    }
}

/// The marginal's value at the standard-normal draw `w` (quantile at Φ(w))
pub fn marginal_at(marginal: &Dist, w: f64) -> f64 {
    match &marginal.params {
        DistParams::Literal { value } => *value,
        DistParams::Normal { mu, sigma } => mu + sigma * w,
        DistParams::LogNormal { mu, sigma } => (mu + sigma * w).exp(),
        DistParams::Uniform { min, max } => min + norm_cdf(w) * (max - min),
        DistParams::Triangular { min, mode, max } => {
            let range = max - min;
            if range == 0.0 {
                return *min;
            }
            let u = norm_cdf(w);
            if u < (mode - min) / range {
                min + (u * range * (mode - min)).sqrt()
            } else {
                // 1 - u = Φ(-w), exact in the upper tail
                max - (norm_cdf(-w) * range * (max - mode)).sqrt()
            }
        }
        DistParams::Exponential { lambda } => -norm_cdf(-w).ln() / lambda,
        DistParams::Beta {
            alpha,
            beta,
            min,
            max,
        } => min + beta_at(*alpha, *beta, w) * (max - min),
        DistParams::Pert {
            min,
            mode,
            max,
            lambda,
        } => {
            let range = max - min;
            if range == 0.0 {
                return *min;
            }
            let (a, b) = crate::sample::pert_shape(*min, *mode, *max, *lambda);
            min + beta_at(a, b, w) * range
        }
        DistParams::Poisson { lambda } => poisson_quantile(*lambda, norm_cdf(w)),
        _ => f64::NAN,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::constructors::*;
    use crate::ops;
    use crate::sample::{correlation, covariance, samples_joint, summarize, Sampler};

    fn pair(rho: f64, a: Dist, b: Dist) -> (Dist, Dist) {
        let mut v = correlate("g", vec![a, b], &[1.0, rho, rho, 1.0]).unwrap();
        let b = v.pop().unwrap();
        (v.pop().unwrap(), b)
    }

    fn moments(d: &Dist) -> (f64, f64) {
        let s = summarize(d, 40_000, Some(9)).unwrap();
        (s["mean"].as_f64().unwrap(), s["std"].as_f64().unwrap())
    }

    #[test]
    fn test_correlate_builds_one_node_per_input() {
        let v = correlate(
            "g",
            vec![normal(0.0, 1.0).unwrap(), uniform(0.0, 1.0).unwrap()],
            &[1.0, 0.5, 0.5, 1.0],
        )
        .unwrap();
        assert_eq!(v.len(), 2);
        for (i, d) in v.iter().enumerate() {
            assert_eq!(d.dist_type, DistType::Correlated);
            match &d.params {
                DistParams::Correlated {
                    group, index, corr, ..
                } => {
                    assert_eq!(group, "g");
                    assert_eq!(*index, i);
                    assert_eq!(corr.len(), 4);
                }
                other => panic!("{other:?}"),
            }
        }
    }

    #[test]
    fn test_correlate_serde_shape() {
        let v = correlate("g", vec![literal(1.0)], &[1.0]).unwrap();
        assert_eq!(
            serde_json::to_string(&v[0]).unwrap(),
            r#"{"t":"correlated","p":{"Correlated":{"group":"g","index":0,"corr":[1.0],"marginal":{"t":"literal","p":{"Literal":{"value":1.0}}}}}}"#
        );
    }

    #[test]
    fn test_correlate_validates() {
        let n = || normal(0.0, 1.0).unwrap();
        let err =
            |dists: Vec<Dist>, corr: &[f64]| correlate("g", dists, corr).unwrap_err().to_string();
        assert!(err(vec![], &[]).contains("at least one"));
        assert!(err(vec![n(), n()], &[1.0, 0.5, 0.5]).contains("2x2"));
        assert!(err(vec![n(), n()], &[1.0, 0.5, 0.4, 1.0]).contains("symmetric"));
        assert!(err(vec![n(), n()], &[2.0, 0.5, 0.5, 1.0]).contains("diagonal"));
        assert!(err(vec![n(), n()], &[1.0, 1.5, 1.5, 1.0]).contains("between -1 and 1"));
        assert!(err(vec![n(), n()], &[1.0, 1.0, 1.0, 1.0]).contains("positive definite"));
        assert!(err(vec![n(), n()], &[1.0, f64::NAN, f64::NAN, 1.0]).contains("between -1 and 1"));
        let expr = ops::dist_add(n(), n());
        assert!(err(vec![n(), expr], &[1.0, 0.5, 0.5, 1.0]).contains("dists[2]"));
        // 3x3, pairwise fine but jointly impossible
        let m = [1.0, 0.9, -0.9, 0.9, 1.0, 0.9, -0.9, 0.9, 1.0];
        assert!(err(vec![n(), n(), n()], &m).contains("positive definite"));
    }

    #[test]
    fn test_cholesky_reconstructs() {
        let m = [4.0, 2.0, 0.6, 2.0, 2.0, 0.5, 0.6, 0.5, 3.0];
        let l = cholesky(&m, 3).unwrap();
        for i in 0..3 {
            for j in 0..3 {
                let v: f64 = (0..3).map(|k| l[i * 3 + k] * l[j * 3 + k]).sum();
                assert!((v - m[i * 3 + j]).abs() < 1e-12);
            }
            for j in (i + 1)..3 {
                assert_eq!(l[i * 3 + j], 0.0);
            }
        }
    }

    #[test]
    fn test_marginals_are_kept() {
        // (dist, mean, sd) for every parametric kind, correlated with a normal
        let cases: Vec<(Dist, f64, f64)> = vec![
            (normal(100.0, 10.0).unwrap(), 100.0, 10.0),
            (uniform(0.0, 10.0).unwrap(), 5.0, 10.0 / 12f64.sqrt()),
            (
                triangular(0.0, 2.0, 10.0).unwrap(),
                4.0,
                (84f64 / 18.0).sqrt(),
            ),
            (
                beta(2.0, 5.0, 0.0, 1.0).unwrap(),
                2.0 / 7.0,
                (10.0f64 / (49.0 * 8.0)).sqrt(),
            ),
            (
                lognormal(0.0, 0.5).unwrap(),
                (0.125f64).exp(),
                ((0.25f64).exp() - 1.0).sqrt() * (0.125f64).exp(),
            ),
            (pert(0.0, 2.0, 10.0, 4.0).unwrap(), 3.0, 1.732),
            (poisson(4.0).unwrap(), 4.0, 2.0),
            (exponential(0.5).unwrap(), 2.0, 2.0),
            (literal(7.0), 7.0, 0.0),
        ];
        for (d, mean, sd) in cases {
            let (c, _) = pair(0.7, d.clone(), normal(0.0, 1.0).unwrap());
            let (m, s) = moments(&c);
            assert!(
                (m - mean).abs() < 0.02 * sd.max(1.0) + 1e-12,
                "{:?}: mean {m} vs {mean}",
                d.dist_type
            );
            assert!(
                (s - sd).abs() < 0.03 * sd.max(0.1),
                "{:?}: sd {s} vs {sd}",
                d.dist_type
            );
        }
    }

    #[test]
    fn test_correlation_carries_into_arithmetic() {
        let (a, b) = pair(
            0.8,
            normal(100.0, 10.0).unwrap(),
            normal(200.0, 20.0).unwrap(),
        );
        let cor = correlation(&a, &b, 40_000, Some(1)).unwrap();
        assert!((cor - 0.8).abs() < 0.01, "cor {cor}");
        let cov = covariance(&a, &b, 40_000, Some(1)).unwrap();
        assert!((cov - 160.0).abs() < 5.0, "cov {cov}");
        // sd of the total: sqrt(100 + 400 + 2 · 0.8 · 200) = 28.64
        let (_, sd) = moments(&ops::dist_add(a, b));
        assert!((sd - 28.64).abs() < 0.4, "sd {sd}");
    }

    #[test]
    fn test_negative_correlation_on_other_marginals() {
        let (a, b) = pair(-0.6, uniform(0.0, 1.0).unwrap(), exponential(1.0).unwrap());
        let cor = correlation(&a, &b, 40_000, Some(2)).unwrap();
        assert!(cor < -0.45 && cor > -0.65, "cor {cor}");
    }

    #[test]
    fn test_independent_group_is_uncorrelated() {
        let (a, b) = pair(0.0, normal(0.0, 1.0).unwrap(), normal(0.0, 1.0).unwrap());
        let cor = correlation(&a, &b, 40_000, Some(3)).unwrap();
        assert!(cor.abs() < 0.02, "cor {cor}");
    }

    #[test]
    fn test_an_element_used_twice_is_one_draw() {
        let (a, _) = pair(0.5, normal(0.0, 1.0).unwrap(), normal(0.0, 1.0).unwrap());
        let s = summarize(&ops::dist_sub(a.clone(), a), 1_000, Some(1)).unwrap();
        assert_eq!(s["std"].as_f64().unwrap(), 0.0);
    }

    #[test]
    fn test_joint_samples_are_reproducible() {
        let (a, b) = pair(0.5, normal(0.0, 1.0).unwrap(), poisson(3.0).unwrap());
        let r1 = samples_joint(&[a.clone(), b.clone()], 50, Some(8)).unwrap();
        let r2 = samples_joint(&[a, b], 50, Some(8)).unwrap();
        assert_eq!(r1, r2);
    }

    #[test]
    fn test_same_group_with_two_matrices_is_an_error() {
        let (a, _) = pair(0.5, normal(0.0, 1.0).unwrap(), normal(0.0, 1.0).unwrap());
        let (b, _) = pair(0.1, normal(0.0, 1.0).unwrap(), normal(0.0, 1.0).unwrap());
        let total = ops::dist_add(a.clone(), b.clone());
        let e = Sampler::try_new(&total).err().expect("conflict");
        assert!(e.to_string().contains("\"g\""), "{e}");
        assert!(covariance(&a, &b, 10, Some(1)).is_err());
        assert!(summarize(&total, 10, Some(1)).is_err());
    }
}
