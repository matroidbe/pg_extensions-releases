//! Special functions for the copula quantiles: normal CDF, regularized
//! incomplete gamma and beta, and the beta / Poisson quantiles.
//!
//! No external dependency (prob_core also builds for Eidos' embedded mode).

const EPS: f64 = 1e-15;
const TINY: f64 = 1e-300;
const MAX_ITER: usize = 100_000;

/// ln Γ(x) for x > 0 (Lanczos, g = 7, n = 9; ~1e-15 relative)
pub fn ln_gamma(x: f64) -> f64 {
    const C: [f64; 9] = [
        0.999_999_999_999_809_9,
        676.520_368_121_885_1,
        -1_259.139_216_722_402_8,
        771.323_428_777_653_1,
        -176.615_029_162_140_6,
        12.507_343_278_686_905,
        -0.138_571_095_265_720_12,
        9.984_369_578_019_572e-6,
        1.505_632_735_149_311_6e-7,
    ];
    if x < 0.5 {
        // Reflection: Γ(x) Γ(1 - x) = π / sin(πx)
        let pi = std::f64::consts::PI;
        return (pi / (pi * x).sin()).abs().ln() - ln_gamma(1.0 - x);
    }
    let x = x - 1.0;
    let mut a = C[0];
    for (i, c) in C.iter().enumerate().skip(1) {
        a += c / (x + i as f64);
    }
    let t = x + 7.5;
    0.5 * (2.0 * std::f64::consts::PI).ln() + (x + 0.5) * t.ln() - t + a.ln()
}

/// e^{-x} x^a / Γ(a), the common factor of P and Q
fn gamma_prefactor(a: f64, x: f64) -> f64 {
    (-x + a * x.ln() - ln_gamma(a)).exp()
}

/// P(a, x) by its series; converges fast for x < a + 1
fn gamma_series(a: f64, x: f64) -> f64 {
    let mut ap = a;
    let mut del = 1.0 / a;
    let mut sum = del;
    for _ in 0..MAX_ITER {
        ap += 1.0;
        del *= x / ap;
        sum += del;
        if del.abs() < sum.abs() * EPS {
            break;
        }
    }
    sum * gamma_prefactor(a, x)
}

/// Q(a, x) by its continued fraction (modified Lentz); for x >= a + 1
fn gamma_cf(a: f64, x: f64) -> f64 {
    let mut b = x + 1.0 - a;
    let mut c = 1.0 / TINY;
    let mut d = 1.0 / b;
    let mut h = d;
    for i in 1..MAX_ITER {
        let an = -(i as f64) * (i as f64 - a);
        b += 2.0;
        d = an * d + b;
        if d.abs() < TINY {
            d = TINY;
        }
        c = b + an / c;
        if c.abs() < TINY {
            c = TINY;
        }
        d = 1.0 / d;
        let del = d * c;
        h *= del;
        if (del - 1.0).abs() < EPS {
            break;
        }
    }
    gamma_prefactor(a, x) * h
}

/// Regularized lower incomplete gamma P(a, x)
pub fn gamma_p(a: f64, x: f64) -> f64 {
    if x <= 0.0 {
        0.0
    } else if x < a + 1.0 {
        gamma_series(a, x)
    } else {
        1.0 - gamma_cf(a, x)
    }
}

/// Regularized upper incomplete gamma Q(a, x) = 1 - P(a, x)
pub fn gamma_q(a: f64, x: f64) -> f64 {
    if x <= 0.0 {
        1.0
    } else if x < a + 1.0 {
        1.0 - gamma_series(a, x)
    } else {
        gamma_cf(a, x)
    }
}

/// Standard normal CDF Φ(z), relatively accurate in both tails
/// (Φ(z) = ½ erfc(-z/√2), erfc(t) = Q(½, t²))
pub fn norm_cdf(z: f64) -> f64 {
    if z.is_nan() {
        return f64::NAN;
    }
    let t = 0.5 * z * z;
    if z < 0.0 {
        0.5 * gamma_q(0.5, t)
    } else {
        0.5 + 0.5 * gamma_p(0.5, t)
    }
}

/// Continued fraction of the incomplete beta (modified Lentz)
fn beta_cf(a: f64, b: f64, x: f64) -> f64 {
    let qab = a + b;
    let qap = a + 1.0;
    let qam = a - 1.0;
    let mut c = 1.0;
    let mut d = 1.0 - qab * x / qap;
    if d.abs() < TINY {
        d = TINY;
    }
    d = 1.0 / d;
    let mut h = d;
    for m in 1..MAX_ITER {
        let m = m as f64;
        let m2 = 2.0 * m;
        let aa = m * (b - m) * x / ((qam + m2) * (a + m2));
        d = 1.0 + aa * d;
        if d.abs() < TINY {
            d = TINY;
        }
        c = 1.0 + aa / c;
        if c.abs() < TINY {
            c = TINY;
        }
        d = 1.0 / d;
        h *= d * c;
        let aa = -(a + m) * (qab + m) * x / ((a + m2) * (qap + m2));
        d = 1.0 + aa * d;
        if d.abs() < TINY {
            d = TINY;
        }
        c = 1.0 + aa / c;
        if c.abs() < TINY {
            c = TINY;
        }
        d = 1.0 / d;
        let del = d * c;
        h *= del;
        if (del - 1.0).abs() < EPS {
            break;
        }
    }
    h
}

fn ln_beta(a: f64, b: f64) -> f64 {
    ln_gamma(a) + ln_gamma(b) - ln_gamma(a + b)
}

/// Regularized incomplete beta I_x(a, b)
pub fn beta_inc(a: f64, b: f64, x: f64) -> f64 {
    if x <= 0.0 {
        return 0.0;
    }
    if x >= 1.0 {
        return 1.0;
    }
    let front = (a * x.ln() + b * (1.0 - x).ln() - ln_beta(a, b)).exp();
    if x < (a + 1.0) / (a + b + 2.0) {
        front * beta_cf(a, b, x) / a
    } else {
        1.0 - front * beta_cf(b, a, 1.0 - x) / b
    }
}

/// x with I_x(a, b) = p: Newton steps kept inside a bisection bracket
pub fn beta_inc_inv(a: f64, b: f64, p: f64) -> f64 {
    if p.is_nan() {
        return f64::NAN;
    }
    if p <= 0.0 {
        return 0.0;
    }
    if p >= 1.0 {
        return 1.0;
    }
    let lnb = ln_beta(a, b);
    let (mut lo, mut hi) = (0.0_f64, 1.0_f64);
    let mut x = a / (a + b);
    for _ in 0..400 {
        let f = beta_inc(a, b, x) - p;
        if f == 0.0 {
            return x;
        }
        if f < 0.0 {
            lo = x;
        } else {
            hi = x;
        }
        let pdf = ((a - 1.0) * x.ln() + (b - 1.0) * (1.0 - x).ln() - lnb).exp();
        let mut next = x - f / pdf;
        if !next.is_finite() || next <= lo || next >= hi {
            next = 0.5 * (lo + hi);
        }
        if (next - x).abs() <= 1e-15 * x.max(1e-300) || hi - lo <= 1e-300 {
            return next;
        }
        x = next;
    }
    x
}

/// Smallest k >= 0 with P(K <= k) >= p for K ~ Poisson(λ)
/// (P(K <= k) = Q(k + 1, λ); binary search, so large λ stays cheap)
pub fn poisson_quantile(lambda: f64, p: f64) -> f64 {
    if p.is_nan() || lambda.is_nan() {
        return f64::NAN;
    }
    if p <= 0.0 || lambda <= 0.0 {
        return 0.0;
    }
    let p = p.min(1.0 - f64::EPSILON);
    let cdf = |k: f64| gamma_q(k + 1.0, lambda);
    let mut hi = (lambda + 40.0 * lambda.sqrt() + 40.0).floor();
    while cdf(hi) < p {
        hi *= 2.0;
    }
    let mut lo = -1.0; // cdf(lo) < p by convention
    while hi - lo > 1.0 {
        let mid = ((lo + hi) / 2.0).floor();
        if cdf(mid) >= p {
            hi = mid;
        } else {
            lo = mid;
        }
    }
    hi
}

#[cfg(test)]
mod tests {
    use super::*;

    fn close(a: f64, b: f64, tol: f64) {
        assert!((a - b).abs() <= tol * b.abs().max(1.0), "{a} vs {b}");
    }

    #[test]
    fn test_ln_gamma_known_values() {
        close(ln_gamma(0.5), 0.572_364_942_924_700_1, 1e-13);
        close(ln_gamma(1.0), 0.0, 1e-13);
        close(ln_gamma(10.0), 12.801_827_480_081_469, 1e-13);
        close(ln_gamma(100.0), 359.134_205_369_575_4, 1e-13);
    }

    #[test]
    fn test_incomplete_gamma() {
        // Q(0.5, x²) = erfc(x)
        close(gamma_q(0.5, 1.0), 0.157_299_207_050_285_13, 1e-12);
        // Q(k + 1, λ) is the Poisson CDF: λ = 3, k = 2 → e⁻³ (1 + 3 + 4.5)
        close(gamma_q(3.0, 3.0), 0.423_190_081_126_843_5, 1e-12);
        close(gamma_p(3.0, 3.0) + gamma_q(3.0, 3.0), 1.0, 1e-14);
        assert_eq!(gamma_p(2.0, 0.0), 0.0);
        assert_eq!(gamma_q(2.0, 0.0), 1.0);
    }

    #[test]
    fn test_norm_cdf() {
        close(norm_cdf(0.0), 0.5, 1e-15);
        close(norm_cdf(1.96), 0.975_002_104_851_779_5, 1e-12);
        close(norm_cdf(-3.0), 0.001_349_898_031_630_094_6, 1e-12);
        // Far tail: relative accuracy, never exactly 0 or 1 in range
        let tail = norm_cdf(-10.0) / 7.619_853_024_160_527e-24;
        assert!((tail - 1.0).abs() < 1e-9, "relative error {}", tail - 1.0);
        assert!(norm_cdf(8.0) < 1.0);
    }

    #[test]
    fn test_beta_inc() {
        // a = 2, b = 3 at 0.5: (6 + 4 + 1) / 16
        close(beta_inc(2.0, 3.0, 0.5), 0.6875, 1e-13);
        // Beta(1, 1) is uniform
        close(beta_inc(1.0, 1.0, 0.3), 0.3, 1e-13);
        // Symmetry: I_x(a, b) = 1 - I_{1-x}(b, a)
        close(
            beta_inc(1.8, 4.2, 0.2),
            1.0 - beta_inc(4.2, 1.8, 0.8),
            1e-13,
        );
        assert_eq!(beta_inc(2.0, 3.0, 0.0), 0.0);
        assert_eq!(beta_inc(2.0, 3.0, 1.0), 1.0);
    }

    #[test]
    fn test_beta_inc_inv_round_trips() {
        for &(a, b) in &[(2.0, 3.0), (0.5, 0.5), (1.8, 4.2), (30.0, 2.0), (1.0, 5.0)] {
            for &p in &[1e-9, 0.01, 0.25, 0.5, 0.9, 0.999_999] {
                let x = beta_inc_inv(a, b, p);
                assert!((0.0..=1.0).contains(&x));
                close(beta_inc(a, b, x), p, 1e-9);
            }
        }
    }

    #[test]
    fn test_poisson_quantile() {
        // λ = 3: CDF(1) = 0.199, CDF(2) = 0.423, CDF(3) = 0.647
        assert_eq!(poisson_quantile(3.0, 0.1), 1.0);
        assert_eq!(poisson_quantile(3.0, 0.3), 2.0);
        assert_eq!(poisson_quantile(3.0, 0.5), 3.0);
        assert_eq!(poisson_quantile(3.0, 0.01), 0.0);
        // Large λ: no underflow, near the mean
        let q = poisson_quantile(10_000.0, 0.5);
        assert!((q - 10_000.0).abs() <= 1.0, "{q}");
    }
}
