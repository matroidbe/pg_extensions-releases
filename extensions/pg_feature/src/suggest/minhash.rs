//! MinHash sketches of value sets, and LSH banding to find overlapping sets
//! without comparing every pair

use std::collections::{HashMap, HashSet};

pub const HASHES: usize = 128;
// 64 bands of 2 rows: a pair with Jaccard 0.2 (a set inside one five
// times larger) shares a band with probability 0.93
const BANDS: usize = 64;
const ROWS: usize = HASHES / BANDS;

/// Stable 64-bit hash of a string (FNV-1a, then a finalizer)
pub fn hash_str(s: &str) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for b in s.as_bytes() {
        h ^= *b as u64;
        h = h.wrapping_mul(0x0100_0000_01b3);
    }
    mix(h)
}

/// splitmix64 finalizer
pub fn mix(mut z: u64) -> u64 {
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

/// A MinHash sketch and the size of the set it was made from
#[derive(Debug, Clone)]
pub struct Sketch {
    pub mins: [u64; HASHES],
    pub size: usize,
}

impl Sketch {
    #[cfg(test)]
    pub fn of<'a>(values: impl Iterator<Item = &'a str>) -> Sketch {
        Sketch::of_hashes(values.map(hash_str))
    }

    /// A sketch of values already hashed with `hash_str`
    pub fn of_hashes(hashes: impl Iterator<Item = u64>) -> Sketch {
        let mut mins = [u64::MAX; HASHES];
        let mut seen = HashSet::new();
        for h in hashes {
            if !seen.insert(h) {
                continue;
            }
            for (i, m) in mins.iter_mut().enumerate() {
                let hi = mix(h ^ (i as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15));
                if hi < *m {
                    *m = hi;
                }
            }
        }
        Sketch {
            mins,
            size: seen.len(),
        }
    }

    /// Estimated Jaccard similarity
    pub fn jaccard(&self, other: &Sketch) -> f64 {
        if self.size == 0 || other.size == 0 {
            return 0.0;
        }
        let same = self
            .mins
            .iter()
            .zip(&other.mins)
            .filter(|(a, b)| a == b)
            .count();
        same as f64 / HASHES as f64
    }

    /// Estimated containment of this set in `other`: |A ∩ B| / |A|
    pub fn containment_in(&self, other: &Sketch) -> f64 {
        if self.size == 0 {
            return 0.0;
        }
        let j = self.jaccard(other);
        // |A ∩ B| = J (|A| + |B|) / (1 + J)
        let inter = j * (self.size + other.size) as f64 / (1.0 + j);
        (inter / self.size as f64).min(1.0)
    }
}

/// Pairs (i, j), i < j, of sketches that share at least one LSH band
pub fn candidate_pairs(sketches: &[Sketch]) -> Vec<(usize, usize)> {
    let mut pairs = HashSet::new();
    for band in 0..BANDS {
        let mut buckets: HashMap<u64, Vec<usize>> = HashMap::new();
        for (i, s) in sketches.iter().enumerate() {
            if s.size == 0 {
                continue;
            }
            let mut h = band as u64;
            for r in 0..ROWS {
                h = mix(h ^ s.mins[band * ROWS + r]);
            }
            buckets.entry(h).or_default().push(i);
        }
        for members in buckets.values() {
            for (a, &i) in members.iter().enumerate() {
                for &j in &members[a + 1..] {
                    pairs.insert((i.min(j), i.max(j)));
                }
            }
        }
    }
    let mut out: Vec<_> = pairs.into_iter().collect();
    out.sort_unstable();
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn set(range: std::ops::Range<i32>) -> Vec<String> {
        range.map(|i| i.to_string()).collect()
    }

    #[test]
    fn identical_sets_have_jaccard_one() {
        let a = set(0..500);
        let sa = Sketch::of(a.iter().map(|s| s.as_str()));
        let sb = Sketch::of(a.iter().rev().map(|s| s.as_str()));
        assert_eq!(sa.jaccard(&sb), 1.0);
        assert_eq!(sa.size, 500);
    }

    #[test]
    fn containment_estimate_is_close() {
        // A (200 values) is inside B (1000 values): containment 1, Jaccard 0.2
        let a = set(0..200);
        let b = set(0..1000);
        let sa = Sketch::of(a.iter().map(|s| s.as_str()));
        let sb = Sketch::of(b.iter().map(|s| s.as_str()));
        assert!((sa.jaccard(&sb) - 0.2).abs() < 0.1, "{}", sa.jaccard(&sb));
        assert!(sa.containment_in(&sb) > 0.75, "{}", sa.containment_in(&sb));
        assert!(sb.containment_in(&sa) < 0.35);
    }

    #[test]
    fn disjoint_sets_do_not_pair() {
        let a = set(0..300);
        let b = set(10_000..10_300);
        let c = set(0..300);
        let sk: Vec<Sketch> = [&a, &b, &c]
            .iter()
            .map(|v| Sketch::of(v.iter().map(|s| s.as_str())))
            .collect();
        let pairs = candidate_pairs(&sk);
        assert!(pairs.contains(&(0, 2)));
        assert!(!pairs.contains(&(0, 1)));
        assert!(!pairs.contains(&(1, 2)));
    }

    #[test]
    fn hash_is_stable() {
        assert_eq!(hash_str("abc"), hash_str("abc"));
        assert_ne!(hash_str("abc"), hash_str("abd"));
    }
}
