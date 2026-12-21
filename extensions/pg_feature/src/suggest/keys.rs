//! Composite key search and "days since" anchors, over hashed column values
//!
//! A key K is scored by how consistent the other columns (attributes) are
//! within its groups: purity, over rows in groups of two or more rows, is the
//! mean share of a group's most common attribute value. A column added to K
//! always raises purity a little by splitting groups, so a candidate is scored
//! by its gain over the same column shuffled within K's groups (same group
//! sizes, no relation to the attributes).

use super::minhash::mix;

/// Hash standing for NULL
pub const NULL_HASH: u64 = 0x6e75_6c6c_6e75_6c6c;

#[derive(Debug, Clone, Copy)]
pub struct SearchParams {
    pub max_columns: usize,
    pub min_gain: f64,
    pub min_coverage: f64,
}

impl Default for SearchParams {
    fn default() -> Self {
        SearchParams {
            max_columns: 4,
            min_gain: 0.01,
            min_coverage: 0.3,
        }
    }
}

/// Scores of key K plus one column
#[derive(Debug, Clone, PartialEq)]
pub struct Eval {
    pub column: usize,
    pub gain: f64,
    pub purity: f64,
    pub null_purity: f64,
    pub coverage: f64,
    pub groups: usize,
}

/// Rows grouped by key: row order sorted by key, and each group's range
struct Grouping {
    order: Vec<u32>,
    bounds: Vec<(u32, u32)>,
    multi_rows: usize,
}

fn grouping(keys: &[u64]) -> Grouping {
    let mut order: Vec<u32> = (0..keys.len() as u32).collect();
    order.sort_unstable_by_key(|&i| keys[i as usize]);
    let mut bounds = Vec::new();
    let mut multi_rows = 0;
    let mut start = 0usize;
    for i in 1..=order.len() {
        if i == order.len() || keys[order[i] as usize] != keys[order[start] as usize] {
            if i - start >= 2 {
                multi_rows += i - start;
            }
            bounds.push((start as u32, i as u32));
            start = i;
        }
    }
    Grouping {
        order,
        bounds,
        multi_rows,
    }
}

/// Sum over groups of two or more rows of the count of the most common value
fn purity_count(g: &Grouping, attr: &[u64], scratch: &mut Vec<u64>) -> usize {
    let mut total = 0;
    for &(s, e) in &g.bounds {
        if e - s < 2 {
            continue;
        }
        scratch.clear();
        scratch.extend(
            g.order[s as usize..e as usize]
                .iter()
                .map(|&i| attr[i as usize]),
        );
        scratch.sort_unstable();
        let (mut best, mut run) = (1, 1);
        for w in scratch.windows(2) {
            if w[0] == w[1] {
                run += 1;
                best = best.max(run);
            } else {
                run = 1;
            }
        }
        total += best;
    }
    total
}

fn mean_purity(g: &Grouping, cols: &[Vec<u64>], attrs: &[usize], scratch: &mut Vec<u64>) -> f64 {
    if g.multi_rows == 0 || attrs.is_empty() {
        return 0.0;
    }
    let sum: f64 = attrs
        .iter()
        .map(|&a| purity_count(g, &cols[a], scratch) as f64 / g.multi_rows as f64)
        .sum();
    sum / attrs.len() as f64
}

fn combine(key: &[u64], col: &[u64]) -> Vec<u64> {
    key.iter()
        .zip(col)
        .map(|(k, c)| mix(k.rotate_left(17) ^ c))
        .collect()
}

/// xorshift64*: a fixed-seed generator, so results are reproducible
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_f491_4f6c_dd1d)
    }
}

/// `col` with its values permuted within each group of `g`
fn shuffle_within(g: &Grouping, col: &[u64], rng: &mut Rng) -> Vec<u64> {
    let mut out = col.to_vec();
    for &(s, e) in &g.bounds {
        let rows = &g.order[s as usize..e as usize];
        for k in (1..rows.len()).rev() {
            let j = (rng.next() % (k as u64 + 1)) as usize;
            out.swap(rows[k] as usize, rows[j] as usize);
        }
    }
    out
}

/// The key so far: its combined hash per row, its groups and its columns
struct Key<'a> {
    hash: &'a [u64],
    grouping: &'a Grouping,
    columns: &'a [usize],
}

fn evaluate(
    cols: &[Vec<u64>],
    key: &Key,
    c: usize,
    attributes: &[usize],
    rng: &mut Rng,
    scratch: &mut Vec<u64>,
) -> Eval {
    let attrs: Vec<usize> = attributes
        .iter()
        .copied()
        .filter(|a| *a != c && !key.columns.contains(a))
        .collect();
    let g = grouping(&combine(key.hash, &cols[c]));
    let purity = mean_purity(&g, cols, &attrs, scratch);
    let shuffled = shuffle_within(key.grouping, &cols[c], rng);
    let g0 = grouping(&combine(key.hash, &shuffled));
    let null_purity = mean_purity(&g0, cols, &attrs, scratch);
    Eval {
        column: c,
        gain: purity - null_purity,
        purity,
        null_purity,
        coverage: g.multi_rows as f64 / cols[c].len().max(1) as f64,
        groups: g.bounds.len(),
    }
}

/// Each candidate's gain as a key on its own
pub fn single_gains(cols: &[Vec<u64>], candidates: &[usize], attributes: &[usize]) -> Vec<Eval> {
    let n = cols.first().map_or(0, |c| c.len());
    let key = vec![0u64; n];
    let g = grouping(&key);
    let mut rng = Rng(257);
    let mut scratch = Vec::new();
    candidates
        .iter()
        .map(|&c| {
            let k = Key {
                hash: &key,
                grouping: &g,
                columns: &[],
            };
            evaluate(cols, &k, c, attributes, &mut rng, &mut scratch)
        })
        .collect()
}

/// Greedy search: add the candidate with the highest gain while it is at
/// least `min_gain` and coverage stays at least `min_coverage`. With
/// `start`, that column is the first one, whatever its gain (the rows were
/// sampled by it). `tick` runs between candidates (to check for interrupts).
/// Returns the steps taken, each with the column added.
pub fn search(
    cols: &[Vec<u64>],
    candidates: &[usize],
    attributes: &[usize],
    start: Option<usize>,
    params: SearchParams,
    tick: &mut dyn FnMut(),
) -> Vec<Eval> {
    let n = cols.first().map_or(0, |c| c.len());
    let mut key_hash = vec![0u64; n];
    let mut key: Vec<usize> = Vec::new();
    let mut steps = Vec::new();
    let mut rng = Rng(257);
    let mut scratch = Vec::new();
    while key.len() < params.max_columns {
        let kg = grouping(&key_hash);
        let mut best: Option<Eval> = None;
        for &c in candidates {
            if key.contains(&c) || (key.is_empty() && start.is_some_and(|s| s != c)) {
                continue;
            }
            tick();
            let k = Key {
                hash: &key_hash,
                grouping: &kg,
                columns: &key,
            };
            let e = evaluate(cols, &k, c, attributes, &mut rng, &mut scratch);
            if e.coverage < params.min_coverage {
                continue;
            }
            if best.as_ref().is_none_or(|b| e.gain > b.gain) {
                best = Some(e);
            }
        }
        match best {
            Some(b) if b.gain >= params.min_gain || (key.is_empty() && start.is_some()) => {
                key_hash = combine(&key_hash, &cols[b.column]);
                key.push(b.column);
                steps.push(b);
            }
            _ => break,
        }
    }
    steps
}

/// How far `a` determines `b`: the share of rows whose `b` is the most
/// common `b` of their `a` value (1: `b` is a function of `a`)
pub fn dependency(a: &[u64], b: &[u64]) -> f64 {
    if a.is_empty() {
        return 0.0;
    }
    let g = grouping(a);
    let mut scratch = Vec::new();
    let singles = g.bounds.iter().filter(|(s, e)| e - s == 1).count();
    (purity_count(&g, b, &mut scratch) + singles) as f64 / a.len() as f64
}

/// "Days since" test of `d` within groups of `base`: over groups with at
/// least 3 rows and 2 distinct values of `d`, distinct anchors (`day - d`)
/// per distinct `d`. NaN is NULL. Returns (ratio, rows with both values);
/// None when no group qualifies.
pub fn anchor_ratio(base: &[u64], day: &[f64], d: &[f64]) -> Option<(f64, usize)> {
    let g = grouping(base);
    let (mut sum_dv, mut sum_da, mut rows) = (0usize, 0usize, 0usize);
    let mut dv: Vec<u64> = Vec::new();
    let mut da: Vec<u64> = Vec::new();
    for &(s, e) in &g.bounds {
        dv.clear();
        da.clear();
        for &i in &g.order[s as usize..e as usize] {
            let (t, x) = (day[i as usize], d[i as usize]);
            if t.is_nan() || x.is_nan() {
                continue;
            }
            dv.push(x.to_bits());
            da.push((t - x).to_bits());
        }
        rows += dv.len();
        if dv.len() < 3 {
            continue;
        }
        dv.sort_unstable();
        dv.dedup();
        if dv.len() < 2 {
            continue;
        }
        da.sort_unstable();
        da.dedup();
        sum_dv += dv.len();
        sum_da += da.len();
    }
    (sum_dv > 0).then(|| (sum_da as f64 / sum_dv as f64, rows))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::suggest::minhash::hash_str;

    fn h(v: impl ToString) -> u64 {
        hash_str(&v.to_string())
    }

    /// Entities identified by (card, addr): card has 60 values shared across
    /// entities, addr 8; each entity has a constant email, brand and region.
    /// amount and count vary per row.
    fn planted() -> (Vec<Vec<u64>>, Vec<&'static str>) {
        let names = vec![
            "card", "addr", "email", "brand", "region", "amount", "count",
        ];
        let mut cols = vec![Vec::new(); names.len()];
        let mut rng = Rng(7);
        for row in 0..20_000u64 {
            let e = rng.next() % 400; // entity
            let card = e % 60;
            let addr = (e / 60) % 8;
            let email = mix(e) % 12;
            let brand = mix(e ^ 1) % 5;
            let region = mix(e ^ 2) % 9;
            let vals = [
                card,
                addr,
                email,
                brand,
                region,
                rng.next() % 5000,
                row % 7 + rng.next() % 3,
            ];
            for (c, v) in cols.iter_mut().zip(vals) {
                c.push(h(v));
            }
        }
        (cols, names)
    }

    #[test]
    fn search_finds_the_planted_key_and_stops() {
        let (cols, names) = planted();
        let all: Vec<usize> = (0..cols.len()).collect();
        let steps = search(&cols, &all, &all, None, SearchParams::default(), &mut || {});
        let mut key: Vec<&str> = steps.iter().map(|s| names[s.column]).collect();
        key.sort();
        assert_eq!(key, vec!["addr", "card"], "{:?}", steps);
        assert!(steps.iter().all(|s| s.gain >= 0.01));
    }

    #[test]
    fn noise_columns_gain_nothing() {
        let (cols, names) = planted();
        let all: Vec<usize> = (0..cols.len()).collect();
        let gains = single_gains(&cols, &all, &all);
        let amount = &gains[names.iter().position(|n| *n == "amount").unwrap()];
        let card = &gains[names.iter().position(|n| *n == "card").unwrap()];
        assert!(card.gain > 0.05, "{:?}", card);
        assert!(amount.gain.abs() < card.gain / 3.0, "{:?}", amount);
    }

    #[test]
    fn coverage_floor_rejects_unique_columns() {
        let (mut cols, _) = planted();
        // a row id: every group a singleton, coverage 0
        cols.push((0..20_000u64).map(h).collect());
        let id = cols.len() - 1;
        let steps = search(
            &cols,
            &[id],
            &[0, 1, 2],
            None,
            SearchParams::default(),
            &mut || {},
        );
        assert!(steps.is_empty());
    }

    #[test]
    fn search_from_a_start_column_keeps_it_first() {
        let (cols, names) = planted();
        let all: Vec<usize> = (0..cols.len()).collect();
        let region = names.iter().position(|n| *n == "region").unwrap();
        let steps = search(
            &cols,
            &all,
            &all,
            Some(region),
            SearchParams::default(),
            &mut || {},
        );
        assert_eq!(steps[0].column, region);
    }

    #[test]
    fn dependency_of_functions_and_noise() {
        let a: Vec<u64> = (0..1000u64).map(|i| h(i % 50)).collect();
        let f: Vec<u64> = (0..1000u64).map(|i| h(i % 50 % 7)).collect();
        let noise: Vec<u64> = (0..1000u64).map(|i| h(mix(i) % 7)).collect();
        assert_eq!(dependency(&a, &f), 1.0);
        assert!(dependency(&a, &noise) < 0.6);
        assert!(dependency(&f, &a) < 0.3);
    }

    #[test]
    fn anchors_are_stable_and_other_counters_are_not() {
        let mut rng = Rng(11);
        let (mut base, mut day, mut since_start, mut since_prev) = (vec![], vec![], vec![], vec![]);
        for client in 0..300u64 {
            let start = (rng.next() % 300) as f64;
            let mut t = start + (rng.next() % 30) as f64;
            let mut prev = t;
            for _ in 0..(3 + rng.next() % 10) {
                t += (rng.next() % 20) as f64;
                // clients share a card: base groups mix 3 clients
                base.push(h(client / 3));
                day.push(t);
                since_start.push(t - start);
                since_prev.push(t - prev);
                prev = t;
            }
        }
        let (r_start, rows) = anchor_ratio(&base, &day, &since_start).unwrap();
        let (r_prev, _) = anchor_ratio(&base, &day, &since_prev).unwrap();
        assert!(r_start < 0.9, "since start {}", r_start);
        assert!(r_prev > 1.0, "since previous {}", r_prev);
        assert_eq!(rows, base.len());
    }

    #[test]
    fn anchor_ratio_skips_nulls_and_small_groups() {
        let base = vec![h(1), h(1), h(2)];
        let day = vec![1.0, 2.0, 3.0];
        let d = vec![0.0, f64::NAN, 1.0];
        assert_eq!(anchor_ratio(&base, &day, &d), None);
    }
}
