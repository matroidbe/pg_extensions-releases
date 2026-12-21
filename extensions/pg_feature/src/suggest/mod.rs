//! `suggest`: proposals of derived columns and derived entities from a sample
//! of a table (design: design/pg_feature/derived-entities.md)
//!
//! Three SPI passes read the table as text: a profile pass (random rows, all
//! columns), an anchor pass and a key pass (rows chosen by a hash of the base
//! key, so its groups stay whole). The detectors are pure functions in the
//! submodules.

pub mod keys;
pub mod minhash;
pub mod shape;
pub mod strings;

use crate::schema::{
    get_primary_key_columns, get_table_columns, quote_identifier, ColumnInfo, PgType, TableRef,
};
use crate::time_indexes::get_time_index;
use crate::PgFeatureError;
use keys::{anchor_ratio, dependency, search, single_gains, SearchParams, NULL_HASH};
use minhash::{candidate_pairs, hash_str, Sketch};
use pgrx::prelude::*;
use serde_json::{json, Value};
use shape::infer_patterns;
use std::collections::{HashMap, HashSet};
use strings::{lit, profile_column, StringProposal, MIN_DISTINCT};

const PROFILE_ROWS: usize = 20_000;
const ANCHOR_ROWS: usize = 50_000;
const MAX_DISTINCT_KEPT: usize = 5_000;
const MAX_CANDIDATES: usize = 24;
const PANEL_SIZE: usize = 32;
const PANEL_MAX_DISTINCT: usize = 1_000;
/// Panel columns that determine each other at least this much are redundant
const PANEL_REDUNDANT: f64 = 0.95;
/// The base key's distinct values: at least this many, and 1% of the profile rows
const BASE_MIN_DISTINCT: usize = 100;
const MAX_ANCHOR_CANDIDATES: usize = 256;
const MAX_ANCHORS: usize = 8;
const ANCHOR_MAX_RATIO: f64 = 0.9;
const ANCHOR_MIN_COVERAGE: f64 = 0.01;
const CONTAINMENT: f64 = 0.9;

/// One proposal: kind, column(s), definition SQL, score, evidence
pub(crate) type SuggestRow = (String, String, String, f64, pgrx::JsonB);

/// What the profile pass learns about one column
struct Profile {
    info: ColumnInfo,
    hashes: Vec<u64>,
    nulls: usize,
    distinct: HashSet<u64>,
    /// Text columns: up to MAX_DISTINCT_KEPT distinct values
    values: Vec<String>,
    numbers: usize,
    whole: usize,
    nonneg: usize,
    max: f64,
}

impl Profile {
    fn null_share(&self) -> f64 {
        self.nulls as f64 / self.hashes.len().max(1) as f64
    }
    fn is_numeric(&self) -> bool {
        matches!(self.info.pg_type, PgType::Integer | PgType::Numeric)
    }
    fn whole_share(&self) -> f64 {
        self.whole as f64 / self.numbers.max(1) as f64
    }
}

fn value_hash(v: Option<&str>) -> u64 {
    v.map_or(NULL_HASH, hash_str)
}

/// Rows of `sql`, each column as optional text, passed to `f` row by row
fn for_each_row(
    sql: &str,
    ncols: usize,
    mut f: impl FnMut(&[Option<String>]),
) -> Result<(), PgFeatureError> {
    Spi::connect(|client| {
        let rows = client.select(sql, None, &[])?;
        let mut buf: Vec<Option<String>> = vec![None; ncols];
        for (n, r) in rows.enumerate() {
            if n % 4096 == 0 {
                pgrx::check_for_interrupts!();
            }
            for (i, slot) in buf.iter_mut().enumerate() {
                *slot = r.get::<String>(i + 1)?;
            }
            f(&buf);
        }
        Ok::<_, pgrx::spi::Error>(())
    })?;
    Ok(())
}

fn row_estimate(table: &TableRef) -> Result<f64, PgFeatureError> {
    let est = Spi::get_one_with_args::<f32>(
        "SELECT reltuples FROM pg_class WHERE oid = to_regclass($1)",
        &[table.sql_identifier().as_str().into()],
    )?
    .unwrap_or(-1.0) as f64;
    if est > 0.0 {
        return Ok(est);
    }
    let n = Spi::get_one::<i64>(&format!("SELECT count(*) FROM {}", table.sql_identifier()))?
        .unwrap_or(0);
    Ok(n as f64)
}

/// The day number of the time column, in a SELECT (any volatility)
fn day_select(time: &ColumnInfo) -> String {
    let t = quote_identifier(&time.name);
    match time.pg_type {
        PgType::Timestamp => format!("floor(extract(epoch from {}) / 86400)", t),
        PgType::Date => format!("({} - date '1970-01-01')", t),
        _ => format!("floor(({})::float8 / 86400)", t),
    }
}

/// The day number of the time column as an immutable expression, for a
/// generated column
fn day_immutable(time: &ColumnInfo) -> String {
    let t = quote_identifier(&time.name);
    match time.pg_type {
        PgType::Timestamp if time.data_type.contains("with time zone") => format!(
            "floor(extract(epoch from ({} - timestamptz '1970-01-01 00:00:00+00')) / 86400)",
            t
        ),
        PgType::Timestamp => format!(
            "floor(extract(epoch from ({} - timestamp '1970-01-01 00:00:00')) / 86400)",
            t
        ),
        PgType::Date => format!("({} - date '1970-01-01')", t),
        _ => format!("floor(({})::float8 / 86400)", t),
    }
}

/// The FROM clause of a pass reading about `want` rows. With a base key of
/// many values: rows whose key hashes into the first `m` of 1024 buckets, so
/// the key's groups stay whole. Without (its groups are large anyway):
/// random rows.
fn sample_from(table: &TableRef, base: Option<&str>, rows: f64, want: usize) -> String {
    let share = want as f64 / rows.max(1.0);
    if share >= 1.0 {
        return table.sql_identifier();
    }
    match base {
        Some(b) => format!(
            "{} WHERE (hashtext(({})::text) & 1023) < {}",
            table.sql_identifier(),
            quote_identifier(b),
            (share * 1024.0).ceil().clamp(1.0, 1023.0) as i64
        ),
        None => format!(
            "{} TABLESAMPLE BERNOULLI ({}) REPEATABLE (257)",
            table.sql_identifier(),
            share * 100.0
        ),
    }
}

fn add_column_sql(table: &TableRef, name: &str, expr: &str) -> String {
    format!(
        "SELECT pgft.add_derived_column({}, {}, {});",
        lit(&table.qualified_name()),
        lit(name),
        lit(expr)
    )
}

pub(crate) fn suggest_impl(
    table_name: &str,
    sample_rows: i32,
) -> Result<Vec<SuggestRow>, PgFeatureError> {
    if sample_rows < 1000 {
        return Err(PgFeatureError::InvalidParameter(
            "sample_rows must be at least 1000".into(),
        ));
    }
    // proposals alter the table, and TABLESAMPLE needs one
    let table = crate::derived::table_ref_of(table_name)?;
    let columns = get_table_columns(&table)?;
    let pk = get_primary_key_columns(&table)?;
    let time =
        get_time_index(&table)?.and_then(|(t, _)| columns.iter().find(|c| c.name == t).cloned());
    let rows = row_estimate(&table)?;
    let mut out: Vec<(usize, SuggestRow)> = Vec::new();
    if rows < 1.0 {
        return Ok(Vec::new());
    }

    // ---- profile pass
    let pct = (PROFILE_ROWS as f64 * 1.2 / rows * 100.0).min(100.0);
    let select_list = columns
        .iter()
        .map(|c| format!("({})::text", quote_identifier(&c.name)))
        .collect::<Vec<_>>()
        .join(", ");
    let sql = format!(
        "SELECT {} FROM {} TABLESAMPLE BERNOULLI ({}) REPEATABLE (257) LIMIT {}",
        select_list,
        table.sql_identifier(),
        pct,
        PROFILE_ROWS
    );
    let mut profiles: Vec<Profile> = columns
        .iter()
        .map(|c| Profile {
            info: c.clone(),
            hashes: Vec::new(),
            nulls: 0,
            distinct: HashSet::new(),
            values: Vec::new(),
            numbers: 0,
            whole: 0,
            nonneg: 0,
            max: f64::MIN,
        })
        .collect();
    for_each_row(&sql, columns.len(), |row| {
        for (p, v) in profiles.iter_mut().zip(row) {
            let h = value_hash(v.as_deref());
            p.hashes.push(h);
            let Some(v) = v else {
                p.nulls += 1;
                continue;
            };
            let new = p.distinct.insert(h);
            if p.info.pg_type == PgType::Text && new && p.values.len() < MAX_DISTINCT_KEPT {
                p.values.push(v.clone());
            }
            if p.is_numeric() {
                if let Ok(x) = v.parse::<f64>() {
                    p.numbers += 1;
                    p.whole += (x.fract() == 0.0) as usize;
                    p.nonneg += (x >= 0.0) as usize;
                    p.max = p.max.max(x);
                }
            }
        }
    })?;
    let n_profile = profiles.first().map_or(0, |p| p.hashes.len());
    if n_profile == 0 {
        return Ok(Vec::new());
    }

    // ---- string columns
    let mut splits: Vec<StringProposal> = Vec::new();
    for p in &mut profiles {
        if p.info.pg_type != PgType::Text || p.values.len() < MIN_DISTINCT {
            continue;
        }
        p.values.sort();
        let values: Vec<&str> = p.values.iter().map(|s| s.as_str()).collect();
        for sp in profile_column(&p.info.name, &values) {
            if sp.kind == "split" {
                splits.push(sp.clone());
            }
            out.push((kind_rank(sp.kind), string_row(&table, sp)));
        }
    }
    out.extend(
        composite_strings(&table, &profiles, &splits)
            .into_iter()
            .map(|r| (kind_rank("composite_string"), r)),
    );

    // ---- key candidates
    let eligible: Vec<usize> = (0..profiles.len())
        .filter(|&i| {
            let p = &profiles[i];
            let typed =
                p.info.pg_type == PgType::Text || (p.is_numeric() && p.whole_share() >= 0.95);
            typed
                && !pk.contains(&p.info.name)
                && time.as_ref().is_none_or(|t| t.name != p.info.name)
                && (3..=n_profile / 2).contains(&p.distinct.len())
                && p.null_share() <= 0.5
        })
        .collect();
    if eligible.is_empty() {
        return Ok(finish(out));
    }
    let profile_cols: Vec<Vec<u64>> = profiles.iter().map(|p| p.hashes.clone()).collect();
    // attribute panel: text first, then fewest NULLs; a column that an
    // already chosen one determines, and that determines it, adds nothing
    let mut ordered: Vec<usize> = eligible
        .iter()
        .copied()
        .filter(|&i| profiles[i].distinct.len() <= PANEL_MAX_DISTINCT)
        .collect();
    ordered.sort_by(|&a, &b| {
        let text = |i: usize| profiles[i].info.pg_type != PgType::Text;
        text(a)
            .cmp(&text(b))
            .then(
                profiles[a]
                    .null_share()
                    .total_cmp(&profiles[b].null_share()),
            )
            .then(profiles[b].distinct.len().cmp(&profiles[a].distinct.len()))
    });
    let mut panel: Vec<usize> = Vec::new();
    for i in ordered {
        if panel.len() >= PANEL_SIZE {
            break;
        }
        let redundant = panel.iter().any(|&j| {
            dependency(&profile_cols[i], &profile_cols[j]) >= PANEL_REDUNDANT
                && dependency(&profile_cols[j], &profile_cols[i]) >= PANEL_REDUNDANT
        });
        if !redundant {
            panel.push(i);
        }
    }
    let screen_attrs = if panel.len() >= 2 {
        panel.clone()
    } else {
        eligible.clone()
    };
    let mut screened = single_gains(&profile_cols, &eligible, &screen_attrs);
    screened.sort_by(|a, b| b.gain.total_cmp(&a.gain));
    let candidates: Vec<usize> = screened
        .iter()
        .take(MAX_CANDIDATES)
        .map(|e| e.column)
        .collect();
    // the base key: rows are sampled by its hash, so it needs many values
    // the base key: the best candidate. Rows are sampled by its hash when it
    // has many values (its groups stay whole), at random otherwise
    let base = candidates[0];
    let hash_sample = profiles[base].distinct.len() >= BASE_MIN_DISTINCT.max(n_profile / 100);
    let mut candidates = candidates;
    if !candidates.contains(&base) {
        candidates.insert(0, base);
    }
    let base_name = profiles[base].info.name.clone();

    // ---- anchor pass
    let mut anchors: Vec<(String, String, f64, usize)> = Vec::new(); // (column, expr, ratio, rows)
    if let Some(t) = &time {
        let mut cands: Vec<usize> = (0..profiles.len())
            .filter(|&i| {
                let p = &profiles[i];
                p.is_numeric()
                    && p.info.name != t.name
                    && !pk.contains(&p.info.name)
                    && p.whole_share() >= 0.95
                    && p.nonneg as f64 >= 0.95 * p.numbers as f64
                    && p.max <= 36_500.0
                    && p.distinct.len() >= 10
            })
            .collect();
        cands.sort_by(|&a, &b| {
            profiles[a]
                .null_share()
                .total_cmp(&profiles[b].null_share())
        });
        cands.truncate(MAX_ANCHOR_CANDIDATES);
        if !cands.is_empty() {
            let sql = format!(
                "SELECT ({})::text, ({})::float8::text, {} FROM {}",
                quote_identifier(&base_name),
                day_select(t),
                cands
                    .iter()
                    .map(|&i| format!(
                        "({})::float8::text",
                        quote_identifier(&profiles[i].info.name)
                    ))
                    .collect::<Vec<_>>()
                    .join(", "),
                sample_from(
                    &table,
                    hash_sample.then_some(base_name.as_str()),
                    rows,
                    ANCHOR_ROWS
                )
            );
            let mut base_h = Vec::new();
            let mut day = Vec::new();
            let mut ds: Vec<Vec<f64>> = vec![Vec::new(); cands.len()];
            let num = |v: &Option<String>| {
                v.as_deref()
                    .and_then(|s| s.parse::<f64>().ok())
                    .unwrap_or(f64::NAN)
            };
            for_each_row(&sql, 2 + cands.len(), |row| {
                base_h.push(value_hash(row[0].as_deref()));
                day.push(num(&row[1]));
                for (k, d) in ds.iter_mut().enumerate() {
                    d.push(num(&row[2 + k]));
                }
            })?;
            for (k, &i) in cands.iter().enumerate() {
                pgrx::check_for_interrupts!();
                if let Some((ratio, used)) = anchor_ratio(&base_h, &day, &ds[k]) {
                    let coverage = used as f64 / base_h.len().max(1) as f64;
                    if ratio <= ANCHOR_MAX_RATIO && coverage >= ANCHOR_MIN_COVERAGE {
                        let name = profiles[i].info.name.clone();
                        let expr = format!("{} - {}", day_immutable(t), quote_identifier(&name));
                        anchors.push((name, expr, ratio, used));
                    }
                }
            }
            anchors.sort_by(|a, b| a.2.total_cmp(&b.2));
            anchors.truncate(MAX_ANCHORS);
            for (name, expr, ratio, used) in &anchors {
                out.push((
                    kind_rank("time_anchor"),
                    (
                        "time_anchor".into(),
                        name.clone(),
                        add_column_sql(&table, &format!("{}_anchor", name), expr),
                        1.0 - ratio,
                        pgrx::JsonB(json!({
                            "anchor_ratio": ratio, "grouped_by": base_name,
                            "rows_used": used, "time_column": t.name,
                            "reading": "distinct (day - value) per distinct value within groups; \
                                        below 1: the value counts days since a stable event",
                        })),
                    ),
                ));
            }
        }
    }

    // ---- key pass
    // columns read: candidates and panel by name, then anchors as expressions
    let mut read: Vec<usize> = candidates.clone();
    for &i in &panel {
        if !read.contains(&i) {
            read.push(i);
        }
    }
    let mut select: Vec<String> = read
        .iter()
        .map(|&i| format!("({})::text", quote_identifier(&profiles[i].info.name)))
        .collect();
    let mut names: Vec<String> = read
        .iter()
        .map(|&i| profiles[i].info.name.clone())
        .collect();
    if let Some(t) = &time {
        for (name, _, _, _) in &anchors {
            select.push(format!(
                "(({}) - ({})::float8)::text",
                day_select(t),
                quote_identifier(name)
            ));
            names.push(format!("{}_anchor", name));
        }
    }
    let sql = format!(
        "SELECT {} FROM {}",
        select.join(", "),
        sample_from(
            &table,
            hash_sample.then_some(base_name.as_str()),
            rows,
            sample_rows as usize
        )
    );
    let mut cols: Vec<Vec<u64>> = vec![Vec::new(); select.len()];
    for_each_row(&sql, select.len(), |row| {
        for (c, v) in cols.iter_mut().zip(row) {
            c.push(value_hash(v.as_deref()));
        }
    })?;
    let n_key = cols.first().map_or(0, |c| c.len());
    let n_cand = candidates.len();
    let anchor_idx: Vec<usize> = (read.len()..select.len()).collect();
    let search_cands: Vec<usize> = (0..n_cand).chain(anchor_idx.iter().copied()).collect();
    let attributes: Vec<usize> = (0..select.len()).collect();
    let base_idx = read.iter().position(|&i| i == base);
    let steps = search(
        &cols,
        &search_cands,
        &attributes,
        base_idx,
        SearchParams::default(),
        &mut || {
            pgrx::check_for_interrupts!();
        },
    );
    if steps.len() >= 2 {
        let key_names: Vec<String> = steps.iter().map(|s| names[s.column].clone()).collect();
        let mut definition = String::new();
        for (name, expr, _, _) in &anchors {
            if key_names.contains(&format!("{}_anchor", name)) {
                definition.push_str(&add_column_sql(&table, &format!("{}_anchor", name), expr));
                definition.push('\n');
            }
        }
        definition.push_str(&format!(
            "SELECT pgft.add_derived_entity({}, {}, key_columns := ARRAY[{}]);",
            lit(&format!("{}_entity", table.name)),
            lit(&table.qualified_name()),
            key_names
                .iter()
                .map(|k| lit(k))
                .collect::<Vec<_>>()
                .join(", ")
        ));
        let last = steps.last().unwrap();
        let evidence = json!({
            "rows_sampled": n_key,
            "sampled_by": if hash_sample { json!(base_name) } else { json!("random rows") },
            "groups": last.groups,
            "mean_group_size": n_key as f64 / last.groups.max(1) as f64,
            "steps": steps.iter().map(|s| json!({
                "column": names[s.column], "gain": s.gain, "purity": s.purity,
                "null_purity": s.null_purity, "coverage": s.coverage, "groups": s.groups,
            })).collect::<Vec<_>>(),
            "attributes": attributes.iter().map(|&a| names[a].clone()).collect::<Vec<_>>(),
            "reading": "gain = purity of the other columns within the key's groups, \
                        minus purity with the column shuffled within the previous key's groups",
        });
        out.push((
            kind_rank("composite_key"),
            (
                "composite_key".into(),
                key_names.join(", "),
                definition,
                steps.iter().map(|s| s.gain).sum(),
                pgrx::JsonB(evidence),
            ),
        ));
    }
    Ok(finish(out))
}

fn kind_rank(kind: &str) -> usize {
    [
        "composite_key",
        "time_anchor",
        "composite_string",
        "split",
        "version",
        "prefix",
        "email",
        "url",
    ]
    .iter()
    .position(|k| *k == kind)
    .unwrap_or(99)
}

fn finish(mut out: Vec<(usize, SuggestRow)>) -> Vec<SuggestRow> {
    out.sort_by(|a, b| a.0.cmp(&b.0).then(b.1 .3.total_cmp(&a.1 .3)));
    out.into_iter().map(|(_, r)| r).collect()
}

fn string_row(table: &TableRef, sp: StringProposal) -> SuggestRow {
    (
        sp.kind.to_string(),
        sp.column.clone(),
        add_column_sql(table, &sp.name, &sp.expression),
        sp.score,
        pgrx::JsonB(sp.evidence),
    )
}

/// String columns whose split parts are other columns' values: a key built
/// by concatenation. Candidate pairs come from the shape index and LSH over
/// MinHash sketches; containment is then counted exactly on the sample.
fn composite_strings(
    table: &TableRef,
    profiles: &[Profile],
    splits: &[StringProposal],
) -> Vec<SuggestRow> {
    // one split per column: the best-scoring separator
    let mut by_column: HashMap<&str, &StringProposal> = HashMap::new();
    for s in splits {
        let e = by_column.entry(s.column.as_str()).or_insert(s);
        if s.score > e.score {
            *e = s;
        }
    }
    let mut rows = Vec::new();
    // sets: every column's distinct hashes, then each part of each split column
    let mut sets: Vec<(HashSet<u64>, String)> = profiles
        .iter()
        .map(|p| (p.distinct.clone(), p.info.name.clone()))
        .collect();
    let n_cols = sets.len();
    struct Part {
        column: usize,
        k: usize,
        sep: String,
        shape: Option<String>,
    }
    let mut parts: Vec<Part> = Vec::new();
    let mut shape_index: HashMap<String, Vec<usize>> = HashMap::new();
    for (ci, p) in profiles.iter().enumerate() {
        if p.info.pg_type == PgType::Text && p.values.len() >= MIN_DISTINCT {
            let vals: Vec<&str> = p.values.iter().map(|s| s.as_str()).collect();
            if let Some(top) = infer_patterns(&vals, 0.95).first() {
                if top.share >= 0.8 {
                    shape_index.entry(top.regex.clone()).or_default().push(ci);
                }
            }
        }
        let Some(sp) = by_column.get(p.info.name.as_str()) else {
            continue;
        };
        let sep = sp.evidence["separator"].as_str().unwrap_or(" ").to_string();
        let n = sp.evidence["parts"].as_u64().unwrap_or(0) as usize;
        for k in 0..n {
            let vals: Vec<&str> = p
                .values
                .iter()
                .filter_map(|v| {
                    let pieces: Vec<&str> = v.split(sep.as_str()).collect();
                    (pieces.len() == n).then(|| pieces[k])
                })
                .collect();
            let set: HashSet<u64> = vals.iter().map(|v| hash_str(v)).collect();
            let shape = infer_patterns(&vals, 0.95)
                .first()
                .filter(|t| t.share >= 0.8)
                .map(|t| t.regex.clone());
            parts.push(Part {
                column: ci,
                k,
                sep: sep.clone(),
                shape,
            });
            sets.push((set, format!("{}[{}]", p.info.name, k + 1)));
        }
    }
    if parts.is_empty() {
        return rows;
    }
    let sketches: Vec<Sketch> = sets
        .iter()
        .map(|(s, _)| Sketch::of_hashes(s.iter().copied()))
        .collect();
    let mut pairs: HashSet<(usize, usize)> = candidate_pairs(&sketches).into_iter().collect();
    for (pi, part) in parts.iter().enumerate() {
        if let Some(cols) = part.shape.as_ref().and_then(|s| shape_index.get(s)) {
            for &c in cols {
                pairs.insert((c, n_cols + pi));
            }
        }
    }
    // per split column: its parts contained in another column
    let mut found: HashMap<usize, Vec<Value>> = HashMap::new();
    let mut sorted: Vec<_> = pairs.into_iter().collect();
    sorted.sort_unstable();
    for (a, b) in sorted {
        // a column and a part (in either order)
        let (col, pi) = match (a < n_cols, b < n_cols) {
            (true, false) => (a, b - n_cols),
            (false, true) => (b, a - n_cols),
            _ => continue,
        };
        let part = &parts[pi];
        if col == part.column || sets[n_cols + pi].0.is_empty() {
            continue;
        }
        // the sketch estimate first; the exact count only when it is plausible
        if sketches[n_cols + pi].containment_in(&sketches[col]) < 0.5 {
            continue;
        }
        let pset = &sets[n_cols + pi].0;
        let inter = pset.iter().filter(|h| sets[col].0.contains(h)).count();
        let containment = inter as f64 / pset.len() as f64;
        if containment >= CONTAINMENT {
            found.entry(part.column).or_default().push(json!({
                "part": part.k + 1, "separator": part.sep,
                "contained_in": sets[col].1, "containment": containment,
            }));
        }
    }
    let mut cols: Vec<_> = found.into_iter().collect();
    cols.sort_by_key(|(c, _)| *c);
    for (c, mut matches) in cols {
        matches.sort_by_key(|m| m["part"].as_u64());
        let distinct_parts: HashSet<u64> =
            matches.iter().filter_map(|m| m["part"].as_u64()).collect();
        if distinct_parts.len() < 2 {
            continue;
        }
        let name = &profiles[c].info.name;
        rows.push((
            "composite_string".into(),
            name.clone(),
            format!(
                "SELECT pgft.add_derived_entity({}, {}, key_column := {});",
                lit(&format!("{}_entity", name)),
                lit(&table.qualified_name()),
                lit(name)
            ),
            distinct_parts.len() as f64,
            pgrx::JsonB(json!({ "parts": matches })),
        ));
    }
    rows
}
