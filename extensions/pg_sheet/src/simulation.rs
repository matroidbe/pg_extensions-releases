//! Distributions in sheets: the summaries that formulas and the app ask for,
//! the row's draws, and typed distributions. See design/pg_sheet/simulation.md.
//!
//! pg_sheet does not require pg_prob. The view uses pg_prob's type and
//! functions; the summaries are drawn here with `prob_core`, the same code,
//! from pg_prob's text form, so that a seed gives the same draws everywhere.

use pgrx::prelude::*;
use prob_core::sample::{make_rng, Sampler};
use prob_core::Dist;

use crate::governance;
use crate::ident;
use crate::translate::DEFAULT_RUNS;

pub const MAX_RUNS: i32 = 1_000_000;

/// Formulas with `SIM.` need pg_prob for its type and functions.
pub fn require_pg_prob() -> Result<(), String> {
    let installed =
        Spi::get_one::<bool>("SELECT EXISTS (SELECT FROM pg_extension WHERE extname = 'pg_prob')")
            .map_err(|e| e.to_string())?
            .unwrap_or(false);
    if installed {
        Ok(())
    } else {
        Err("SIM functions need the pg_prob extension: CREATE EXTENSION pg_prob".to_string())
    }
}

/// The seed of a row's draws: the same key, the same draws, in every
/// version (FNV-1a, not Rust's hasher, which may change).
pub fn seed(key: &str) -> i64 {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for byte in key.as_bytes() {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x0100_0000_01b3);
    }
    hash as i64
}

/// The draws of `dist` for the row `key`, sorted.
pub fn draws(dist: &Dist, runs: i32, key: &str) -> Vec<f64> {
    let runs = runs.clamp(1, MAX_RUNS) as usize;
    let mut rng = make_rng(Some(seed(key)));
    let mut sampler = Sampler::new(dist);
    let mut values: Vec<f64> = (0..runs).map(|_| sampler.draw(&mut *rng)).collect();
    values.sort_by(|a, b| a.total_cmp(b));
    values
}

/// One number from the draws: `mean`, `sd`, `percentile` (a), `above` (a),
/// `below` (a), `between` (a, b). NaN draws count as errors: no result.
pub fn summary(op: &str, values: &[f64], a: Option<f64>, b: Option<f64>) -> Option<f64> {
    if values.is_empty() || values.iter().any(|v| v.is_nan()) {
        return None;
    }
    let n = values.len() as f64;
    let mean = values.iter().sum::<f64>() / n;
    let share = |test: &dyn Fn(f64) -> bool| values.iter().filter(|v| test(**v)).count() as f64 / n;
    let result = match op {
        "mean" => mean,
        "sd" => (values.iter().map(|v| (v - mean).powi(2)).sum::<f64>() / n).sqrt(),
        "percentile" => {
            let p = a?;
            if !(0.0..=1.0).contains(&p) {
                return None;
            }
            values[((p * (n - 1.0)).round() as usize).min(values.len() - 1)]
        }
        "above" => share(&|v| v > a.unwrap_or(f64::NAN)),
        "below" => share(&|v| v < a.unwrap_or(f64::NAN)),
        "between" => {
            let (low, high) = (a?, b?);
            share(&|v| v > low && v < high)
        }
        _ => return None,
    };
    result.is_finite().then_some(result)
}

/// Parse pg_prob's text form.
pub fn parse(text: &str) -> Option<Dist> {
    serde_json::from_str(text).ok()
}

/// What a user typed into a `dist` cell, as pg_prob's text form: a number
/// (a certain value) or pg_prob's own text form.
pub fn typed(value: &str) -> Result<String, String> {
    let value = value.trim();
    if let Ok(n) = value.parse::<f64>() {
        if n.is_finite() {
            return serde_json::to_string(&prob_core::constructors::literal(n))
                .map_err(|e| e.to_string());
        }
    }
    if parse(value).is_some() {
        return Ok(value.to_string());
    }
    Err(format!(
        "'{value}' is not a distribution: type a number, a formula such as \
         =SIM.NORMAL(100, 10), or pg_prob's text form"
    ))
}

/// Summary statistics of one cell, for the app: mean, sd, p5, p50, p95 and
/// a histogram of `bins` bins.
pub fn describe(dist: &Dist, runs: i32, key: &str, bins: usize) -> serde_json::Value {
    let values = draws(dist, runs, key);
    let at = |p: f64| summary("percentile", &values, Some(p), None);
    let (lo, hi) = (values.first().copied(), values.last().copied());
    let mut counts = vec![0u64; bins.max(1)];
    if let (Some(lo), Some(hi)) = (lo, hi) {
        if hi > lo && lo.is_finite() && hi.is_finite() {
            for v in &values {
                let i = (((v - lo) / (hi - lo)) * counts.len() as f64) as usize;
                let last = counts.len() - 1;
                counts[i.min(last)] += 1;
            }
        } else {
            counts[0] = values.len() as u64;
        }
    }
    serde_json::json!({
        "mean": summary("mean", &values, None, None),
        "sd": summary("sd", &values, None, None),
        "p5": at(0.05), "p50": at(0.5), "p95": at(0.95),
        "min": lo, "max": hi,
        "runs": values.len(),
        "histogram": counts,
    })
}

/// Summary statistics and a histogram of one distribution cell, from the
/// same draws as the sheet's own summaries.
pub fn describe_cell(
    sheet: &str,
    id: pgrx::Uuid,
    column: &str,
) -> Result<serde_json::Value, String> {
    let loaded = crate::sheets::Sheet::load(sheet)?;
    let col = loaded.column(column)?;
    if crate::translate::Kind::of_type(&col.sql_type) != crate::translate::Kind::Dist {
        return Err(format!("Column '{column}' is not a distribution"));
    }
    let text = Spi::get_one_with_args::<String>(
        &format!(
            "SELECT {}::text FROM {} WHERE id = $1",
            ident::quote_ident(column),
            ident::view_name(sheet)
        ),
        &[id.into()],
    )
    .map_err(|e| e.to_string())?;
    let Some(dist) = text.as_deref().and_then(parse) else {
        return Ok(serde_json::Value::Null);
    };
    let key = format!("{sheet}/{id}");
    Ok(describe(&dist, loaded.runs, &key, 30))
}

/// Keep what every distribution cell says now, with a snapshot.
pub fn freeze(sheet: &str, snapshot_id: pgrx::Uuid) -> Result<(), String> {
    use crate::translate::Kind;
    let loaded = crate::sheets::Sheet::load(sheet)?;
    let view = ident::view_name(sheet);
    for column in loaded
        .columns
        .iter()
        .filter(|c| Kind::of_type(&c.sql_type) == Kind::Dist)
    {
        let cells: Vec<(pgrx::Uuid, String)> = Spi::connect(|client| {
            let rows = client.select(
                &format!(
                    "SELECT id, {0}::text FROM {view} WHERE {0} IS NOT NULL",
                    ident::quote_ident(&column.name)
                ),
                None,
                &[],
            )?;
            let mut cells = Vec::new();
            for row in rows {
                if let (Some(id), Some(text)) = (row.get(1)?, row.get(2)?) {
                    cells.push((id, text));
                }
            }
            Ok::<_, pgrx::spi::Error>(cells)
        })
        .map_err(|e| e.to_string())?;
        for (id, text) in cells {
            let Some(dist) = parse(&text) else { continue };
            let d = describe(&dist, loaded.runs, &format!("{sheet}/{id}"), 1);
            Spi::run_with_args(
                "INSERT INTO pgsheet._forecasts
                     (snapshot_id, sheet_name, entity_id, col_name, recipe, mean, sd, p5, p50, p95)
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)",
                &[
                    snapshot_id.into(),
                    sheet.into(),
                    id.into(),
                    column.name.as_str().into(),
                    text.into(),
                    d["mean"].as_f64().into(),
                    d["sd"].as_f64().into(),
                    d["p5"].as_f64().into(),
                    d["p50"].as_f64().into(),
                    d["p95"].as_f64().into(),
                ],
            )
            .map_err(|e| e.to_string())?;
        }
    }
    Ok(())
}

/// Set a sheet's number of runs and rebuild its view.
pub fn set_runs(sheet: &str, runs: i32) -> Result<bool, String> {
    if !(1..=MAX_RUNS).contains(&runs) {
        return Err(format!(
            "The number of runs must be between 1 and 1,000,000, not {runs}"
        ));
    }
    governance::require_owner(sheet)?;
    Spi::run_with_args(
        "UPDATE pgsheet._sheets SET simulation_runs = $2 WHERE name = $1",
        &[sheet.into(), runs.into()],
    )
    .map_err(|e| e.to_string())?;
    crate::sheets::rebuild_merged_view(sheet)?;
    Ok(true)
}

/// A sheet's number of runs.
pub fn runs_of(sheet: &str) -> i32 {
    Spi::get_one_with_args::<i32>(
        "SELECT simulation_runs FROM pgsheet._sheets WHERE name = $1",
        &[sheet.into()],
    )
    .ok()
    .flatten()
    .unwrap_or(DEFAULT_RUNS)
}

/// The key of a row's draws, as SQL: the same for every column of the row,
/// so that a summary of a column equals the one shown for it.
pub fn row_key_sql(sheet: &str, id: &str) -> String {
    format!(
        "({} || {id}::text)",
        ident::quote_literal(&format!("{sheet}/"))
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use prob_core::constructors::{literal, normal};

    #[test]
    fn the_seed_is_stable() {
        assert_eq!(seed("deals/1"), seed("deals/1"));
        assert_ne!(seed("deals/1"), seed("deals/2"));
        // FNV-1a of the empty key is its offset basis
        assert_eq!(seed("") as u64, 0xcbf2_9ce4_8422_2325);
    }

    #[test]
    fn summaries() {
        let values = draws(&normal(100.0, 10.0).unwrap(), 20_000, "k");
        let mean = summary("mean", &values, None, None).unwrap();
        assert!((mean - 100.0).abs() < 0.5);
        let sd = summary("sd", &values, None, None).unwrap();
        assert!((sd - 10.0).abs() < 0.5);
        let p = summary("above", &values, Some(100.0), None).unwrap();
        assert!((p - 0.5).abs() < 0.02);
        assert!(summary("percentile", &values, Some(2.0), None).is_none());
        assert_eq!(
            draws(&normal(1.0, 1.0).unwrap(), 10, "x"),
            draws(&normal(1.0, 1.0).unwrap(), 10, "x")
        );
        let certain = draws(&literal(3.0), 5, "k");
        assert_eq!(
            summary("between", &certain, Some(2.0), Some(4.0)),
            Some(1.0)
        );
    }

    #[test]
    fn typed_values() {
        assert_eq!(
            typed("120").unwrap(),
            r#"{"t":"literal","p":{"Literal":{"value":120.0}}}"#
        );
        assert!(typed("about ten").unwrap_err().contains("distribution"));
        let text = r#"{"t":"uniform","p":{"Uniform":{"min":0.0,"max":2.0}}}"#;
        assert_eq!(typed(text).unwrap(), text);
    }

    #[test]
    fn a_description_for_the_app() {
        let d = describe(&normal(0.0, 1.0).unwrap(), 1000, "k", 10);
        assert_eq!(d["histogram"].as_array().unwrap().len(), 10);
        assert_eq!(d["runs"], 1000);
        let c = describe(&literal(5.0), 100, "k", 4);
        assert_eq!(c["histogram"][0], 100);
    }
}
