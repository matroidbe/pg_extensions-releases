//! Simulations: what a distribution column adds up to, how sure that is, and
//! which rows drive it. Stored like pivots and charts. See
//! design/pg_sheet/simulation.md.

use pgrx::prelude::*;
use prob_core::sample::{make_rng, Sampler};
use prob_core::{Dist, DistParams, DistType};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value as Json};

use crate::ident;
use crate::sheets::Sheet;
use crate::simulation::{self, summary};
use crate::translate::Kind;

const MAX_NAME: usize = 63;
const MAX_GROUPS: i64 = 50;
const DRIVERS: usize = 10;
const BINS: usize = 40;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Definition {
    /// A distribution column; its rows are added up.
    pub value: String,
    /// Totals per group of this column.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub by: Option<String>,
    /// The chance that the total reaches it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target: Option<f64>,
    /// Names a row among the drivers.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    /// Only the rows of this filter: a definition, or the name of a saved one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub filter: Option<Json>,
}

impl Definition {
    fn columns_mut(&mut self) -> impl Iterator<Item = &mut String> {
        std::iter::once(&mut self.value)
            .chain(self.by.as_mut())
            .chain(self.label.as_mut())
    }

    fn check(&self, sheet: &Sheet) -> Result<(), String> {
        let value = sheet.column(&self.value)?;
        if Kind::of_type(&value.sql_type) != Kind::Dist {
            return Err(format!(
                "Column '{}' is not a distribution: a simulation adds up a column made with \
                 SIM functions, or of type dist",
                self.value
            ));
        }
        for column in self.by.iter().chain(self.label.iter()) {
            let found = sheet.column(column)?;
            if Kind::of_type(&found.sql_type) == Kind::Dist {
                return Err(format!(
                    "Column '{column}' is a distribution; group and name rows by another column"
                ));
            }
        }
        if let Some(filter) = &self.filter {
            crate::filters::resolve(sheet.name(), filter)?;
        }
        if let Some(target) = self.target {
            if !target.is_finite() {
                return Err("The target must be a number".to_string());
            }
        }
        if let Some(by) = &self.by {
            let groups = Spi::get_one::<i64>(&format!(
                "SELECT count(DISTINCT {}::text) FROM {}",
                ident::quote_ident(by),
                ident::view_name(sheet.name())
            ))
            .map_err(|e| e.to_string())?
            .unwrap_or(0);
            if groups > MAX_GROUPS {
                return Err(format!(
                    "Column '{by}' has {groups} different values; a simulation shows at most \
                     {MAX_GROUPS} groups"
                ));
            }
        }
        Ok(())
    }
}

pub fn set(name: &str, sheet: &str, definition: Json) -> Result<(), String> {
    crate::governance::require_owner(sheet)?;
    crate::governance::require_owner_of("_simulations", name)?;
    if name.trim() != name || name.is_empty() || name.len() > MAX_NAME {
        return Err(format!(
            "Invalid simulation name '{name}': use 1 to {MAX_NAME} bytes without surrounding spaces"
        ));
    }
    let definition: Definition = serde_json::from_value(definition)
        .map_err(|e| format!("The simulation is not valid: {e}"))?;
    definition.check(&Sheet::load(sheet)?)?;
    Spi::run_with_args(
        "INSERT INTO pgsheet._simulations (name, sheet_name, definition) VALUES ($1, $2, $3)
         ON CONFLICT (name) DO UPDATE SET sheet_name = $2, definition = $3",
        &[
            name.into(),
            sheet.into(),
            pgrx::JsonB(json!(definition)).into(),
        ],
    )
    .map_err(|e| e.to_string())
}

pub fn drop(name: &str) -> Result<(), String> {
    crate::governance::require_owner_of("_simulations", name)?;
    let found = Spi::get_one_with_args::<i64>(
        "WITH gone AS (DELETE FROM pgsheet._simulations WHERE name = $1 RETURNING 1)
         SELECT count(*) FROM gone",
        &[name.into()],
    );
    if found.map_err(|e| e.to_string())? != Some(1) {
        return Err(format!("There is no simulation named '{name}'"));
    }
    Ok(())
}

pub fn all() -> Result<Vec<(String, String, pgrx::JsonB)>, String> {
    Spi::connect(|client| {
        let table = client.select(
            "SELECT name, sheet_name, definition FROM pgsheet._simulations ORDER BY name",
            None,
            &[],
        )?;
        let mut found = Vec::new();
        for row in table {
            if let (Some(name), Some(sheet), Some(definition)) =
                (row.get(1)?, row.get(2)?, row.get(3)?)
            {
                found.push((name, sheet, definition));
            }
        }
        Ok::<_, pgrx::spi::Error>(found)
    })
    .map_err(|e| e.to_string())
}

fn of_sheet(sheet: &str) -> Result<Vec<(String, Definition)>, String> {
    let mut found = Vec::new();
    for (name, of, definition) in all()? {
        if of == sheet {
            let definition = serde_json::from_value(definition.0).map_err(|e| e.to_string())?;
            found.push((name, definition));
        }
    }
    Ok(found)
}

/// The first simulation that uses a column.
pub fn user_of(sheet: &str, column: &str) -> Result<Option<String>, String> {
    for (name, mut definition) in of_sheet(sheet)? {
        let in_filter = definition
            .filter
            .as_ref()
            .is_some_and(|f| crate::filters::uses(f, column));
        if in_filter || definition.columns_mut().any(|c| c == column) {
            return Ok(Some(name));
        }
    }
    Ok(None)
}

pub fn rename_column(sheet: &str, old: &str, new: &str) -> Result<(), String> {
    for (name, mut definition) in of_sheet(sheet)? {
        for column in definition.columns_mut().filter(|c| *c == old) {
            *column = new.to_string();
        }
        if let Some(filter) = &definition.filter {
            definition.filter = Some(crate::filters::renamed(filter, old, new)?);
        }
        Spi::run_with_args(
            "UPDATE pgsheet._simulations SET definition = $2 WHERE name = $1 AND definition <> $2",
            &[name.into(), pgrx::JsonB(json!(definition)).into()],
        )
        .map_err(|e| e.to_string())?;
    }
    Ok(())
}

/// The first simulation that uses a saved filter.
pub fn using_filter(filter: &str) -> Result<Option<String>, String> {
    for (name, _, definition) in all()? {
        if definition.0.get("filter").and_then(Json::as_str) == Some(filter) {
            return Ok(Some(name));
        }
    }
    Ok(None)
}

/// A row of the simulation: its distribution, group and name.
struct Line {
    id: String,
    dist: Dist,
    group: Option<String>,
    label: Option<String>,
}

fn lines(sheet: &Sheet, definition: &Definition, label: Option<&str>) -> Result<Vec<Line>, String> {
    let text = |column: Option<&str>| match column {
        Some(c) => format!("{}::text", ident::quote_ident(c)),
        None => "NULL::text".to_string(),
    };
    let value = ident::quote_ident(&definition.value);
    let sql = format!(
        "SELECT id::text, {value}::text, {}, {} FROM {} WHERE {value} IS NOT NULL AND ({}) ORDER BY id",
        text(definition.by.as_deref()),
        text(label),
        ident::view_name(sheet.name()),
        match &definition.filter {
            Some(filter) => crate::filters::resolve(sheet.name(), filter)?,
            None => "true".to_string(),
        }
    );
    Spi::connect(|client| {
        let mut found = Vec::new();
        for row in client.select(&sql, None, &[])? {
            let id: String = row.get(1)?.unwrap_or_default();
            let Some(dist) = row.get::<String>(2)?.as_deref().and_then(simulation::parse) else {
                continue;
            };
            found.push(Line {
                id,
                dist,
                group: row.get(3)?,
                label: row.get(4)?,
            });
        }
        Ok::<_, pgrx::spi::Error>(found)
    })
    .map_err(|e| e.to_string())
}

/// The first text column of the source table, to name rows by.
fn first_text_column(sheet: &Sheet) -> Result<Option<String>, String> {
    let order = sheet.source_order()?;
    let mut columns: Vec<_> = sheet
        .columns
        .iter()
        .filter(|c| c.name != "id" && Kind::of_type(&c.sql_type) == Kind::Text)
        .collect();
    columns.sort_by_key(|c| {
        order
            .iter()
            .position(|o| *o == c.name)
            .unwrap_or(usize::MAX)
    });
    Ok(columns.first().map(|c| c.name.clone()))
}

/// Mean, sd, percentiles and a histogram of sorted draws.
fn spread(values: &[f64], bins: usize) -> Json {
    let at = |p: f64| summary("percentile", values, Some(p), None);
    let mut counts = vec![0u64; bins];
    let (lo, hi) = (values.first().copied(), values.last().copied());
    if let (Some(lo), Some(hi)) = (lo, hi) {
        if bins > 0 && hi > lo && lo.is_finite() && hi.is_finite() {
            for v in values {
                let i = (((v - lo) / (hi - lo)) * bins as f64) as usize;
                counts[i.min(bins - 1)] += 1;
            }
        } else if bins > 0 {
            counts[0] = values.len() as u64;
        }
    }
    json!({
        "mean": summary("mean", values, None, None),
        "sd": summary("sd", values, None, None),
        "p5": at(0.05), "p50": at(0.5), "p95": at(0.95),
        "min": lo, "max": hi,
        "histogram": counts,
    })
}

/// The total, the chance of the target, the groups and the drivers, from
/// the current data.
pub fn read(name: &str) -> Result<Json, String> {
    let (sheet_name, definition) = all()?
        .into_iter()
        .find(|(n, _, _)| n == name)
        .ok_or_else(|| format!("There is no simulation named '{name}'"))
        .and_then(|(_, sheet, d)| {
            let definition: Definition = serde_json::from_value(d.0).map_err(|e| e.to_string())?;
            Ok((sheet, definition))
        })?;
    let sheet = Sheet::load(&sheet_name)?;
    let label = match &definition.label {
        Some(label) => Some(label.clone()),
        None => first_text_column(&sheet)?,
    };
    let lines = lines(&sheet, &definition, label.as_deref())?;

    // Groups in the order of their names, the empty one last
    let mut groups: Vec<Option<String>> = Vec::new();
    if definition.by.is_some() {
        for line in &lines {
            if !groups.contains(&line.group) {
                groups.push(line.group.clone());
            }
        }
        groups.sort_by(|a, b| match (a, b) {
            (None, None) => std::cmp::Ordering::Equal,
            (None, _) => std::cmp::Ordering::Greater,
            (_, None) => std::cmp::Ordering::Less,
            (Some(a), Some(b)) => a.cmp(b),
        });
    }
    let group_of: Vec<Option<usize>> = lines
        .iter()
        .map(|l| groups.iter().position(|g| *g == l.group))
        .collect();

    let total = Dist {
        dist_type: DistType::Sum,
        params: DistParams::Terms {
            terms: lines.iter().map(|l| l.dist.clone()).collect(),
        },
    };
    let runs = sheet.runs.clamp(1, simulation::MAX_RUNS) as usize;
    let mut rng = make_rng(Some(simulation::seed(&format!(
        "{sheet_name}/simulation/{name}"
    ))));
    let mut sampler = Sampler::new(&total);
    let n = lines.len();
    let (mut sums, mut products) = (vec![0.0f64; n], vec![0.0f64; n]);
    let mut totals = Vec::with_capacity(runs);
    let mut group_totals = vec![Vec::with_capacity(runs); groups.len()];
    let mut values = Vec::with_capacity(n);
    let mut by_group = vec![0.0f64; groups.len()];
    for _ in 0..runs {
        sampler.draw_terms(&mut *rng, &mut values);
        let t: f64 = values.iter().sum();
        by_group.iter_mut().for_each(|g| *g = 0.0);
        for (i, v) in values.iter().enumerate() {
            sums[i] += v;
            products[i] += v * t;
            if let Some(g) = group_of[i] {
                by_group[g] += v;
            }
        }
        for (g, v) in by_group.iter().enumerate() {
            group_totals[g].push(*v);
        }
        totals.push(t);
    }

    let r = runs as f64;
    let mean = totals.iter().sum::<f64>() / r;
    let variance = totals.iter().map(|t| (t - mean).powi(2)).sum::<f64>() / r;
    let chance = definition
        .target
        .map(|target| totals.iter().filter(|t| **t >= target).count() as f64 / r);
    totals.sort_by(|a, b| a.total_cmp(b));

    let mut drivers: Vec<Json> = lines
        .iter()
        .enumerate()
        .map(|(i, line)| {
            let covariance = products[i] / r - (sums[i] / r) * mean;
            let share = if variance > 0.0 {
                covariance / variance
            } else {
                0.0
            };
            json!({
                "id": line.id,
                "label": line.label.clone().unwrap_or_else(|| line.id.chars().take(8).collect()),
                "group": line.group,
                "mean": sums[i] / r,
                "share": share,
            })
        })
        .collect();
    drivers.sort_by(|a, b| {
        let share = |d: &Json| d["share"].as_f64().unwrap_or(0.0);
        share(b).total_cmp(&share(a))
    });
    drivers.truncate(DRIVERS);

    let groups: Vec<Json> = groups
        .iter()
        .zip(group_totals.iter_mut())
        .map(|(label, draws)| {
            draws.sort_by(|a, b| a.total_cmp(b));
            let mut shown = spread(draws, 0);
            shown["label"] = json!(label);
            if let Some(map) = shown.as_object_mut() {
                map.remove("histogram");
            }
            shown
        })
        .collect();

    Ok(json!({
        "value": definition.value,
        "by": definition.by,
        "target": definition.target,
        "label": label,
        "runs": runs,
        "rows": n,
        "total": spread(&totals, BINS),
        "chance": chance,
        "groups": groups,
        "drivers": drivers,
    }))
}
