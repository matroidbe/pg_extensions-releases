//! Models: one column of a sheet learned from others, with pg_augur. The
//! definition is checked here and becomes an Augur experiment. See
//! design/pg_sheet/models.md.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use serde_json::Value as Json;

use crate::translate::Kind;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Definition {
    /// The column to predict.
    pub predict: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub features: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub transforms: BTreeMap<String, Transforms>,
    /// The rows to learn from: a filter, or a saved filter's name.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub filter: Option<Json>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub action: Option<Json>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub test: Option<f64>,
    /// Cross-validation folds to choose the algorithm.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub folds: Option<i64>,
    /// A date column: the newest rows are the test rows.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub split_by: Option<String>,
}

/// pg_augur's pipeline steps for one column.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Transforms {
    /// A strategy, or a number to fill in.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub impute: Option<Json>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub encode: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scale: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub transform: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub winsorize: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub vectorize: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub missing_indicator: Option<bool>,
}

/// What the experiment needs to know of a feature.
#[derive(Debug, Clone)]
pub struct Feature {
    pub name: String,
    pub kind: Kind,
    /// Different values, to choose an encoding.
    pub distinct: i64,
}

/// A plain identifier, as Augur's language takes it for algorithms.
fn is_ident(text: &str) -> bool {
    let mut chars = text.chars();
    chars
        .next()
        .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

/// A model's name: a lowercase identifier.
pub fn check_name(name: &str) -> Result<(), String> {
    let mut chars = name.chars();
    let ok = name.len() <= 63
        && chars
            .next()
            .is_some_and(|c| c.is_ascii_lowercase() || c == '_')
        && chars.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_');
    match ok {
        true => Ok(()),
        false => Err(format!(
            "Invalid model name '{name}': use lowercase letters, digits and _, starting with a letter, \
             such as deal_win"
        )),
    }
}

const IMPUTE: &[&str] = &["mean", "median", "mode", "drop"];
const ENCODE: &[&str] = &["onehot", "label", "target", "frequency"];
const SCALE: &[&str] = &["standard", "minmax", "robust", "maxabs", "none"];
const TRANSFORM: &[&str] = &["yeo_johnson", "quantile"];
const WINSORIZE: &[(&str, &str)] = &[("iqr", "1.5"), ("zscore", "3")];
const VECTORIZE: &[&str] = &["tfidf"];
/// Above this many different values, text is encoded by the target's mean.
const ONEHOT_UP_TO: i64 = 15;

impl Definition {
    pub fn task_for(&self, target: Kind) -> Result<&'static str, String> {
        match self.task.as_deref() {
            Some("classification") => Ok("classification"),
            Some("regression") if target == Kind::Number => Ok("regression"),
            Some("regression") => Err(format!(
                "Column '{}' does not hold numbers: regression predicts a number; use classification",
                self.predict
            )),
            Some(other) => Err(format!("Unknown task '{other}': use classification or regression")),
            None if target == Kind::Number => Ok("regression"),
            None => Ok("classification"),
        }
    }

    /// The step that trains: compare, create or tune.
    fn action_line(&self) -> Result<String, String> {
        let wrong = || {
            "The action is \"compare\", {\"create\": \"<algorithm>\"} or {\"tune\": \"<algorithm>\"}".to_string()
        };
        match &self.action {
            None => Ok("compare".to_string()),
            Some(Json::String(word)) if word == "compare" => Ok("compare".to_string()),
            Some(Json::Object(object)) if object.len() == 1 => {
                let (verb, algorithm) = object.iter().next().ok_or_else(wrong)?;
                if verb != "create" && verb != "tune" {
                    return Err(wrong());
                }
                match algorithm.as_str() {
                    Some(a) if is_ident(a) => Ok(format!("{verb} {a}")),
                    _ => Err(format!(
                        "Unknown algorithm {algorithm}: name one such as xgboost or rf"
                    )),
                }
            }
            _ => Err(wrong()),
        }
    }

    /// The columns it uses, to guard and rename them.
    pub fn columns_mut(&mut self) -> impl Iterator<Item = &mut String> {
        std::iter::once(&mut self.predict)
            .chain(self.features.iter_mut().flatten())
            .chain(self.split_by.as_mut())
    }
}

/// One step of the pipeline for one column.
fn steps_for(
    feature: &Feature,
    given: Option<&Transforms>,
) -> Result<Vec<(String, usize)>, String> {
    let name = &feature.name;
    let given = given.cloned().unwrap_or_default();
    let mut steps = Vec::new();
    let number = feature.kind == Kind::Number;
    let text = matches!(feature.kind, Kind::Text | Kind::Unknown);
    let only = |what: &str, ok: bool, key: &str| -> Result<(), String> {
        match ok {
            true => Ok(()),
            false => Err(format!(
                "'{key}' works on {what}; column '{name}' does not hold them"
            )),
        }
    };
    let word = |key: &str, value: &str, allowed: &[&str]| -> Result<String, String> {
        match allowed.contains(&value) {
            true => Ok(value.to_string()),
            false => Err(format!(
                "Unknown {key} '{value}' for '{name}': use one of {}",
                allowed.join(", ")
            )),
        }
    };
    // The order is the order the lines are written in: each is (line, rank)
    if given.missing_indicator == Some(true) {
        steps.push(("missing_indicator".to_string(), 0));
    }
    let impute = match &given.impute {
        Some(Json::Number(n)) => Some(format!("impute constant {n}")),
        Some(Json::String(s)) => Some(format!("impute {}", word("impute", s, IMPUTE)?)),
        Some(other) => {
            return Err(format!(
                "'impute' of '{name}' is a strategy or a number, not {other}"
            ))
        }
        None if number => Some("impute median".to_string()),
        None if text && given.vectorize.is_none() => Some("impute mode".to_string()),
        None => None,
    };
    if let Some(line) = impute {
        // Strategies first, constants after, in a fixed order
        let rank = match line.as_str() {
            "impute mean" => 1,
            "impute median" => 2,
            "impute mode" => 3,
            "impute drop" => 4,
            _ => 5,
        };
        steps.push((line, rank));
    }
    if let Some(w) = &given.winsorize {
        only("numbers", number, "winsorize")?;
        let Some((method, by)) = WINSORIZE.iter().find(|(m, _)| m == w) else {
            return Err(format!(
                "Unknown winsorize '{w}' for '{name}': use iqr or zscore"
            ));
        };
        steps.push((format!("winsorize {method} {by}"), 6));
    }
    if let Some(t) = &given.transform {
        only("numbers", number, "transform")?;
        steps.push((format!("transform {}", word("transform", t, TRANSFORM)?), 7));
    }
    match &given.scale {
        Some(s) => {
            only("numbers", number, "scale")?;
            steps.push((format!("scale {}", word("scale", s, SCALE)?), 8));
        }
        None if number => steps.push(("scale standard".to_string(), 8)),
        None => {}
    }
    match (&given.encode, &given.vectorize) {
        (Some(_), Some(_)) => {
            return Err(format!(
                "Column '{name}' is either encoded or vectorized, not both"
            ))
        }
        (Some(e), None) => {
            only("text", text || feature.kind == Kind::Bool, "encode")?;
            steps.push((format!("encode {}", word("encode", e, ENCODE)?), 9));
        }
        (None, Some(v)) => {
            only("text", text, "vectorize")?;
            steps.push((
                format!("vectorize {}", word("vectorize", v, VECTORIZE)?),
                10,
            ));
        }
        (None, None) if text && feature.distinct > ONEHOT_UP_TO => {
            steps.push(("encode target".to_string(), 9))
        }
        (None, None) if text => steps.push(("encode onehot".to_string(), 9)),
        (None, None) => {}
    }
    if matches!(feature.kind, Kind::Date | Kind::Timestamp) {
        steps.push(("extract_datetime".to_string(), 11));
    }
    Ok(steps)
}

/// The Augur experiment of a model.
pub fn experiment(
    name: &str,
    definition: &Definition,
    view: &str,
    target: (&str, Kind),
    features: &[Feature],
) -> Result<String, String> {
    check_name(name)?;
    let (alias, target_kind) = target;
    let task = definition.task_for(target_kind)?;
    let chosen: Vec<&Feature> = match &definition.features {
        Some(names) if names.is_empty() => {
            return Err("A model needs at least one feature".to_string())
        }
        Some(names) => names
            .iter()
            .map(|n| {
                features
                    .iter()
                    .find(|f| f.name == *n)
                    .ok_or_else(|| format!("The sheet has no column '{n}' to learn from"))
            })
            .collect::<Result<_, _>>()?,
        None => features.iter().collect(),
    };
    for key in definition.transforms.keys() {
        if !chosen.iter().any(|f| f.name == *key) {
            return Err(format!(
                "Column '{key}' has transforms but is not a feature of the model"
            ));
        }
    }
    if let Some(test) = definition.test {
        if !(test > 0.0 && test < 1.0) {
            return Err(
                "'test' is the share of rows held out: between 0 and 1, such as 0.2".to_string(),
            );
        }
    }
    // Lines in a fixed order, each with the columns it applies to
    let mut lines: Vec<(usize, String, Vec<String>)> = Vec::new();
    for feature in &chosen {
        if feature.name.contains('"') {
            return Err(format!(
                "Column '{}' has a double quote in its name; rename it to learn from it",
                feature.name
            ));
        }
        for (line, rank) in steps_for(feature, definition.transforms.get(&feature.name))? {
            let quoted = format!("\"{}\"", feature.name);
            match lines.iter_mut().find(|(r, l, _)| *r == rank && *l == line) {
                Some((_, _, columns)) => columns.push(quoted),
                None => lines.push((rank, line, vec![quoted])),
            }
        }
    }
    lines.sort_by_key(|(rank, _, _)| *rank);
    let test = definition.test.unwrap_or(0.2);
    let folds = definition.folds.unwrap_or(5);
    if !(3..=10).contains(&folds) {
        return Err("'folds' is the number of cross-validation folds: 3 to 10".to_string());
    }
    if let Some(by) = &definition.split_by {
        let found = features.iter().find(|f| &f.name == by);
        match found.map(|f| f.kind) {
            None => return Err(format!("The sheet has no column '{by}' to split by")),
            Some(Kind::Date | Kind::Timestamp) => {}
            Some(_) => {
                return Err(format!(
                    "Column '{by}' is not a date: the newest rows are found by a date"
                ))
            }
        }
    }
    let mut out = format!(
        "experiment {name} {{\n    data: \"{view}\"\n    target: {alias}\n    task: {task}\n    split test: {test}, folds: {folds}, seed: 42\n    pipeline {{\n"
    );
    for (_, line, columns) in &lines {
        out.push_str(&format!("        {line} [{}]\n", columns.join(", ")));
    }
    out.push_str(&format!("    }}\n    {}\n}}\n", definition.action_line()?));
    Ok(out)
}

// --- In the database -------------------------------------------------------

use pgrx::prelude::*;
use serde_json::json;

use crate::ident::quote_ident;
use crate::sheets::Sheet;

/// Algorithms whose models SHAP can explain: trees or coefficients.
const EXPLAINED: &[&str] = &[
    "dt", "rf", "xgboost", "lightgbm", "ridge", "lasso", "et", "gbr", "gbc",
];

/// Above this many rows to learn from, `train_model` trains in pg_augur's
/// worker unless told otherwise.
const BACKGROUND_ROWS: i64 = 50_000;

/// pg_augur can train in the background here: 0.5.0 or later, and its worker
/// runs (pg_augur in `shared_preload_libraries`).
fn require_worker() -> Result<(), String> {
    let (has, runs) = Spi::get_two::<bool, bool>(
        "SELECT pg_catalog.to_regprocedure('pgaugur.start_experiment(text,boolean)') IS NOT NULL,
                EXISTS (SELECT 1 FROM pg_catalog.pg_stat_activity
                        WHERE backend_type = 'pg_augur_training' AND datname = current_database())",
    )
    .map_err(error)?;
    if has != Some(true) {
        return Err("Training in the background needs pg_augur 0.5.0 or later".into());
    }
    if runs != Some(true) {
        return Err("pg_augur's training worker is not running for this database: add pg_augur to shared_preload_libraries and set pg_augur.training_database to this database, or train with background => false".into());
    }
    Ok(())
}

/// A training in pg_augur's worker, as `_models.training` keeps it, with the
/// job's state now. `None` when there is none.
fn training_of(name: &str) -> Result<Option<Json>, String> {
    let kept = Spi::get_one_with_args::<pgrx::JsonB>(
        "SELECT training FROM pgsheet._models WHERE name = $1",
        &[name.into()],
    )
    .map_err(error)?
    .map(|j| j.0);
    let Some(mut training) = kept else {
        return Ok(None);
    };
    if training.get("failed").is_some() {
        return Ok(Some(training));
    }
    let job = training.get("job").and_then(Json::as_i64).unwrap_or(0);
    let state = Spi::get_one_with_args::<pgrx::JsonB>(
        "SELECT jsonb_build_object('state', j.state, 'progress', j.progress, 'step', j.current_step,
                                   'error', j.error_message, 'best', j.best_result,
                                   'alive', j.worker_pid IS NULL OR EXISTS (
                                       SELECT 1 FROM pg_catalog.pg_stat_activity a WHERE a.pid = j.worker_pid))
         FROM pgaugur.training_jobs j WHERE j.id = $1",
        &[job.into()],
    )
    .map_err(error)?
    .map(|j| j.0)
    .unwrap_or_else(|| json!({"state": "failed", "error": "pg_augur has no such job"}));
    let mut state_name = state["state"].as_str().unwrap_or("failed").to_string();
    let mut why = state["error"].as_str().map(str::to_string);
    // A job claimed by a worker that is gone will never finish
    if matches!(state_name.as_str(), "setup" | "training") && state["alive"] == json!(false) {
        state_name = "failed".into();
        why = Some("pg_augur's training worker stopped during the training".into());
    }
    if let Some(object) = training.as_object_mut() {
        object.insert("state".into(), json!(state_name));
        object.insert("progress".into(), state["progress"].clone());
        object.insert("step".into(), state["step"].clone());
        object.insert("best".into(), state["best"].clone());
        if let Some(why) = why {
            object.insert("error".into(), json!(why));
        }
    }
    Ok(Some(training))
}

/// Finishes a training done in pg_augur's worker, as a waited one finishes,
/// when the caller may change the model's sheet. Returns whether it changed.
fn finish_background(name: &str, sheet_name: &str) -> Result<bool, String> {
    let Some(training) = training_of(name)? else {
        return Ok(false);
    };
    if crate::governance::require_owner(sheet_name).is_err() {
        return Ok(false);
    }
    match training["state"].as_str().unwrap_or("") {
        "completed" => {
            let best = &training["best"];
            let run = best["run_id"].as_i64().unwrap_or(0);
            let ran = best["actions"]
                .as_array()
                .into_iter()
                .flatten()
                .rev()
                .find(|a| a["model_id"].as_i64().is_some())
                .map(|a| {
                    json!({
                        "action": a["action"],
                        "algorithm": a["algorithm"],
                        "metrics": plain_metrics(&a["metrics"]),
                        "model_id": a["model_id"],
                        "run_id": run,
                    })
                });
            let Some(ran) = ran else {
                return keep_failure(name, &training, "pg_augur trained no model");
            };
            let started = training["started_at"].as_str().unwrap_or("").to_string();
            let rows = training["rows"].as_i64().unwrap_or(0);
            finish(name, ran, &started, rows)?;
            let job = training["job"].as_i64().unwrap_or(0);
            tell_once(
                name,
                sheet_name,
                job,
                "model_trained",
                &format!("Model \"{name}\" of sheet \"{sheet_name}\" finished training in the background. Open it to see how it does."),
            )?;
            Ok(true)
        }
        "failed" | "cancelled" if training.get("failed").is_none() => {
            let why = training["error"]
                .as_str()
                .unwrap_or("pg_augur gave no reason")
                .to_string();
            keep_failure(name, &training, &why)?;
            let job = training["job"].as_i64().unwrap_or(0);
            tell_once(
                name,
                sheet_name,
                job,
                "model_training_failed",
                &format!("Model \"{name}\" of sheet \"{sheet_name}\" failed to train in the background: {why}"),
            )?;
            Ok(true)
        }
        _ => Ok(false),
    }
}

/// Keeps why a background training failed, until the next training.
fn keep_failure(name: &str, training: &Json, why: &str) -> Result<bool, String> {
    let mut kept = training.clone();
    if let Some(object) = kept.as_object_mut() {
        object.insert("failed".into(), json!(why));
        object.remove("best");
    }
    Spi::run_with_args(
        "UPDATE pgsheet._models SET training = $2 WHERE name = $1",
        &[name.into(), pgrx::JsonB(kept).into()],
    )
    .map_err(error)?;
    Ok(true)
}

fn error(e: impl ToString) -> String {
    e.to_string()
}

/// pg_augur's experiments must be there.
fn require_pg_augur() -> Result<(), String> {
    let there = Spi::get_one::<bool>(
        "SELECT pg_catalog.to_regprocedure('pgaugur.experiment(text,boolean)') IS NOT NULL",
    )
    .map_err(error)?
    .unwrap_or(false);
    match there {
        true => Ok(()),
        false => Err(
            "Training a model needs the pg_augur extension: CREATE EXTENSION pg_augur".to_string(),
        ),
    }
}

/// The view a model learns from.
pub fn train_view(name: &str) -> String {
    format!("pgsheet.{}", quote_ident(&format!("_train_{name}")))
}

/// The view's name as pg_augur's experiment takes it: schema.table, plain.
fn train_relation(name: &str) -> String {
    format!("pgsheet._train_{name}")
}

/// The target's name in the training view: an identifier, for Augur.
fn target_alias(predict: &str, features: &[Feature]) -> String {
    let plain = predict
        .chars()
        .next()
        .is_some_and(|c| c.is_ascii_lowercase() || c == '_')
        && predict
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_');
    let mut alias = if plain {
        predict.to_string()
    } else {
        "target".to_string()
    };
    while features.iter().any(|f| f.name == alias) {
        alias.push('_');
    }
    alias
}

/// What a definition becomes on its sheet: the features, the target's alias
/// and kind, the rows' condition and the experiment.
struct Prepared {
    features: Vec<Feature>,
    alias: String,
    condition: String,
    experiment: String,
}

fn prepare(name: &str, sheet: &Sheet, definition: &Definition) -> Result<Prepared, String> {
    let target = sheet.column(&definition.predict)?;
    let target_kind = Kind::of_type(&target.sql_type);
    if target_kind == Kind::Dist {
        return Err(format!(
            "Column '{}' is a distribution: a model predicts a value",
            definition.predict
        ));
    }
    let condition = match &definition.filter {
        Some(filter) => crate::filters::resolve(sheet.name(), filter)?,
        None => "true".to_string(),
    };
    // Every column that can be learned from, unless the definition names them
    let candidates: Vec<&crate::sheets::Column> = sheet
        .columns
        .iter()
        .filter(|c| c.name != "id" && c.name != definition.predict)
        // Never its own or another model's predictions, unless named
        .filter(|c| {
            definition.features.is_some()
                || !c
                    .formula
                    .as_deref()
                    .is_some_and(crate::sheets::uses_predictions)
        })
        .collect();
    if let Some(names) = &definition.features {
        for n in names {
            let column = sheet.column(n)?;
            if n == &definition.predict {
                return Err(format!(
                    "Column '{n}' is what the model predicts; it can't also learn from it"
                ));
            }
            if Kind::of_type(&column.sql_type) == Kind::Dist {
                return Err(format!(
                    "Column '{n}' is a distribution; learn from SIM.MEAN of it in another column"
                ));
            }
        }
    }
    let usable: Vec<&crate::sheets::Column> = candidates
        .into_iter()
        .filter(|c| Kind::of_type(&c.sql_type) != Kind::Dist)
        .filter(|c| {
            definition.split_by.as_deref() == Some(c.name.as_str())
                || definition
                    .features
                    .as_ref()
                    .is_none_or(|names| names.contains(&c.name))
        })
        .collect();
    let view = crate::ident::view_name(sheet.name());
    let distinct = if usable.is_empty() {
        Vec::new()
    } else {
        let counts: Vec<String> = usable
            .iter()
            .map(|c| format!("count(DISTINCT {}::text)", quote_ident(&c.name)))
            .collect();
        Spi::get_one::<Vec<Option<i64>>>(&format!(
            "SELECT ARRAY[{}]::int8[] FROM {view} v WHERE {condition}",
            counts.join(", ")
        ))
        .map_err(error)?
        .unwrap_or_default()
    };
    let features: Vec<Feature> = usable
        .iter()
        .enumerate()
        .map(|(i, c)| Feature {
            name: c.name.clone(),
            kind: Kind::of_type(&c.sql_type),
            distinct: distinct.get(i).copied().flatten().unwrap_or(0),
        })
        .collect();
    let alias = target_alias(&definition.predict, &features);
    let experiment = experiment(
        name,
        definition,
        &train_relation(name),
        (&alias, target_kind),
        &features,
    )?;
    // The features it learns from, in the order the definition gives
    let features = match &definition.features {
        Some(names) => names
            .iter()
            .filter_map(|n| features.iter().find(|f| &f.name == n).cloned())
            .collect(),
        None => features,
    };
    Ok(Prepared {
        features,
        alias,
        condition,
        experiment,
    })
}

fn load(name: &str) -> Result<(String, Definition, Option<Json>), String> {
    let found = Spi::connect(|client| {
        let rows = client.select(
            "SELECT sheet_name, definition, result FROM pgsheet._models WHERE name = $1",
            None,
            &[name.into()],
        )?;
        let mut found = None;
        for row in rows {
            let sheet: Option<String> = row.get(1)?;
            let definition: Option<pgrx::JsonB> = row.get(2)?;
            let result: Option<pgrx::JsonB> = row.get(3)?;
            if let (Some(sheet), Some(definition)) = (sheet, definition) {
                found = Some((sheet, definition.0, result.map(|r| r.0)));
            }
        }
        Ok::<_, pgrx::spi::Error>(found)
    })
    .map_err(error)?;
    let (sheet, definition, result) =
        found.ok_or_else(|| format!("There is no model named '{name}'"))?;
    let definition = serde_json::from_value(definition).map_err(error)?;
    Ok((sheet, definition, result))
}

pub fn set(name: &str, sheet: &str, definition: Json) -> Result<(), String> {
    crate::governance::require_owner(sheet)?;
    crate::governance::require_owner_of("_models", name)?;
    check_name(name)?;
    let definition: Definition =
        serde_json::from_value(definition).map_err(|e| format!("The model is not valid: {e}"))?;
    prepare(name, &Sheet::load(sheet)?, &definition)?;
    Spi::run_with_args(
        "INSERT INTO pgsheet._models (name, sheet_name, definition) VALUES ($1, $2, $3)
         ON CONFLICT (name) DO UPDATE SET sheet_name = $2, definition = $3",
        &[
            name.into(),
            sheet.into(),
            pgrx::JsonB(json!(definition)).into(),
        ],
    )
    .map_err(error)
}

pub fn drop(name: &str) -> Result<(), String> {
    crate::governance::require_owner_of("_models", name)?;
    let found = Spi::get_one_with_args::<i64>(
        "WITH gone AS (DELETE FROM pgsheet._models WHERE name = $1 RETURNING 1)
         SELECT count(*) FROM gone",
        &[name.into()],
    );
    if found.map_err(error)? != Some(1) {
        return Err(format!("There is no model named '{name}'"));
    }
    Spi::run(&format!(
        "DROP VIEW IF EXISTS {}; DROP VIEW IF EXISTS {}; DROP VIEW IF EXISTS {}",
        train_view(name),
        holdout_view(name),
        score_view(name)
    ))
    .map_err(error)
}

pub fn all() -> Result<Vec<(String, String, pgrx::JsonB)>, String> {
    Spi::connect(|client| {
        let table = client.select(
            "SELECT name, sheet_name, definition FROM pgsheet._models ORDER BY name",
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
    .map_err(error)
}

fn of_sheet(sheet: &str) -> Result<Vec<(String, Definition)>, String> {
    let mut found = Vec::new();
    for (name, of, definition) in all()? {
        if of == sheet {
            found.push((name, serde_json::from_value(definition.0).map_err(error)?));
        }
    }
    Ok(found)
}

/// The first model that uses a column.
pub fn user_of(sheet: &str, column: &str) -> Result<Option<String>, String> {
    for (name, mut definition) in of_sheet(sheet)? {
        let in_filter = definition
            .filter
            .as_ref()
            .is_some_and(|f| crate::filters::uses(f, column));
        if in_filter
            || definition.transforms.contains_key(column)
            || definition.columns_mut().any(|c| c == column)
        {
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
        if let Some(t) = definition.transforms.remove(old) {
            definition.transforms.insert(new.to_string(), t);
        }
        if let Some(filter) = &definition.filter {
            definition.filter = Some(crate::filters::renamed(filter, old, new)?);
        }
        Spi::run_with_args(
            "UPDATE pgsheet._models SET definition = $2 WHERE name = $1 AND definition <> $2",
            &[name.into(), pgrx::JsonB(json!(definition)).into()],
        )
        .map_err(error)?;
    }
    Ok(())
}

/// The first model that learns from the rows of a saved filter.
pub fn using_filter(filter: &str) -> Result<Option<String>, String> {
    for (name, _, definition) in all()? {
        if definition.0.get("filter").and_then(Json::as_str) == Some(filter) {
            return Ok(Some(name));
        }
    }
    Ok(None)
}

/// Train the model now: pg_augur fits, compares and deploys it.
/// Trains a model, waiting or in pg_augur's worker (`background`: `None`
/// decides by the size of the training set and whether the worker runs).
pub fn train(name: &str, background: Option<bool>) -> Result<Json, String> {
    let (sheet_name, definition, _) = load(name)?;
    crate::governance::require_owner(&sheet_name)?;
    require_pg_augur()?;
    let sheet = Sheet::load(&sheet_name)?;
    let prepared = prepare(name, &sheet, &definition)?;
    // The rows and columns it learns from, by the sheet's names
    let mut select: Vec<String> = prepared
        .features
        .iter()
        .map(|f| quote_ident(&f.name))
        .collect();
    let target = quote_ident(&definition.predict);
    select.push(format!("{target} AS {}", quote_ident(&prepared.alias)));
    let view = train_view(name);
    let holdout = holdout_view(name);
    let sheet_view = crate::ident::view_name(&sheet_name);
    let learning = format!(
        "({}) AND NULLIF({target}::text, '') IS NOT NULL",
        prepared.condition
    );
    let test = definition.test.unwrap_or(0.2);
    // Held out by date: the newest rows, which pg_augur never sees
    Spi::run(&format!(
        "DROP VIEW IF EXISTS {view}; DROP VIEW IF EXISTS {holdout}"
    ))
    .map_err(error)?;
    let held = match &definition.split_by {
        Some(by) => {
            let by = quote_ident(by);
            let dated = Spi::get_one::<i64>(&format!(
                "SELECT count(*) FROM {sheet_view} v WHERE {learning} AND {by} IS NOT NULL"
            ))
            .map_err(error)?
            .unwrap_or(0);
            let k = ((dated as f64) * test).ceil().max(1.0) as i64;
            Spi::run(&format!(
                "CREATE VIEW {holdout} WITH (security_invoker = true) AS
                     SELECT {}, v.\"id\" AS \"__id\", {by}::text AS \"__at\" FROM {sheet_view} v
                     WHERE {learning} AND {by} IS NOT NULL
                     ORDER BY {by} DESC, v.\"id\" DESC LIMIT {k}",
                select.join(", ")
            ))
            .map_err(error)?;
            Some(format!(
                " AND v.\"id\" NOT IN (SELECT \"__id\" FROM {holdout})"
            ))
        }
        None => None,
    };
    Spi::run(&format!(
        "CREATE VIEW {view} WITH (security_invoker = true) AS
             SELECT {} FROM {sheet_view} v WHERE {learning}{}",
        select.join(", "),
        held.as_deref().unwrap_or("")
    ))
    .map_err(error)?;
    let rows = Spi::get_one::<i64>(&format!("SELECT count(*) FROM {view}"))
        .map_err(error)?
        .unwrap_or(0);
    if rows < 10 {
        return Err(format!(
            "Model '{name}' has {rows} rows to learn from; it needs at least 10"
        ));
    }
    let started = Spi::get_one::<String>("SELECT clock_timestamp()::text").map_err(error)?;
    let in_background = match background {
        Some(false) => false,
        Some(true) => {
            require_worker()?;
            true
        }
        None => rows > BACKGROUND_ROWS && require_worker().is_ok(),
    };
    if in_background {
        let job = Spi::get_one_with_args::<i64>(
            "SELECT pgaugur.start_experiment($1)",
            &[prepared.experiment.as_str().into()],
        )
        .map_err(error)?
        .unwrap_or(0);
        let training = json!({"job": job, "started_at": started, "rows": rows,
                              "by": Spi::get_one::<String>("SELECT current_user::text").map_err(error)?});
        Spi::run_with_args(
            "UPDATE pgsheet._models SET training = $2 WHERE name = $1",
            &[name.into(), pgrx::JsonB(training).into()],
        )
        .map_err(error)?;
        return read(name);
    }
    let ran = Spi::connect(|client| {
        let rows = client.select(
            "SELECT action, algorithm, metrics, model_id, run_id FROM pgaugur.experiment($1, false)",
            None,
            &[prepared.experiment.as_str().into()],
        )?;
        let mut last = None;
        for row in rows {
            let model_id: Option<i64> = row.get(4)?;
            if model_id.is_some() {
                let metrics: Option<pgrx::JsonB> = row.get(3)?;
                last = Some(json!({
                    "action": row.get::<String>(1)?,
                    "algorithm": row.get::<String>(2)?,
                    "metrics": metrics.map(|m| plain_metrics(&m.0)),
                    "model_id": model_id,
                    "run_id": row.get::<i64>(5)?,
                }));
            }
        }
        Ok::<_, pgrx::spi::Error>(last)
    })
    .map_err(error)?;
    let Some(result) = ran else {
        return Err(format!("pg_augur trained no model for '{name}'"));
    };
    finish(name, result, started.as_deref().unwrap_or(""), rows)
}

/// What a training gave, kept: the test, the algorithms compared, importance,
/// classes, the profile of the features, and every row's prediction. `ran` is
/// the experiment's row with the deployed model.
fn finish(name: &str, mut result: Json, started: &str, rows: i64) -> Result<Json, String> {
    let (sheet_name, definition, _) = load(name)?;
    let sheet = Sheet::load(&sheet_name)?;
    let prepared = prepare(name, &sheet, &definition)?;
    let view = train_view(name);
    let holdout = holdout_view(name);
    let test = definition.test.unwrap_or(0.2);
    // What the training gave, kept now: the training view goes when the
    // sheet's view is rebuilt
    let algorithm = result
        .get("algorithm")
        .and_then(Json::as_str)
        .unwrap_or("")
        .to_string();
    let run = result.get("run_id").and_then(Json::as_i64).unwrap_or(0);
    let found = Spi::get_one_with_args::<pgrx::JsonB>(
        "SELECT COALESCE(jsonb_agg(jsonb_build_object('algorithm', algorithm, 'metrics', metrics)), '[]')
         FROM (SELECT algorithm, jsonb_object_agg(key, value) AS metrics
               FROM pgaugur.run_metrics WHERE run_id = $1 AND algorithm IS NOT NULL
               GROUP BY algorithm) t",
        &[run.into()],
    )
    .map_err(error)?
    .map(|j| j.0)
    .unwrap_or(json!([]));
    let target = Kind::of_type(&sheet.column(&definition.predict)?.sql_type);
    let leaderboard = ranked(&found, &algorithm, definition.task_for(target)?);
    let importance = if EXPLAINED.contains(&algorithm.as_str()) {
        let found = Spi::get_one_with_args::<pgrx::JsonB>(
            "SELECT pgsheet._importance($1, $2)",
            &[name.into(), train_relation(name).into()],
        )
        .map_err(error)?
        .map(|j| j.0)
        .unwrap_or(json!([]));
        let names: Vec<String> = prepared.features.iter().map(|f| f.name.clone()).collect();
        by_feature(&found, &names)
    } else {
        json!([])
    };
    let classes: Vec<String> = Spi::get_one_with_args::<Vec<Option<String>>>(
        "SELECT (SELECT m.label_classes FROM pgaugur.models m
                 JOIN pgaugur.projects p ON p.id = m.project_id
                 WHERE p.name = $1 AND m.deployed)",
        &[name.into()],
    )
    .map_err(error)?
    .unwrap_or_default()
    .into_iter()
    .flatten()
    .collect();
    let probabilities = Spi::get_one_with_args::<bool>(
        "SELECT pgsheet._gives_probabilities($1, $2::regclass)",
        &[name.into(), view.as_str().into()],
    )
    .map_err(error)?
    .unwrap_or(false);
    // Every row's prediction, in one pass: PREDICT, the test rows and the
    // open rows read them. A failure leaves PREDICT to pg_augur, row by row.
    if let Err(e) = score_with(name, probabilities) {
        pgrx::warning!("pg_sheet: predictions of '{name}' not stored: {e}");
    }
    let classification = definition.task_for(target)? == "classification";
    let folds = definition.folds.unwrap_or(5);
    let split = match &definition.split_by {
        Some(by) => {
            // The deployed model, measured on the rows it never saw
            let (actual, predicted, from) = held_out(name, &holdout, &prepared.alias, &classes)?;
            let measured = measure(&actual, &predicted, classification);
            if let Some(object) = result.as_object_mut() {
                let validation = object.remove("metrics").unwrap_or(Json::Null);
                object.insert("validation".into(), validation);
                object.insert("metrics".into(), measured);
            }
            json!({"by": by, "test": test, "folds": folds, "test_rows": actual.len(), "from": from})
        }
        None => json!({"by": "random", "test": test, "folds": folds,
                       "test_rows": ((rows as f64) * test).round() as i64}),
    };
    let profile = profile(&view, &prepared.features)?;
    if let Some(object) = result.as_object_mut() {
        object.insert("split".into(), split);
        object.insert("profile".into(), profile);
        object.insert("rows".into(), json!(rows));
        object.insert("started_at".into(), json!(started));
        object.insert("experiment".into(), json!(prepared.experiment));
        object.insert("definition".into(), json!(definition));
        object.insert("leaderboard".into(), leaderboard);
        object.insert("importance".into(), importance);
        object.insert("classes".into(), json!(classes));
        object.insert("probabilities".into(), json!(probabilities));
    }
    Spi::run_with_args(
        "UPDATE pgsheet._models SET result = $2 WHERE name = $1",
        &[name.into(), pgrx::JsonB(result).into()],
    )
    .map_err(error)?;
    Spi::run_with_args(
        "UPDATE pgsheet._models SET training = NULL WHERE name = $1 AND training IS NOT NULL",
        &[name.into()],
    )
    .map_err(error)?;
    // What it predicts now for the rows still open
    log_predictions(name)?;
    read(name)
}

/// The view of the rows held out by date.
fn holdout_view(name: &str) -> String {
    format!("pgsheet.{}", quote_ident(&format!("_holdout_{name}")))
}

/// The class a prediction names: pg_augur gives a class as its place.
fn class_of(prediction: &Json, classes: &[String]) -> Option<String> {
    match prediction {
        Json::Number(n) => {
            let at = n.as_f64()? as usize;
            Some(classes.get(at).cloned().unwrap_or_else(|| n.to_string()))
        }
        Json::String(s) => Some(s.clone()),
        Json::Null => None,
        other => Some(other.to_string()),
    }
}

/// The held-out rows: what happened, what the model predicts, and the first date.
fn held_out(
    name: &str,
    holdout: &str,
    alias: &str,
    classes: &[String],
) -> Result<(Vec<String>, Vec<String>, Option<String>), String> {
    let sql = format!(
        "SELECT h.{a}::text,
                COALESCE(s.prediction,
                         (pgaugur.predict_row($1, to_jsonb(h) - $2 - '__id' - '__at'))::jsonb -> 'prediction'),
                h.\"__at\"
         FROM {holdout} h
         LEFT JOIN pgsheet._scores s ON s.model = $1 AND s.row_id = h.\"__id\"
              AND s.model_id = (SELECT m.id FROM pgaugur.models m JOIN pgaugur.projects p ON p.id = m.project_id
                                WHERE p.name = $1 AND m.deployed)
         ORDER BY h.\"__at\"",
        a = quote_ident(alias)
    );
    Spi::connect(|client| {
        let (mut actual, mut predicted, mut from) = (Vec::new(), Vec::new(), None);
        for row in client.select(&sql, None, &[name.into(), alias.into()])? {
            let truth: Option<String> = row.get(1)?;
            let guess: Option<pgrx::JsonB> = row.get(2)?;
            if from.is_none() {
                from = row.get::<String>(3)?;
            }
            if let (Some(truth), Some(guess)) = (truth, guess.and_then(|g| class_of(&g.0, classes)))
            {
                actual.push(truth);
                predicted.push(guess);
            }
        }
        Ok::<_, pgrx::spi::Error>((actual, predicted, from))
    })
    .map_err(error)
}

/// What the values a model learned on look like, to see later whether new
/// values moved: numbers by mean and spread, others by the share of each value.
fn profile(view: &str, features: &[Feature]) -> Result<Json, String> {
    let mut found = serde_json::Map::new();
    for feature in features {
        let col = quote_ident(&feature.name);
        let summary = if feature.kind == Kind::Number {
            Spi::get_one::<pgrx::JsonB>(&format!(
                "SELECT jsonb_build_object('kind', 'number', 'mean', avg({col}::float8),
                                           'sd', stddev_samp({col}::float8)) FROM {view}"
            ))
        } else {
            Spi::get_one::<pgrx::JsonB>(&format!(
                "SELECT jsonb_build_object('kind', 'category', 'shares', COALESCE(jsonb_object_agg(v, share), '{{}}'))
                 FROM (SELECT COALESCE({col}::text, '') AS v, count(*)::float8 / sum(count(*)) OVER () AS share
                       FROM {view} GROUP BY 1 ORDER BY 2 DESC LIMIT 20) t"
            ))
        }
        .map_err(error)?
        .map(|j| j.0)
        .unwrap_or(Json::Null);
        found.insert(feature.name.clone(), summary);
    }
    Ok(Json::Object(found))
}

/// Metrics of predictions against what happened: accuracy and macro F1 for
/// classes, R² and the errors for numbers.
pub fn measure(actual: &[String], predicted: &[String], classification: bool) -> Json {
    let n = actual.len().min(predicted.len());
    if n == 0 {
        return Json::Null;
    }
    if classification {
        let right = (0..n).filter(|&i| actual[i] == predicted[i]).count();
        let mut classes: Vec<&String> = actual.iter().chain(predicted.iter()).collect();
        classes.sort();
        classes.dedup();
        let (mut precision, mut recall, mut f1) = (0.0, 0.0, 0.0);
        for c in &classes {
            let tp = (0..n)
                .filter(|&i| &actual[i] == *c && &predicted[i] == *c)
                .count() as f64;
            let said = (0..n).filter(|&i| &predicted[i] == *c).count() as f64;
            let real = (0..n).filter(|&i| &actual[i] == *c).count() as f64;
            let p = if said > 0.0 { tp / said } else { 0.0 };
            let r = if real > 0.0 { tp / real } else { 0.0 };
            precision += p;
            recall += r;
            f1 += if p + r > 0.0 {
                2.0 * p * r / (p + r)
            } else {
                0.0
            };
        }
        let k = classes.len() as f64;
        json!({"accuracy": right as f64 / n as f64, "precision": precision / k, "recall": recall / k, "f1": f1 / k})
    } else {
        let pairs: Vec<(f64, f64)> = (0..n)
            .filter_map(|i| {
                Some((
                    actual[i].parse::<f64>().ok()?,
                    predicted[i].parse::<f64>().ok()?,
                ))
            })
            .collect();
        if pairs.is_empty() {
            return Json::Null;
        }
        let m = pairs.len() as f64;
        let mean = pairs.iter().map(|(a, _)| a).sum::<f64>() / m;
        let mae = pairs.iter().map(|(a, p)| (a - p).abs()).sum::<f64>() / m;
        let sse: f64 = pairs.iter().map(|(a, p)| (a - p).powi(2)).sum();
        let sst: f64 = pairs.iter().map(|(a, _)| (a - mean).powi(2)).sum();
        let r2 = if sst > 0.0 { 1.0 - sse / sst } else { 0.0 };
        json!({"r2": r2, "mae": mae, "rmse": (sse / m).sqrt()})
    }
}

/// The deployed pg_augur model of a project.
fn deployed(name: &str) -> Result<Option<i64>, String> {
    Spi::get_one_with_args::<i64>(
        "SELECT (SELECT m.id FROM pgaugur.models m JOIN pgaugur.projects p ON p.id = m.project_id
                 WHERE p.name = $1 AND m.deployed)",
        &[name.into()],
    )
    .map_err(error)
}

/// Rows predicted at most per call, so that a big backlog is taken in parts.
/// What a model's stored predictions depend on besides each row: the sheet's
/// formulas (but those that predict) and the named values, as an md5. While it
/// is the one kept in `_models.scores_state`, a read trusts a row's version.
fn scores_state(name: &str, sheet: &Sheet) -> Result<String, String> {
    let formulas: Vec<Json> = sheet
        .columns
        .iter()
        .filter_map(|c| {
            let formula = c.formula.as_deref()?;
            (!crate::sheets::uses_predictions(formula))
                .then(|| json!([c.name, formula, c.sql_type]))
        })
        .collect();
    let text = json!({"model": name, "formulas": formulas}).to_string();
    Spi::get_one_with_args::<String>(
        "SELECT md5($1 || COALESCE((SELECT string_agg(n.name || '=' || n.value, ',' ORDER BY n.name)
                                    FROM pgsheet._names n), ''))",
        &[text.into()],
    )
    .map_err(error)
    .map(Option::unwrap_or_default)
}

/// After a sheet's view is rebuilt: a model whose formulas or named values
/// changed has its stored predictions checked again, row by row, until the
/// next `score`.
pub fn check_states(sheet_name: &str) -> Result<(), String> {
    let models: Vec<(String, String)> = Spi::connect(|client| {
        let rows = client.select(
            "SELECT name, scores_state FROM pgsheet._models
             WHERE sheet_name = $1 AND scores_state IS NOT NULL",
            None,
            &[sheet_name.into()],
        )?;
        let mut found = Vec::new();
        for row in rows {
            if let (Some(n), Some(st)) = (row.get::<String>(1)?, row.get::<String>(2)?) {
                found.push((n, st));
            }
        }
        Ok::<_, pgrx::spi::Error>(found)
    })
    .map_err(error)?;
    if models.is_empty() {
        return Ok(());
    }
    let sheet = Sheet::load(sheet_name)?;
    for (name, kept) in models {
        if scores_state(&name, &sheet)? != kept {
            Spi::run_with_args(
                "UPDATE pgsheet._models SET scores_state = NULL WHERE name = $1",
                &[name.as_str().into()],
            )
            .map_err(error)?;
        }
    }
    Ok(())
}

/// The view of the rows `score` predicts: the id and the features, by the
/// names the model learned them by.
fn score_view(name: &str) -> String {
    format!("pgsheet.{}", quote_ident(&format!("_score_{name}")))
}

/// Store the deployed version's prediction of every row whose inputs are new
/// or changed since, in one pass of pg_augur's `predict_batch` (and
/// `predict_proba_batch` for the classes, when the model gives them). Returns
/// the rows stored. `PREDICT` reads them; see design/pg_sheet/models.md.
pub fn score(name: &str) -> Result<i64, String> {
    let (_, _, result) = load(name)?;
    let Some(result) = result else { return Ok(0) };
    score_with(name, result.get("probabilities") == Some(&json!(true)))
}

/// `score`, told whether the model gives class probabilities.
fn score_with(name: &str, probabilities: bool) -> Result<i64, String> {
    let (sheet_name, _, _) = load(name)?;
    let Some(version) = deployed(name)? else {
        return Ok(0);
    };
    let has_batch = Spi::get_one::<bool>(
        "SELECT pg_catalog.to_regprocedure('pgaugur.predict_batch(text,text,text,text[])') IS NOT NULL",
    )
    .map_err(error)?
    .unwrap_or(false);
    if !has_batch {
        return Ok(0);
    }
    let project = crate::predict::project(name)?;
    let sheet = Sheet::load(&sheet_name)?;
    let mut fields = Vec::new();
    let mut columns = Vec::new();
    for feature in &project.features {
        // A feature the sheet does not have is given in PREDICT itself
        let Ok(column) = sheet.column(feature) else {
            return Ok(0);
        };
        let reference = format!("v.{}", quote_ident(feature));
        fields.push((
            feature.clone(),
            crate::translate::Value::column(&reference, &column.sql_type),
        ));
        columns.push(format!("{reference} AS {}", quote_ident(feature)));
    }
    let inputs = format!("md5(({})::text)", crate::translate::features_json(&fields)?);
    let view = crate::ident::view_name(&sheet_name);
    let rows = score_view(name);
    let model = crate::ident::quote_literal(name);
    let dropped = Spi::get_one_with_args::<i64>(
        "WITH gone AS (DELETE FROM pgsheet._scores WHERE model = $1 AND model_id <> $2 RETURNING 1)
         SELECT count(*) FROM gone",
        &[name.into(), version.into()],
    )
    .map_err(error)?
    .unwrap_or(0);
    // The source row's version, when the source is a table
    let source = sheet.source();
    let versioned = Spi::get_one_with_args::<bool>(
        "SELECT c.relkind IN ('r', 'p', 'm') FROM pg_catalog.pg_class c
         WHERE c.oid = pg_catalog.to_regclass($1)",
        &[source.as_str().into()],
    )
    .map_err(error)?
    .unwrap_or(false);
    let state = scores_state(name, &sheet)?;
    let src_version = crate::translate::row_version("src");
    let (rowver, waiting_when) = if versioned {
        let kept = Spi::get_one_with_args::<String>(
            "SELECT scores_state FROM pgsheet._models WHERE name = $1",
            &[name.into()],
        )
        .map_err(error)?;
        let checked = dropped == 0 && kept.as_deref() == Some(state.as_str());
        // Rows whose version moved but whose features did not keep their
        // prediction, with the new version; when the formulas changed, every
        // row is checked, and one whose features moved loses its version
        let which = if checked {
            format!("s.rowver IS DISTINCT FROM {src_version}")
        } else {
            "true".to_string()
        };
        Spi::run(&format!(
            "WITH moved AS MATERIALIZED (
                 SELECT s.row_id, {src_version} AS now FROM pgsheet._scores s
                 JOIN {source} src ON src.\"id\" = s.row_id
                 WHERE s.model = {model} AND {which})
             UPDATE pgsheet._scores s
             SET rowver = CASE WHEN s.inputs = {inputs} THEN m.now END
             FROM moved m JOIN {view} v ON v.\"id\" = m.row_id
             WHERE s.model = {model} AND s.row_id = m.row_id
               AND s.rowver IS DISTINCT FROM CASE WHEN s.inputs = {inputs} THEN m.now END"
        ))
        .map_err(error)?;
        (
            src_version.clone(),
            format!(
                "NOT EXISTS (SELECT 1 FROM pgsheet._scores s
                             WHERE s.model = {model} AND s.row_id = v.\"id\"
                               AND s.model_id = {version} AND s.rowver = {src_version})"
            ),
        )
    } else {
        (
            "NULL::text".to_string(),
            format!(
                "NOT EXISTS (SELECT 1 FROM pgsheet._scores s
                             WHERE s.model = {model} AND s.row_id = v.\"id\"
                               AND s.model_id = {version} AND s.inputs = {inputs})"
            ),
        )
    };
    let from = if versioned {
        format!("{view} v JOIN {source} src ON src.\"id\" = v.\"id\"")
    } else {
        format!("{view} v")
    };
    Spi::run(&format!(
        "DROP VIEW IF EXISTS {rows};
         CREATE VIEW {rows} WITH (security_invoker = true) AS
             SELECT v.\"id\"::text AS id, {} FROM {from} WHERE {waiting_when}",
        columns.join(", ")
    ))
    .map_err(error)?;
    // Every row is checked now: reads may trust a row's version
    let checked_state = if versioned { Some(state) } else { None };
    Spi::run_with_args(
        "UPDATE pgsheet._models SET scores_state = $2 WHERE name = $1",
        &[name.into(), checked_state.into()],
    )
    .map_err(error)?;
    let probabilities = project.classification
        && probabilities
        && Spi::get_one::<bool>(
            "SELECT pg_catalog.to_regprocedure('pgaugur.predict_proba_batch(text,text,text)') IS NOT NULL",
        )
        .map_err(error)?
        .unwrap_or(false);
    let (with_proba, proba) = if probabilities {
        (
            format!(
                ", q AS (SELECT * FROM pgaugur.predict_proba_batch({model}, 'pgsheet._score_{name}', 'id'))"
            ),
            ("q.probabilities", " LEFT JOIN q ON q.id = b.id"),
        )
    } else {
        (String::new(), ("NULL::float8[]", ""))
    };
    let waiting = Spi::get_one::<bool>(&format!("SELECT EXISTS (SELECT 1 FROM {rows})"))
        .map_err(error)?
        .unwrap_or(false);
    if !waiting {
        return Ok(0);
    }
    // A class comes as its place, "1.0", and is stored as itself; a label as text
    let place_or_number = if project.classification && !project.classes.is_empty() {
        let labels: Vec<String> = project
            .classes
            .iter()
            .map(|c| crate::ident::quote_literal(c))
            .collect();
        format!(
            "to_jsonb(COALESCE((ARRAY[{}]::text[])[b.prediction::float8::int + 1], b.prediction))",
            labels.join(", ")
        )
    } else {
        "to_jsonb(b.prediction::float8)".to_string()
    };
    let statement = format!(
            "WITH b AS (SELECT * FROM pgaugur.predict_batch({model}, 'pgsheet._score_{name}', 'id')){with_proba},
             stored AS (
                 INSERT INTO pgsheet._scores (model, row_id, model_id, inputs, prediction, probabilities, rowver)
                 SELECT {model}, v.\"id\", {version}, {inputs},
                        CASE WHEN b.prediction ~ '^-?[0-9]+(\\.[0-9]+)?([eE][-+]?[0-9]+)?$'
                             THEN {place_or_number}
                             ELSE to_jsonb(btrim(b.prediction, '\"')) END,
                        {}, {rowver}
                 FROM b JOIN {from} ON v.\"id\"::text = b.id{}
                 ON CONFLICT (model, row_id) DO UPDATE
                     SET model_id = EXCLUDED.model_id, inputs = EXCLUDED.inputs,
                         prediction = EXCLUDED.prediction, probabilities = EXCLUDED.probabilities,
                         rowver = EXCLUDED.rowver
                 RETURNING 1)
             SELECT count(*) FROM stored",
        proba.0, proba.1
    );
    let stored = Spi::get_one_with_args::<i64>(
        "SELECT pgsheet._count_or_warn($1)",
        &[statement.as_str().into()],
    )
    .map_err(error)?
    .unwrap_or(-1);
    if stored < 0 {
        return Err("pg_augur could not predict the rows in one pass".into());
    }
    Ok(stored)
}

const LOG_AT_ONCE: i64 = 100_000;

/// Remember what the deployed model predicts for rows whose target is still
/// blank, once per row and version. Returns how many were added.
pub fn log_predictions(name: &str) -> Result<i64, String> {
    let (sheet_name, definition, result) = load(name)?;
    let Some(result) = result else { return Ok(0) };
    let Some(version) = deployed(name)? else {
        return Ok(0);
    };
    let sheet = Sheet::load(&sheet_name)?;
    let features: Vec<String> = result
        .get("profile")
        .and_then(Json::as_object)
        .map(|p| p.keys().cloned().collect())
        .unwrap_or_default();
    if features.is_empty() || sheet.column(&definition.predict).is_err() {
        return Ok(0);
    }
    for f in &features {
        if sheet.column(f).is_err() {
            return Ok(0);
        }
    }
    let fields: Vec<String> = features
        .iter()
        .map(|f| format!("{}, v.{}", crate::ident::quote_literal(f), quote_ident(f)))
        .collect();
    let classes: Vec<String> = result
        .get("classes")
        .and_then(Json::as_array)
        .map(|c| {
            c.iter()
                .filter_map(|v| v.as_str().map(str::to_string))
                .collect()
        })
        .unwrap_or_default();
    let target = Kind::of_type(&sheet.column(&definition.predict)?.sql_type);
    let classification = definition.task_for(target)? == "classification";
    let predicted = if classification {
        "CASE jsonb_typeof(r.p) WHEN 'number' THEN COALESCE(($4::text[])[(r.p #>> '{}')::float8::int + 1], r.p #>> '{}') ELSE r.p #>> '{}' END"
    } else {
        "r.p #>> '{}'"
    };
    Spi::get_one_with_args::<i64>(
        &format!(
            "WITH added AS (
                 INSERT INTO pgsheet._predictions (model, row_id, model_id, predicted, number, features)
                 SELECT $1, q.id, $2, {predicted},
                        CASE WHEN jsonb_typeof(r.p) = 'number' AND NOT $5 THEN (r.p #>> '{{}}')::float8 END, q.f
                 FROM (SELECT v.\"id\" AS id, jsonb_build_object({}) AS f FROM {} v
                       WHERE NULLIF(v.{}::text, '') IS NULL
                         AND NOT EXISTS (SELECT 1 FROM pgsheet._predictions p
                                         WHERE p.model = $1 AND p.row_id = v.\"id\" AND p.model_id = $2)
                       ORDER BY v.\"id\" LIMIT $3) q
                 LEFT JOIN pgsheet._scores s ON s.model = $1 AND s.row_id = q.id AND s.model_id = $2,
                      LATERAL (SELECT COALESCE(s.prediction,
                                               (pgaugur.predict_row($1, q.f))::jsonb -> 'prediction') AS p) r
                 RETURNING 1)
             SELECT count(*) FROM added",
            fields.join(", "),
            crate::ident::view_name(&sheet_name),
            quote_ident(&definition.predict)
        ),
        &[
            name.into(),
            version.into(),
            LOG_AT_ONCE.into(),
            classes.into(),
            classification.into(),
        ],
    )
    .map_err(error)
    .map(Option::unwrap_or_default)
}

/// Rows predicted since a new version needs before its drift is judged, and
/// outcomes before its live metrics are.
const ENOUGH: usize = 20;

/// How the deployed version does on the rows it predicted: outcomes known,
/// metrics, per month, and drift per feature.
fn live(
    name: &str,
    sheet_name: &str,
    definition: &Definition,
    result: &Json,
) -> Result<Json, String> {
    let version = result.get("model_id").and_then(Json::as_i64).unwrap_or(-1);
    let sheet = Sheet::load(sheet_name)?;
    let Ok(target) = sheet.column(&definition.predict) else {
        return Ok(Json::Null);
    };
    let classification = definition.task_for(Kind::of_type(&target.sql_type))? == "classification";
    let sql = format!(
        "SELECT p.predicted, NULLIF(v.{}::text, ''), to_char(p.predicted_at, 'YYYY-MM'), p.features
         FROM pgsheet._predictions p LEFT JOIN {} v ON v.\"id\" = p.row_id
         WHERE p.model = $1 AND p.model_id = $2 ORDER BY p.predicted_at",
        quote_ident(&definition.predict),
        crate::ident::view_name(sheet_name)
    );
    let rows = Spi::connect(|client| {
        let mut found = Vec::new();
        for row in client.select(&sql, None, &[name.into(), version.into()])? {
            let predicted: Option<String> = row.get(1)?;
            let actual: Option<String> = row.get(2)?;
            let month: Option<String> = row.get(3)?;
            let features: Option<pgrx::JsonB> = row.get(4)?;
            found.push((
                predicted.unwrap_or_default(),
                actual,
                month.unwrap_or_default(),
                features.map(|f| f.0),
            ));
        }
        Ok::<_, pgrx::spi::Error>(found)
    })
    .map_err(error)?;
    let known: Vec<&(String, Option<String>, String, Option<Json>)> =
        rows.iter().filter(|r| r.1.is_some()).collect();
    let actual: Vec<String> = known
        .iter()
        .map(|r| r.1.clone().unwrap_or_default())
        .collect();
    let predicted: Vec<String> = known.iter().map(|r| r.0.clone()).collect();
    let metrics = measure(&actual, &predicted, classification);
    let main = if classification { "accuracy" } else { "r2" };
    // Per month of prediction
    let mut months: Vec<String> = rows.iter().map(|r| r.2.clone()).collect();
    months.dedup();
    let by_month: Vec<Json> = months
        .iter()
        .map(|m| {
            let of: Vec<_> = rows.iter().filter(|r| &r.2 == m).collect();
            let k: Vec<_> = of.iter().filter(|r| r.1.is_some()).collect();
            let a: Vec<String> = k.iter().map(|r| r.1.clone().unwrap_or_default()).collect();
            let p: Vec<String> = k.iter().map(|r| r.0.clone()).collect();
            let score = measure(&a, &p, classification)
                .get(main)
                .cloned()
                .unwrap_or(Json::Null);
            json!({"month": m, "predicted": of.len(), "known": k.len(), main: score})
        })
        .collect();
    // Drift: the values it was given against those it learned on
    let profile = result
        .get("profile")
        .and_then(Json::as_object)
        .cloned()
        .unwrap_or_default();
    let mut drift = Vec::new();
    for (feature, learned) in &profile {
        let values: Vec<&Json> = rows
            .iter()
            .filter_map(|r| r.3.as_ref()?.get(feature))
            .collect();
        let (score, drifted) = if learned.get("kind").and_then(Json::as_str) == Some("number") {
            let numbers: Vec<f64> = values
                .iter()
                .filter_map(|v| v.as_f64().or_else(|| v.as_str()?.parse().ok()))
                .collect();
            let sd = learned.get("sd").and_then(Json::as_f64).unwrap_or(0.0);
            let mean = learned.get("mean").and_then(Json::as_f64).unwrap_or(0.0);
            if numbers.is_empty() || sd <= 0.0 {
                (0.0, false)
            } else {
                let now = numbers.iter().sum::<f64>() / numbers.len() as f64;
                let score = (now - mean).abs() / sd;
                (score, score > 0.5)
            }
        } else {
            let shares = learned
                .get("shares")
                .and_then(Json::as_object)
                .cloned()
                .unwrap_or_default();
            let n = values.len() as f64;
            let mut now: std::collections::BTreeMap<String, f64> =
                std::collections::BTreeMap::new();
            for v in &values {
                let text = match v {
                    Json::String(s) => s.clone(),
                    Json::Null => String::new(),
                    other => other.to_string(),
                };
                *now.entry(text).or_default() += 1.0 / n.max(1.0);
            }
            let mut keys: Vec<String> = shares.keys().cloned().chain(now.keys().cloned()).collect();
            keys.sort();
            keys.dedup();
            let tvd = 0.5
                * keys
                    .iter()
                    .map(|k| {
                        (shares.get(k).and_then(Json::as_f64).unwrap_or(0.0)
                            - now.get(k).copied().unwrap_or(0.0))
                        .abs()
                    })
                    .sum::<f64>();
            (tvd, tvd > 0.2)
        };
        let judged = values.len() >= ENOUGH;
        drift.push(json!({"feature": feature, "score": score, "drifted": judged && drifted, "rows": values.len()}));
    }
    drift.sort_by(|a, b| {
        b["score"]
            .as_f64()
            .unwrap_or(0.0)
            .total_cmp(&a["score"].as_f64().unwrap_or(0.0))
    });
    Ok(json!({
        "version": version,
        "predicted": rows.len(),
        "known": known.len(),
        "metrics": metrics,
        "test": result.get("metrics").cloned().unwrap_or(Json::Null),
        "main": main,
        "by_month": by_month,
        "drift": drift,
        "since": result.get("started_at").cloned().unwrap_or(Json::Null),
    }))
}

/// For every trained model: remember new predictions, and tell the owners when
/// it does worse on new outcomes or the new data drifted. Once per version and
/// kind.
pub fn watch() -> Result<Json, String> {
    if require_pg_augur().is_err() {
        return Ok(json!({"predicted": 0, "notices": 0}));
    }
    let mut predicted = 0;
    let mut notices = 0;
    for (name, sheet_name, _) in all()? {
        // A training in the worker that ended: tell the owners, once per job
        if let Ok(Some(training)) = training_of(&name) {
            let job = training["job"].as_i64().unwrap_or(0);
            let told = match training["state"].as_str().unwrap_or("") {
                "completed" => Some((
                    "model_trained",
                    format!("Model \"{name}\" of sheet \"{sheet_name}\" finished training in the background. Open it to see how it does."),
                )),
                "failed" | "cancelled" => Some((
                    "model_training_failed",
                    format!(
                        "Model \"{name}\" of sheet \"{sheet_name}\" failed to train in the background: {}",
                        training["failed"].as_str().or(training["error"].as_str()).unwrap_or("pg_augur gave no reason")
                    ),
                )),
                _ => None,
            };
            if let Some((kind, message)) = told {
                notices += tell_once(&name, &sheet_name, job, kind, &message)?;
            }
        }
        // New and changed rows' predictions, stored
        if let Err(e) = score(&name) {
            pgrx::warning!("pg_sheet: predictions of '{name}' not stored: {e}");
        }
        let added = log_predictions(&name).unwrap_or(0);
        predicted += added;
        let Ok((_, definition, Some(result))) = load(&name) else {
            continue;
        };
        let Ok(now) = live(&name, &sheet_name, &definition, &result) else {
            continue;
        };
        let main = now["main"].as_str().unwrap_or("accuracy");
        let live_score = now["metrics"].get(main).and_then(Json::as_f64);
        let test_score = now["test"].get(main).and_then(Json::as_f64);
        let mut tell = Vec::new();
        if let (Some(l), Some(t)) = (live_score, test_score) {
            if now["known"].as_u64().unwrap_or(0) as usize >= ENOUGH && l <= t - 0.10 {
                tell.push((
                    "model_degraded",
                    format!(
                        "Model \"{name}\" of sheet \"{sheet_name}\" does worse on new outcomes: {main} {:.0}% against {:.0}% when it was tested. Train it again on the newer rows.",
                        l * 100.0,
                        t * 100.0
                    ),
                ));
            }
        }
        let drifted: Vec<String> = now["drift"]
            .as_array()
            .into_iter()
            .flatten()
            .filter(|d| d["drifted"] == json!(true))
            .filter_map(|d| d["feature"].as_str().map(str::to_string))
            .collect();
        if !drifted.is_empty() {
            tell.push((
                "model_drift",
                format!(
                    "The new rows that model \"{name}\" of sheet \"{sheet_name}\" predicts differ from those it learned on: {}",
                    drifted.join(", ")
                ),
            ));
        }
        let version = now["version"].as_i64().unwrap_or(-1);
        for (kind, message) in tell {
            notices += tell_once(&name, &sheet_name, version, kind, &message)?;
        }
    }
    Ok(json!({"predicted": predicted, "notices": notices}))
}

/// Tells the owners of a model's sheet, once per `key` (a version, or a job
/// of the worker) and kind. Returns 1 when told now.
fn tell_once(
    name: &str,
    sheet_name: &str,
    key: i64,
    kind: &str,
    message: &str,
) -> Result<i64, String> {
    let first = Spi::get_one_with_args::<i64>(
        "WITH added AS (
             INSERT INTO pgsheet._model_watch (model, model_id, kind) VALUES ($1, $2, $3)
             ON CONFLICT DO NOTHING RETURNING 1)
         SELECT count(*) FROM added",
        &[name.into(), key.into(), kind.into()],
    )
    .map_err(error)?
    .unwrap_or(0);
    if first == 1 {
        Spi::run_with_args(
            "SELECT pgsheet._tell(s.name, s.owner, $2, $3) FROM pgsheet._sheets s WHERE s.name = $1",
            &[sheet_name.into(), kind.into(), message.into()],
        )
        .map_err(error)?;
    }
    Ok(first)
}

/// A model: its definition and experiment, and what its last training gave.
pub fn read(name: &str) -> Result<Json, String> {
    let (sheet_name, _, _) = load(name)?;
    if require_pg_augur().is_ok() {
        finish_background(name, &sheet_name)?;
    }
    let (sheet_name, definition, result) = load(name)?;
    let training = if require_pg_augur().is_ok() {
        training_of(name)?.map(|mut t| {
            if let Some(object) = t.as_object_mut() {
                object.remove("best");
            }
            t
        })
    } else {
        None
    };
    let sheet = Sheet::load(&sheet_name)?;
    let (experiment, problem) = match prepare(name, &sheet, &definition) {
        Ok(p) => (Some(p.experiment), None),
        Err(e) => (None, Some(e)),
    };
    let trained_definition = result.as_ref().and_then(|r| r.get("definition")).cloned();
    let stale = trained_definition.is_some_and(|d| d != json!(definition));
    let kept = |key: &str| result.as_ref().and_then(|r| r.get(key)).cloned();
    let leaderboard = kept("leaderboard").unwrap_or(json!([]));
    let importance = kept("importance").unwrap_or(json!([]));
    let classes = kept("classes").unwrap_or(json!([]));
    // Only for the model as it was trained
    let probabilities = !stale && kept("probabilities").is_some_and(|p| p == json!(true));
    let live = match (&result, require_pg_augur().is_ok()) {
        (Some(result), true) => live(name, &sheet_name, &definition, result)?,
        _ => Json::Null,
    };
    Ok(json!({
        "name": name,
        "sheet": sheet_name,
        "definition": definition,
        "experiment": experiment,
        "problem": problem,
        "result": result,
        "stale": stale,
        "leaderboard": leaderboard,
        "importance": importance,
        "classes": classes,
        "probabilities": probabilities,
        "live": live,
        "training": training,
    }))
}

/// Metrics by plain names: accuracy, f1, r2, mae.
fn plain_metrics(metrics: &Json) -> Json {
    match metrics.as_object() {
        Some(object) => Json::Object(
            object
                .iter()
                .map(|(k, v)| (k.to_lowercase().replace([' ', '-'], "_"), v.clone()))
                .collect(),
        ),
        None => metrics.clone(),
    }
}

/// The algorithms compared, the deployed one first, then by the task's main
/// metric.
fn ranked(found: &Json, best: &str, task: &str) -> Json {
    let main = if task == "regression" {
        "r2"
    } else {
        "accuracy"
    };
    let mut rows: Vec<Json> = found
        .as_array()
        .into_iter()
        .flatten()
        .map(|row| {
            let algorithm = row.get("algorithm").and_then(Json::as_str).unwrap_or("");
            let metrics = plain_metrics(row.get("metrics").unwrap_or(&Json::Null));
            json!({"algorithm": algorithm, "best": algorithm == best, "metrics": metrics})
        })
        .collect();
    let score = |row: &Json| {
        row["metrics"]
            .get(main)
            .and_then(Json::as_f64)
            .unwrap_or(f64::NEG_INFINITY)
    };
    rows.sort_by(|a, b| {
        let first = b["best"].as_bool().cmp(&a["best"].as_bool());
        first.then(score(b).total_cmp(&score(a)))
    });
    Json::Array(rows)
}

/// SHAP importance per transformed column, added up per feature of the sheet:
/// `Country_Belgium` and `Country_France` are both `Country`.
fn by_feature(found: &Json, features: &[String]) -> Json {
    let mut totals: Vec<(String, f64)> = Vec::new();
    for item in found.as_array().into_iter().flatten() {
        let (Some(column), Some(value)) = (
            item.get("feature").and_then(Json::as_str),
            item.get("mean_abs_shap").and_then(Json::as_f64),
        ) else {
            continue;
        };
        // The longest feature that the transformed name starts with
        let owner = features
            .iter()
            .filter(|f| column == f.as_str() || column.starts_with(&format!("{f}_")))
            .max_by_key(|f| f.len())
            .cloned()
            .unwrap_or_else(|| column.to_string());
        match totals.iter_mut().find(|(f, _)| *f == owner) {
            Some((_, total)) => *total += value,
            None => totals.push((owner, value)),
        }
    }
    let sum: f64 = totals.iter().map(|(_, v)| v).sum();
    totals.sort_by(|a, b| b.1.total_cmp(&a.1));
    Json::Array(
        totals
            .into_iter()
            .map(|(feature, value)| {
                json!({"feature": feature, "importance": value, "share": if sum > 0.0 { value / sum } else { 0.0 }})
            })
            .collect(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn features() -> Vec<Feature> {
        [
            ("Revenue", Kind::Number, 400),
            ("Margin", Kind::Number, 300),
            ("Country", Kind::Text, 4),
            ("Customer", Kind::Text, 80),
            ("Close date", Kind::Date, 200),
            ("Notes", Kind::Text, 410),
            ("Big", Kind::Bool, 2),
        ]
        .iter()
        .map(|(n, k, d)| Feature {
            name: n.to_string(),
            kind: *k,
            distinct: *d,
        })
        .collect()
    }

    fn definition(json: Json) -> Definition {
        serde_json::from_value(json).unwrap()
    }

    fn dsl(json: Json, target: (&str, Kind)) -> Result<String, String> {
        experiment(
            "deal_win",
            &definition(json),
            "pgsheet._train_deal_win",
            target,
            &features(),
        )
    }

    #[test]
    fn defaults_from_the_columns_types() {
        let made = dsl(json!({"predict": "Stage"}), ("Stage", Kind::Text)).unwrap();
        assert_eq!(
            made,
            r#"experiment deal_win {
    data: "pgsheet._train_deal_win"
    target: Stage
    task: classification
    split test: 0.2, folds: 5, seed: 42
    pipeline {
        impute median ["Revenue", "Margin"]
        impute mode ["Country", "Customer", "Notes"]
        scale standard ["Revenue", "Margin"]
        encode onehot ["Country"]
        encode target ["Customer", "Notes"]
        extract_datetime ["Close date"]
    }
    compare
}
"#
        );
    }

    #[test]
    fn transforms_per_column() {
        let made = dsl(
            json!({"predict": "Revenue", "test": 0.3, "action": {"create": "xgboost"},
            "transforms": {
                "Margin": {"impute": 0, "scale": "robust", "transform": "yeo_johnson",
                           "winsorize": "iqr", "missing_indicator": true},
                "Notes": {"vectorize": "tfidf"},
                "Country": {"encode": "frequency"}
            }}),
            ("target", Kind::Number),
        )
        .unwrap();
        assert!(
            made.contains(
                "    target: target\n    task: regression\n    split test: 0.3, folds: 5, seed: 42\n"
            ),
            "{made}"
        );
        for line in [
            r#"missing_indicator ["Margin"]"#,
            r#"impute median ["Revenue"]"#,
            r#"impute constant 0 ["Margin"]"#,
            r#"winsorize iqr 1.5 ["Margin"]"#,
            r#"transform yeo_johnson ["Margin"]"#,
            r#"scale standard ["Revenue"]"#,
            r#"scale robust ["Margin"]"#,
            r#"encode frequency ["Country"]"#,
            r#"encode target ["Customer"]"#,
            r#"vectorize tfidf ["Notes"]"#,
        ] {
            assert!(
                made.contains(&format!("        {line}\n")),
                "{line} in {made}"
            );
        }
        // Text that is vectorized is not also encoded
        assert!(
            !made.contains(r#""Notes"]"#)
                || !made.contains(r#"encode target ["Customer", "Notes"]"#)
        );
        assert!(made.ends_with("    create xgboost\n}\n"), "{made}");
    }

    #[test]
    fn the_features_and_the_action() {
        let made = dsl(
            json!({"predict": "Stage", "features": ["Margin", "Country"], "task": "classification",
                   "action": {"tune": "rf"}}),
            ("Stage", Kind::Text),
        )
        .unwrap();
        assert!(
            made.contains("        impute median [\"Margin\"]\n"),
            "{made}"
        );
        assert!(!made.contains("Revenue"), "{made}");
        assert!(made.ends_with("    tune rf\n}\n"), "{made}");
        // A number is predicted as a class if asked
        let made = dsl(
            json!({"predict": "Revenue", "task": "classification"}),
            ("Revenue", Kind::Number),
        )
        .unwrap();
        assert!(made.contains("task: classification"), "{made}");
    }

    #[test]
    fn folds_and_the_newest_rows() {
        let made = dsl(
            json!({"predict": "Stage", "folds": 10}),
            ("Stage", Kind::Text),
        )
        .unwrap();
        assert!(
            made.contains("split test: 0.2, folds: 10, seed: 42"),
            "{made}"
        );
        // Held out by date, the test rows never reach pg_augur: it validates only
        let made = dsl(
            json!({"predict": "Stage", "split_by": "Close date", "test": 0.25}),
            ("Stage", Kind::Text),
        )
        .unwrap();
        assert!(
            made.contains("split test: 0.25, folds: 5, seed: 42"),
            "{made}"
        );
        let text = ("Stage", Kind::Text);
        let refused = |json: Json| dsl(json, text).unwrap_err();
        assert!(refused(json!({"predict": "Stage", "folds": 2})).contains("3 to 10"));
        assert!(refused(json!({"predict": "Stage", "split_by": "Revenue"})).contains("date"));
        assert!(refused(json!({"predict": "Stage", "split_by": "Nope"})).contains("'Nope'"));
    }

    #[test]
    fn what_is_refused() {
        let refused = |json: Json, target: (&str, Kind)| dsl(json, target).unwrap_err();
        let text = ("Stage", Kind::Text);
        assert!(refused(
            json!({"predict": "Stage", "transforms": {"Country": {"scale": "robust"}}}),
            text
        )
        .contains("numbers"));
        assert!(refused(
            json!({"predict": "Stage", "transforms": {"Margin": {"encode": "onehot"}}}),
            text
        )
        .contains("text"));
        assert!(refused(
            json!({"predict": "Stage", "transforms": {"Margin": {"scale": "huge"}}}),
            text
        )
        .contains("'huge'"));
        assert!(refused(
            json!({"predict": "Stage", "transforms": {"Margin": {"impute": "guess"}}}),
            text
        )
        .contains("'guess'"));
        assert!(refused(
            json!({"predict": "Stage", "transforms": {"Nope": {"scale": "robust"}}}),
            text
        )
        .contains("'Nope'"));
        assert!(
            refused(json!({"predict": "Stage", "features": ["Nope"]}), text).contains("'Nope'")
        );
        assert!(refused(json!({"predict": "Stage", "features": []}), text).contains("at least one"));
        assert!(
            refused(json!({"predict": "Stage", "task": "clustering"}), text)
                .contains("classification or regression")
        );
        assert!(refused(json!({"predict": "Stage", "test": 1.5}), text).contains("between"));
        assert!(refused(json!({"predict": "Stage", "action": "guess"}), text).contains("compare"));
        assert!(refused(
            json!({"predict": "Stage", "action": {"create": "x y"}}),
            text
        )
        .contains("algorithm"));
        assert!(refused(
            json!({"predict": "Revenue", "task": "regression"}),
            ("Stage", Kind::Text)
        )
        .contains("numbers"));
        assert!(experiment(
            "Deal Win",
            &definition(json!({"predict": "Stage"})),
            "v",
            text,
            &features()
        )
        .unwrap_err()
        .contains("lowercase"));
        let quoted = vec![Feature {
            name: "say \"hi\"".into(),
            kind: Kind::Text,
            distinct: 2,
        }];
        assert!(experiment(
            "m",
            &definition(json!({"predict": "Stage"})),
            "v",
            text,
            &quoted
        )
        .unwrap_err()
        .contains("double quote"));
    }
}
