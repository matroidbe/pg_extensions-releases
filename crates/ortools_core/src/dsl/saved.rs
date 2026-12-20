//! A filled model as JSON, so that it can be solved later and elsewhere, such as
//! by a background worker that must not run the model's queries itself.

use super::expand::{Expanded, Family, NamedGoal, Shape, Value};
use super::Error;
use crate::model::{LinExpr, Model, VarId};
use crate::solve::Goal;
use serde::{Deserialize, Serialize};
use serde_json::Value as Json;
use std::ops::Range;

#[derive(Serialize, Deserialize)]
struct Saved {
    model: Model,
    goals: Vec<Goal>,
    named_goals: Vec<NamedGoal>,
    vars: Vec<SavedFamily>,
    families: Vec<(String, Range<usize>)>,
}

#[derive(Serialize, Deserialize)]
struct SavedFamily {
    name: String,
    columns: Vec<String>,
    keys: Vec<(Vec<Json>, VarId)>,
    shape: Shape,
}

impl Expanded {
    /// Everything [`run`](super::run) needs. A replan cannot be saved: its changes
    /// are only worth something against the plan of this moment.
    pub fn save(&self) -> Result<Json, Error> {
        if self.current.is_some() {
            return Err(Error::plain("a replan cannot be solved later"));
        }
        let family = |f: &Family| SavedFamily {
            name: f.name.clone(),
            columns: f.columns.clone(),
            keys: f
                .keys
                .iter()
                .map(|(key, v)| (key.iter().map(Value::to_json).collect(), *v))
                .collect(),
            shape: f.shape.clone(),
        };
        let saved = Saved {
            model: self.model.clone(),
            goals: self.goals.clone(),
            named_goals: self.named_goals.clone(),
            vars: self.vars.iter().map(family).collect(),
            families: self.families.clone(),
        };
        serde_json::to_value(saved).map_err(|e| Error::plain(e.to_string()))
    }

    /// The reverse of [`Self::save`]. Whatever was stored in between is checked:
    /// nothing in it may point at a variable the model does not have.
    pub fn load(saved: Json) -> Result<Expanded, Error> {
        let damaged = |what: &str| Error::plain(format!("this is not a saved model: {what}"));
        let saved: Saved = serde_json::from_value(saved).map_err(|e| damaged(&e.to_string()))?;
        let model = &saved.model;
        let known = |e: &LinExpr| e.terms().all(|(v, _)| model.has(v));
        let goals = saved.goals.iter().map(|g| &g.minimize);
        let goals_known = goals
            .chain(saved.named_goals.iter().map(|g| &g.expr))
            .all(known);
        let keys_known = saved.vars.iter().all(|f| {
            let durations = match &f.shape {
                Shape::Interval(all) => all.len() == f.keys.len(),
                _ => true,
            };
            durations && f.keys.iter().all(|(_, v)| model.has(*v))
        });
        if !model.is_consistent() || !goals_known || !keys_known {
            return Err(damaged("it refers to a variable it does not have"));
        }
        let vars = saved.vars.into_iter().map(|f| {
            let key = |(key, v): (Vec<Json>, VarId)| {
                let key: Vec<Value> = key.iter().map(Value::read).collect();
                (key, v)
            };
            Family::new(
                f.name,
                f.columns,
                f.keys.into_iter().map(key).collect(),
                f.shape,
            )
        });
        Ok(Expanded {
            vars: vars.collect(),
            model: saved.model,
            goals: saved.goals,
            named_goals: saved.named_goals,
            families: saved.families,
            sets: Vec::new(),
            ignored: Default::default(),
            current: None,
        })
    }
}
