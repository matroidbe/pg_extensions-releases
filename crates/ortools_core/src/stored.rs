//! A problem as pg_ortools stores it, in either form: linear rules as strings,
//! typed constraints, or both.

use crate::error::OrtoolsCoreError;
use crate::mip::ProblemData;
use crate::model::{Direction, LinExpr, Model, Objective};
use crate::solve::{solve, Limits, Outcome, Solver};
use serde_json::{json, Map, Value};
use std::time::Instant;

#[derive(Debug)]
pub struct StoredProblem {
    /// The variables, linear rules and objective.
    pub linear: ProblemData,
    /// Typed constraints: type and config.
    pub typed: Vec<(String, Value)>,
    /// Variables fixed at 1.
    pub pinned: Vec<String>,
}

impl StoredProblem {
    /// Everything the problem says, as one model. A rule written in both forms
    /// is in it twice, which changes nothing. An objective written in both must
    /// be the same one.
    pub fn to_model(&self) -> Result<Model, OrtoolsCoreError> {
        let mut model = self.linear.to_model()?;
        for name in &self.pinned {
            let var = model
                .var(name)
                .ok_or_else(|| OrtoolsCoreError::VariableNotFound(name.clone()))?;
            model.fix(var, 1.0, format!("pin of {name}"));
        }
        let typed = crate::typed::lower(&mut model, &self.typed)?;
        match (&model.objective, typed) {
            (None, Some(expr)) => {
                model.objective = Some(Objective {
                    direction: Direction::Minimize,
                    expr,
                });
            }
            (Some(stated), Some(expr)) => {
                if let Some(var) = differs(stated, &expr, &model) {
                    return Err(OrtoolsCoreError::InvalidParameter(format!(
                        "the objective and the typed constraints ask for different things: they \
                         disagree on the cost of {var}. State the goal once, or the same in both"
                    )));
                }
            }
            _ => {}
        }
        Ok(model)
    }
}

/// The first variable two objectives value differently. A constant apart is the
/// same goal.
fn differs(stated: &Objective, typed: &LinExpr, model: &Model) -> Option<String> {
    let sign = match stated.direction {
        Direction::Minimize => 1.0,
        Direction::Maximize => -1.0,
    };
    let mut gap = typed.clone();
    gap.add_scaled(&stated.expr, -sign);
    let largest = typed
        .terms()
        .chain(stated.expr.terms())
        .map(|(_, c)| c.abs())
        .fold(0.0, f64::max);
    let found = gap.terms().find(|(_, c)| c.abs() > 1e-6 * largest)?;
    Some(model.vars()[found.0.index()].name.clone())
}

/// Solve and report as JSON (see [`report`]). `method` is what the caller calls
/// this way of solving.
pub fn solve_to_json(
    model: &Model,
    solver: &dyn Solver,
    method: &str,
    limits: &Limits,
    cancelled: &mut dyn FnMut() -> bool,
) -> Result<Value, OrtoolsCoreError> {
    let start = Instant::now();
    let outcome = solve(model, solver, limits, cancelled)?;
    let time_ms = start.elapsed().as_millis() as i64;
    Ok(report(model, &outcome, method, time_ms))
}

/// A solution as JSON. Without a plan `values` is empty, `objective` is null and
/// `reason` says why.
fn report(model: &Model, outcome: &Outcome, method: &str, time_ms: i64) -> Value {
    let mut out = json!({
        "status": outcome.status(),
        "method": method,
        "objective": null,
        "values": {},
        "time_ms": time_ms,
    });
    if let Outcome::Solved { values, .. } = outcome {
        let named = model.vars().iter().zip(values);
        out["values"] = named
            .map(|(var, value)| (var.name.clone(), (value.round() as i64).into()))
            .collect::<Map<_, _>>()
            .into();
        let expr = model.objective.as_ref().map(|o| &o.expr);
        out["objective"] = json!(expr.map_or(0.0, |e| e.eval(values)));
    } else {
        out["reason"] = no_plan(model, outcome).into();
    }
    out
}

/// Why there is no plan, in words.
pub fn no_plan(model: &Model, outcome: &Outcome) -> String {
    let reason = match outcome {
        Outcome::Infeasible => match model.contradiction() {
            Some(name) if model.var(name).is_some() => {
                return format!("no solution exists: {name} has no value it can take")
            }
            Some(name) => return format!("no solution exists: {name} can never hold"),
            None => "the constraints contradict each other, so no solution exists",
        },
        Outcome::Unbounded => "the objective can improve without end",
        _ => "stopped before any solution was found",
    };
    reason.to_string()
}
