//! Solving a filled model, and saying what came out.

use super::Expanded;
use crate::error::OrtoolsCoreError;
use crate::model::Direction;
use crate::solve::{solve_goals, Limits, Outcome, Solver};
use crate::solvers;
use serde_json::{json, Map, Value};
use std::time::{Duration, Instant};

/// Solve and report as JSON: `status`, `goals`, the `plan` as rows per variable,
/// or the `reason` there is none.
pub fn run(
    e: &Expanded,
    solver: &dyn Solver,
    limits: &Limits,
    cancelled: &mut dyn FnMut() -> bool,
) -> Result<Value, OrtoolsCoreError> {
    let start = Instant::now();
    let outcome = solve_goals(&e.model, &e.goals, solver, limits, cancelled)?;
    let mut out = json!({ "status": outcome.status(), "solver": solver.name() });
    if let Outcome::Solved { values, .. } = &outcome {
        out["goals"] = goals(e, values);
        out["plan"] = e.plan(values);
        if let Some(current) = &e.current {
            out["changes"] = super::replan::differences(e, current, values);
        }
    } else {
        let spent = start.elapsed();
        let left = limits.time.map(|t| t.saturating_sub(spent));
        let conflict = match outcome {
            Outcome::Infeasible if e.model.contradiction().is_none() => {
                conflict(e, solver, left, cancelled)
            }
            _ => None,
        };
        out["reason"] = match &conflict {
            Some(names) => format!(
                "no solution exists: these constraints cannot all hold: {}",
                names.join(", ")
            ),
            None => crate::stored::no_plan(&e.model, &outcome),
        }
        .into();
        if let Some(names) = conflict {
            out["conflict"] = names.into();
        }
    }
    out["time_ms"] = (start.elapsed().as_millis() as i64).into();
    Ok(out)
}

fn goals(e: &Expanded, values: &[f64]) -> Value {
    let goal = |g: &super::NamedGoal| {
        // Hides what adding up fractions leaves behind, such as 0.30000000000000004.
        let value = (g.expr.eval(values) * 1e6).round() / 1e6;
        json!({ "name": g.name, "priority": g.priority, "value": value })
    };
    e.named_goals.iter().map(goal).collect()
}

/// A smallest set of constraints that contradict each other, by name: leaving any
/// one of them out makes the rest possible. `None` when it takes longer than
/// `time` or ten seconds to find.
fn conflict(
    e: &Expanded,
    solver: &dyn Solver,
    time: Option<Duration>,
    cancelled: &mut dyn FnMut() -> bool,
) -> Option<Vec<String>> {
    let most = Duration::from_secs(10);
    let deadline = Instant::now() + time.map_or(most, |t| t.min(most));
    let mut dropped = Vec::new();
    for family in 0..e.families.len() {
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() || cancelled() {
            return None;
        }
        let limits = Limits {
            time: Some(left),
            first_feasible: true,
        };
        dropped.push(family);
        match crate::solve::solve(&e.without(&dropped), solver, &limits, cancelled) {
            Ok(Outcome::Infeasible) => {}
            Ok(Outcome::Solved { .. }) => {
                dropped.pop();
            }
            _ => return None,
        }
    }
    let kept = (0..e.families.len()).filter(|f| !dropped.contains(f));
    let names: Vec<String> = kept.map(|f| e.families[f].0.clone()).collect();
    (!names.is_empty()).then_some(names)
}

/// What a model became, without solving it: sizes, references to rows that do
/// not exist, and which solvers take it.
pub fn explain(e: &Expanded) -> Value {
    let count = |pairs: Vec<(&String, usize)>| -> Value {
        let pairs = pairs.into_iter().map(|(name, n)| (name.clone(), n.into()));
        pairs.collect::<Map<_, _>>().into()
    };
    let goal = |g: &super::NamedGoal| {
        let direction = match g.direction {
            Direction::Minimize => "minimize",
            Direction::Maximize => "maximize",
        };
        json!({ "name": g.name, "priority": g.priority, "direction": direction })
    };
    let accepts = solvers::all().into_iter().map(|(name, s)| {
        let verdict = match s.supports(&e.model) {
            Ok(()) => json!(true),
            Err(reason) => json!(reason),
        };
        (name.to_string(), verdict)
    });
    json!({
        "sets": count(e.sets.iter().map(|(name, n)| (name, *n)).collect()),
        "variables": count(e.vars.iter().map(|v| (&v.name, v.keys.len())).collect()),
        "constraints": count(e.families.iter().map(|(name, r)| (name, r.len())).collect()),
        "goals": e.named_goals.iter().map(goal).collect::<Vec<_>>(),
        "ignored": count(e.ignored.iter().map(|(name, n)| (name, *n)).collect()),
        "impossible": e.model.contradiction(),
        "solvers": accepts.collect::<Map<_, _>>(),
    })
}
