//! Running a solver on a [`Model`].
//!
//! [`solve`] is the only way in. It refuses a model the solver cannot honour, and
//! checks every plan before returning it, so no solver is trusted to have read
//! all the rules.

use crate::error::OrtoolsCoreError;
use crate::model::{Cmp, Direction, LinExpr, Model, Objective, Rule};
use std::time::{Duration, Instant};

/// When to stop.
#[derive(Debug, Clone, Copy, Default)]
pub struct Limits {
    /// Wall-clock budget; `None` runs until the solver is done.
    pub time: Option<Duration>,
    /// Stop at the first plan that satisfies the rules, however good it is.
    pub first_feasible: bool,
}

/// What a solver found.
#[derive(Debug, Clone, PartialEq)]
pub enum Outcome {
    /// A plan: one value per variable. `proven` when no better one exists.
    Solved {
        values: Vec<f64>,
        proven: bool,
    },
    /// Proven that no plan exists.
    Infeasible,
    Unbounded,
    /// Stopped without a plan, and without proof that there is none.
    Unknown,
}

impl Outcome {
    /// The status pg_ortools reports.
    pub fn status(&self) -> &'static str {
        match self {
            Outcome::Solved { proven: true, .. } => "OPTIMAL",
            Outcome::Solved { proven: false, .. } => "FEASIBLE",
            Outcome::Infeasible => "INFEASIBLE",
            Outcome::Unbounded => "UNBOUNDED",
            Outcome::Unknown => "UNKNOWN",
        }
    }
}

pub trait Solver {
    /// A name [`crate::solvers::by_name`] takes.
    fn name(&self) -> &'static str;

    /// `Err` names the first part of the model this solver cannot honour.
    fn supports(&self, model: &Model) -> Result<(), String>;

    /// Called through [`solve`], on a valid model this solver supports.
    /// `cancelled` is polled where the solver allows it.
    fn solve(
        &self,
        model: &Model,
        limits: &Limits,
        cancelled: &mut dyn FnMut() -> bool,
    ) -> Result<Outcome, OrtoolsCoreError>;
}

/// Solve `model` with `solver`, or say why that is not possible.
pub fn solve(
    model: &Model,
    solver: &dyn Solver,
    limits: &Limits,
    cancelled: &mut dyn FnMut() -> bool,
) -> Result<Outcome, OrtoolsCoreError> {
    model.validate()?;
    solver.supports(model).map_err(|reason| {
        OrtoolsCoreError::InvalidParameter(format!(
            "{} cannot solve this problem: {reason}",
            solver.name()
        ))
    })?;
    if model.contradiction().is_some() {
        return Ok(Outcome::Infeasible);
    }
    if cancelled() {
        return Ok(Outcome::Unknown);
    }
    match solver.solve(model, limits, cancelled)? {
        Outcome::Solved { values, proven } => {
            let values = model.accept(values).map_err(|broken| {
                OrtoolsCoreError::SolverError(format!(
                    "{} returned a plan that breaks the problem: {broken}",
                    solver.name()
                ))
            })?;
            Ok(Outcome::Solved { values, proven })
        }
        other => Ok(other),
    }
}

/// Something to make as small as possible. Goals with a lower `priority` are
/// settled first; a later one only chooses among plans equally good on those.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct Goal {
    pub priority: i64,
    pub minimize: LinExpr,
}

/// Solve `model` for several goals, sorted by priority: one solve each, keeping
/// what the earlier ones reached. Solvers need to know nothing about it. The
/// time limit covers all the solves together. A plan is `proven` only when every
/// goal was.
///
/// A goal that ran out of time can still get better while a later one is settled, so
/// it stays in what the later solves minimise, with the larger weight.
pub fn solve_goals(
    model: &Model,
    goals: &[Goal],
    solver: &dyn Solver,
    limits: &Limits,
    cancelled: &mut dyn FnMut() -> bool,
) -> Result<Outcome, OrtoolsCoreError> {
    let deadline = limits.time.map(|t| Instant::now() + t);
    let mut model = model.clone();
    let mut best: Option<(Vec<f64>, bool)> = None;
    // The earlier goals, weighted, once one of them was not proven.
    let mut unsettled: Option<LinExpr> = None;
    for n in 0..goals.len().max(1) {
        // What an earlier goal leaves unused goes to the later ones.
        let share = deadline.map(|d| {
            let left = d.saturating_duration_since(Instant::now());
            left / (goals.len().max(1) - n) as u32
        });
        let goal = goals.get(n);
        let minimize = goal.map(|g| match &unsettled {
            Some(earlier) => earlier_first(earlier, &g.minimize),
            None => g.minimize.clone(),
        });
        model.objective = minimize.clone().map(|expr| Objective {
            direction: Direction::Minimize,
            expr,
        });
        let limits = Limits {
            time: share,
            ..*limits
        };
        let outcome = solve(&model, solver, &limits, cancelled)?;
        let cost = |values: &[f64]| minimize.as_ref().map_or(0.0, |m| m.eval(values));
        best = Some(match (outcome, best) {
            (Outcome::Solved { values, proven }, None) => (values, proven),
            (Outcome::Solved { values, proven }, Some((before, all))) => {
                if cost(&values) <= cost(&before) {
                    (values, proven && all)
                } else {
                    (before, false)
                }
            }
            // The plan of the earlier goals still stands.
            (_, Some((before, _))) => (before, false),
            (none, None) => return Ok(none),
        });
        if let (Some((values, proven)), Some(_)) = (&best, goal) {
            // The earlier goals too when they may have moved.
            let from = if unsettled.is_some() { 0 } else { n };
            for goal in &goals[from..=n] {
                let reached = goal.minimize.eval(values);
                model.add_constraint(
                    format!("goal of priority {}", goal.priority),
                    Rule::Linear {
                        expr: goal.minimize.clone(),
                        cmp: Cmp::Le,
                        rhs: reached + 1e-6 * (1.0 + reached.abs()),
                    },
                );
            }
            if !proven {
                unsettled = minimize;
            }
            for (v, &value) in model.ids().zip(values) {
                model.hint(v, value);
            }
        }
    }
    Ok(match best {
        Some((values, proven)) => Outcome::Solved { values, proven },
        None => Outcome::Unknown,
    })
}

/// `earlier`, with `later` as the tie-break. The weight makes one step of `earlier`
/// worth more than a few changes to `later`; a larger one would drown `later` in
/// rounding. It is a preference only: that `earlier` never gets worse is a constraint.
fn earlier_first(earlier: &LinExpr, later: &LinExpr) -> LinExpr {
    let largest = |e: &LinExpr| e.terms().fold(0.0, |m: f64, (_, c)| m.max(c.abs()));
    let smallest = earlier
        .terms()
        .map(|(_, c)| c.abs())
        .filter(|&c| c > 0.0)
        .fold(f64::INFINITY, f64::min);
    let mut both = later.clone();
    let weight = 1000.0 * largest(later).max(1e-9) / smallest;
    // Beyond this range solvers stop telling the small numbers from zero.
    if weight > 0.0 && weight * largest(earlier) <= 1e9 * largest(later).max(1e-9) {
        both.add_scaled(earlier, weight);
    }
    both
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::Domain;

    /// Answers whatever it is told to.
    struct Fake {
        refuses: Option<&'static str>,
        answer: Outcome,
    }

    impl Solver for Fake {
        fn name(&self) -> &'static str {
            "fake"
        }
        fn supports(&self, _: &Model) -> Result<(), String> {
            self.refuses.map_or(Ok(()), |r| Err(r.to_string()))
        }
        fn solve(
            &self,
            _: &Model,
            _: &Limits,
            _: &mut dyn FnMut() -> bool,
        ) -> Result<Outcome, OrtoolsCoreError> {
            Ok(self.answer.clone())
        }
    }

    fn one_of_two() -> Model {
        let mut m = Model::new();
        let a = m.add_var("a", Domain::Bool).unwrap();
        let b = m.add_var("b", Domain::Bool).unwrap();
        m.add_constraint("staffed", Rule::ExactlyOne(vec![a, b]));
        m
    }

    fn run(model: &Model, fake: Fake) -> Result<Outcome, String> {
        solve(model, &fake, &Limits::default(), &mut || false).map_err(|e| e.to_string())
    }

    fn plan(values: &[f64]) -> Outcome {
        Outcome::Solved {
            values: values.to_vec(),
            proven: true,
        }
    }

    /// Tries every plan, but is out of time on its first call and returns `first`.
    struct SlowStart {
        first: Vec<f64>,
        calls: std::cell::Cell<usize>,
    }

    impl Solver for SlowStart {
        fn name(&self) -> &'static str {
            "slow_start"
        }
        fn supports(&self, _: &Model) -> Result<(), String> {
            Ok(())
        }
        fn solve(
            &self,
            model: &Model,
            _: &Limits,
            _: &mut dyn FnMut() -> bool,
        ) -> Result<Outcome, OrtoolsCoreError> {
            self.calls.set(self.calls.get() + 1);
            if self.calls.get() == 1 {
                return Ok(Outcome::Solved {
                    values: self.first.clone(),
                    proven: false,
                });
            }
            let n = model.vars().len();
            let cost = |v: &Vec<f64>| model.objective.as_ref().unwrap().expr.eval(v);
            let best = (0..1u32 << n)
                .map(|bits| (0..n).map(|i| f64::from(bits >> i & 1)).collect())
                .filter(|v: &Vec<f64>| model.accept(v.clone()).is_ok())
                .min_by(|a, b| cost(a).total_cmp(&cost(b)));
            Ok(Outcome::Solved {
                values: best.unwrap(),
                proven: true,
            })
        }
    }

    /// Two shifts, each filled at a price or left open. The first goal, as few open as
    /// possible, ran out of time with both open; the second must not settle for that
    /// just because open shifts are free.
    #[test]
    fn a_goal_that_ran_out_of_time_still_counts_in_the_next() {
        let mut m = Model::new();
        let (mut open, mut price, mut changes) = Default::default();
        for (shift, cost) in [("early", 1000.0), ("late", 5000.0)] {
            let filled = m.add_var(format!("{shift}_filled"), Domain::Bool).unwrap();
            let left = m.add_var(format!("{shift}_open"), Domain::Bool).unwrap();
            m.add_constraint(shift, Rule::ExactlyOne(vec![filled, left]));
            LinExpr::add_scaled(&mut open, &LinExpr::term(left, 1.0), 1.0);
            LinExpr::add_scaled(&mut price, &LinExpr::term(filled, cost), 1.0);
            LinExpr::add_scaled(&mut changes, &LinExpr::term(filled, 1.0), 1.0);
        }
        let goals: Vec<Goal> = [open, price, changes]
            .into_iter()
            .zip(1..)
            .map(|(minimize, priority)| Goal { priority, minimize })
            .collect();
        let solver = SlowStart {
            first: vec![0.0, 1.0, 0.0, 1.0],
            calls: Default::default(),
        };
        let out = solve_goals(&m, &goals, &solver, &Limits::default(), &mut || false).unwrap();
        let both_filled = Outcome::Solved {
            values: vec![1.0, 0.0, 1.0, 0.0],
            proven: false,
        };
        assert_eq!(out, both_filled);
    }

    #[test]
    fn a_plan_that_breaks_a_rule_is_an_error_whatever_the_solver_claims() {
        let fake = |answer| Fake {
            refuses: None,
            answer,
        };
        let e = run(&one_of_two(), fake(plan(&[1.0, 1.0]))).unwrap_err();
        assert!(
            e.contains("fake returned a plan") && e.contains("staffed"),
            "{e}"
        );
        let ok = run(&one_of_two(), fake(plan(&[0.0, 0.9999999]))).unwrap();
        assert_eq!(ok, plan(&[0.0, 1.0]));
    }

    #[test]
    fn a_solver_that_cannot_honour_the_model_is_not_run() {
        let fake = Fake {
            refuses: Some("constraint staffed"),
            answer: plan(&[1.0, 0.0]),
        };
        let e = run(&one_of_two(), fake).unwrap_err();
        assert!(
            e.contains("fake cannot solve") && e.contains("staffed"),
            "{e}"
        );
    }

    #[test]
    fn an_empty_domain_is_infeasible_and_a_cancelled_solve_unknown() {
        let mut m = one_of_two();
        let fake = || Fake {
            refuses: None,
            answer: plan(&[1.0, 0.0]),
        };
        let out = solve(&m, &fake(), &Limits::default(), &mut || true).unwrap();
        assert_eq!(out, Outcome::Unknown);
        m.add_var("x", Domain::Int { min: 5, max: 3 }).unwrap();
        assert_eq!(run(&m, fake()).unwrap(), Outcome::Infeasible);
    }
}
