//! Pumpkin as a [`Solver`]: constraint programming over whole numbers, for
//! schedules. The only file that uses Pumpkin, whose API is not stable yet.
//! Why this solver: `design/pg_ortools/cpsat-engine.md`.

use crate::error::OrtoolsCoreError;
use crate::model::{Cmp, Direction, LinExpr, Model, Rule, Task, VarId};
use crate::solve::{Limits, Outcome, Solver};
use pumpkin_conflict_resolvers::resolvers::ResolutionResolver;
use pumpkin_constraints::{cumulative, equals, less_than_or_equals};
use pumpkin_core::optimisation::linear_sat_unsat::LinearSatUnsat;
use pumpkin_core::optimisation::OptimisationDirection;
use pumpkin_core::results::{
    OptimisationResult, ProblemSolution, SatisfactionResult, SolutionReference,
};
use pumpkin_core::termination::{TerminationCondition, TimeBudget};
use pumpkin_core::variables::{DomainId, TransformableVariable};
use pumpkin_core::DefaultBrancher;
use std::ops::ControlFlow;

pub struct Pumpkin;

/// Stops the search at the deadline or when the caller says so. Pumpkin asks
/// throughout the search.
struct Termination<'a> {
    budget: Option<TimeBudget>,
    cancelled: &'a mut dyn FnMut() -> bool,
}

impl TerminationCondition for Termination<'_> {
    fn should_stop(&mut self) -> bool {
        self.budget.as_mut().is_some_and(|b| b.should_stop()) || (self.cancelled)()
    }
}

/// `Σ terms + constant` in whole numbers: the expression times `factor`.
struct Whole {
    terms: Vec<(VarId, i32)>,
    constant: f64,
    factor: f64,
}

/// Pumpkin counts in `i32`; staying far below leaves room for its sums.
const LARGEST: f64 = 1e9;

impl Whole {
    /// Scale up to six decimals away, or say why that is not enough.
    fn of(expr: &LinExpr, model: &Model) -> Result<Whole, String> {
        let whole = |x: f64| (x - x.round()).abs() < 1e-9 * (1.0 + x.abs());
        let factor = [1.0, 10.0, 100.0, 1e3, 1e4, 1e5, 1e6]
            .into_iter()
            .find(|f| expr.terms().all(|(_, c)| whole(c * f)))
            .ok_or("has a number with more than six decimals")?;
        let reach: f64 = expr
            .terms()
            .map(|(v, c)| {
                let (min, max) = model.vars()[v.index()].bounds();
                (c * factor).abs() * min.abs().max(max.abs())
            })
            .sum();
        if reach > LARGEST {
            return Err("has numbers too large for it".into());
        }
        let terms = expr.terms().filter(|(_, c)| *c != 0.0);
        Ok(Whole {
            terms: terms
                .map(|(v, c)| (v, (c * factor).round() as i32))
                .collect(),
            constant: expr.constant * factor,
            factor,
        })
    }
}

/// `cmp rhs` for a sum of whole numbers, as `low <= sum <= high`.
fn range(whole: &Whole, cmp: Cmp, rhs: f64) -> (Option<i32>, Option<i32>) {
    let rhs = rhs * whole.factor - whole.constant;
    // Beyond reach is no limit at all: the model has no plan or the rule holds.
    let clamp = |x: f64| x.clamp(-2.0 * LARGEST, 2.0 * LARGEST) as i32;
    let low = clamp((rhs - 1e-6).ceil());
    let high = clamp((rhs + 1e-6).floor());
    match cmp {
        Cmp::Le => (None, Some(high)),
        Cmp::Ge => (Some(low), None),
        Cmp::Eq => (Some(low), Some(high)),
    }
}

impl Solver for Pumpkin {
    fn name(&self) -> &'static str {
        "pumpkin"
    }

    fn supports(&self, model: &Model) -> Result<(), String> {
        for v in model.vars() {
            let (min, max) = v.bounds();
            let whole = min.fract() == 0.0 && max.fract() == 0.0;
            if !(v.domain.is_integer() || v.fixed.is_some()) || !whole {
                return Err(format!("variable {} is not a whole number", v.name));
            }
            if min.abs().max(max.abs()) > LARGEST {
                return Err(format!("variable {} has numbers too large for it", v.name));
            }
        }
        for c in model.constraints() {
            let found = match &c.rule {
                Rule::Linear { expr, .. } => Whole::of(expr, model).map(|_| ()),
                Rule::Cumulative { tasks, capacity } => {
                    let mut numbers = tasks.iter().flat_map(|t| [t.duration, t.demand]);
                    if numbers.any(|n| n as f64 > LARGEST) || *capacity as f64 > LARGEST {
                        Err("has numbers too large for it".into())
                    } else {
                        Ok(())
                    }
                }
                Rule::ExactlyOne(_) | Rule::AtMostOne(_) => Ok(()),
            };
            found.map_err(|why| format!("constraint {} {why}", c.name))?;
        }
        if let Some(o) = &model.objective {
            Whole::of(&o.expr, model).map_err(|why| format!("the goal {why}"))?;
        }
        Ok(())
    }

    fn solve(
        &self,
        model: &Model,
        limits: &Limits,
        cancelled: &mut dyn FnMut() -> bool,
    ) -> Result<Outcome, OrtoolsCoreError> {
        let refused = |why: String| OrtoolsCoreError::InvalidParameter(why);
        let mut termination = Termination {
            budget: limits.time.map(TimeBudget::starting_now),
            cancelled,
        };
        let mut solver = pumpkin_core::Solver::default();
        let vars: Vec<DomainId> = model
            .vars()
            .iter()
            .map(|v| {
                let (min, max) = v.bounds();
                solver.new_bounded_integer(min as i32, max as i32)
            })
            .collect();
        let goal = match &model.objective {
            Some(o) if !limits.first_feasible => {
                let mut whole = Whole::of(&o.expr, model).map_err(refused)?;
                if o.direction == Direction::Maximize {
                    whole.terms.iter_mut().for_each(|t| t.1 = -t.1);
                }
                let (mut low, mut high) = (0, 0);
                for (v, c) in &whole.terms {
                    let (min, max) = model.vars()[v.index()].bounds();
                    let ends = (c * min as i32, c * max as i32);
                    low += ends.0.min(ends.1);
                    high += ends.0.max(ends.1);
                }
                (!whole.terms.is_empty()).then_some((whole.terms, low, high))
            }
            _ => None,
        };

        let scaled = |terms: &[(VarId, i32)], sign: i32| -> Vec<_> {
            let term = |&(v, c): &(VarId, i32)| vars[v.index()].scaled(sign * c);
            terms.iter().map(term).collect()
        };
        for c in model.constraints() {
            let tag = solver.new_constraint_tag();
            let count =
                |of: &[VarId]| -> Vec<(VarId, i32)> { of.iter().map(|&v| (v, 1)).collect() };
            match &c.rule {
                Rule::ExactlyOne(of) => {
                    let sum = equals(scaled(&count(of), 1), 1, tag);
                    solver.add_constraint(sum).post();
                }
                Rule::AtMostOne(of) => {
                    let sum = less_than_or_equals(scaled(&count(of), 1), 1, tag);
                    solver.add_constraint(sum).post();
                }
                Rule::Linear { expr, cmp, rhs } => {
                    let whole = Whole::of(expr, model).map_err(refused)?;
                    let (low, high) = range(&whole, *cmp, *rhs);
                    if low.zip(high).is_some_and(|(low, high)| low > high) {
                        // No whole number in between.
                        return Ok(Outcome::Infeasible);
                    }
                    if let Some(high) = high {
                        let sum = less_than_or_equals(scaled(&whole.terms, 1), high, tag);
                        solver.add_constraint(sum).post();
                    }
                    if let (Some(low), false) = (low, solver.is_inconsistent()) {
                        let sum = less_than_or_equals(scaled(&whole.terms, -1), -low, tag);
                        solver.add_constraint(sum).post();
                    }
                }
                Rule::Cumulative { tasks, capacity } => {
                    // A task that takes no time or no room is in nobody's way.
                    let busy = |t: &&Task| t.duration > 0 && t.demand > 0;
                    let tasks: Vec<_> = tasks.iter().filter(busy).collect();
                    if tasks.is_empty() {
                        continue;
                    }
                    let starts: Vec<DomainId> =
                        tasks.iter().map(|t| vars[t.start.index()]).collect();
                    let durations: Vec<i32> = tasks.iter().map(|t| t.duration as i32).collect();
                    let demands: Vec<i32> = tasks.iter().map(|t| t.demand as i32).collect();
                    let rule = cumulative(starts, durations, demands, *capacity as i32, tag);
                    solver.add_constraint(rule).post();
                }
            }
            // Adding a rule to a model already found impossible may panic.
            if solver.is_inconsistent() {
                return Ok(Outcome::Infeasible);
            }
        }
        // Made before the goal's variable, so that the search decides on the plan
        // and never guesses its cost first: that found no plan at all for a dozen
        // tasks in seconds, where this takes a tenth of one.
        let mut brancher = solver.default_brancher();
        let cost = goal.map(|(terms, low, high)| {
            let cost = solver.new_bounded_integer(low, high);
            let mut sum = scaled(&terms, 1);
            sum.push(cost.scaled(-1));
            let tag = solver.new_constraint_tag();
            solver.add_constraint(equals(sum, 0, tag)).post();
            cost
        });
        if solver.is_inconsistent() {
            return Ok(Outcome::Infeasible);
        }

        let read = |plan: &dyn Fn(DomainId) -> i32, proven: bool| Outcome::Solved {
            values: vars.iter().map(|&v| f64::from(plan(v))).collect(),
            proven,
        };
        let mut resolver = ResolutionResolver::default();
        let Some(cost) = cost else {
            let result = solver.satisfy(&mut brancher, &mut termination, &mut resolver);
            return Ok(match result {
                SatisfactionResult::Satisfiable(found) => {
                    let plan = found.solution();
                    // Nothing to improve, unless the caller asked to stop early.
                    let proven = model.objective.is_none();
                    read(&|v| plan.get_integer_value(v), proven)
                }
                SatisfactionResult::Unsatisfiable(..) => Outcome::Infeasible,
                SatisfactionResult::Unknown(..) => Outcome::Unknown,
            });
        };
        let carry_on = |_: &pumpkin_core::Solver,
                        _: SolutionReference<'_>,
                        _: &DefaultBrancher,
                        _: &ResolutionResolver|
         -> ControlFlow<()> { ControlFlow::Continue(()) };
        let minimise = LinearSatUnsat::new(OptimisationDirection::Minimise, cost, carry_on);
        let result = solver.optimise(&mut brancher, &mut termination, &mut resolver, minimise);
        Ok(match result {
            OptimisationResult::Optimal(plan) => read(&|v| plan.get_integer_value(v), true),
            OptimisationResult::Satisfiable(plan) | OptimisationResult::Stopped(plan, _) => {
                read(&|v| plan.get_integer_value(v), false)
            }
            OptimisationResult::Unsatisfiable => Outcome::Infeasible,
            OptimisationResult::Unknown => Outcome::Unknown,
        })
    }
}
