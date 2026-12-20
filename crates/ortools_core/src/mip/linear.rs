//! A [`Model`] as a linear program for `good_lp`, shared by the solvers behind it.

use crate::error::OrtoolsCoreError;
use crate::model::{Cmp, Direction, LinExpr, Model, Rule, VarId};
use crate::solve::{Limits, Outcome};
use good_lp::solvers::SolutionStatus;
use good_lp::variable::UnsolvedProblem;
use good_lp::{
    variable, Constraint, Expression, ProblemVariables, ResolutionError, Solution, SolverModel,
    Variable, WithInitialSolution, WithTimeLimit,
};

/// Whether the plan was proven optimal. A solver may stop within its own small
/// gap, which counts; at the first plan it stops at any gap, which does not.
fn proven(status: &SolutionStatus, first_feasible: bool) -> bool {
    match status {
        SolutionStatus::Optimal => true,
        SolutionStatus::GapLimit => !first_feasible,
        SolutionStatus::TimeLimit => false,
    }
}

/// Solve `model` with the `good_lp` solver that `start` makes of it. `cold` are the
/// errors with which that solver says it was stopped before it had a plan.
pub(super) fn solve<S>(
    model: &Model,
    limits: &Limits,
    start: impl FnOnce(UnsolvedProblem) -> S,
    cold: &[&str],
) -> Result<Outcome, OrtoolsCoreError>
where
    S: SolverModel<Error = ResolutionError> + WithTimeLimit + WithInitialSolution,
{
    let mut columns = ProblemVariables::new();
    let vars: Vec<Variable> = model
        .vars()
        .iter()
        .map(|v| {
            let (min, max) = v.bounds();
            let column = variable().min(min).max(max);
            columns.add(if v.domain.is_integer() {
                column.integer()
            } else {
                column
            })
        })
        .collect();
    let goal = match &model.objective {
        Some(o) => (linear(&o.expr, &vars), o.direction),
        None => (Expression::from(0.0), Direction::Minimize),
    };
    let mut problem = start(match goal {
        (expr, Direction::Minimize) => columns.minimise(expr),
        (expr, Direction::Maximize) => columns.maximise(expr),
    });
    if let Some(time) = limits.time {
        problem = problem.with_time_limit(time.as_secs_f64());
    }
    // A starting plan that breaks a rule is dropped. Every variable left out is
    // read as 0, so there is no use in passing only a few.
    let hints: Vec<(Variable, f64)> = model
        .vars()
        .iter()
        .zip(&vars)
        .filter_map(|(v, &column)| Some((column, v.fixed.or(v.hint)?)))
        .collect();
    if hints.len() == vars.len() && model.vars().iter().any(|v| v.hint.is_some()) {
        problem = problem.with_initial_solution(hints);
    }
    for c in model.constraints() {
        if let Some(row) = row(&c.rule, &vars) {
            problem.add_constraint(row);
        }
    }

    match problem.solve() {
        Ok(solution) => Ok(Outcome::Solved {
            values: vars.iter().map(|&v| solution.value(v)).collect(),
            proven: proven(&solution.status(), limits.first_feasible),
        }),
        Err(ResolutionError::Infeasible) => Ok(Outcome::Infeasible),
        Err(ResolutionError::Unbounded) => Ok(Outcome::Unbounded),
        Err(ResolutionError::Other(e)) if cold.contains(&e) => Ok(Outcome::Unknown),
        Err(e) => Err(OrtoolsCoreError::SolverError(format!("ERROR: {e}"))),
    }
}

fn linear(e: &LinExpr, vars: &[Variable]) -> Expression {
    let terms = e.terms().map(|(v, c)| c * vars[v.index()]);
    terms.sum::<Expression>() + e.constant
}

fn row(rule: &Rule, vars: &[Variable]) -> Option<Constraint> {
    let count = |of: &[VarId]| of.iter().map(|v| 1.0 * vars[v.index()]).sum::<Expression>();
    Some(match rule {
        Rule::Linear { expr, cmp, rhs } => match cmp {
            Cmp::Le => linear(expr, vars).leq(*rhs),
            Cmp::Ge => linear(expr, vars).geq(*rhs),
            Cmp::Eq => linear(expr, vars).eq(*rhs),
        },
        Rule::ExactlyOne(of) => count(of).eq(1.0),
        Rule::AtMostOne(of) => count(of).leq(1.0),
        // Refused in `supports`.
        Rule::Cumulative { .. } => return None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_proven_plan_is_optimal() {
        use SolutionStatus::*;
        assert!(proven(&Optimal, false) && proven(&Optimal, true));
        assert!(proven(&GapLimit, false) && !proven(&GapLimit, true));
        assert!(!proven(&TimeLimit, false));
    }
}
