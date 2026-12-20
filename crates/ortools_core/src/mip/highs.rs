//! HiGHS as a [`Solver`].

use super::linear;
use crate::error::OrtoolsCoreError;
use crate::model::Model;
use crate::solve::{Limits, Outcome, Solver};
use good_lp::solvers::highs::highs;

pub struct Highs;

impl Solver for Highs {
    fn name(&self) -> &'static str {
        "highs"
    }

    fn supports(&self, model: &Model) -> Result<(), String> {
        model.without_stations()
    }

    /// HiGHS offers no way to interrupt it through `good_lp`, so `cancelled` is
    /// not polled; the time limit bounds the solve.
    fn solve(
        &self,
        model: &Model,
        limits: &Limits,
        _cancelled: &mut dyn FnMut() -> bool,
    ) -> Result<Outcome, OrtoolsCoreError> {
        let start = |problem| {
            let mut problem = highs(problem);
            problem.set_verbose(false);
            if limits.first_feasible {
                problem = problem.set_option("mip_rel_gap", 1.0);
            }
            problem
        };
        linear::solve(model, limits, start, &["NoSolutionFound"])
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{Direction, Domain, LinExpr, Objective, Rule};
    use crate::solve::solve;

    /// A good hint, one that breaks a rule and a partial one: the answer stays.
    #[test]
    fn a_hint_never_changes_the_answer() {
        for hints in [&[0.0, 1.0][..], &[1.0, 1.0], &[0.0, 0.0], &[1.0]] {
            let mut m = Model::new();
            let a = m.add_var("a", Domain::Bool).unwrap();
            let b = m.add_var("b", Domain::Bool).unwrap();
            m.add_constraint("one", Rule::ExactlyOne(vec![a, b]));
            let mut cost = LinExpr::term(a, 2.0);
            cost.add_scaled(&LinExpr::term(b, 1.0), 1.0);
            m.objective = Some(Objective {
                direction: Direction::Minimize,
                expr: cost,
            });
            for (&v, &h) in [a, b].iter().zip(hints) {
                m.hint(v, h);
            }
            let out = solve(&m, &Highs, &Limits::default(), &mut || false).unwrap();
            let want = Outcome::Solved {
                values: vec![0.0, 1.0],
                proven: true,
            };
            assert_eq!(out, want, "{hints:?}");
        }
    }

    /// Two shifts, two people: the structured rules reach HiGHS.
    #[test]
    fn honours_exactly_one_and_at_most_one() {
        let mut m = Model::new();
        let mut var = |name| m.add_var(name, Domain::Bool).unwrap();
        let (a1, a2, b1, b2) = (var("a1"), var("a2"), var("b1"), var("b2"));
        m.add_constraint("shift 1", Rule::ExactlyOne(vec![a1, b1]));
        m.add_constraint("shift 2", Rule::ExactlyOne(vec![a2, b2]));
        m.add_constraint("a once", Rule::AtMostOne(vec![a1, a2]));
        let mut cost = LinExpr::default();
        for (v, c) in [(a1, 1.0), (a2, 2.0), (b1, 9.0), (b2, 9.0)] {
            cost.add_scaled(&LinExpr::term(v, c), 1.0);
        }
        m.objective = Some(Objective {
            direction: Direction::Minimize,
            expr: cost,
        });
        let out = solve(&m, &Highs, &Limits::default(), &mut || false).unwrap();
        let values = vec![1.0, 0.0, 0.0, 1.0];
        assert_eq!(
            out,
            Outcome::Solved {
                values,
                proven: true
            }
        );
    }
}
