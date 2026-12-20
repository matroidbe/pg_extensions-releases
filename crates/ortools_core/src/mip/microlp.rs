//! microlp as a [`Solver`]: written in Rust, so it builds where HiGHS, which is
//! C++, does not. Slower on hard problems.

use super::linear;
use crate::error::OrtoolsCoreError;
use crate::model::Model;
use crate::solve::{Limits, Outcome, Solver};
use good_lp::solvers::microlp::microlp;
use good_lp::WithMipGap;

pub struct Microlp;

impl Solver for Microlp {
    fn name(&self) -> &'static str {
        "microlp"
    }

    fn supports(&self, model: &Model) -> Result<(), String> {
        // It keeps the bounds of a whole number in 32 bits.
        let far = |v: &&crate::model::Var| {
            let (min, max) = v.bounds();
            v.domain.is_integer() && min.abs().max(max.abs()) > f64::from(i32::MAX)
        };
        if let Some(v) = model.vars().iter().find(far) {
            return Err(format!("variable {} has bounds too large for it", v.name));
        }
        model.without_stations()
    }

    /// Not interruptible: `cancelled` is not polled, the time limit bounds the
    /// solve.
    fn solve(
        &self,
        model: &Model,
        limits: &Limits,
        _cancelled: &mut dyn FnMut() -> bool,
    ) -> Result<Outcome, OrtoolsCoreError> {
        let start = |problem| {
            let problem = microlp(problem);
            if !limits.first_feasible {
                return problem;
            }
            match problem.with_mip_gap(1.0) {
                Ok(problem) => problem,
                Err(e) => unreachable!("1 is a valid gap: {e}"),
            }
        };
        let cold = ["Time limit reached before finding a feasible solution"];
        linear::solve(model, limits, start, &cold)
    }
}
