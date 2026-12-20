//! Solve a stored problem with the MIP solver of this build and report it as JSON.

use crate::error::OrtoolsCoreError;
use crate::mip::ProblemData;
use crate::solve::Limits;
use crate::stored::solve_to_json;
use serde_json::Value;
use std::time::Duration;

/// Solve a MIP problem with no time limit. See [`solve_mip_with_limit`].
pub fn solve_mip(
    problem_data: &ProblemData,
    _problem_name: &str,
    greedy: bool,
) -> Result<serde_json::Value, OrtoolsCoreError> {
    solve_mip_with_limit(problem_data, greedy, None)
}

/// Solve a MIP problem from its data structures.
///
/// `greedy` stops at the first plan that satisfies the constraints. At
/// `time_limit` it stops and returns the best plan found so far, or an error
/// when it has none. An unsolvable problem is an error that starts with its
/// status. The caller is responsible for storing the result.
pub fn solve_mip_with_limit(
    problem_data: &ProblemData,
    greedy: bool,
    time_limit: Option<Duration>,
) -> Result<serde_json::Value, OrtoolsCoreError> {
    let limits = Limits {
        time: time_limit,
        first_feasible: greedy,
    };
    let method = if greedy { "greedy" } else { "optimal" };
    let model = problem_data.to_model()?;
    let mut out = solve_to_json(
        &model,
        &*crate::solvers::mip(),
        method,
        &limits,
        &mut || false,
    )?;
    match out["reason"].take() {
        Value::String(reason) => Err(OrtoolsCoreError::SolverError(format!(
            "{}: {reason}",
            out["status"].as_str().unwrap_or_default()
        ))),
        _ => Ok(out),
    }
}
