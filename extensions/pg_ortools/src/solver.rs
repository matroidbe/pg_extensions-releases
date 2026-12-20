//! Solving stored problems: thin SPI wrapper around `ortools_core`.
//!
//! [`load`] reads a problem, with every rule it holds, into an owned value, so
//! that [`Job::run`] needs no transaction.

use crate::error::PgOrtoolsError;
use ortools_core::model::Model;
use ortools_core::solve::{Limits, Solver};
use ortools_core::stored::solve_to_json;
use ortools_core::{
    solvers, Algorithm, ConstraintData, OrtoolsCoreError, ProblemData, StoredProblem, VariableData,
};
use pgrx::prelude::*;
use std::time::Duration;

/// The solver with this name for this model. `local_search` runs the algorithm of
/// `pg_ortools.default_algorithm`, also when `auto` chooses it.
pub fn choose(name: &str, model: &Model) -> Result<Box<dyn Solver>, PgOrtoolsError> {
    let large = crate::worker::get_auto_threshold() as usize;
    let chosen = match name {
        "auto" => solvers::by_name("auto", model, large)?,
        _ => solvers::by_name(name, model, 0)?,
    };
    let is_default = chosen.name() == Algorithm::default().name();
    if is_default && matches!(name, "auto" | "local_search") {
        let algorithm = crate::worker::get_default_algorithm();
        return Ok(solvers::by_name(&algorithm, model, 0)?);
    }
    Ok(chosen)
}

/// A problem ready to solve.
pub struct Job {
    model: Model,
    solver: Box<dyn Solver>,
    limits: Limits,
}

/// Read a problem. Needs a transaction. `first_feasible` stops at the first plan
/// that satisfies the rules.
pub fn load(
    problem: &str,
    solver: &str,
    first_feasible: bool,
    time: Duration,
) -> Result<Job, PgOrtoolsError> {
    let model = load_stored(problem)?.to_model()?;
    Ok(Job {
        solver: choose(solver, &model)?,
        model,
        limits: Limits {
            time: Some(time),
            first_feasible,
        },
    })
}

impl Job {
    /// Solve, outside any transaction. `cancelled` is polled where the solver
    /// allows it: local search does, HiGHS does not.
    ///
    /// A problem MIP finds no plan for is an error that starts with its status.
    /// Local search, which often just needs more time, reports the status in the
    /// result.
    pub fn run(
        &self,
        cancelled: &mut dyn FnMut() -> bool,
    ) -> Result<serde_json::Value, PgOrtoolsError> {
        let mip = self.solver.name() == "highs";
        let method = match (mip, self.limits.first_feasible) {
            (true, true) => "greedy",
            (true, false) => "optimal",
            _ => self.solver.name(),
        };
        let mut out = solve_to_json(&self.model, &*self.solver, method, &self.limits, cancelled)?;
        match out["reason"].as_str() {
            Some(reason) if mip => Err(OrtoolsCoreError::SolverError(format!(
                "{}: {reason}",
                out["status"].as_str().unwrap_or_default()
            ))
            .into()),
            _ => {
                if let (false, Some(cost)) = (mip, out["objective"].as_f64()) {
                    // What the score-based engine reported before; nothing is
                    // broken in a plan that is returned.
                    out["hard_score"] = 0.into();
                    out["soft_score"] = (-cost.round() as i64).into();
                }
                Ok(out)
            }
        }
    }
}

/// Solve in this backend and transaction, and store the solution.
pub fn solve_and_store(
    problem: &str,
    solver: &str,
    first_feasible: bool,
    time: Duration,
) -> Result<serde_json::Value, PgOrtoolsError> {
    let solved = load(problem, solver, first_feasible, time)?.run(&mut backend_interrupt_pending);
    // Raise a cancel or timeout now that no Rust frames of a solver are left.
    pgrx::check_for_interrupts!();
    match &solved {
        Ok(solution) => store_solution(problem, solution)?,
        Err(e) => store_error(problem, &e.to_string())?,
    }
    solved
}

/// Store why a problem has no solution, in the place of one.
pub fn store_error(problem: &str, error: &str) -> Result<(), PgOrtoolsError> {
    store_solution(
        problem,
        &serde_json::json!({"status": "ERROR", "values": {}, "error": error}),
    )
}

/// True when this backend has a pending cancel/terminate (statement_timeout,
/// `pg_cancel_backend`, `pg_terminate_backend`, or shutdown).
///
/// A plain volatile read of Postgres' interrupt flags. Crucially it does **not**
/// `longjmp` out of a solver's Rust stack the way `CHECK_FOR_INTERRUPTS` would —
/// that would skip destructors mid-search. Instead the search stops cleanly, and
/// the caller runs a real interrupt check at a safe point once the solve has
/// returned.
pub fn backend_interrupt_pending() -> bool {
    unsafe {
        std::ptr::addr_of!(pg_sys::QueryCancelPending).read_volatile() != 0
            || std::ptr::addr_of!(pg_sys::ProcDiePending).read_volatile() != 0
    }
}

// =============================================================================
// Database Helpers
// =============================================================================

fn load_stored(problem: &str) -> Result<StoredProblem, PgOrtoolsError> {
    let found = Spi::connect(|client| {
        let mut rows = client.select(
            "SELECT id::bigint, objective_type, objective_expr \
             FROM pgortools.problems WHERE name = $1",
            None,
            &[problem.into()],
        )?;
        rows.next()
            .map(|row| {
                Ok::<_, spi::Error>((
                    row.get::<i64>(1)?.unwrap_or_default(),
                    row.get::<String>(2)?,
                    row.get::<String>(3)?,
                ))
            })
            .transpose()
    })?;
    let (id, objective_type, objective_expr) =
        found.ok_or_else(|| PgOrtoolsError::ProblemNotFound(problem.to_string()))?;

    let mut stored = StoredProblem {
        linear: ProblemData {
            id,
            variables: Vec::new(),
            constraints: Vec::new(),
            objective_type,
            objective_expr,
        },
        typed: Vec::new(),
        pinned: Vec::new(),
    };
    Spi::connect(|client| {
        let variables = client.select(
            "SELECT name, var_type, domain_min, domain_max, pinned \
             FROM pgortools.variables WHERE problem_id = $1 ORDER BY id",
            None,
            &[id.into()],
        )?;
        for row in variables {
            let name: String = row.get(1)?.unwrap_or_default();
            if row.get(5)?.unwrap_or(false) {
                stored.pinned.push(name.clone());
            }
            stored.linear.variables.push(VariableData {
                name,
                var_type: row.get(2)?.unwrap_or_else(|| "int".to_string()),
                domain_min: row.get(3)?.unwrap_or(0),
                domain_max: row.get(4)?.unwrap_or(i64::MAX),
            });
        }
        let constraints = client.select(
            "SELECT expression, constraint_type, constraint_config \
             FROM pgortools.constraints WHERE problem_id = $1 ORDER BY id",
            None,
            &[id.into()],
        )?;
        for row in constraints {
            if let Some(expression) = row.get(1)? {
                stored
                    .linear
                    .constraints
                    .push(ConstraintData { expression });
            }
            if let Some(pgrx::JsonB(config)) = row.get(3)? {
                let kind: String = row.get(2)?.unwrap_or_default();
                stored.typed.push((kind, config));
            }
        }
        Ok::<_, spi::Error>(())
    })?;
    Ok(stored)
}

pub fn store_solution(
    problem_name: &str,
    solution: &serde_json::Value,
) -> Result<(), PgOrtoolsError> {
    let status = solution["status"].as_str().unwrap_or("UNKNOWN");
    let objective = solution["objective"].as_f64();
    let values = pgrx::JsonB(solution["values"].clone());
    let time_ms = solution["time_ms"].as_i64().unwrap_or(0) as i32;

    Spi::run_with_args(
        r#"
        INSERT INTO pgortools.solutions (problem_id, status, objective_value, variable_values, solve_time_ms)
        SELECT p.id, $2, $3, $4, $5
        FROM pgortools.problems p
        WHERE p.name = $1
        "#,
        &[
            problem_name.into(),
            status.into(),
            objective.into(),
            values.into(),
            time_ms.into(),
        ],
    )?;

    Ok(())
}
