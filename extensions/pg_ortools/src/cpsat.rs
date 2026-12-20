//! Schedules stored row by row: intervals, stations, precedences and a wait to
//! minimise, solved by Pumpkin (feature `cpsat`). The model language says the same
//! in one text (`crate::models`).
//!
//! - `cp_intervals`   — operations `[start, start+duration)`
//! - `cp_resources`   — a station with an integer `capacity` (1: one at a time)
//! - `cp_demands`     — how much of a resource an interval needs while running
//! - `cp_precedences` — `end[before] + gap <= start[after]`
//! - `cp_wait_objectives` — minimise `weight · (start[after] - end[before])`

use std::collections::HashMap;

use ortools_core::model::{Cmp, Direction, Domain, LinExpr, Model, Objective, Rule, Task, VarId};
use ortools_core::pumpkin::Pumpkin;
use ortools_core::solve::{solve, Limits, Outcome};
use pgrx::prelude::*;

use crate::error::PgOrtoolsError;

// =============================================================================
// Schema (feature-gated: only created when the extension is built with `cpsat`)
// =============================================================================

pgrx::extension_sql!(
    r#"
CREATE TABLE IF NOT EXISTS pgortools.cp_intervals (
    id SERIAL PRIMARY KEY,
    problem_id INTEGER REFERENCES pgortools.problems(id) ON DELETE CASCADE,
    name TEXT NOT NULL,
    duration INTEGER NOT NULL,
    earliest_start INTEGER NOT NULL DEFAULT 0,
    latest_end INTEGER NOT NULL,
    UNIQUE(problem_id, name)
);

CREATE TABLE IF NOT EXISTS pgortools.cp_resources (
    id SERIAL PRIMARY KEY,
    problem_id INTEGER REFERENCES pgortools.problems(id) ON DELETE CASCADE,
    name TEXT NOT NULL,
    capacity INTEGER NOT NULL,
    UNIQUE(problem_id, name)
);

CREATE TABLE IF NOT EXISTS pgortools.cp_demands (
    id SERIAL PRIMARY KEY,
    problem_id INTEGER REFERENCES pgortools.problems(id) ON DELETE CASCADE,
    resource_name TEXT NOT NULL,
    interval_name TEXT NOT NULL,
    demand INTEGER NOT NULL DEFAULT 1
);

CREATE TABLE IF NOT EXISTS pgortools.cp_precedences (
    id SERIAL PRIMARY KEY,
    problem_id INTEGER REFERENCES pgortools.problems(id) ON DELETE CASCADE,
    before_name TEXT NOT NULL,
    after_name TEXT NOT NULL,
    gap INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS pgortools.cp_wait_objectives (
    id SERIAL PRIMARY KEY,
    problem_id INTEGER REFERENCES pgortools.problems(id) ON DELETE CASCADE,
    after_name TEXT NOT NULL,
    before_name TEXT NOT NULL,
    weight INTEGER NOT NULL DEFAULT 1
);
"#,
    name = "cpsat_bootstrap",
    requires = ["bootstrap"],
);

// =============================================================================
// Modelling functions
// =============================================================================

/// Add an interval variable (a scheduled operation) to a problem.
/// Occupies `[start, start + duration)`; `start` ranges over
/// `[earliest_start, latest_end - duration]`.
#[pg_extern]
fn add_interval_var(
    problem: &str,
    name: &str,
    duration: i32,
    earliest_start: i32,
    latest_end: i32,
) -> bool {
    run_for_problem(
        problem,
        r#"
        INSERT INTO pgortools.cp_intervals
            (problem_id, name, duration, earliest_start, latest_end)
        SELECT id, $2, $3, $4, $5 FROM pgortools.problems WHERE name = $1
        "#,
        &[
            problem.into(),
            name.into(),
            duration.into(),
            earliest_start.into(),
            latest_end.into(),
        ],
        "add interval",
    )
}

/// Declare a cumulative resource (a station). Concurrent demand may not exceed
/// `capacity`; `capacity = 1` makes it disjunctive (no overlap).
#[pg_extern]
fn add_resource(problem: &str, name: &str, capacity: i32) -> bool {
    run_for_problem(
        problem,
        r#"
        INSERT INTO pgortools.cp_resources (problem_id, name, capacity)
        SELECT id, $2, $3 FROM pgortools.problems WHERE name = $1
        "#,
        &[problem.into(), name.into(), capacity.into()],
        "add resource",
    )
}

/// Declare that `interval` consumes `demand` units of `resource` while running.
#[pg_extern]
fn add_demand(problem: &str, resource: &str, interval: &str, demand: default!(i32, 1)) -> bool {
    run_for_problem(
        problem,
        r#"
        INSERT INTO pgortools.cp_demands (problem_id, resource_name, interval_name, demand)
        SELECT id, $2, $3, $4 FROM pgortools.problems WHERE name = $1
        "#,
        &[
            problem.into(),
            resource.into(),
            interval.into(),
            demand.into(),
        ],
        "add demand",
    )
}

/// Add a precedence: `end[before] + gap <= start[after]`. Encodes FIFO ("serve
/// ticket-1 before ticket-3") and same-ticket ordering (grill before plate).
#[pg_extern]
fn add_precedence(problem: &str, before: &str, after: &str, gap: default!(i32, 0)) -> bool {
    run_for_problem(
        problem,
        r#"
        INSERT INTO pgortools.cp_precedences (problem_id, before_name, after_name, gap)
        SELECT id, $2, $3, $4 FROM pgortools.problems WHERE name = $1
        "#,
        &[problem.into(), before.into(), after.into(), gap.into()],
        "add precedence",
    )
}

/// Minimise `weight · (start[after] - end[before])` — how long `after` waits
/// after `before` finishes (e.g. a plated dish sitting after the grill).
#[pg_extern]
fn minimize_wait(problem: &str, after: &str, before: &str, weight: default!(i32, 1)) -> bool {
    run_for_problem(
        problem,
        r#"
        INSERT INTO pgortools.cp_wait_objectives (problem_id, after_name, before_name, weight)
        SELECT id, $2, $3, $4 FROM pgortools.problems WHERE name = $1
        "#,
        &[problem.into(), after.into(), before.into(), weight.into()],
        "add wait objective",
    )
}

/// Solve a scheduling problem synchronously with the CP engine. Returns a JSONB
/// document `{status, objective, intervals: {name: {start, end}}}` and stores it
/// so `get_solution` can retrieve it later.
///
/// Bounded and interruptible: the solve is capped at `pg_ortools.solver_time_limit`
/// seconds and polls for `statement_timeout` / query-cancel, so it can never pin a
/// core indefinitely proving optimality. On a cutoff it returns the best schedule
/// found so far (status `FEASIBLE`), or `UNKNOWN` if none was found yet.
#[pg_extern]
fn solve_cp_sync(problem: &str) -> pgrx::JsonB {
    let time = crate::worker::solver_time_limit();
    let json = match solve_and_store_cp(problem, time) {
        Ok(json) => json,
        Err(e) => pgrx::error!("{}", e),
    };
    // If a cancel/timeout tripped the solver's cooperative check above, raise it
    // now at a safe point (clean Rust stack) instead of returning as if nothing
    // happened.
    pgrx::check_for_interrupts!();
    pgrx::JsonB(json)
}

/// Solve a scheduling problem asynchronously via the background worker. Returns
/// a job_id to poll with `solve_status()`; the result lands in `get_solution()`.
///
/// `time_limit_seconds` caps the CP search; `NULL` (the default) uses
/// `pg_ortools.solver_time_limit`. The worker honours this limit for the CP solve
/// and can be interrupted mid-solve by `cancel_solve(job_id)`.
#[pg_extern]
fn solve_cp(problem: &str, time_limit_seconds: default!(Option<i32>, "NULL")) -> i64 {
    let config = crate::jobs::SolveJobConfig {
        time_limit_seconds,
        strategy: Some("cpsat".to_string()),
        ..Default::default()
    };
    match crate::jobs::queue_solve_job(problem, &config) {
        Ok(job_id) => job_id,
        Err(e) => pgrx::error!("{}", e),
    }
}

// =============================================================================
// Internals
// =============================================================================

/// Run a parameterised INSERT that requires the named problem to exist.
fn run_for_problem(
    problem: &str,
    sql: &str,
    args: &[pgrx::datum::DatumWithOid],
    what: &str,
) -> bool {
    match Spi::run_with_args(sql, args) {
        Ok(_) => true,
        Err(e) => pgrx::error!("Failed to {} for problem '{}': {}", what, problem, e),
    }
}

/// Load, solve, store and return the result.
fn solve_and_store_cp(
    problem: &str,
    time: std::time::Duration,
) -> Result<serde_json::Value, PgOrtoolsError> {
    let schedule = load_schedule(problem)?;
    let result = schedule.solve(time, &mut crate::solver::backend_interrupt_pending)?;
    store_cp_solution(problem, &result)?;
    Ok(result)
}

/// A stored schedule as a model. `intervals[n]` is variable `n`'s name and
/// duration.
pub(crate) struct Schedule {
    model: Model,
    intervals: Vec<(String, i64)>,
}

impl Schedule {
    /// Solve, outside any transaction. `cancelled` is polled during the search.
    pub fn solve(
        &self,
        time: std::time::Duration,
        cancelled: &mut dyn FnMut() -> bool,
    ) -> Result<serde_json::Value, PgOrtoolsError> {
        let limits = Limits {
            time: Some(time),
            first_feasible: false,
        };
        let outcome = solve(&self.model, &Pumpkin, &limits, cancelled)?;
        // Without a goal there is nothing to be optimal about.
        let status = match (&outcome, &self.model.objective) {
            (Outcome::Solved { .. }, None) => "FEASIBLE",
            _ => outcome.status(),
        };
        let mut intervals = serde_json::Map::new();
        let mut objective = serde_json::Value::Null;
        if let Outcome::Solved { values, .. } = &outcome {
            for ((name, duration), start) in self.intervals.iter().zip(values) {
                let start = *start as i64;
                intervals.insert(
                    name.clone(),
                    serde_json::json!({ "start": start, "end": start + duration }),
                );
            }
            if let Some(o) = &self.model.objective {
                objective = (o.expr.eval(values) as i64).into();
            }
        }
        Ok(serde_json::json!({
            "status": status,
            "objective": objective,
            "intervals": intervals,
        }))
    }
}

/// Persist a CP result into `pgortools.solutions` so `get_solution` can return
/// it after an async solve. The full `{status, objective, intervals}` document
/// is stored as `variable_values`. Must run inside a transaction (SPI).
pub(crate) fn store_cp_solution(
    problem: &str,
    result: &serde_json::Value,
) -> Result<(), PgOrtoolsError> {
    let status = result["status"].as_str().unwrap_or("UNKNOWN");
    let objective = result["objective"].as_f64();
    let values = pgrx::JsonB(result.clone());

    Spi::run_with_args(
        r#"
        INSERT INTO pgortools.solutions
            (problem_id, status, objective_value, variable_values, solve_time_ms)
        SELECT p.id, $2, $3, $4, 0 FROM pgortools.problems p WHERE p.name = $1
        "#,
        &[
            problem.into(),
            status.into(),
            objective.into(),
            values.into(),
        ],
    )?;
    Ok(())
}

/// Load a problem's schedule from the `cp_*` tables. Needs a transaction; the
/// result does not.
pub(crate) fn load_schedule(problem: &str) -> Result<Schedule, PgOrtoolsError> {
    let problem_id = Spi::get_one_with_args::<i64>(
        "SELECT id::bigint FROM pgortools.problems WHERE name = $1",
        &[problem.into()],
    )?
    .ok_or_else(|| PgOrtoolsError::ProblemNotFound(problem.to_string()))?;

    let mut model = Model::new();
    let mut by_name: HashMap<String, (VarId, i64)> = HashMap::new();
    let mut intervals: Vec<(String, i64)> = Vec::new();

    let rows: Vec<(String, i32, i32, i32)> = Spi::connect(|client| {
        let q = format!(
            "SELECT name::text, duration, earliest_start, latest_end \
             FROM pgortools.cp_intervals WHERE problem_id = {problem_id} ORDER BY id"
        );
        let mut out = Vec::new();
        for row in client.select(&q, None, &[])? {
            out.push((
                row.get(1)?.unwrap_or_default(),
                row.get(2)?.unwrap_or(0),
                row.get(3)?.unwrap_or(0),
                row.get(4)?.unwrap_or(0),
            ));
        }
        Ok::<_, pgrx::spi::Error>(out)
    })?;
    for (name, duration, earliest_start, latest_end) in rows {
        let duration = i64::from(duration);
        let start = Domain::Int {
            min: earliest_start.into(),
            max: i64::from(latest_end) - duration,
        };
        let start = model.add_var(name.as_str(), start)?;
        by_name.insert(name.clone(), (start, duration));
        intervals.push((name, duration));
    }
    let find = |n: &str| -> Result<(VarId, i64), PgOrtoolsError> {
        let found = by_name.get(n).copied();
        found.ok_or_else(|| PgOrtoolsError::InvalidParameter(format!("unknown interval '{n}'")))
    };
    // start[after] - end[before]
    let wait = |before: &str, after: &str| -> Result<LinExpr, PgOrtoolsError> {
        let ((before, duration), (after, _)) = (find(before)?, find(after)?);
        let mut wait = LinExpr::term(after, 1.0);
        wait.add_scaled(&LinExpr::term(before, 1.0), -1.0);
        wait.constant = -duration as f64;
        Ok(wait)
    };

    // Resources → one cumulative per resource, from its demand rows.
    let resources: Vec<(String, i32)> = Spi::connect(|client| {
        let q = format!(
            "SELECT name::text, capacity FROM pgortools.cp_resources \
             WHERE problem_id = {problem_id} ORDER BY id"
        );
        let mut out = Vec::new();
        for row in client.select(&q, None, &[])? {
            out.push((
                row.get::<String>(1)?.unwrap_or_default(),
                row.get(2)?.unwrap_or(1),
            ));
        }
        Ok::<_, pgrx::spi::Error>(out)
    })?;

    for (resource, capacity) in resources {
        let members: Vec<(String, i32)> = Spi::connect(|client| {
            let q = format!(
                "SELECT interval_name::text, demand FROM pgortools.cp_demands \
                 WHERE problem_id = {problem_id} AND resource_name = $1 ORDER BY id"
            );
            let mut out = Vec::new();
            for row in client.select(&q, None, &[resource.as_str().into()])? {
                out.push((
                    row.get::<String>(1)?.unwrap_or_default(),
                    row.get(2)?.unwrap_or(1),
                ));
            }
            Ok::<_, pgrx::spi::Error>(out)
        })?;

        if members.is_empty() {
            continue; // a resource nobody uses constrains nothing
        }
        let mut tasks = Vec::with_capacity(members.len());
        for (interval, demand) in members {
            let (start, duration) = find(&interval)?;
            tasks.push(Task {
                start,
                duration,
                demand: demand.into(),
            });
        }
        let capacity = capacity.into();
        model.add_constraint(resource, Rule::Cumulative { tasks, capacity });
    }

    // Precedences.
    let precedences: Vec<(String, String, i32)> = Spi::connect(|client| {
        let q = format!(
            "SELECT before_name::text, after_name::text, gap \
             FROM pgortools.cp_precedences WHERE problem_id = {problem_id} ORDER BY id"
        );
        let mut out = Vec::new();
        for row in client.select(&q, None, &[])? {
            out.push((
                row.get::<String>(1)?.unwrap_or_default(),
                row.get::<String>(2)?.unwrap_or_default(),
                row.get(3)?.unwrap_or(0),
            ));
        }
        Ok::<_, pgrx::spi::Error>(out)
    })?;
    for (before, after, gap) in precedences {
        let rule = Rule::Linear {
            expr: wait(&before, &after)?,
            cmp: Cmp::Ge,
            rhs: gap.into(),
        };
        model.add_constraint(format!("{before} before {after}"), rule);
    }

    // Wait objective.
    let objectives: Vec<(String, String, i32)> = Spi::connect(|client| {
        let q = format!(
            "SELECT after_name::text, before_name::text, weight \
             FROM pgortools.cp_wait_objectives WHERE problem_id = {problem_id} ORDER BY id"
        );
        let mut out = Vec::new();
        for row in client.select(&q, None, &[])? {
            out.push((
                row.get::<String>(1)?.unwrap_or_default(),
                row.get::<String>(2)?.unwrap_or_default(),
                row.get(3)?.unwrap_or(1),
            ));
        }
        Ok::<_, pgrx::spi::Error>(out)
    })?;
    if !objectives.is_empty() {
        let mut expr = LinExpr::default();
        for (after, before, weight) in objectives {
            expr.add_scaled(&wait(&before, &after)?, weight.into());
        }
        model.objective = Some(Objective {
            direction: Direction::Minimize,
            expr,
        });
    }
    Ok(Schedule { model, intervals })
}

// =============================================================================
// Integration tests (synchronous solve — no background worker needed)
// =============================================================================

#[cfg(any(test, feature = "pg_test"))]
#[pgrx::pg_schema]
mod tests {
    use pgrx::prelude::*;

    /// Helper: run a SQL statement, panicking on error.
    fn run(sql: &str) {
        Spi::run(sql).unwrap();
    }

    #[pg_test]
    fn cp_disjunctive_and_fifo() {
        run("SELECT pgortools.create_problem('cp_fifo')");
        run("SELECT pgortools.add_interval_var('cp_fifo', 't1_grill', 8, 0, 60)");
        run("SELECT pgortools.add_interval_var('cp_fifo', 't3_grill', 10, 0, 60)");
        run("SELECT pgortools.add_resource('cp_fifo', 'grill', 1)");
        run("SELECT pgortools.add_demand('cp_fifo', 'grill', 't1_grill', 1)");
        run("SELECT pgortools.add_demand('cp_fifo', 'grill', 't3_grill', 1)");
        run("SELECT pgortools.add_precedence('cp_fifo', 't1_grill', 't3_grill', 0)");

        let sol = Spi::get_one::<pgrx::JsonB>("SELECT pgortools.solve_cp_sync('cp_fifo')")
            .unwrap()
            .unwrap()
            .0;

        assert_eq!(sol["status"].as_str(), Some("FEASIBLE"));
        let t1_end = sol["intervals"]["t1_grill"]["end"].as_i64().unwrap();
        let t3_start = sol["intervals"]["t3_grill"]["start"].as_i64().unwrap();
        assert!(t1_end <= t3_start, "FIFO violated: {sol:?}");

        run("SELECT pgortools.drop_problem('cp_fifo')");
    }

    #[pg_test]
    fn cp_capacity_one_infeasible() {
        run("SELECT pgortools.create_problem('cp_infeasible')");
        // three dur-4 ops that cannot be sequenced disjointly within horizon 9
        for op in ["a", "b", "c"] {
            run(&format!(
                "SELECT pgortools.add_interval_var('cp_infeasible', '{op}', 4, 0, 9)"
            ));
            run(&format!(
                "SELECT pgortools.add_demand('cp_infeasible', 'station', '{op}', 1)"
            ));
        }
        run("SELECT pgortools.add_resource('cp_infeasible', 'station', 1)");

        let sol = Spi::get_one::<pgrx::JsonB>("SELECT pgortools.solve_cp_sync('cp_infeasible')")
            .unwrap()
            .unwrap()
            .0;
        assert_eq!(sol["status"].as_str(), Some("INFEASIBLE"));

        run("SELECT pgortools.drop_problem('cp_infeasible')");
    }

    #[pg_test]
    fn cp_minimize_wait_reaches_gap_floor() {
        run("SELECT pgortools.create_problem('cp_wait')");
        run("SELECT pgortools.add_interval_var('cp_wait', 'g', 2, 0, 30)");
        run("SELECT pgortools.add_interval_var('cp_wait', 'p', 2, 0, 30)");
        run("SELECT pgortools.add_precedence('cp_wait', 'g', 'p', 5)"); // >= 5 wait forced
        run("SELECT pgortools.minimize_wait('cp_wait', 'p', 'g', 1)");

        let sol = Spi::get_one::<pgrx::JsonB>("SELECT pgortools.solve_cp_sync('cp_wait')")
            .unwrap()
            .unwrap()
            .0;

        assert_eq!(sol["status"].as_str(), Some("OPTIMAL"));
        assert_eq!(sol["objective"].as_i64(), Some(5));

        run("SELECT pgortools.drop_problem('cp_wait')");
    }
}
