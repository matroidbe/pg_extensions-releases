//! SQL surface of the model language (`ortools_core::dsl`): storing models,
//! reading their rows through SPI with the caller's rights, and solving them.

use crate::error::PgOrtoolsError;
use crate::solver::{backend_interrupt_pending, choose};
use ortools_core::dsl::{self, Query, Rows};
use ortools_core::solve::Limits;
use pgrx::prelude::*;
use pgrx::JsonB;
use serde_json::{json, Map, Value};
use std::time::Duration;

pgrx::extension_sql_file!(
    "../sql/models.sql",
    name = "models",
    requires = ["bootstrap"]
);

/// Read the rows of a set. Read-only, so a model cannot change anything by itself.
struct CallerRows;

impl Rows for CallerRows {
    fn rows(&mut self, query: &Query) -> Result<Vec<Map<String, Value>>, String> {
        // On its own lines: the text may end in a comment.
        let text = format!("SELECT to_jsonb(q) FROM (\n{}\n) q", query.text);
        let args: Vec<_> = query.args.iter().map(|a| a.clone().into()).collect();
        Spi::connect(|client| {
            let mut out = Vec::new();
            for row in client.select(&text, None, &args)? {
                if let Some(JsonB(Value::Object(row))) = row.get(1)? {
                    out.push(row);
                }
            }
            Ok::<_, spi::Error>(out)
        })
        .map_err(|e| e.to_string())
    }
}

/// An error that is a sentence of its own.
fn refused(message: String) -> PgOrtoolsError {
    dsl::Error::plain(message).into()
}

/// Raise `Err` as a PostgreSQL error.
fn raise<T>(result: Result<T, PgOrtoolsError>) -> T {
    match result {
        Ok(value) => value,
        Err(e) => pgrx::error!("{}", e),
    }
}

/// One stored text: a model, or a replan of one.
struct Stored {
    id: i64,
    version: i32,
    source: String,
    /// The model a replan is for.
    replans: Option<String>,
}

/// The newest version stored under `name`.
fn newest(name: &str) -> Result<Option<Stored>, PgOrtoolsError> {
    let sql = "SELECT v.id, v.version, v.source, m.replans \
               FROM pgortools.model_versions v JOIN pgortools.models m ON m.name = v.model \
               WHERE m.name = $1 ORDER BY v.version DESC LIMIT 1";
    read_stored(sql, name.into())
}

fn read_stored(
    sql: &str,
    key: pgrx::datum::DatumWithOid,
) -> Result<Option<Stored>, PgOrtoolsError> {
    Ok(Spi::connect(|client| {
        let mut rows = client.select(sql, None, &[key])?;
        rows.next()
            .map(|row| {
                Ok::<_, spi::Error>(Stored {
                    id: row.get(1)?.unwrap_or_default(),
                    version: row.get(2)?.unwrap_or_default(),
                    source: row.get(3)?.unwrap_or_default(),
                    replans: row.get(4)?,
                })
            })
            .transpose()
    })?)
}

fn load_model(name: &str) -> Result<Stored, PgOrtoolsError> {
    let found = newest(name)?.filter(|s| s.replans.is_none());
    found.ok_or_else(|| refused(format!("no model named {name}")))
}

/// Store a model, or a new version of it, and return the version. Storing the
/// text it already has changes nothing. A mistake in the text is an error with its
/// line and column.
#[pg_extern]
fn create_model(source: &str) -> i32 {
    raise(
        dsl::parse(source)
            .map_err(PgOrtoolsError::from)
            .and_then(|program| store(&program.name, source, None)),
    )
}

/// Store a `replan` block, or a new version of it, for a model that exists.
/// Versions work as in create_model.
#[pg_extern]
fn create_replan(source: &str) -> i32 {
    let create = || {
        let (name, model) = dsl::replan_names(source)?;
        dsl::check_replan(source, &load_model(&model)?.source)?;
        store(&name, source, Some(&model))
    };
    raise(create())
}

fn store(name: &str, source: &str, replans: Option<&str>) -> Result<i32, PgOrtoolsError> {
    let previous = newest(name)?;
    if let Some(p) = &previous {
        if p.replans.as_deref() != replans {
            let what = match &p.replans {
                Some(model) => format!("a replan for {model}"),
                None => "a model".into(),
            };
            let message = format!("{name} already exists, as {what}");
            return Err(refused(message));
        }
        if p.source == source {
            return Ok(p.version);
        }
    }
    let version = previous.map_or(1, |p| p.version + 1);
    Spi::run_with_args(
        "INSERT INTO pgortools.models (name, replans) VALUES ($1, $2) ON CONFLICT DO NOTHING",
        &[name.into(), replans.into()],
    )?;
    Spi::run_with_args(
        "INSERT INTO pgortools.model_versions (model, version, source) VALUES ($1, $2, $3)",
        &[name.into(), version.into(), source.into()],
    )?;
    Ok(version)
}

/// Delete a model with all its versions, replans and solutions, or one replan.
/// False when you have none by that name.
#[pg_extern]
fn drop_model(name: &str) -> bool {
    let deleted = Spi::connect_mut(|client| {
        let sql = "DELETE FROM pgortools.models WHERE name = $1";
        client.update(sql, None, &[name.into()]).map(|t| t.len())
    });
    raise(deleted.map_err(PgOrtoolsError::from)) > 0
}

/// Solve the newest version of a stored model. `solver` is auto, highs, microlp,
/// pumpkin, local_search, or greedy for the first plan HiGHS finds. `params` gives every parameter a
/// value. `time_limit` is in seconds; null takes `pg_ortools.solver_time_limit`.
#[pg_extern]
fn solve_model(
    name: &str,
    params: default!(JsonB, "'{}'"),
    solver: default!(&str, "'auto'"),
    time_limit: default!(Option<i32>, "NULL"),
) -> JsonB {
    let solved = load_model(name).and_then(|stored| {
        let expanded = dsl::expand(&stored.source, &params.0, &mut CallerRows)?;
        let mut out = solve(
            &expanded,
            params.0,
            solver,
            time_limit,
            Some(stored.id),
            None,
        )?;
        out["model"] = name.into();
        out["version"] = stored.version.into();
        Ok(out)
    });
    JsonB(raise(solved))
}

/// Solve a model from its text, without storing it.
#[pg_extern]
fn solve_model_text(
    source: &str,
    params: default!(JsonB, "'{}'"),
    solver: default!(&str, "'auto'"),
    time_limit: default!(Option<i32>, "NULL"),
) -> JsonB {
    let expanded = dsl::expand(source, &params.0, &mut CallerRows);
    let solved = expanded
        .map_err(PgOrtoolsError::from)
        .and_then(|e| solve(&e, params.0, solver, time_limit, None, None));
    JsonB(raise(solved))
}

/// Solve from the plan in use, the way a stored replan says. Returns the `changes`
/// as a proposal: nothing is applied. Apply them in your own transaction, and call
/// check_proposal there first.
#[pg_extern]
fn replan_model(
    replan: &str,
    params: default!(JsonB, "'{}'"),
    solver: default!(&str, "'auto'"),
    time_limit: default!(Option<i32>, "NULL"),
) -> JsonB {
    let propose = || {
        let no_replan = || refused(format!("no replan named {replan}"));
        let policy = newest(replan)?.ok_or_else(no_replan)?;
        let name = policy.replans.as_ref().ok_or_else(no_replan)?;
        let model = load_model(name)?;
        let params = params.0;
        let expanded = dsl::expand_replan(&policy.source, &model.source, &params, &mut CallerRows)?;
        let ids = (Some(model.id), Some(policy.id));
        let mut out = solve(&expanded, params, solver, time_limit, ids.0, ids.1)?;
        // Only a plan can be applied.
        let id = out["solution_id"].take();
        out["proposal_id"] = if out["changes"].is_null() {
            Value::Null
        } else {
            id
        };
        out["model"] = name.as_str().into();
        out["version"] = model.version.into();
        Ok(out)
    };
    JsonB(raise(propose()))
}

/// Raise an error when the plan in use is no longer the one a proposal was made
/// from. Lock the rows of the plan first, or another session can change them
/// between this check and your write.
#[pg_extern]
fn check_proposal(proposal_id: i64) -> bool {
    let check = || {
        let found = Spi::connect(|client| {
            let mut rows = client.select(
                "SELECT m.source, r.source, s.params, s.based_on \
                 FROM pgortools.model_solutions s \
                 JOIN pgortools.model_versions m ON m.id = s.version_id \
                 JOIN pgortools.model_versions r ON r.id = s.replan_id WHERE s.id = $1",
                None,
                &[proposal_id.into()],
            )?;
            rows.next()
                .map(|row| {
                    Ok::<_, spi::Error>((
                        row.get::<String>(1)?.unwrap_or_default(),
                        row.get::<String>(2)?.unwrap_or_default(),
                        row.get::<JsonB>(3)?.map_or(Value::Null, |j| j.0),
                        row.get::<JsonB>(4)?.map_or(Value::Null, |j| j.0),
                    ))
                })
                .transpose()
        })?;
        let Some((model, replan, params, based_on)) = found else {
            let message = format!("you have no proposal {proposal_id}");
            return Err(refused(message));
        };
        if dsl::current_plan(&replan, &model, &params, &mut CallerRows)? != based_on {
            let message =
                format!("the plan has changed since proposal {proposal_id} was made: replan again");
            return Err(refused(message));
        }
        Ok(true)
    };
    raise(check())
}

/// Solve and store the solution.
fn solve(
    expanded: &dsl::Expanded,
    params: Value,
    solver: &str,
    time_limit: Option<i32>,
    version_id: Option<i64>,
    replan_id: Option<i64>,
) -> Result<Value, PgOrtoolsError> {
    let time = budget(time_limit);
    let mut out = run(expanded, solver, time, &mut backend_interrupt_pending)?;
    // Raise a cancel now that no Rust frames of a solver are left.
    pgrx::check_for_interrupts!();
    let id = Spi::get_one_with_args::<i64>(
        "INSERT INTO pgortools.model_solutions (version_id, replan_id, based_on, params, result) \
         VALUES ($1, $2, $3, $4, $5) RETURNING id",
        &[
            version_id.into(),
            replan_id.into(),
            expanded.based_on().map(JsonB).into(),
            JsonB(params).into(),
            JsonB(out.clone()).into(),
        ],
    )?;
    out["solution_id"] = json!(id);
    Ok(out)
}

fn budget(time_limit: Option<i32>) -> Duration {
    match time_limit {
        Some(seconds) => Duration::from_secs(seconds.max(1) as u64),
        None => crate::worker::solver_time_limit(),
    }
}

/// `greedy` is the MIP solver, stopping at the first plan that satisfies the rules.
pub(crate) fn run(
    expanded: &dsl::Expanded,
    solver: &str,
    time: Duration,
    cancelled: &mut dyn FnMut() -> bool,
) -> Result<Value, PgOrtoolsError> {
    let first_feasible = solver == "greedy";
    let limits = Limits {
        time: Some(time),
        first_feasible,
    };
    let name = if first_feasible { "mip" } else { solver };
    let solver = choose(name, &expanded.model)?;
    Ok(dsl::run(expanded, &*solver, &limits, cancelled)?)
}

/// Solve the newest version of a stored model in the background, and return a job
/// id. The rows are read now, with your rights. Follow it with solve_status(),
/// stop it with cancel_solve(), and read the result with model_result().
#[pg_extern]
fn solve_model_async(
    name: &str,
    params: default!(JsonB, "'{}'"),
    solver: default!(&str, "'auto'"),
    time_limit: default!(Option<i32>, "NULL"),
) -> i64 {
    let queued = load_model(name)
        .and_then(|m| queue(name, &m.source, params.0, solver, time_limit, Some(m.id)));
    raise(queued)
}

/// [`solve_model_async`] for a model given as text.
#[pg_extern]
fn solve_model_text_async(
    source: &str,
    params: default!(JsonB, "'{}'"),
    solver: default!(&str, "'auto'"),
    time_limit: default!(Option<i32>, "NULL"),
) -> i64 {
    let queued = dsl::parse(source)
        .map_err(PgOrtoolsError::from)
        .and_then(|p| queue(&p.name, source, params.0, solver, time_limit, None));
    raise(queued)
}

fn queue(
    name: &str,
    source: &str,
    params: Value,
    solver: &str,
    time_limit: Option<i32>,
    version_id: Option<i64>,
) -> Result<i64, PgOrtoolsError> {
    let expanded = dsl::expand(source, &params, &mut CallerRows)?;
    // Refuse a solver that cannot do it now, not in a log; and choose `auto` with
    // the settings of this session.
    let chosen = match solver {
        "greedy" => "greedy",
        name => choose(name, &expanded.model)?.name(),
    };
    let solution = Spi::get_one_with_args::<i64>(
        "INSERT INTO pgortools.model_solutions (version_id, params, pending) \
         VALUES ($1, $2, $3) RETURNING id",
        &[
            version_id.into(),
            JsonB(params).into(),
            JsonB(expanded.save()?).into(),
        ],
    )?;
    let config = crate::jobs::SolveJobConfig {
        time_limit_seconds: time_limit,
        strategy: Some(chosen.to_string()),
        model_solution: solution,
    };
    let job = crate::jobs::queue_solve_job(name, &config)?;
    Spi::run_with_args(
        "UPDATE pgortools.model_solutions SET job_id = $2 WHERE id = $1",
        &[solution.into(), job.into()],
    )?;
    Ok(job)
}

pub(crate) fn load_pending(solution: i64) -> Result<dsl::Expanded, PgOrtoolsError> {
    let pending = Spi::get_one_with_args::<JsonB>(
        "SELECT pending FROM (SELECT) x LEFT JOIN pgortools.model_solutions ON id = $1",
        &[solution.into()],
    )?;
    let pending = pending.ok_or_else(|| refused("there is nothing left to solve".into()))?;
    Ok(dsl::Expanded::load(pending.0)?)
}

pub(crate) fn store_result(solution: i64, result: &Value) -> Result<(), PgOrtoolsError> {
    Ok(Spi::run_with_args(
        "UPDATE pgortools.model_solutions \
         SET result = $2, pending = NULL, solved_at = now() WHERE id = $1",
        &[solution.into(), JsonB(result.clone()).into()],
    )?)
}

/// The result of a background solve: what solve_model() would have returned, or
/// null while it is not done. An error when the job failed or was cancelled.
#[pg_extern]
fn model_result(job_id: i64) -> Option<JsonB> {
    let read = || {
        let found = Spi::connect(|client| {
            let mut rows = client.select(
                "SELECT s.id, s.result, j.state, j.error_message \
                 FROM pgortools.model_solutions s \
                 LEFT JOIN pgortools.solve_jobs j ON j.id = s.job_id WHERE s.job_id = $1",
                None,
                &[job_id.into()],
            )?;
            rows.next()
                .map(|row| {
                    Ok::<_, spi::Error>((
                        row.get::<i64>(1)?,
                        row.get::<JsonB>(2)?,
                        row.get::<String>(3)?.unwrap_or_default(),
                        row.get::<String>(4)?.unwrap_or_default(),
                    ))
                })
                .transpose()
        })?;
        match found {
            None => Err(refused(format!(
                "you have no model solve with job {job_id}"
            ))),
            Some((id, Some(JsonB(mut result)), ..)) => {
                result["solution_id"] = json!(id);
                Ok(Some(JsonB(result)))
            }
            Some((.., state, error)) if state == "failed" => {
                Err(refused(format!("job {job_id} failed: {error}")))
            }
            Some((.., state, _)) if state == "cancelled" => {
                Err(refused(format!("job {job_id} was cancelled")))
            }
            Some(_) => Ok(None),
        }
    };
    raise(read())
}

/// What a stored model becomes with today's data, without solving it: how many
/// rows, variables and constraints, which rows were ignored, a rule that can
/// never hold, and which solvers take it.
#[pg_extern]
fn explain_model(name: &str, params: default!(JsonB, "'{}'")) -> JsonB {
    let explained = load_model(name).and_then(|stored| explain(&stored.source, &params.0));
    JsonB(raise(explained))
}

/// [`explain_model`] for a model given as text.
#[pg_extern]
fn explain_model_text(source: &str, params: default!(JsonB, "'{}'")) -> JsonB {
    JsonB(raise(explain(source, &params.0)))
}

fn explain(source: &str, params: &Value) -> Result<Value, PgOrtoolsError> {
    Ok(dsl::explain(&dsl::expand(source, params, &mut CallerRows)?))
}

#[cfg(any(test, feature = "pg_test"))]
#[pgrx::pg_schema]
mod tests {
    use pgrx::prelude::*;
    use serde_json::{json, Value};

    fn get(sql: &str) -> Value {
        let found = Spi::get_one::<pgrx::JsonB>(sql).unwrap();
        found.unwrap().0
    }

    /// Two weeks of a small ward, with real types: uuid keys, dates, numeric.
    fn ward() {
        Spi::run(
            "CREATE TABLE nurse (id uuid PRIMARY KEY, name text, rate numeric(8,2));
             CREATE TABLE ward_shift (id int PRIMARY KEY, day date, hours numeric);
             INSERT INTO nurse SELECT md5(n)::uuid, n, r
               FROM (VALUES ('ann', 20.50), ('bob', 31), ('cas', 25)) v(n, r);
             INSERT INTO ward_shift SELECT n, date '2026-03-02' + (n - 1) / 2, 8
               FROM generate_series(1, 8) n;",
        )
        .unwrap();
    }

    const MODEL: &str = "
model ward(first date, last date, skip uuid[]) {
  set nurse = sql { SELECT id, rate FROM nurse WHERE id <> ALL ($skip) }
  set shift = sql { SELECT id, day, hours FROM ward_shift
                    WHERE day BETWEEN $first AND $last }
  set same_day = sql { SELECT a.id AS a, b.id AS b FROM ward_shift a
                       JOIN ward_shift b ON a.day = b.day AND a.id < b.id }
  var works[nurse, shift]: bool
  constraint staffed: for s in shift: exactly_one(n in nurse: works[n, s])
  constraint one_a_day: for n in nurse, d in same_day: at_most_one(works[n, d.a], works[n, d.b])
  minimize wages: sum(n in nurse, s in shift: n.rate * s.hours * works[n, s])
}";

    fn call(function: &str, first: &str, extra: &str) -> String {
        format!(
            "SELECT pgortools.{function}, jsonb_build_object('first', '2026-03-02', 'last', \
             '2026-03-03', 'skip', {extra}))",
            function = function.replace("$m", first)
        )
    }

    #[pg_test]
    fn solves_a_stored_model_and_remembers_which_version() {
        ward();
        let create = format!("SELECT pgortools.create_model($m${MODEL}$m$)");
        for _ in 0..2 {
            assert_eq!(Spi::get_one::<i32>(&create).unwrap(), Some(1));
        }
        let out = get(&call("solve_model($m", "'ward'", "'[]'::jsonb"));
        assert_eq!(out["status"], "OPTIMAL", "{out}");
        // Four shifts on two days: each day Ann and Cas.
        assert_eq!(out["goals"][0]["value"], 728.0, "{out}");
        assert_eq!(out["plan"]["works"].as_array().unwrap().len(), 4);
        assert_eq!(
            (&out["version"], &out["solver"]),
            (&json!(1), &json!("highs"))
        );

        // Cas is ill: Bob steps in.
        let ill = "jsonb_build_array(md5('cas')::uuid)";
        let out = get(&call("solve_model($m", "'ward'", ill));
        assert_eq!(out["goals"][0]["value"], 824.0, "{out}");

        // The plan joins back to the tables.
        let names = Spi::get_one::<String>(&format!(
            "SELECT string_agg(DISTINCT n.name, ' ' ORDER BY n.name)
             FROM pgortools.model_solutions m,
                  jsonb_to_recordset(m.result->'plan'->'works') p(nurse uuid, shift int)
             JOIN nurse n ON n.id = p.nurse WHERE m.id = {}",
            out["solution_id"]
        ));
        assert_eq!(names.unwrap().as_deref(), Some("ann bob"));

        let next = MODEL.replace("one_a_day", "once_a_day");
        let create = format!("SELECT pgortools.create_model($m${next}$m$)");
        assert_eq!(Spi::get_one::<i32>(&create).unwrap(), Some(2));
        let versions = Spi::get_one::<i64>(
            "SELECT count(*) FROM pgortools.model_solutions s
             JOIN pgortools.model_versions v ON v.id = s.version_id WHERE v.version = 1",
        );
        assert_eq!(versions.unwrap(), Some(2));
        let dropped = Spi::get_one::<bool>("SELECT pgortools.drop_model('ward')");
        assert_eq!(dropped.unwrap(), Some(true));
    }

    #[pg_test]
    fn a_proposal_is_refused_once_the_plan_has_changed() {
        ward();
        Spi::run(&format!(
            "SELECT pgortools.create_model($m${MODEL}$m$);
             CREATE TABLE plan AS SELECT md5(n)::uuid AS nurse, s AS shift
               FROM (VALUES ('ann', 1), ('cas', 2), ('cas', 3), ('ann', 4)) v(n, s);
             SELECT pgortools.create_replan($r$
               replan sick for ward {{
                 current works = sql {{ SELECT nurse, shift FROM plan }}
                 change cost 5000 per works
               }}$r$);"
        ))
        .unwrap();
        // Ann is ill: Bob takes her two shifts, and nobody else is disturbed.
        let ill = "jsonb_build_array(md5('ann')::uuid)";
        let out = get(&call("replan_model($m", "'sick'", ill));
        let changes = out["changes"].as_array().unwrap();
        assert_eq!(changes.len(), 4, "{out}");
        assert_eq!(changes[0]["reason"], "no longer in nurse or shift", "{out}");
        assert!(out["solution_id"].is_null());

        let check = format!("SELECT pgortools.check_proposal({})", out["proposal_id"]);
        assert_eq!(Spi::get_one::<bool>(&check).unwrap(), Some(true));
        Spi::run("DELETE FROM plan WHERE shift = 4").unwrap();
        Spi::run(&format!(
            "DO $$ BEGIN PERFORM pgortools.check_proposal({}); RAISE 'accepted';
             EXCEPTION WHEN OTHERS THEN
               IF SQLERRM NOT LIKE 'the plan has changed since proposal%' THEN RAISE; END IF;
             END $$",
            out["proposal_id"]
        ))
        .unwrap();
        // The replans of a model go with it.
        Spi::run("SELECT pgortools.drop_model('ward')").unwrap();
        let left = Spi::get_one::<i64>("SELECT count(*) FROM pgortools.models");
        assert_eq!(left.unwrap(), Some(0));
    }

    #[pg_test]
    fn a_schedule_goes_to_the_solver_that_can() {
        let out = get("SELECT pgortools.solve_model_text($m$
            model kitchen() {
              set dish = sql { SELECT * FROM (VALUES ('steak', 9), ('fish', 6), ('eggs', 3))
                               d(id, minutes) }
              interval fry[d in dish]: d.minutes within 0 .. 60
              var done: int 0 .. 60
              constraint pan:  running(d in dish: fry[d]) <= 1
              constraint last: for d in dish: end(fry[d]) <= done
              minimize soon: done
            }$m$)");
        assert_eq!(
            (&out["status"], &out["solver"]),
            (&json!("OPTIMAL"), &json!("pumpkin"))
        );
        assert_eq!(out["goals"][0]["value"], 18.0, "{out}");
        assert_eq!(out["plan"]["fry"].as_array().unwrap().len(), 3, "{out}");
    }

    #[pg_test]
    fn explains_and_solves_from_text() {
        ward();
        let text = format!("$m${MODEL}$m$");
        let out = get(&call("explain_model_text($m", &text, "'[]'::jsonb"));
        assert_eq!(out["variables"]["works"], 12, "{out}");
        assert_eq!(out["solvers"]["local_search"], true);
        let everyone = "(SELECT jsonb_agg(id) FROM nurse)";
        let out = get(&call("solve_model_text($m", &text, everyone));
        assert_eq!(out["status"], "INFEASIBLE");
        let reason = out["reason"].as_str().unwrap();
        assert!(reason.contains("staffed for shift 1"), "{out}");
    }

    #[pg_test]
    #[should_panic(expected = "line 1, column 48: n is not a variable")]
    fn a_mistake_has_a_place() {
        Spi::run(
            "SELECT pgortools.create_model('model m() { var x: bool constraint c: x <= 1 + n }')",
        )
        .unwrap();
    }

    #[pg_test]
    #[should_panic(expected = "data-modifying statement")]
    fn a_set_cannot_change_data() {
        ward();
        Spi::run(
            "SELECT pgortools.explain_model_text('model m() { set s = sql {
            WITH d AS (DELETE FROM nurse RETURNING id) SELECT id FROM d } }')",
        )
        .unwrap();
    }

    /// Its SQL would run with the rights of the next caller.
    #[pg_test]
    #[should_panic(expected = "row-level security")]
    fn nobody_else_can_add_a_version() {
        Spi::run("SELECT pgortools.create_model('model mine() { var x: bool }')").unwrap();
        Spi::run("CREATE ROLE somebody_else; SET ROLE somebody_else").unwrap();
        Spi::run("SELECT pgortools.create_model('model theirs() { var x: bool }')").unwrap();
        Spi::run("SELECT pgortools.create_model('model mine() { var y: bool }')").unwrap();
    }
}
