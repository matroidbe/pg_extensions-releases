//! Building a project's matrix in batches (design: "Building Large Matrices").
//!
//! `prepare` plans the project's features again from its stored parameters,
//! freezes the cutoffs into a numbered work list and stores the SQL of one
//! batch in `pgft.build_jobs`. Batches are then taken by `pgft._build_next`
//! (PL/pgSQL: claim with `FOR UPDATE SKIP LOCKED`, insert, mark done, all in
//! the caller's transaction) — from the `CALL build_matrix` session and from
//! dynamic background workers. `finish` prunes and records the counts.

use crate::dfs::{
    create_views, drop_views, keep_named, matrix_stats, plan, prune_plan, relation_exists, retain,
    store_feature_definitions, update_matrix_counts, FeatureSpec, Plan, SynthParams,
};
use crate::schema::{quote_identifier, TableRef};
use crate::sql_gen::CutoffSpec;
use crate::PgFeatureError;
use pgrx::bgworkers::{BackgroundWorker, BackgroundWorkerBuilder};
use pgrx::prelude::*;

/// The work list a project's build reads its cutoffs from
fn work_table(project: &str) -> TableRef {
    TableRef::new("pgft", &format!("_work_{}", project))
}

/// Name prefix of the tables a build computes its running groups into
fn running_prefix(project: &str) -> String {
    format!("_run_{}", project)
}

/// Drop the running-group tables of a project's build
pub(crate) fn drop_running_tables(project: &str) -> Result<(), PgFeatureError> {
    let tables: Vec<String> = Spi::connect(|client| {
        client
            .select(
                "SELECT c.oid::regclass::text FROM pg_class c
                 WHERE c.relnamespace = 'pgft'::regnamespace AND c.relkind = 'r'
                   AND left(c.relname, length($1) + 2) = $1 || '_g'
                   AND substr(c.relname, length($1) + 3) ~ '^[0-9]+$'",
                None,
                &[running_prefix(project).into()],
            )?
            .map(|r| r.get::<String>(1).map(|v| v.unwrap_or_default()))
            .collect::<Result<Vec<_>, _>>()
    })?;
    for t in tables {
        Spi::run(&format!("DROP TABLE IF EXISTS {}", t))?;
    }
    Ok(())
}

/// The project's stored parameters
fn load_params(project: &str) -> Result<SynthParams, PgFeatureError> {
    let json = Spi::get_one_with_args::<pgrx::JsonB>(
        "SELECT (SELECT params FROM pgft.feature_matrices WHERE project_name = $1)",
        &[project.into()],
    )?
    .ok_or_else(|| {
        PgFeatureError::InvalidParameter(format!(
            "project '{}' has no stored parameters: run synthesize_features (0.6.0 or later) for it",
            project
        ))
    })?;
    serde_json::from_value(json.0)
        .map_err(|e| PgFeatureError::InvalidParameter(format!("stored parameters: {}", e)))
}

/// The project's features as defined now (`feature_definitions`): generated
/// again from its parameters, keeping the defined ones. A defined feature
/// that can no longer be generated means the schema changed.
pub(crate) fn defined_plan(project: &str) -> Result<(SynthParams, Plan), PgFeatureError> {
    let params = load_params(project)?;
    let mut plan = plan(&params, false)?;
    let defined: Vec<String> = Spi::connect(|client| {
        client
            .select(
                "SELECT feature_name FROM pgft.feature_definitions WHERE project_name = $1 ORDER BY id",
                None,
                &[project.into()],
            )?
            .map(|row| row.get::<String>(1).map(|v| v.unwrap_or_default()))
            .collect::<Result<Vec<_>, _>>()
    })?;
    let keep = keep_defined(&plan.features, &defined)?;
    plan.features = retain(std::mem::take(&mut plan.features), &keep);
    Ok((params, plan))
}

/// Which generated features are among the defined ones; every defined one
/// must be generated
fn keep_defined(features: &[FeatureSpec], defined: &[String]) -> Result<Vec<bool>, PgFeatureError> {
    let generated: std::collections::HashSet<&str> =
        features.iter().map(|f| f.name.as_str()).collect();
    if let Some(missing) = defined.iter().find(|d| !generated.contains(d.as_str())) {
        return Err(PgFeatureError::InvalidParameter(format!(
            "feature {} can no longer be generated (a column, relationship or time index changed \
             since synthesize_features): run synthesize_features again",
            missing
        )));
    }
    let defined: std::collections::HashSet<&str> = defined.iter().map(String::as_str).collect();
    Ok(features
        .iter()
        .map(|f| defined.contains(f.name.as_str()))
        .collect())
}

/// Set up a build: store the batch SQL, and either start afresh (empty the
/// matrix, number the cutoffs into batches) or resume (failed batches pending
/// again, done ones kept)
pub(crate) fn prepare(project: &str, batch_size: i64, restart: bool) -> Result<(), PgFeatureError> {
    prepare_with(project, batch_size, restart, true)
}

/// `prepare`; `running_now`: also compute the running-group tables (else
/// `compute_running` does, before any batch: start_build's coordinator)
fn prepare_with(
    project: &str,
    batch_size: i64,
    restart: bool,
    running_now: bool,
) -> Result<(), PgFeatureError> {
    if batch_size < 1 {
        return Err(PgFeatureError::InvalidParameter(format!(
            "batch_size must be at least 1, got {}",
            batch_size
        )));
    }
    let (params, plan) = defined_plan(project)?;
    if !relation_exists(&plan.output)? {
        return Err(PgFeatureError::InvalidParameter(format!(
            "the matrix {} is gone: run synthesize_features again",
            plan.output.qualified_name()
        )));
    }
    let prefix = running_prefix(project);
    let mut generator = plan.generator();
    generator.restrict_running = restrict_running(&plan)?;
    let running_sql = generator.running_tables_sql(&prefix, &plan.cutoff);
    if !running_sql.is_empty() {
        generator.running_tables = Some(prefix.as_str());
    }
    let work = work_table(project);
    let batch_sql = match &plan.cutoff {
        CutoffSpec::PerEntity {
            id_column,
            time_column,
            ..
        } => generator.insert_matrix_sql(
            &plan.output,
            &CutoffSpec::PerEntity {
                table: work.clone(),
                id_column: id_column.clone(),
                time_column: time_column.clone(),
                filter: Some("batch_no = $1".to_string()),
            },
        ),
        other => generator.insert_matrix_sql(&plan.output, other),
    };
    let stats_sql = params.prune.then(|| stats_sql(project, &plan, &batch_sql));

    let status = Spi::get_one_with_args::<String>(
        "SELECT (SELECT status FROM pgft.build_jobs WHERE project_name = $1)",
        &[project.into()],
    )?;
    let resume = !restart && matches!(status.as_deref(), Some("running") | Some("failed"));
    if resume {
        Spi::run_with_args(
            "UPDATE pgft.build_batches SET status = 'pending', error = NULL, row_count = NULL, \
             finished_at = NULL WHERE project_name = $1 AND status = 'failed'",
            &[project.into()],
        )?;
        let (done, total) = Spi::get_two_with_args::<i64, i64>(
            "SELECT count(*) FILTER (WHERE status = 'done'), count(*) FROM pgft.build_batches \
             WHERE project_name = $1",
            &[project.into()],
        )?;
        pgrx::notice!(
            "pg_feature: resuming the build of {}: {} of {} batches done",
            project,
            done.unwrap_or(0),
            total.unwrap_or(0)
        );
    } else {
        Spi::run(&format!("TRUNCATE {}", plan.output.sql_identifier()))?;
        Spi::run_with_args(
            "DELETE FROM pgft.build_jobs WHERE project_name = $1",
            &[project.into()],
        )?;
        Spi::run(&format!("DROP TABLE IF EXISTS {}", work.sql_identifier()))?;
    }
    // The job row first: the batches reference it
    Spi::run_with_args(
        "INSERT INTO pgft.build_jobs (project_name, status, batch_sql, stats_sql, search_path, \
             batch_size, n_batches, coordinator_pid, coordinator_start)
         SELECT $1, 'running', $2, $4, current_setting('search_path'), $3, 0, pg_backend_pid(),
                (SELECT query_start FROM pg_stat_activity WHERE pid = pg_backend_pid())
         ON CONFLICT (project_name) DO UPDATE SET
             status = 'running', batch_sql = EXCLUDED.batch_sql, stats_sql = EXCLUDED.stats_sql,
             search_path = EXCLUDED.search_path,
             coordinator_pid = EXCLUDED.coordinator_pid,
             coordinator_start = EXCLUDED.coordinator_start, error = NULL, finished_at = NULL",
        &[
            project.into(),
            batch_sql.into(),
            batch_size.into(),
            stats_sql.into(),
        ],
    )?;
    // Running groups, computed once for every batch (each recomputing them
    // took longer than the lateral subqueries they replace). A fresh build
    // computes them again; a resumed one keeps them
    if !running_sql.is_empty() && !resume {
        drop_running_tables(project)?;
    }
    if running_now {
        compute_running_sql(&running_sql)?;
    }
    // what comes next: the running tables (start_build's coordinator), or batches
    let phase = if !running_now && !running_sql.is_empty() && !running_tables_exist(&prefix, &plan)?
    {
        "running aggregates"
    } else {
        "batches"
    };
    set_phase(project, phase)?;
    if !resume {
        let n_batches = match &plan.cutoff {
            CutoffSpec::PerEntity {
                table,
                id_column,
                time_column,
                ..
            } => {
                let (id, time) = (quote_identifier(id_column), quote_identifier(time_column));
                Spi::run(&format!(
                    "CREATE TABLE {work} AS SELECT {id}, {time}, \
                     ((row_number() OVER (ORDER BY {time}, {id}) - 1) / {batch_size})::int AS batch_no \
                     FROM {table}",
                    work = work.sql_identifier(),
                    table = table.sql_identifier(),
                ))?;
                Spi::run(&format!(
                    "CREATE INDEX ON {} (batch_no)",
                    work.sql_identifier()
                ))?;
                // statistics, or the planner takes the new table for empty
                // and plans the batches badly
                Spi::run(&format!("ANALYZE {}", work.sql_identifier()))?;
                Spi::get_one::<i32>(&format!(
                    "SELECT coalesce(max(batch_no) + 1, 0) FROM {}",
                    work.sql_identifier()
                ))?
                .unwrap_or(0)
            }
            _ => 1,
        };
        Spi::run_with_args(
            "INSERT INTO pgft.build_batches (project_name, batch_no, status)
             SELECT $1, b, 'pending' FROM generate_series(0, $2 - 1) b",
            &[project.into(), n_batches.into()],
        )?;
        Spi::run_with_args(
            "UPDATE pgft.build_jobs SET n_batches = $2 WHERE project_name = $1",
            &[project.into(), n_batches.into()],
        )?;
    }
    Ok(())
}

/// Whether running groups read only the requested rows' partitions: when
/// the cutoffs are under half the target's rows (else reading everything is
/// as cheap; the values are the same either way)
fn restrict_running(plan: &Plan) -> Result<bool, PgFeatureError> {
    let CutoffSpec::PerEntity { table, .. } = &plan.cutoff else {
        return Ok(false);
    };
    let target = plan.target.sql_identifier();
    Ok(Spi::get_one::<bool>(&format!(
        "SELECT (SELECT count(*) FROM {cut}) * 2 <
                (SELECT CASE WHEN c.reltuples > 0 THEN c.reltuples::bigint
                             ELSE (SELECT count(*) FROM {target}) END
                 FROM pg_class c WHERE c.oid = '{target}'::regclass)",
        cut = table.sql_identifier(),
        target = target.replace('\'', "''"),
    ))?
    .unwrap_or(false))
}

/// A build's running groups: each group's table and the statements making it
fn running_groups(
    project: &str,
    plan: &Plan,
) -> Result<Vec<(TableRef, Vec<String>)>, PgFeatureError> {
    let mut generator = plan.generator();
    generator.restrict_running = restrict_running(plan)?;
    Ok(generator.running_groups_sql(&running_prefix(project), &plan.cutoff))
}

/// One step of computing a prepared build's running tables, shared by its
/// coordinator and workers: compute one group no one else is computing (a
/// transaction-level advisory lock claims it; its table, committed, marks it
/// done). Returns `computed`, `waiting` (others compute the rest), `done`
/// (every table exists) or `stop` (the build is not running)
pub(crate) fn running_step(project: &str) -> Result<&'static str, PgFeatureError> {
    // running, and its coordinator alive (as _build_next checks): a stopped
    // build's workers follow it out
    let live = Spi::get_one_with_args::<bool>(
        "SELECT EXISTS (
            SELECT 1 FROM pgft.build_jobs j JOIN pg_stat_activity a ON a.pid = j.coordinator_pid
            WHERE j.project_name = $1 AND j.status = 'running'
              AND (j.coordinator_start IS NULL
                   OR (a.state = 'active' AND a.query_start = j.coordinator_start)))",
        &[project.into()],
    )?
    .unwrap_or(false);
    if !live {
        return Ok("stop");
    }
    let (_, plan) = defined_plan(project)?;
    let groups = running_groups(project, &plan)?;
    let mut pending = false;
    for (i, (table, sql)) in groups.iter().enumerate() {
        if relation_exists(table)? {
            continue;
        }
        pending = true;
        let claimed = Spi::get_one_with_args::<bool>(
            "SELECT pg_try_advisory_xact_lock(hashtext('pgft.running.' || $1), $2)",
            &[project.into(), (i as i32).into()],
        )?
        .unwrap_or(false);
        // claimed, and not finished by whoever held it just before
        if claimed && !relation_exists(table)? {
            // more memory for their sorts than the session's work_mem
            Spi::run("SELECT set_config('work_mem', '256MB', true)")?;
            for statement in sql {
                Spi::run(statement)?;
            }
            return Ok("computed");
        }
    }
    if pending {
        return Ok("waiting");
    }
    Spi::run_with_args(
        "UPDATE pgft.build_jobs SET phase = 'batches', phase_since = clock_timestamp() \
         WHERE project_name = $1 AND phase = 'running aggregates'",
        &[project.into()],
    )?;
    Ok("done")
}

/// Where a build is (`build_status.phase`): planning, running aggregates,
/// batches, finishing, done
pub(crate) fn set_phase(project: &str, phase: &str) -> Result<(), PgFeatureError> {
    Spi::run_with_args(
        "UPDATE pgft.build_jobs SET phase = $2, phase_since = clock_timestamp() WHERE project_name = $1",
        &[project.into(), phase.into()],
    )?;
    Ok(())
}

fn compute_running_sql(running_sql: &[String]) -> Result<(), PgFeatureError> {
    if running_sql.is_empty() {
        return Ok(());
    }
    // more memory for their sorts than the session's work_mem
    let work_mem =
        Spi::get_one::<String>("SELECT current_setting('work_mem')")?.unwrap_or_default();
    Spi::run("SELECT set_config('work_mem', '256MB', true)")?;
    // per group: DROP, CREATE, INDEX, ANALYZE; a group whose table exists
    // (a resumed build) is kept
    for group in running_sql.chunks(4) {
        let table = group
            .get(1)
            .and_then(|c| c.strip_prefix("CREATE TABLE "))
            .and_then(|c| c.split(" AS\n").next())
            .unwrap_or_default();
        let exists = Spi::get_one::<bool>(&format!(
            "SELECT to_regclass('{}') IS NOT NULL",
            table.replace('\'', "''")
        ))?
        .unwrap_or(false);
        if !exists {
            for sql in group {
                Spi::run(sql)?;
            }
        }
    }
    Spi::run_with_args(
        "SELECT set_config('work_mem', $1, true)",
        &[work_mem.into()],
    )?;
    Ok(())
}

/// Whether every running table of the build exists
fn running_tables_exist(prefix: &str, plan: &Plan) -> Result<bool, PgFeatureError> {
    for (table, _) in plan.generator().running_groups_sql(prefix, &plan.cutoff) {
        if !relation_exists(&table)? {
            return Ok(false);
        }
    }
    Ok(true)
}

/// End a build: fail with the batch's error if one failed, else prune (if
/// the project asked for it), record the counts and drop the work list.
/// Returns (rows, features).
pub(crate) fn finish(project: &str) -> Result<(i64, i32), PgFeatureError> {
    let (status, error) = Spi::get_two_with_args::<String, String>(
        "SELECT (SELECT status FROM pgft.build_jobs WHERE project_name = $1), \
                (SELECT error FROM pgft.build_jobs WHERE project_name = $1)",
        &[project.into()],
    )?;
    match status.as_deref() {
        None => {
            return Err(PgFeatureError::InvalidParameter(format!(
                "no build of '{}' to finish",
                project
            )))
        }
        Some("failed") => {
            return Err(PgFeatureError::FeatureGenError(format!(
                "building the matrix of '{}' failed at {} (CALL pgft.build_matrix('{}') again to \
                 resume once fixed)",
                project,
                error.unwrap_or_default(),
                project
            )))
        }
        _ => {}
    }
    let pending = Spi::get_one_with_args::<i64>(
        "SELECT count(*) FROM pgft.build_batches WHERE project_name = $1 AND status <> 'done'",
        &[project.into()],
    )?
    .unwrap_or(0);
    if pending > 0 {
        return Err(PgFeatureError::FeatureGenError(format!(
            "the build of '{}' has {} unfinished batches",
            project, pending
        )));
    }

    let (params, mut plan) = defined_plan(project)?;
    let row_count = Spi::get_one::<i64>(&format!(
        "SELECT count(*) FROM {}",
        plan.output.sql_identifier()
    ))?
    .unwrap_or(0);
    if params.prune && !plan.features.is_empty() && row_count > 0 {
        prune(project, &mut plan)?;
    }
    let feature_count = plan.features.len() as i32;
    update_matrix_counts(project, feature_count, row_count)?;
    Spi::run_with_args(
        "UPDATE pgft.build_jobs SET status = 'done', phase = 'done', finished_at = clock_timestamp() \
         WHERE project_name = $1",
        &[project.into()],
    )?;
    Spi::run(&format!(
        "DROP TABLE IF EXISTS {}",
        work_table(project).sql_identifier()
    ))?;
    drop_running_tables(project)?;
    Ok((row_count, feature_count))
}

/// The batch statement that also records the batch's statistics for
/// pruning (`build_stats`) — per feature its NULLs, min and max as text, and
/// the hash of (row, value) pairs `matrix_stats` takes — from the rows it
/// inserts (`RETURNING`: reading them back from the matrix scanned the whole
/// matrix per batch); it returns the batch's row count
fn stats_sql(project: &str, plan: &Plan, batch_sql: &str) -> String {
    let id = quote_identifier(&plan.target_id);
    let row_key = if plan.per_entity() {
        format!("o.{}::text, o.cutoff_time::text", id)
    } else {
        format!("o.{}::text", id)
    };
    let mut nulls = Vec::new();
    let mut mins = Vec::new();
    let mut maxs = Vec::new();
    let mut hashes = Vec::new();
    for f in &plan.features {
        let c = format!("o.{}", quote_identifier(&f.name));
        nulls.push(format!("COUNT(*) - COUNT({c})"));
        mins.push(format!("MIN({c}::text)"));
        maxs.push(format!("MAX({c}::text)"));
        hashes.push(format!(
            "COALESCE(bit_xor(hashtextextended(concat_ws(chr(31), {row_key}, \
             COALESCE({c}::text, chr(30))), 0)), 0)"
        ));
    }
    format!(
        "WITH ins AS (\n{}\nRETURNING *)
INSERT INTO pgft.build_stats (project_name, batch_no, rows, nulls, mins, maxs, hashes)
SELECT '{}', $1, COUNT(*), ARRAY[{}]::bigint[], ARRAY[{}]::text[], ARRAY[{}]::text[],
       ARRAY[{}]::bigint[]
FROM ins o
RETURNING rows",
        batch_sql,
        project.replace('\'', "''"),
        nulls.join(", "),
        mins.join(", "),
        maxs.join(", "),
        hashes.join(", ")
    )
}

/// The batches' statistics combined, as `matrix_stats` gives them:
/// (1 if constant else 2, hash). `None` unless every batch recorded them
/// for exactly these features.
pub(crate) fn batch_stats(
    project: &str,
    n_features: usize,
) -> Result<Option<Vec<(i64, i64)>>, PgFeatureError> {
    let complete = Spi::get_one_with_args::<bool>(
        "SELECT (SELECT COUNT(*) FROM pgft.build_stats WHERE project_name = $1)
                = (SELECT COUNT(*) FROM pgft.build_batches WHERE project_name = $1)
            AND NOT EXISTS (SELECT 1 FROM pgft.build_stats WHERE project_name = $1
                            AND coalesce(array_length(hashes, 1), 0) <> $2)",
        &[project.into(), (n_features as i32).into()],
    )?
    .unwrap_or(false);
    if !complete || n_features == 0 {
        return Ok(None);
    }
    let stats = Spi::connect(|client| {
        client
            .select(
                "SELECT (SUM(s.n) = SUM(b.rows) OR (SUM(s.n) = 0 AND MIN(s.mn) = MAX(s.mx)))::bool,
                        bit_xor(s.h)
                 FROM pgft.build_stats b,
                      unnest(b.nulls, b.mins, b.maxs, b.hashes) WITH ORDINALITY s(n, mn, mx, h, i)
                 WHERE b.project_name = $1
                 GROUP BY s.i ORDER BY s.i",
                None,
                &[project.into()],
            )?
            .map(|r| {
                let constant = r.get::<bool>(1)?.unwrap_or(true);
                let hash = r.get::<i64>(2)?.unwrap_or(0);
                Ok((if constant { 1 } else { 2 }, hash))
            })
            .collect::<Result<Vec<_>, pgrx::spi::SpiError>>()
    })?;
    Ok((stats.len() == n_features).then_some(stats))
}

/// Drop the constant and duplicate features' columns from the matrix
/// (nothing is recomputed) and recreate the views without them
fn prune(project: &str, plan: &mut Plan) -> Result<(), PgFeatureError> {
    let stats = match batch_stats(project, plan.features.len())? {
        Some(s) => s,
        // no (complete) statistics from the batches: one pass over the matrix
        None => matrix_stats(
            &plan.output,
            &plan.target_id,
            plan.per_entity(),
            &plan.features,
        )?,
    };
    let keep = prune_plan(&plan.features, &stats);
    let dropped = drop_unkept(project, plan, &keep)?;
    if dropped > 0 {
        pgrx::notice!(
            "pg_feature: pruned {} constant or duplicate features, kept {}",
            dropped,
            plan.features.len()
        );
    }
    Ok(())
}

/// Drop the columns of the features `keep` leaves out from the matrix
/// (nothing is recomputed), recreate the views without them and store the
/// kept definitions; returns how many were dropped
fn drop_unkept(project: &str, plan: &mut Plan, keep: &[bool]) -> Result<usize, PgFeatureError> {
    let dropped: Vec<String> = plan
        .features
        .iter()
        .zip(keep)
        .filter(|(_, k)| !**k)
        .map(|(f, _)| f.name.clone())
        .collect();
    if dropped.is_empty() {
        return Ok(0);
    }
    drop_views(&plan.output)?;
    let drops: Vec<String> = dropped
        .iter()
        .map(|n| format!("DROP COLUMN {}", quote_identifier(n)))
        .collect();
    Spi::run(&format!(
        "ALTER TABLE {} {}",
        plan.output.sql_identifier(),
        drops.join(", ")
    ))?;
    plan.features = retain(std::mem::take(&mut plan.features), keep);
    if plan.per_entity() {
        create_views(plan)?;
    }
    store_feature_definitions(project, &plan.features)?;
    Ok(dropped.len())
}

/// Keep only the named features of a project, and what a kept window ratio
/// or deviation needs: the rest leave the matrix, its views and the
/// definitions, so a build computes only these. Returns how many are kept.
pub(crate) fn keep_features(project: &str, names: &[String]) -> Result<i32, PgFeatureError> {
    if names.is_empty() {
        return Err(PgFeatureError::InvalidParameter(
            "keep_features needs at least one feature".to_string(),
        ));
    }
    if is_running(project)? {
        return Err(PgFeatureError::InvalidParameter(format!(
            "'{}' is being built: stop it first (pgft.stop_build('{}'))",
            project, project
        )));
    }
    let (_, mut plan) = defined_plan(project)?;
    let keep = keep_named(&plan.features, names).map_err(|unknown| {
        PgFeatureError::InvalidParameter(format!(
            "not features of '{}': {}; see pgft.list_features('{}')",
            project,
            unknown.join(", "),
            project
        ))
    })?;
    let needed = keep.iter().filter(|k| **k).count();
    let named: std::collections::HashSet<&String> = names.iter().collect();
    if needed > named.len() {
        pgrx::notice!(
            "pg_feature: also keeping {} features that kept window ratios or deviations are computed from",
            needed - named.len()
        );
    }
    drop_unkept(project, &mut plan, &keep)?;
    let kept = plan.features.len() as i32;
    Spi::run_with_args(
        "UPDATE pgft.feature_matrices SET feature_count = $2 WHERE project_name = $1",
        &[project.into(), kept.into()],
    )?;
    Ok(kept)
}

/// Whether a build of the project is running
fn is_running(project: &str) -> Result<bool, PgFeatureError> {
    Ok(Spi::get_one_with_args::<bool>(
        "SELECT EXISTS (SELECT 1 FROM pgft.build_status($1) WHERE status = 'running')",
        &[project.into()],
    )?
    .unwrap_or(false))
}

/// Build the whole matrix in the current transaction, as one batch
/// (`synthesize_features` with `build => true`). Returns (rows, features).
pub(crate) fn build_in_transaction(project: &str) -> Result<(i64, i32), PgFeatureError> {
    prepare(project, i64::MAX, true)?;
    while Spi::get_one_with_args::<i32>("SELECT pgft._build_next($1, false)", &[project.into()])?
        .is_some()
    {}
    finish(project)
}

/// Start up to `n` background workers building `project`'s batches, as the
/// current role in the current database. Returns how many started.
pub(crate) fn launch(project: &str, n: i32) -> i32 {
    if n <= 0 {
        return 0;
    }
    let (db, role) = unsafe { (pg_sys::MyDatabaseId, pg_sys::GetUserId()) };
    let extra = format!("{} {} {}", u32::from(db), u32::from(role), project);
    // bgw_extra holds BGW_EXTRALEN (128) bytes
    if extra.len() >= 128 {
        pgrx::notice!(
            "pg_feature: project name too long for background workers; building in this session"
        );
        return 0;
    }
    let mut started = 0;
    for _ in 0..n {
        let worker = BackgroundWorkerBuilder::new("pg_feature build")
            .set_type("pg_feature build")
            .set_library("pg_feature")
            .set_function("pg_feature_build_worker")
            .enable_spi_access()
            .set_restart_time(None)
            .set_extra(&extra)
            .load_dynamic();
        if worker.is_err() {
            break;
        }
        started += 1;
    }
    if started < n {
        pgrx::notice!(
            "pg_feature: started {} of {} build workers (no free max_worker_processes slot)",
            started,
            n
        );
    }
    started
}

/// SIGTERM (`stop_build`, `pg_terminate_backend`, a server shutdown) ends a
/// build process at the next interrupt check, as it does a backend: inside
/// a long statement too (running aggregates, a batch), whose work rolls back
/// and a resume does again. A flag read between statements would leave the
/// statement running, and a shutdown waiting for it
fn die_on_sigterm() {
    // Postgres's own handler, not pgrx's guarded wrapper of it
    extern "C-unwind" {
        #[link_name = "die"]
        fn postgres_die(signal: std::ffi::c_int);
    }
    unsafe {
        #[cfg(not(feature = "pg18"))]
        pg_sys::pqsignal(pg_sys::SIGTERM as i32, Some(postgres_die));
        #[cfg(feature = "pg18")]
        pg_sys::pqsignal_be(pg_sys::SIGTERM as i32, Some(postgres_die));
        // a background worker starts with every signal blocked
        pg_sys::BackgroundWorkerUnblockSignals();
    }
}

/// A build worker: take batches of the project in `bgw_extra` until none is
/// left or the `CALL` that started it is no longer running
#[pg_guard]
#[no_mangle]
pub extern "C-unwind" fn pg_feature_build_worker(_arg: pg_sys::Datum) {
    die_on_sigterm();
    let extra = BackgroundWorker::get_extra().to_string();
    let mut parts = extra.splitn(3, ' ');
    let (Some(db), Some(role), Some(project)) = (parts.next(), parts.next(), parts.next()) else {
        pgrx::log!("pg_feature build worker: malformed bgw_extra '{}'", extra);
        return;
    };
    let (Ok(db), Ok(role)) = (db.parse::<u32>(), role.parse::<u32>()) else {
        pgrx::log!("pg_feature build worker: malformed bgw_extra '{}'", extra);
        return;
    };
    let project = project.to_string();
    BackgroundWorker::connect_worker_to_spi_by_oid(
        Some(pg_sys::Oid::from(db)),
        Some(pg_sys::Oid::from(role)),
    );
    name_builder(&project);
    if !share_running(&project) {
        return;
    }
    loop {
        let batch = BackgroundWorker::transaction(|| {
            Spi::get_one_with_args::<i32>(
                "SELECT pgft._build_next($1, true)",
                &[project.as_str().into()],
            )
        });
        match batch {
            Ok(Some(_)) => continue,
            _ => break,
        }
    }
}

/// Compute a build's running tables together with its other processes
/// (`running_step` until every table exists); false when the build stopped
/// or failed (the error is recorded on the job)
fn share_running(project: &str) -> bool {
    loop {
        let step = BackgroundWorker::transaction(|| {
            Spi::get_one_with_args::<String>(
                "SELECT pgft._build_running_step_recorded($1)",
                &[project.into()],
            )
        });
        match step.ok().flatten().as_deref() {
            Some("computed") => {}
            Some("waiting") => {
                if !BackgroundWorker::wait_latch(Some(std::time::Duration::from_millis(200))) {
                    return false;
                }
            }
            Some("done") => return true,
            _ => return false,
        }
    }
}

/// The `application_name` of a process building `project`, which
/// `build_status` counts as its active builders
pub(crate) fn builder_name(project: &str) -> String {
    format!("pg_feature build: {project}")
}

fn name_builder(project: &str) {
    let _ = BackgroundWorker::transaction(|| {
        Spi::run_with_args(
            "SELECT set_config('application_name', $1, false)",
            &[builder_name(project).into()],
        )
    });
}

/// Start building `project` in the background (`start_build`): plan and
/// number the batches here (so planning errors come back to the caller and
/// `build_status` shows the build at once), then start a coordinator worker
/// that builds them once this transaction commits. Returns the coordinator's pid.
pub(crate) fn start(
    project: &str,
    workers: i32,
    batch_size: i64,
    restart: bool,
) -> Result<i32, PgFeatureError> {
    if workers < 1 {
        return Err(PgFeatureError::InvalidParameter(format!(
            "workers must be at least 1, got {}",
            workers
        )));
    }
    if is_running(project)? {
        return Err(PgFeatureError::InvalidParameter(format!(
            "'{}' is already being built: SELECT * FROM pgft.build_status('{}')",
            project, project
        )));
    }
    // the running tables take minutes on large logs: the coordinator computes them
    prepare_with(project, batch_size, restart, false)?;

    let (db, role, me) = unsafe { (pg_sys::MyDatabaseId, pg_sys::GetUserId(), pg_sys::MyProcPid) };
    let extra = format!(
        "{} {} {} {} {}",
        u32::from(db),
        u32::from(role),
        me,
        workers,
        project
    );
    if extra.len() >= 128 {
        return Err(PgFeatureError::InvalidParameter(format!(
            "project name '{}' too long for a background build: use CALL pgft.build_matrix",
            project
        )));
    }
    let coordinator = BackgroundWorkerBuilder::new("pg_feature build coordinator")
        .set_type("pg_feature build")
        .set_library("pg_feature")
        .set_function("pg_feature_build_coordinator")
        .enable_spi_access()
        .set_restart_time(None)
        .set_notify_pid(me)
        .set_extra(&extra)
        .load_dynamic()
        .map_err(|_| {
            PgFeatureError::InvalidParameter(
                "no free max_worker_processes slot for the build coordinator".to_string(),
            )
        })?;
    let pid = coordinator.wait_for_startup().map_err(|s| {
        PgFeatureError::InvalidParameter(format!("the build coordinator did not start ({:?})", s))
    })?;
    // workers follow this process, not a CALL
    Spi::run_with_args(
        "UPDATE pgft.build_jobs SET coordinator_pid = $2, coordinator_start = NULL \
         WHERE project_name = $1",
        &[project.into(), pid.into()],
    )?;
    Ok(pid)
}

/// `start_build`'s coordinator: wait for the starting transaction to commit,
/// start the workers, build batches until none is left, finish (its error,
/// if any, recorded on the job)
#[pg_guard]
#[no_mangle]
pub extern "C-unwind" fn pg_feature_build_coordinator(_arg: pg_sys::Datum) {
    die_on_sigterm();
    let extra = BackgroundWorker::get_extra().to_string();
    let parts: Vec<&str> = extra.splitn(5, ' ').collect();
    let parsed = match parts.as_slice() {
        [db, role, starter, workers, project] => (
            db.parse::<u32>(),
            role.parse::<u32>(),
            starter.parse::<i32>(),
            workers.parse::<i32>(),
            project.to_string(),
        ),
        _ => {
            pgrx::log!(
                "pg_feature build coordinator: malformed bgw_extra '{}'",
                extra
            );
            return;
        }
    };
    let (Ok(db), Ok(role), Ok(starter), Ok(workers), project) = parsed else {
        pgrx::log!(
            "pg_feature build coordinator: malformed bgw_extra '{}'",
            extra
        );
        return;
    };
    BackgroundWorker::connect_worker_to_spi_by_oid(
        Some(pg_sys::Oid::from(db)),
        Some(pg_sys::Oid::from(role)),
    );
    let p = project.as_str();
    name_builder(p);
    // The job names this process once start_build's transaction commits; if
    // that transaction ends without it (rolled back), there is nothing to do
    loop {
        let (mine, starter_open) = match BackgroundWorker::transaction(|| {
            Spi::get_two_with_args::<bool, bool>(
                "SELECT EXISTS (SELECT 1 FROM pgft.build_jobs WHERE project_name = $1
                                AND status = 'running' AND coordinator_pid = pg_backend_pid()),
                        EXISTS (SELECT 1 FROM pg_stat_activity WHERE pid = $2
                                AND xact_start IS NOT NULL)",
                &[p.into(), starter.into()],
            )
        }) {
            Ok((m, s)) => (m.unwrap_or(false), s.unwrap_or(false)),
            Err(_) => return,
        };
        if mine {
            break;
        }
        if !starter_open {
            // the starter's transaction is over: committed (look once more)
            // or rolled back
            let mine_now = BackgroundWorker::transaction(|| {
                Spi::get_one_with_args::<bool>(
                    "SELECT EXISTS (SELECT 1 FROM pgft.build_jobs WHERE project_name = $1
                                    AND status = 'running' AND coordinator_pid = pg_backend_pid())",
                    &[p.into()],
                )
            });
            if matches!(mine_now, Ok(Some(true))) {
                break;
            }
            return;
        }
        BackgroundWorker::wait_latch(Some(std::time::Duration::from_millis(50)));
    }
    // the workers first: they compute the running tables with this process
    // (one group each at a time), then take batches
    let _ = BackgroundWorker::transaction(|| {
        Spi::get_one_with_args::<i32>(
            "SELECT pgft._build_launch($1, $2)",
            &[p.into(), (workers - 1).into()],
        )
    });
    if !share_running(p) {
        return;
    }
    loop {
        // stop_build (SIGTERM) ends this process (die_on_sigterm); the job
        // stays 'running' with no coordinator, which build_status calls 'stopped'
        let batch = BackgroundWorker::transaction(|| {
            Spi::get_one_with_args::<i32>("SELECT pgft._build_next($1, false)", &[p.into()])
        });
        let state = BackgroundWorker::transaction(|| {
            Spi::get_two_with_args::<String, bool>(
                "SELECT (SELECT status FROM pgft.build_jobs WHERE project_name = $1),
                        EXISTS (SELECT 1 FROM pgft.build_batches
                                WHERE project_name = $1 AND status = 'pending')",
                &[p.into()],
            )
        });
        match (batch, state) {
            (Err(_), _) | (_, Err(_)) => return,
            (_, Ok((status, _))) if status.as_deref() != Some("running") => break,
            (Ok(Some(_)), _) => continue,
            (Ok(None), Ok((_, Some(true)))) => {
                // the rest are being built by workers
                BackgroundWorker::wait_latch(Some(std::time::Duration::from_millis(200)));
            }
            (Ok(None), _) => break,
        }
    }
    // committed first, so build_status shows it while pruning runs
    let _ = BackgroundWorker::transaction(|| {
        Spi::run_with_args(
            "UPDATE pgft.build_jobs SET phase = 'finishing', phase_since = clock_timestamp() \
             WHERE project_name = $1 AND status = 'running'",
            &[p.into()],
        )
    });
    let _ = BackgroundWorker::transaction(|| {
        Spi::run_with_args("SELECT pgft._build_finish_recorded($1)", &[p.into()])
    });
}
