//! `CALL pgft.build_matrix` against a running server (`test.sh`): the
//! procedure commits after every batch and starts background workers, which
//! a `#[pg_test]` (one transaction) cannot do. Skipped when no server answers.

use std::time::{Duration, Instant};
use tokio_postgres::{Client, NoTls};

fn port() -> u16 {
    std::env::var("PG_PORT")
        .ok()
        .and_then(|p| p.parse().ok())
        .unwrap_or(28818)
}

async fn connect() -> Option<Client> {
    let conn = format!("host=localhost port={} dbname=pg_feature", port());
    match tokio_postgres::connect(&conn, NoTls).await {
        Ok((client, connection)) => {
            tokio::spawn(async move {
                let _ = connection.await;
            });
            Some(client)
        }
        Err(e) => {
            eprintln!("skipping: no PostgreSQL on port {} ({})", port(), e);
            None
        }
    }
}

async fn count(c: &Client, sql: &str) -> i64 {
    c.query_one(sql, &[]).await.unwrap().get::<_, i64>(0)
}

/// 1,500 customers with 90,000 events over 2024 and eleven monthly cutoffs
/// each; `{p}_ref` is the matrix built in one batch, `{p}_par_matrix` the same
/// project defined with `build => false`
async fn setup(c: &Client, p: &str) {
    c.batch_execute(&format!(
        "DROP TABLE IF EXISTS {p}_customers, {p}_events, {p}_cutoffs CASCADE;
         DELETE FROM pgft.relationships WHERE child_table = '{p}_events';
         DELETE FROM pgft.time_indexes WHERE table_name = '{p}_events';
         CREATE TABLE {p}_customers (id int PRIMARY KEY);
         INSERT INTO {p}_customers SELECT g FROM generate_series(1, 1500) g;
         CREATE TABLE {p}_events (id bigint PRIMARY KEY, customer_id int REFERENCES {p}_customers,
                                  amount float8, at timestamptz);
         INSERT INTO {p}_events
         SELECT g, 1 + g % 1500, (g * 37 % 1000) / 10.0,
                timestamptz '2024-01-01' + (g * 7919 % 525600) * interval '1 minute'
         FROM generate_series(1, 90000) g;
         CREATE INDEX ON {p}_events (customer_id, at);
         SELECT pgft.add_relationship('{p}_customers', 'id', '{p}_events', 'customer_id');
         SELECT pgft.set_time_index('{p}_events', 'at');
         CREATE TABLE {p}_cutoffs AS
         SELECT c.id, m AS cutoff_time FROM {p}_customers c,
                generate_series(timestamptz '2024-02-01', '2024-12-01', '1 month') m;
         SELECT * FROM pgft.synthesize_features('{p}_ref', '{p}_customers', 'id',
            cutoff_times_table := '{p}_cutoffs', windows := ARRAY['30 days', '90 days'],
            agg_primitives := ARRAY['count', 'sum', 'mean', 'max'], max_depth := 1,
            if_exists := 'replace');
         SELECT * FROM pgft.synthesize_features('{p}_par', '{p}_customers', 'id',
            cutoff_times_table := '{p}_cutoffs', windows := ARRAY['30 days', '90 days'],
            agg_primitives := ARRAY['count', 'sum', 'mean', 'max'], max_depth := 1,
            output_name := '{p}_par_matrix', if_exists := 'replace', build := false);"
    ))
    .await
    .unwrap();
}

async fn differing_rows(c: &Client, a: &str, b: &str) -> i64 {
    count(
        c,
        &format!(
            "SELECT (SELECT COUNT(*) FROM (TABLE {a} EXCEPT ALL TABLE {b}) x)
                  + (SELECT COUNT(*) FROM (TABLE {b} EXCEPT ALL TABLE {a}) y)"
        ),
    )
    .await
}

#[tokio::test(flavor = "multi_thread")]
async fn build_matrix_with_workers_matches_one_batch() {
    let Some(c) = connect().await else { return };
    setup(&c, "bt").await;
    c.batch_execute("CALL pgft.build_matrix('bt_par', workers => 4, batch_size => 100)")
        .await
        .unwrap();
    assert_eq!(differing_rows(&c, "bt_par_matrix", "bt_ref").await, 0);
    assert_eq!(count(&c, "SELECT COUNT(*) FROM bt_par_matrix").await, 16500);
    assert_eq!(
        count(&c, "SELECT COUNT(*) FROM pgft.build_batches WHERE project_name = 'bt_par' AND status <> 'done'").await,
        0
    );
    let builders = count(
        &c,
        "SELECT COUNT(DISTINCT built_by) FROM pgft.build_batches WHERE project_name = 'bt_par'",
    )
    .await;
    assert!(
        builders > 1,
        "only {builders} backend built batches: the workers did not"
    );
}

/// Cancel the CALL while workers wait on a lock: each finishes the batch it
/// has, sees the CALL gone and exits. Calling again resumes.
#[tokio::test(flavor = "multi_thread")]
async fn cancelled_build_stops_its_workers_and_resumes() {
    let Some(c) = connect().await else { return };
    let (Some(coordinator), Some(locker)) = (connect().await, connect().await) else {
        return;
    };
    setup(&c, "bc").await;

    let call = tokio::spawn(async move {
        coordinator
            .batch_execute("CALL pgft.build_matrix('bc_par', workers => 3, batch_size => 20)")
            .await
    });
    // once batches are being built, block every insert into the matrix
    let start = Instant::now();
    while count(
        &c,
        "SELECT COUNT(*) FROM pgft.build_batches WHERE project_name = 'bc_par' AND status = 'done'",
    )
    .await
        == 0
    {
        assert!(
            start.elapsed() < Duration::from_secs(60),
            "the build never started"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    locker
        .batch_execute("BEGIN; LOCK TABLE bc_par_matrix IN SHARE MODE;")
        .await
        .unwrap();
    c.batch_execute(
        "SELECT pg_cancel_backend(coordinator_pid) FROM pgft.build_jobs WHERE project_name = 'bc_par'",
    )
    .await
    .unwrap();
    let cancelled = call.await.unwrap();
    assert!(cancelled.is_err(), "the CALL was not cancelled");
    locker.batch_execute("ROLLBACK").await.unwrap();

    // the workers exit after the batch they were building
    let start = Instant::now();
    while count(
        &c,
        "SELECT COUNT(*) FROM pg_stat_activity WHERE application_name = 'pg_feature build: bc_par'",
    )
    .await
        > 0
    {
        assert!(
            start.elapsed() < Duration::from_secs(30),
            "workers kept running after the CALL was cancelled"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let done = count(
        &c,
        "SELECT COUNT(*) FROM pgft.build_batches WHERE project_name = 'bc_par' AND status = 'done'",
    )
    .await;
    let total = count(
        &c,
        "SELECT COUNT(*) FROM pgft.build_batches WHERE project_name = 'bc_par'",
    )
    .await;
    assert!(
        done < total,
        "everything was built ({done} of {total}): nothing to resume"
    );

    c.batch_execute("CALL pgft.build_matrix('bc_par', workers => 3, batch_size => 20)")
        .await
        .unwrap();
    assert_eq!(differing_rows(&c, "bc_par_matrix", "bc_ref").await, 0);
}

async fn status(c: &Client, p: &str) -> (String, i64, i32, i64, Option<String>) {
    let r = c
        .query_one(
            "SELECT status, batches_done, batches_total, rows_built, error FROM pgft.build_status($1)",
            &[&p],
        )
        .await
        .unwrap();
    (r.get(0), r.get(1), r.get(2), r.get(3), r.get(4))
}

async fn wait_for(
    c: &Client,
    p: &str,
    want: &str,
    secs: u64,
) -> (String, i64, i32, i64, Option<String>) {
    let start = Instant::now();
    loop {
        let s = status(c, p).await;
        if s.0 == want || s.0 == "failed" {
            return s;
        }
        assert!(
            start.elapsed() < Duration::from_secs(secs),
            "still {:?} after {secs}s",
            s
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// start_build returns at once with the build planned (build_status shows it
/// right away); the batches are built in the background
#[tokio::test(flavor = "multi_thread")]
async fn start_build_runs_in_the_background() {
    let Some(c) = connect().await else { return };
    setup(&c, "ba").await;
    let start = Instant::now();
    c.batch_execute("SELECT pgft.start_build('ba_par', workers => 4, batch_size => 100)")
        .await
        .unwrap();
    assert!(
        start.elapsed() < Duration::from_secs(2),
        "start_build waited for the build"
    );
    // while it runs: its coordinator and workers are its active builders
    let mut most = 0i64;
    loop {
        let r = c
            .query_one(
                "SELECT status, active_builders FROM pgft.build_status('ba_par')",
                &[],
            )
            .await
            .unwrap();
        let (st, n): (String, i64) = (r.get(0), r.get(1));
        if st != "running" {
            assert_eq!(n, 0, "a finished build has no builders");
            break;
        }
        most = most.max(n);
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(most >= 2, "at most {most} active builders seen");
    let (st, done, total, rows, err) = wait_for(&c, "ba_par", "done", 120).await;
    assert_eq!(st, "done", "{err:?}");
    assert_eq!((done, total, rows), (165, 165, 16500));
    assert_eq!(differing_rows(&c, "ba_par_matrix", "ba_ref").await, 0);
    // a second start of a running build is refused; of a done one, rebuilds
    c.batch_execute("SELECT pgft.start_build('ba_par', workers => 2, batch_size => 1000)")
        .await
        .unwrap();
    let (st, _, total, rows, _) = wait_for(&c, "ba_par", "done", 120).await;
    assert_eq!((st.as_str(), total, rows), ("done", 17, 16500));
}

/// After keep_features, a build computes only the kept features, with the
/// same values; keep_features waits for a running build to be stopped
#[tokio::test(flavor = "multi_thread")]
async fn build_after_keep_features_computes_only_those() {
    let (Some(c), Some(locker)) = (connect().await, connect().await) else {
        return;
    };
    setup(&c, "bk").await;
    let kept: i32 = c
        .query_one(
            "SELECT pgft.keep_features('bk_par', ARRAY['bk_events_SUM_amount_30d', 'bk_events_MAX_amount'])",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(kept, 2);
    c.batch_execute("SELECT pgft.start_build('bk_par', workers => 2, batch_size => 100)")
        .await
        .unwrap();
    // Hold the build running: once a batch is in, block every insert into the
    // matrix. Without this a fast runner finished all 165 batches before
    // keep_features was called, and the call was (rightly) accepted.
    let start = Instant::now();
    while count(
        &c,
        "SELECT COUNT(*) FROM pgft.build_batches WHERE project_name = 'bk_par' AND status = 'done'",
    )
    .await
        == 0
    {
        assert!(
            start.elapsed() < Duration::from_secs(60),
            "the build never started"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    locker
        .batch_execute("BEGIN; LOCK TABLE bk_par_matrix IN SHARE MODE;")
        .await
        .unwrap();
    let refused = c
        .batch_execute("SELECT pgft.keep_features('bk_par', ARRAY['bk_events_MAX_amount'])")
        .await
        .unwrap_err();
    locker.batch_execute("ROLLBACK").await.unwrap();
    assert!(
        format!("{refused:?}").contains("is being built"),
        "{refused:?}"
    );
    let (st, _, _, rows, err) = wait_for(&c, "bk_par", "done", 120).await;
    assert_eq!((st.as_str(), rows), ("done", 16500), "{err:?}");
    assert_eq!(
        count(
            &c,
            "SELECT COUNT(*) FROM information_schema.columns WHERE table_name = 'bk_par_matrix'"
        )
        .await,
        4,
        "id, cutoff_time and the two kept features"
    );
    let cols = "id, cutoff_time, \"bk_events_SUM_amount_30d\", \"bk_events_MAX_amount\"";
    c.batch_execute(&format!(
        "DROP TABLE IF EXISTS bk_ref_kept, bk_par_kept;
         CREATE TABLE bk_ref_kept AS SELECT {cols} FROM bk_ref;
         CREATE TABLE bk_par_kept AS SELECT {cols} FROM bk_par_matrix;"
    ))
    .await
    .unwrap();
    assert_eq!(differing_rows(&c, "bk_par_kept", "bk_ref_kept").await, 0);
}

/// stop_build stops the background build (its workers after their batch); it is
/// 'stopped' and start_build resumes it to the same matrix
#[tokio::test(flavor = "multi_thread")]
async fn stopped_background_build_resumes() {
    let Some(c) = connect().await else { return };
    setup(&c, "bs").await;
    c.batch_execute("SELECT pgft.start_build('bs_par', workers => 3, batch_size => 20)")
        .await
        .unwrap();
    let start = Instant::now();
    while status(&c, "bs_par").await.1 == 0 {
        assert!(
            start.elapsed() < Duration::from_secs(60),
            "the build never started"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let stopped = c
        .query_one("SELECT pgft.stop_build('bs_par')", &[])
        .await
        .unwrap()
        .get::<_, bool>(0);
    assert!(stopped);
    let (st, done, total, _, _) = wait_for(&c, "bs_par", "stopped", 60).await;
    assert_eq!(st, "stopped");
    // its workers follow the coordinator out
    let start = Instant::now();
    while count(
        &c,
        "SELECT COUNT(*) FROM pg_stat_activity WHERE application_name = 'pg_feature build: bs_par'",
    )
    .await
        > 0
    {
        assert!(
            start.elapsed() < Duration::from_secs(30),
            "build processes kept running"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(
        done < i64::from(total),
        "everything was built before the stop"
    );

    c.batch_execute("SELECT pgft.start_build('bs_par', workers => 3, batch_size => 20)")
        .await
        .unwrap();
    let (st, done, total, _, err) = wait_for(&c, "bs_par", "done", 120).await;
    assert_eq!(st, "done", "{err:?}");
    assert_eq!(done, i64::from(total));
    assert_eq!(differing_rows(&c, "bs_par_matrix", "bs_ref").await, 0);
}

/// A planning error comes back from start_build itself
#[tokio::test(flavor = "multi_thread")]
async fn start_build_raises_planning_errors() {
    let Some(c) = connect().await else { return };
    setup(&c, "bp").await;
    c.batch_execute("ALTER TABLE bp_events DROP COLUMN amount CASCADE")
        .await
        .unwrap();
    let err = c
        .batch_execute("SELECT pgft.start_build('bp_par')")
        .await
        .expect_err("a changed schema must be refused");
    assert!(
        err.to_string().contains("run synthesize_features again")
            || format!("{err:?}").contains("run synthesize_features again"),
        "{err:?}"
    );
}

/// A background build of an event log computes its running aggregations in
/// the coordinator (start_build returns before they are ready) and matches
/// the lateral subqueries' matrix
#[tokio::test(flavor = "multi_thread")]
async fn start_build_with_running_aggregations_matches_lateral() {
    let Some(c) = connect().await else { return };
    let p = "br";
    c.batch_execute(&format!(
        "DROP TABLE IF EXISTS {p}_accounts, {p}_events, {p}_cutoffs CASCADE;
         DELETE FROM pgft.relationships WHERE child_table = '{p}_events';
         DELETE FROM pgft.time_indexes WHERE table_name = '{p}_events';
         CREATE TABLE {p}_accounts (id int PRIMARY KEY);
         INSERT INTO {p}_accounts SELECT g FROM generate_series(1, 50) g;
         CREATE TABLE {p}_events (id int PRIMARY KEY, account_id int REFERENCES {p}_accounts,
                                  device text, amount numeric, ts timestamptz);
         INSERT INTO {p}_events
         SELECT g, 1 + g % 50, 'd' || (g % 7), (g * 37 % 1000) / 10.0,
                timestamptz '2024-01-01' + (g / 2) * interval '13 minutes'
         FROM generate_series(1, 20000) g;
         CREATE INDEX ON {p}_events (account_id, ts);
         SELECT pgft.add_relationship('{p}_accounts', 'id', '{p}_events', 'account_id');
         SELECT pgft.set_time_index('{p}_events', 'ts');
         CREATE TABLE {p}_cutoffs AS SELECT id, ts AS cutoff_time FROM {p}_events;
         SET pg_feature.running_aggregates = off;
         SELECT * FROM pgft.synthesize_features('{p}_ref', '{p}_events', 'id',
            cutoff_times_table := '{p}_cutoffs', parents := true, deviations := true,
            novelty_columns := ARRAY['device'], windows := ARRAY['1 day'],
            agg_primitives := ARRAY['count', 'mean', 'std', 'max', 'num_unique', 'time_since_last'],
            if_exists := 'replace');
         SET pg_feature.running_aggregates = on;
         SELECT * FROM pgft.synthesize_features('{p}_par', '{p}_events', 'id',
            cutoff_times_table := '{p}_cutoffs', parents := true, deviations := true,
            novelty_columns := ARRAY['device'], windows := ARRAY['1 day'],
            agg_primitives := ARRAY['count', 'mean', 'std', 'max', 'num_unique', 'time_since_last'],
            output_name := '{p}_par_matrix', if_exists := 'replace', build := false);
         SELECT pgft.start_build('{p}_par', workers => 4, batch_size => 2000);"
    ))
    .await
    .unwrap();
    let (st, _, _, rows, err) = wait_for(&c, "br_par", "done", 300).await;
    assert_eq!(st, "done", "{err:?}");
    assert_eq!(rows, 20000);
    // the batches joined the coordinator's running tables, now dropped
    let sql: String = c
        .query_one(
            "SELECT batch_sql FROM pgft.build_jobs WHERE project_name = 'br_par'",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert!(sql.contains("pgft._run_br_par_g"), "no running tables");
    // std is computed differently: compare every column to 1e-9 relative
    let cols: Vec<String> = c
        .query(
            "SELECT attname::text FROM pg_attribute WHERE attrelid = 'br_ref'::regclass
             AND attnum > 0 AND NOT attisdropped AND attname NOT IN ('id', 'cutoff_time')",
            &[],
        )
        .await
        .unwrap()
        .iter()
        .map(|r| r.get(0))
        .collect();
    for col in cols {
        let q = format!("\"{}\"", col.replace('"', "\"\""));
        let bad = count(
            &c,
            &format!(
                "SELECT COUNT(*) FROM br_ref a JOIN br_par_matrix b USING (id)
                 WHERE NOT ((a.{q} IS NULL AND b.{q} IS NULL)
                     OR abs(a.{q}::numeric - b.{q}::numeric) <= 1e-9 * greatest(1, abs(a.{q}::numeric)))"
            ),
        )
        .await;
        assert_eq!(bad, 0, "{col}: {bad} rows differ");
    }
}

/// stop_build during the running aggregates (one long statement in the
/// coordinator) stops the build at once, still in that phase, and
/// start_build then resumes it
#[tokio::test(flavor = "multi_thread")]
async fn stop_build_stops_running_aggregates() {
    let Some(c) = connect().await else { return };
    let p = "bq";
    c.batch_execute(&format!(
        "DROP TABLE IF EXISTS {p}_accounts, {p}_events, {p}_cutoffs CASCADE;
         DELETE FROM pgft.relationships WHERE child_table = '{p}_events';
         DELETE FROM pgft.time_indexes WHERE table_name = '{p}_events';
         CREATE TABLE {p}_accounts (id int PRIMARY KEY);
         INSERT INTO {p}_accounts SELECT g FROM generate_series(1, 20) g;
         CREATE TABLE {p}_events (id int PRIMARY KEY, account_id int REFERENCES {p}_accounts,
                                  device text, amount float8, ts timestamptz);
         INSERT INTO {p}_events
         SELECT g, 1 + g % 20, 'd' || (g % 7), (g * 37 % 1000) / 10.0,
                timestamptz '2024-01-01' + g * interval '1 minute'
         FROM generate_series(1, 1500000) g;
         SELECT pgft.add_relationship('{p}_accounts', 'id', '{p}_events', 'account_id');
         SELECT pgft.set_time_index('{p}_events', 'ts');
         CREATE TABLE {p}_cutoffs AS SELECT id, ts AS cutoff_time FROM {p}_events;
         SELECT * FROM pgft.synthesize_features('{p}_par', '{p}_events', 'id',
            cutoff_times_table := '{p}_cutoffs', parents := true,
            novelty_columns := ARRAY['device'], windows := ARRAY['1 day', '7 days'],
            agg_primitives := ARRAY['count', 'mean', 'std'],
            output_name := '{p}_par_matrix', if_exists := 'replace', build := false);
         SELECT pgft.start_build('{p}_par', workers => 2, batch_size => 500000);"
    ))
    .await
    .unwrap();
    let start = Instant::now();
    while phase(&c, "bq_par").await != "running aggregates" {
        assert!(
            start.elapsed() < Duration::from_secs(60),
            "never computed running aggregates"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let stopped = c
        .query_one("SELECT pgft.stop_build('bq_par')", &[])
        .await
        .unwrap()
        .get::<_, bool>(0);
    assert!(stopped);
    let (st, done, _, _, _) = wait_for(&c, "bq_par", "stopped", 5).await;
    assert_eq!((st.as_str(), done), ("stopped", 0));
    assert_eq!(phase(&c, "bq_par").await, "running aggregates");
    let start = Instant::now();
    while count(
        &c,
        "SELECT COUNT(*) FROM pg_stat_activity WHERE application_name = 'pg_feature build: bq_par'",
    )
    .await
        > 0
    {
        assert!(
            start.elapsed() < Duration::from_secs(5),
            "the coordinator kept computing"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    c.batch_execute("SELECT pgft.start_build('bq_par', workers => 2, batch_size => 500000)")
        .await
        .unwrap();
    let (st, done, total, rows, err) = wait_for(&c, "bq_par", "done", 300).await;
    assert_eq!(st, "done", "{err:?}");
    assert_eq!((done, rows), (i64::from(total), 1_500_000));
}

async fn phase(c: &Client, p: &str) -> String {
    c.query_one("SELECT phase FROM pgft.build_status($1)", &[&p])
        .await
        .unwrap()
        .get(0)
}

/// A cancel during the DuckDB step of export_matrix returns at once, even
/// while DuckDB is inside one long step of its work, and leaves no file
#[tokio::test(flavor = "multi_thread")]
async fn cancelled_export_returns_at_once_and_leaves_no_file() {
    let Some(c) = connect().await else { return };
    let Some(c2) = connect().await else { return };
    let p = "bx";
    c.batch_execute(&format!(
        "DROP TABLE IF EXISTS {p}_accounts, {p}_events, {p}_cutoffs CASCADE;
         DELETE FROM pgft.relationships WHERE child_table = '{p}_events';
         DELETE FROM pgft.time_indexes WHERE table_name = '{p}_events';
         CREATE TABLE {p}_accounts (id int PRIMARY KEY);
         INSERT INTO {p}_accounts SELECT g FROM generate_series(1, 20) g;
         CREATE TABLE {p}_events (id int PRIMARY KEY, account_id int REFERENCES {p}_accounts,
                                  amount float8, ts timestamptz);
         INSERT INTO {p}_events
         SELECT g, 1 + g % 20, (g * 37 % 1000) / 10.0,
                timestamptz '2024-01-01' + g * interval '1 minute'
         FROM generate_series(1, 3000000) g;
         SELECT pgft.add_relationship('{p}_accounts', 'id', '{p}_events', 'account_id');
         SELECT pgft.set_time_index('{p}_events', 'ts');
         CREATE TABLE {p}_cutoffs AS SELECT id, ts AS cutoff_time FROM {p}_events;
         SELECT * FROM pgft.synthesize_features('{p}_par', '{p}_events', 'id',
            cutoff_times_table := '{p}_cutoffs', parents := true,
            windows := ARRAY['1 day', '7 days', '30 days'],
            agg_primitives := ARRAY['count', 'mean', 'std', 'min', 'max'],
            if_exists := 'replace', build := false);"
    ))
    .await
    .unwrap();
    let export = tokio::spawn(async move {
        let started = Instant::now();
        let r = c
            .query_one("SELECT pgft.export_matrix('bx_par', threads => 2)", &[])
            .await;
        (r.map(|row| row.get::<_, String>(0)), started.elapsed())
    });
    tokio::time::sleep(Duration::from_secs(1)).await;
    // wait until it has read its input and DuckDB computes
    let start = Instant::now();
    while count(
        &c2,
        "SELECT COUNT(*) FROM pg_stat_activity
         WHERE query LIKE 'SELECT pgft.export_matrix(''bx_par''%' AND now() - query_start > interval '4 seconds'",
    )
    .await
        == 0
    {
        assert!(start.elapsed() < Duration::from_secs(60), "never started");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let cancelled_at = Instant::now();
    c2.batch_execute(
        "SELECT pg_cancel_backend(pid) FROM pg_stat_activity
         WHERE query LIKE 'SELECT pgft.export_matrix(''bx_par''%'",
    )
    .await
    .unwrap();
    let (result, _) = export.await.unwrap();
    let err = result.expect_err("the export must be cancelled");
    assert!(
        format!("{err:?}").contains("canceling statement"),
        "{err:?}"
    );
    assert!(
        cancelled_at.elapsed() < Duration::from_secs(5),
        "took {:?} to return",
        cancelled_at.elapsed()
    );
    // the DuckDB thread finishes alone and removes its temporary file; no
    // file is published
    let dir: String = c2
        .query_one(
            "SELECT current_setting('data_directory') || '/pg_feature/' || current_database()
                    || '/bx_par'",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    let start = Instant::now();
    while std::path::Path::new(&format!("{dir}/matrix.arrow.tmp")).exists() {
        assert!(
            start.elapsed() < Duration::from_secs(120),
            "the temporary file stayed"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    assert!(!std::path::Path::new(&format!("{dir}/matrix.arrow")).exists());
}
