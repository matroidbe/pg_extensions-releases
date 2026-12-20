-- pg_feature 0.5.0 -> 0.6.0
-- The matrix is a table (it was a materialized view), built in batches:
--   synthesize_features gains build (appended; false leaves the matrix empty)
--   CALL build_matrix(project, workers, batch_size, restart) fills it on
--   several sessions (dynamic background workers), resumably;
--   start_build does the same in the background, build_status reports
--   progress, stop_build stops it
--   export_matrix computes a matrix with the embedded DuckDB engine into
--   an Arrow IPC file (design: duckdb-engine.md)
--   keep_features keeps only the named features (those a model found
--   useful): the rest leave the matrix and later builds
--   feature_matrices.params stores synthesize_features' arguments, from
--   which build_matrix plans again; build_jobs / build_batches track builds
-- Existing matrices stay materialized views until synthesize_features
-- replaces them; build_matrix needs params, so run synthesize_features again
-- for a project before building it.

ALTER TABLE pgft.feature_matrices ADD COLUMN IF NOT EXISTS params JSONB;

CREATE TABLE IF NOT EXISTS pgft.build_jobs (
    project_name TEXT PRIMARY KEY,
    status TEXT NOT NULL CHECK (status IN ('running', 'failed', 'done')),
    -- planning, running aggregates, batches, finishing, done
    phase TEXT NOT NULL DEFAULT 'planning',
    phase_since TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    batch_sql TEXT NOT NULL,
    -- with prune: each batch's statistics, recorded with its rows
    stats_sql TEXT,
    search_path TEXT NOT NULL,
    batch_size BIGINT NOT NULL,
    n_batches INT NOT NULL,
    coordinator_pid INT,
    coordinator_start TIMESTAMPTZ,
    started_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    finished_at TIMESTAMPTZ,
    error TEXT
);
CREATE TABLE IF NOT EXISTS pgft.build_batches (
    project_name TEXT NOT NULL REFERENCES pgft.build_jobs ON DELETE CASCADE,
    batch_no INT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('pending', 'done', 'failed')),
    row_count BIGINT,
    finished_at TIMESTAMPTZ,
    error TEXT,
    -- the backend that built it: the CALLing session or a worker
    built_by INT,
    PRIMARY KEY (project_name, batch_no)
);
-- Per batch, per feature (arrays in feature order): NULLs, min and max as
-- text, and a hash of (row, value) pairs; prune combines them
CREATE TABLE IF NOT EXISTS pgft.build_stats (
    project_name TEXT NOT NULL REFERENCES pgft.build_jobs ON DELETE CASCADE,
    batch_no INT NOT NULL,
    rows BIGINT NOT NULL,
    nulls BIGINT[],
    mins TEXT[],
    maxs TEXT[],
    hashes BIGINT[],
    PRIMARY KEY (project_name, batch_no)
);

DROP FUNCTION "synthesize_features"(TEXT, TEXT, TEXT, timestamp with time zone, TEXT, TEXT, TEXT, TEXT[], TEXT[], TEXT[], TEXT[], INT, TEXT, TEXT, INT, TEXT[], boolean, boolean, TEXT[], TEXT[], boolean, TEXT[], boolean, TEXT[]);

CREATE  FUNCTION "synthesize_features"(
	"project_name" TEXT, /* &str */
	"target_table" TEXT, /* &str */
	"target_id" TEXT, /* &str */
	"cutoff_time" timestamp with time zone DEFAULT NULL, /* core::option::Option<pgrx::datum::time_stamp_with_timezone::TimestampWithTimeZone> */
	"cutoff_times_table" TEXT DEFAULT NULL, /* core::option::Option<&str> */
	"cutoff_time_column" TEXT DEFAULT 'cutoff_time', /* core::option::Option<&str> */
	"cutoff_interval" TEXT DEFAULT NULL, /* core::option::Option<&str> */
	"windows" TEXT[] DEFAULT NULL, /* core::option::Option<alloc::vec::Vec<alloc::string::String>> */
	"tables" TEXT[] DEFAULT NULL, /* core::option::Option<alloc::vec::Vec<alloc::string::String>> */
	"agg_primitives" TEXT[] DEFAULT NULL, /* core::option::Option<alloc::vec::Vec<alloc::string::String>> */
	"trans_primitives" TEXT[] DEFAULT NULL, /* core::option::Option<alloc::vec::Vec<alloc::string::String>> */
	"max_depth" INT DEFAULT NULL, /* core::option::Option<i32> */
	"output_name" TEXT DEFAULT NULL, /* core::option::Option<&str> */
	"if_exists" TEXT DEFAULT 'error', /* core::option::Option<&str> */
	"max_interesting_values" INT DEFAULT 0, /* core::option::Option<i32> */
	"where_primitives" TEXT[] DEFAULT NULL, /* core::option::Option<alloc::vec::Vec<alloc::string::String>> */
	"window_ratios" bool DEFAULT false, /* core::option::Option<bool> */
	"prune" bool DEFAULT false, /* core::option::Option<bool> */
	"ignore_columns" TEXT[] DEFAULT NULL, /* core::option::Option<alloc::vec::Vec<alloc::string::String>> */
	"agg_trans_primitives" TEXT[] DEFAULT NULL, /* core::option::Option<alloc::vec::Vec<alloc::string::String>> */
	"parents" bool DEFAULT false, /* core::option::Option<bool> */
	"novelty_columns" TEXT[] DEFAULT NULL, /* core::option::Option<alloc::vec::Vec<alloc::string::String>> */
	"deviations" bool DEFAULT false, /* core::option::Option<bool> */
	"same_columns" TEXT[] DEFAULT NULL, /* core::option::Option<alloc::vec::Vec<alloc::string::String>> */
	"build" bool DEFAULT true /* core::option::Option<bool> */
) RETURNS TABLE (
	"project_name" TEXT,  /* alloc::string::String */
	"feature_count" INT,  /* i32 */
	"row_count" bigint,  /* i64 */
	"output_name" TEXT  /* alloc::string::String */
)
LANGUAGE c /* Rust */
AS 'MODULE_PATHNAME', 'synthesize_features_wrapper';

CREATE  FUNCTION "start_build"(
	"project_name" TEXT, /* &str */
	"workers" INT DEFAULT 4, /* i32 */
	"batch_size" bigint DEFAULT 10000, /* i64 */
	"restart" bool DEFAULT false /* bool */
) RETURNS void
STRICT
LANGUAGE c /* Rust */
AS 'MODULE_PATHNAME', 'start_build_wrapper';

CREATE  FUNCTION "_build_prepare"(
	"project_name" TEXT, /* &str */
	"batch_size" bigint, /* i64 */
	"restart" bool /* bool */
) RETURNS void
STRICT
LANGUAGE c /* Rust */
AS 'MODULE_PATHNAME', '_build_prepare_wrapper';

CREATE  FUNCTION "_build_launch"(
	"project_name" TEXT, /* &str */
	"workers" INT /* i32 */
) RETURNS INT /* i32 */
STRICT
LANGUAGE c /* Rust */
AS 'MODULE_PATHNAME', '_build_launch_wrapper';

CREATE  FUNCTION "_build_finish"(
	"project_name" TEXT /* &str */
) RETURNS void
STRICT
LANGUAGE c /* Rust */
AS 'MODULE_PATHNAME', '_build_finish_wrapper';

CREATE  FUNCTION "_build_running_step"(
	"project_name" TEXT /* &str */
) RETURNS TEXT /* alloc::string::String */
STRICT
LANGUAGE c /* Rust */
AS 'MODULE_PATHNAME', '_build_running_step_wrapper';

CREATE  FUNCTION "export_matrix"(
	"project_name" TEXT, /* &str */
	"export_columns" TEXT[] DEFAULT ARRAY[]::text[], /* alloc::vec::Vec<alloc::string::String> */
	"threads" INT DEFAULT 0 /* i32 */
) RETURNS TEXT /* alloc::string::String */
STRICT
LANGUAGE c /* Rust */
AS 'MODULE_PATHNAME', 'export_matrix_wrapper';

CREATE  FUNCTION "keep_features"(
	"project_name" TEXT, /* &str */
	"features" TEXT[] /* alloc::vec::Vec<alloc::string::String> */
) RETURNS INT /* i32 */
STRICT
LANGUAGE c /* Rust */
AS 'MODULE_PATHNAME', 'keep_features_wrapper';

CREATE FUNCTION pgft._build_next(p_project text, p_as_worker boolean DEFAULT false)
RETURNS integer LANGUAGE plpgsql AS $fn$
DECLARE
    v_batch integer;
    v_sql text;
    v_stats text;
    v_path text;
    v_rows bigint;
BEGIN
    -- A worker stops when its coordinator is gone: the CALL that started it
    -- no longer running, or start_build's coordinator process exited
    -- (coordinator_start NULL)
    IF p_as_worker AND NOT EXISTS (
        SELECT 1 FROM pgft.build_jobs j JOIN pg_stat_activity a ON a.pid = j.coordinator_pid
        WHERE j.project_name = p_project AND j.status = 'running'
          AND (j.coordinator_start IS NULL
               OR (a.state = 'active' AND a.query_start = j.coordinator_start))
    ) THEN
        RETURN NULL;
    END IF;
    SELECT b.batch_no INTO v_batch
    FROM pgft.build_batches b JOIN pgft.build_jobs j ON j.project_name = b.project_name
    WHERE b.project_name = p_project AND b.status = 'pending' AND j.status = 'running'
    ORDER BY b.batch_no LIMIT 1
    FOR UPDATE OF b SKIP LOCKED;
    IF v_batch IS NULL THEN
        RETURN NULL;
    END IF;
    SELECT j.batch_sql, j.stats_sql, j.search_path INTO v_sql, v_stats, v_path
    FROM pgft.build_jobs j WHERE j.project_name = p_project;
    BEGIN
        PERFORM set_config('search_path', v_path, true);
        IF v_stats IS NOT NULL THEN
            EXECUTE v_stats INTO v_rows USING v_batch;
        ELSIF position('$1' IN v_sql) > 0 THEN
            EXECUTE v_sql USING v_batch;
            GET DIAGNOSTICS v_rows = ROW_COUNT;
        ELSE
            EXECUTE v_sql;
            GET DIAGNOSTICS v_rows = ROW_COUNT;
        END IF;
        UPDATE pgft.build_batches b
        SET status = 'done', row_count = v_rows, finished_at = clock_timestamp(), error = NULL,
            built_by = pg_backend_pid()
        WHERE b.project_name = p_project AND b.batch_no = v_batch;
    EXCEPTION WHEN OTHERS THEN
        UPDATE pgft.build_batches b
        SET status = 'failed', error = SQLERRM, finished_at = clock_timestamp()
        WHERE b.project_name = p_project AND b.batch_no = v_batch;
        UPDATE pgft.build_jobs j
        SET status = 'failed', error = format('batch %s: %s', v_batch, SQLERRM)
        WHERE j.project_name = p_project;
    END;
    RETURN v_batch;
END
$fn$;

CREATE PROCEDURE pgft.build_matrix(
    project_name text,
    workers integer DEFAULT 4,
    batch_size bigint DEFAULT 10000,
    restart boolean DEFAULT false
) LANGUAGE plpgsql AS $proc$
#variable_conflict use_variable
DECLARE
    v_project text := project_name;
    v_batch integer;
    v_done bigint;
    v_total bigint;
    v_rows bigint;
    v_start timestamptz := clock_timestamp();
    v_last timestamptz := clock_timestamp();
BEGIN
    IF workers < 1 THEN
        RAISE EXCEPTION 'build_matrix: workers must be at least 1, got %', workers;
    END IF;
    PERFORM pgft._build_prepare(v_project, batch_size, restart);
    COMMIT;
    PERFORM pgft._build_launch(v_project, workers - 1);
    LOOP
        v_batch := pgft._build_next(v_project, false);
        COMMIT;
        EXIT WHEN EXISTS (SELECT 1 FROM pgft.build_jobs j
                          WHERE j.project_name = v_project AND j.status = 'failed');
        IF v_batch IS NULL THEN
            -- none left to take: wait for the ones workers are building
            EXIT WHEN NOT EXISTS (SELECT 1 FROM pgft.build_batches b
                                  WHERE b.project_name = v_project AND b.status = 'pending');
            PERFORM pg_sleep(0.2);
        END IF;
        IF clock_timestamp() - v_last > interval '5 seconds' THEN
            SELECT count(*) FILTER (WHERE b.status = 'done'), count(*), coalesce(sum(b.row_count), 0)
            INTO v_done, v_total, v_rows
            FROM pgft.build_batches b WHERE b.project_name = v_project;
            RAISE NOTICE 'pg_feature: % of % batches, % rows (% rows/s)', v_done, v_total, v_rows,
                round(v_rows / greatest(extract(epoch FROM clock_timestamp() - v_start), 0.001));
            v_last := clock_timestamp();
        END IF;
    END LOOP;
    -- committed first, so build_status shows it while pruning runs
    UPDATE pgft.build_jobs j SET phase = 'finishing', phase_since = clock_timestamp()
    WHERE j.project_name = v_project AND j.status = 'running';
    COMMIT;
    PERFORM pgft._build_finish(v_project);
END
$proc$;

-- Record an error of start_build's coordinator on the job (it has no
-- session to raise it in)
CREATE FUNCTION pgft._build_fail(p_project text, p_error text)
RETURNS void LANGUAGE sql AS $fn$
    INSERT INTO pgft.build_jobs (project_name, status, batch_sql, search_path, batch_size,
                                 n_batches, error, finished_at)
    VALUES (p_project, 'failed', '', current_setting('search_path'), 0, 0, p_error,
            clock_timestamp())
    ON CONFLICT (project_name) DO UPDATE
    SET status = 'failed', error = EXCLUDED.error, finished_at = EXCLUDED.finished_at;
$fn$;

CREATE FUNCTION pgft._build_running_step_recorded(p_project text)
RETURNS text LANGUAGE plpgsql AS $fn$
BEGIN
    RETURN pgft._build_running_step(p_project);
EXCEPTION WHEN OTHERS THEN
    PERFORM pgft._build_fail(p_project, SQLERRM);
    RETURN 'stop';
END
$fn$;

CREATE FUNCTION pgft._build_finish_recorded(p_project text)
RETURNS void LANGUAGE plpgsql AS $fn$
BEGIN
    PERFORM pgft._build_finish(p_project);
EXCEPTION WHEN OTHERS THEN
    PERFORM pgft._build_fail(p_project, SQLERRM);
END
$fn$;

-- Where a build is: 'running', 'stopped' (its coordinator is gone: cancelled
-- CALL or stop_build; start_build or CALL again resumes), 'failed', 'done'
CREATE FUNCTION pgft.build_status(p_project text DEFAULT NULL)
RETURNS TABLE (
    project_name text, status text, phase text, batches_done bigint, batches_total integer,
    rows_built bigint, rows_per_second numeric, elapsed interval, eta interval,
    active_builders bigint, error text
) LANGUAGE sql AS $fn$
SELECT j.project_name,
       CASE WHEN j.status = 'running' AND NOT EXISTS (
                SELECT 1 FROM pg_stat_activity a
                WHERE a.pid = j.coordinator_pid
                  AND (j.coordinator_start IS NULL
                       OR (a.state = 'active' AND a.query_start = j.coordinator_start)))
            THEN 'stopped' ELSE j.status END,
       j.phase, b.done, j.n_batches, b.rows_built,
       -- rate and time left of the batches phase
       round(((CASE WHEN j.phase = 'batches' THEN b.rows_now ELSE b.rows_built END)
             / greatest(extract(epoch FROM
             CASE WHEN j.phase = 'batches' THEN clock_timestamp() - j.phase_since
                  ELSE coalesce(j.finished_at, clock_timestamp()) - j.started_at END),
             0.001))::numeric, 1),
       coalesce(j.finished_at, clock_timestamp()) - j.started_at,
       CASE WHEN j.status = 'running' AND j.phase = 'batches' AND b.done_now > 0
            THEN (clock_timestamp() - j.phase_since) / b.done_now * (j.n_batches - b.done) END,
       CASE WHEN j.status = 'running' THEN
           -- the background processes building it (application_name), and
           -- the session of a CALL build_matrix
           (SELECT count(*) FROM pg_stat_activity a
            WHERE a.application_name = 'pg_feature build: ' || j.project_name)
           + (SELECT count(*) FROM pg_stat_activity a
              WHERE j.coordinator_start IS NOT NULL AND a.pid = j.coordinator_pid
                AND a.state = 'active' AND a.query_start = j.coordinator_start)
       ELSE 0 END,
       j.error
FROM pgft.build_jobs j
CROSS JOIN LATERAL (
    SELECT count(*) FILTER (WHERE bb.status = 'done') AS done,
           coalesce(sum(bb.row_count), 0)::bigint AS rows_built,
           -- since the batches phase started (a resumed build's earlier batches
           -- do not count toward its rate)
           count(*) FILTER (WHERE bb.status = 'done' AND bb.finished_at >= j.phase_since)
               AS done_now,
           coalesce(sum(bb.row_count) FILTER (WHERE bb.finished_at >= j.phase_since), 0)
               AS rows_now
    FROM pgft.build_batches bb WHERE bb.project_name = j.project_name
) b
WHERE p_project IS NULL OR j.project_name = p_project
ORDER BY j.project_name
$fn$;

-- Stop a background build now (its batches in progress roll back); start_build resumes
CREATE FUNCTION pgft.stop_build(p_project text)
RETURNS boolean LANGUAGE sql AS $fn$
    SELECT coalesce(bool_or(pg_terminate_backend(j.coordinator_pid)), false)
    FROM pgft.build_jobs j
    WHERE j.project_name = p_project AND j.status = 'running' AND j.coordinator_start IS NULL;
$fn$;
