//! Background worker for async optimization solving
//!
//! Follows the pg_ml async_training worker pattern: polls for queued jobs,
//! claims them atomically, runs the solver, and sends notifications.

use crate::error::PgOrtoolsError;
use crate::jobs;
use crate::solver;
use pgrx::bgworkers::*;
use pgrx::prelude::*;
use std::ffi::CString;
use std::time::{Duration, Instant};

// =============================================================================
// GUC Settings
// =============================================================================

/// Enable solver background worker (requires PostgreSQL restart)
static SOLVER_WORKER_ENABLED: pgrx::GucSetting<bool> = pgrx::GucSetting::<bool>::new(true);

/// Job polling interval in milliseconds
static SOLVER_POLL_INTERVAL: pgrx::GucSetting<i32> = pgrx::GucSetting::<i32>::new(1000);

/// Database the worker connects to (`pg_ortools.database`)
static DATABASE: pgrx::GucSetting<Option<CString>> = pgrx::GucSetting::<Option<CString>>::new(None);

/// Deprecated alias of `pg_ortools.database`, still read when it is unset
static SOLVER_DATABASE: pgrx::GucSetting<Option<CString>> =
    pgrx::GucSetting::<Option<CString>>::new(None);

/// Solver time limit in seconds
static SOLVER_TIME_LIMIT: pgrx::GucSetting<i32> = pgrx::GucSetting::<i32>::new(300);

/// Variable count from which the auto strategy uses local search. HiGHS proved
/// the optimum of a 144,000-variable roster in 10 s (design/pg_ortools/model.md),
/// so this is high.
static AUTO_THRESHOLD: pgrx::GucSetting<i32> = pgrx::GucSetting::<i32>::new(200_000);

/// Default algorithm for local search
static DEFAULT_ALGORITHM: pgrx::GucSetting<Option<CString>> =
    pgrx::GucSetting::<Option<CString>>::new(None);

/// Register solver worker GUC settings
pub fn register_gucs() {
    let in_postmaster = unsafe { pgrx::pg_sys::process_shared_preload_libraries_in_progress };

    if in_postmaster {
        pgrx::GucRegistry::define_bool_guc(
            c"pg_ortools.solver_worker_enabled",
            c"Enable solver background worker",
            c"When true, pg_ortools starts a background worker to process solve jobs",
            &SOLVER_WORKER_ENABLED,
            pgrx::GucContext::Postmaster,
            pgrx::GucFlags::default(),
        );

        pgrx::GucRegistry::define_int_guc(
            c"pg_ortools.solver_poll_interval",
            c"Job polling interval in milliseconds",
            c"How often the solver worker checks for new jobs",
            &SOLVER_POLL_INTERVAL,
            100,
            60000,
            pgrx::GucContext::Postmaster,
            pgrx::GucFlags::default(),
        );

        pgrx::GucRegistry::define_string_guc(
            c"pg_ortools.database",
            c"Database for the solver worker to connect to",
            c"The database where pg_ortools is installed. Defaults to 'postgres'.",
            &DATABASE,
            pgrx::GucContext::Postmaster,
            pgrx::GucFlags::default(),
        );

        pgrx::GucRegistry::define_string_guc(
            c"pg_ortools.solver_database",
            c"Deprecated: use pg_ortools.database",
            c"Read only when pg_ortools.database is unset.",
            &SOLVER_DATABASE,
            pgrx::GucContext::Postmaster,
            pgrx::GucFlags::default(),
        );

        pgrx::GucRegistry::define_int_guc(
            c"pg_ortools.solver_time_limit",
            c"Solver time limit in seconds",
            c"Maximum time the solver will run for a single problem",
            &SOLVER_TIME_LIMIT,
            1,
            86400,
            pgrx::GucContext::Suset,
            pgrx::GucFlags::default(),
        );
    }

    pgrx::GucRegistry::define_int_guc(
        c"pg_ortools.auto_threshold",
        c"Variable count threshold for auto strategy",
        c"Problems with at least this many yes/no variables use local search instead of MIP",
        &AUTO_THRESHOLD,
        1,
        1000000,
        pgrx::GucContext::Userset,
        pgrx::GucFlags::default(),
    );

    pgrx::GucRegistry::define_string_guc(
        c"pg_ortools.default_algorithm",
        c"Default algorithm for local search",
        c"Algorithm used by solve_local when not specified (late_acceptance, tabu_search, simulated_annealing, hill_climbing)",
        &DEFAULT_ALGORITHM,
        pgrx::GucContext::Userset,
        pgrx::GucFlags::default(),
    );
}

/// Check if solver worker is enabled
pub fn is_worker_enabled() -> bool {
    SOLVER_WORKER_ENABLED.get()
}

/// Get polling interval as Duration
pub fn get_poll_interval() -> Duration {
    Duration::from_millis(SOLVER_POLL_INTERVAL.get() as u64)
}

/// Get database name for worker connection
pub fn get_database() -> String {
    pg_bgworker::resolve_database(
        pg_bgworker::guc_str(&DATABASE).as_deref(),
        pg_bgworker::guc_str(&SOLVER_DATABASE).as_deref(),
    )
}

/// `pg_ortools.solver_time_limit` as a solve budget.
pub fn solver_time_limit() -> Duration {
    Duration::from_secs(get_solver_time_limit().max(1) as u64)
}

/// Get solver time limit in seconds
pub fn get_solver_time_limit() -> i32 {
    SOLVER_TIME_LIMIT.get()
}

/// Get auto threshold (variable count above which local search is used)
pub fn get_auto_threshold() -> i32 {
    AUTO_THRESHOLD.get()
}

/// Get default algorithm name
pub fn get_default_algorithm() -> String {
    DEFAULT_ALGORITHM
        .get()
        .and_then(|s| s.into_string().ok())
        .unwrap_or_else(|| "late_acceptance".to_string())
}

// =============================================================================
// Background Worker Registration
// =============================================================================

/// Register solver background worker (called from _PG_init if enabled)
pub fn register_background_worker() {
    BackgroundWorkerBuilder::new("pg_ortools_solver")
        .set_function("pg_ortools_solver_worker_main")
        .set_library("pg_ortools")
        .enable_shmem_access(None)
        .enable_spi_access()
        .set_start_time(BgWorkerStartTime::RecoveryFinished)
        .set_restart_time(Some(Duration::from_secs(10)))
        .load();
}

// =============================================================================
// Job Processing
// =============================================================================

/// How often a running solve actually hits the database to check whether its
/// job was cancelled. The engine polls its termination hook far more often than
/// this; between checks the cached answer is returned, so the DB cost of
/// cancellation polling stays negligible.
const CANCEL_POLL_INTERVAL: Duration = Duration::from_millis(250);

/// Run a claimed job to completion, managing its own short transactions.
///
/// The job was already claimed (state `solving`, committed) in a *separate*
/// transaction, so no row lock on `solve_jobs` is held here — a concurrent
/// `cancel_solve` can commit `state = 'cancelled'` and be observed. Each SPI step
/// (load model, solve, store, complete) is its own `BackgroundWorker::transaction`,
/// and the CPU-bound solve itself runs with **no transaction open**. This is what
/// fixes both "status stuck at queued" (each state change commits immediately) and
/// "cancel blocks on the claim row lock" (the lock is long gone).
fn run_job(job: jobs::SolveJob) -> Result<(), PgOrtoolsError> {
    let job_id = job.id;
    let problem = job.problem_name.clone();
    let strategy = job.config.strategy.clone();

    pgrx::log!(
        "pg_ortools_solver: processing job {} for problem '{}'",
        job_id,
        problem
    );

    // The job may have been cancelled while it sat queued.
    if BackgroundWorker::transaction(|| jobs::is_job_cancelled(job_id))? {
        pgrx::log!("pg_ortools_solver: job {} cancelled before solving", job_id);
        return Ok(());
    }

    let step = match strategy.as_deref() {
        Some(s) => format!("Solving (strategy: {})", s),
        None => "Solving (MIP)".to_string(),
    };
    let _ = BackgroundWorker::transaction(|| {
        jobs::update_job_progress(job_id, "solving", 0.1, Some(&step))
    });

    // Time budget: the job's own limit wins; otherwise the GUC default.
    let time_limit_secs = job
        .config
        .time_limit_seconds
        .unwrap_or_else(get_solver_time_limit);
    let time_limit = Duration::from_secs(time_limit_secs.max(1) as u64);

    if let Some(solution) = job.config.model_solution {
        let solver = strategy.as_deref().unwrap_or("auto");
        return run_model_job(job_id, &problem, solution, solver, time_limit);
    }

    match strategy.as_deref() {
        Some("cpsat") => {
            #[cfg(feature = "cpsat")]
            {
                run_cpsat_job(job_id, &problem, time_limit)?;
            }
            #[cfg(not(feature = "cpsat"))]
            {
                return Err(PgOrtoolsError::InvalidParameter(
                    "strategy 'cpsat' requires building pg_ortools with --features cpsat"
                        .to_string(),
                ));
            }
        }
        name => {
            let solver = name.unwrap_or("mip");
            let job = BackgroundWorker::transaction(|| {
                solver::load(&problem, solver, false, time_limit)
            })?;
            // No transaction is open during the solve.
            match job.run(&mut cancel_poll(job_id)) {
                Ok(solution) => finalize_job(job_id, &problem, || {
                    solver::store_solution(&problem, &solution)
                })?,
                Err(e) => {
                    let message = e.to_string();
                    BackgroundWorker::transaction(|| solver::store_error(&problem, &message))?;
                    return Err(e);
                }
            }
        }
    }

    Ok(())
}

/// Solve a model that a session has filled with data and queued.
fn run_model_job(
    job_id: i64,
    name: &str,
    solution: i64,
    solver: &str,
    time: Duration,
) -> Result<(), PgOrtoolsError> {
    let expanded = BackgroundWorker::transaction(|| crate::models::load_pending(solution))?;
    let result = crate::models::run(&expanded, solver, time, &mut cancel_poll(job_id))?;
    finalize_job(job_id, name, || {
        crate::models::store_result(solution, &result)
    })
}

/// A check for `cancel_solve(job_id)`, to hand to a running solver.
fn cancel_poll(job_id: i64) -> impl FnMut() -> bool {
    let mut last_poll = Instant::now();
    move || {
        if last_poll.elapsed() < CANCEL_POLL_INTERVAL {
            return false;
        }
        last_poll = Instant::now();
        match BackgroundWorker::transaction(|| jobs::is_job_cancelled(job_id)) {
            Ok(c) => c,
            // A transient read failure must not abort a long solve — the time
            // budget still bounds it. Keep going and retry on the next poll.
            Err(e) => {
                pgrx::log!(
                    "pg_ortools_solver: cancel poll failed for job {}: {}",
                    job_id,
                    e
                );
                false
            }
        }
    }
}

/// Finalise a solved job in one short transaction: if it was cancelled mid-solve,
/// leave it `cancelled` and run no side effects; otherwise persist the solution
/// (`store`), mark it `completed`, and notify. Checking cancellation and
/// completing in the same transaction keeps the two consistent.
fn finalize_job(
    job_id: i64,
    problem: &str,
    store: impl FnOnce() -> Result<(), PgOrtoolsError>
        + std::panic::UnwindSafe
        + std::panic::RefUnwindSafe,
) -> Result<(), PgOrtoolsError> {
    BackgroundWorker::transaction(|| {
        if jobs::is_job_cancelled(job_id)? {
            pgrx::log!(
                "pg_ortools_solver: job {} cancelled during solve; leaving state=cancelled",
                job_id
            );
            return Ok(());
        }
        store()?;
        jobs::complete_job(job_id)?;
        jobs::notify_completion(job_id, "completed", problem, None)?;
        pgrx::log!("pg_ortools_solver: job {} completed", job_id);
        Ok(())
    })
}

/// Load → solve → store a CP-SAT job. The solve is bounded by `time`
/// and cancellable: a throttled poll of the job's `cancelled` state feeds the
/// engine's cooperative termination hook, so `cancel_solve` stops it mid-search
/// instead of waiting for the whole (possibly unbounded) proof to finish.
#[cfg(feature = "cpsat")]
fn run_cpsat_job(job_id: i64, problem: &str, time: Duration) -> Result<(), PgOrtoolsError> {
    // Load inside a transaction and solve outside it, holding no locks, so that the
    // cancel poll can open its own.
    let schedule = BackgroundWorker::transaction(|| crate::cpsat::load_schedule(problem))?;
    let result = schedule.solve(time, &mut cancel_poll(job_id))?;

    finalize_job(job_id, problem, || {
        crate::cpsat::store_cp_solution(problem, &result)
    })
}

// =============================================================================
// Background Worker Main
// =============================================================================

/// Restarts, backoff and the failed state of the solver worker
/// (design/bgworker-supervision)
pub static SUPERVISOR: pg_bgworker::supervision::Supervisor = unsafe {
    pg_bgworker::supervision::Supervisor::new(
        c"pg_ortools_supervision",
        c"pg_ortools.max_worker_failures",
    )
};

pg_bgworker::supervision_sql!(crate::worker::SUPERVISOR);

const SOLVER_SLOT: usize = 0;

/// Background worker main function - processes solve jobs
#[pg_guard]
#[no_mangle]
pub extern "C-unwind" fn pg_ortools_solver_worker_main(_arg: pg_sys::Datum) {
    BackgroundWorker::attach_signal_handlers(SignalWakeFlags::SIGHUP | SignalWakeFlags::SIGTERM);

    // Back off after failures, or wait for reset_workers() once failed too often
    if !SUPERVISOR.start(SOLVER_SLOT, "pg_ortools_solver") {
        SUPERVISOR.exit_clean(SOLVER_SLOT);
    }

    let database = get_database();
    BackgroundWorker::connect_worker_to_spi(Some(&database), None);

    pgrx::log!(
        "pg_ortools_solver: worker started, pid={}, database={}",
        unsafe { pgrx::pg_sys::MyProcPid },
        database
    );

    // While disabled, wait (the setting follows reloads); then do nothing
    // until the extension's schema exists in this database.
    if !is_worker_enabled() {
        pgrx::log!(
            "pg_ortools_solver: disabled via pg_ortools.solver_worker_enabled=false; waiting"
        );
    }
    if !pg_bgworker::wait_until(is_worker_enabled)
        || !pg_bgworker::wait_for_extension("pg_ortools", &database)
    {
        SUPERVISOR.exit_clean(SOLVER_SLOT);
    }

    // The poll interval is read every round, so a reload applies
    while BackgroundWorker::wait_latch(Some(get_poll_interval())) {
        if BackgroundWorker::sigterm_received() {
            pgrx::log!("pg_ortools_solver: received SIGTERM, shutting down");
            break;
        }

        if pg_bgworker::reload_config_if_signalled() {
            pgrx::log!("pg_ortools_solver: configuration reloaded");
        }
        SUPERVISOR.tick(SOLVER_SLOT);
        if !is_worker_enabled() {
            continue;
        }

        // Claim in its own committed transaction. This makes state='solving'
        // visible at once and releases the claim's row lock, so the long solve
        // that follows holds nothing a concurrent cancel_solve could block on.
        let claimed = BackgroundWorker::transaction(jobs::claim_next_job);

        match claimed {
            Ok(Some(job)) => {
                let job_id = job.id;
                let problem = job.problem_name.clone();

                // Solve OUTSIDE the claim transaction; run_job manages its own.
                // The solver's threads must never receive a signal:
                // pg_bgworker::with_signals_blocked.
                if let Err(e) = pg_bgworker::with_signals_blocked(|| run_job(job)) {
                    let msg = e.to_string();
                    pgrx::log!("pg_ortools_solver: job {} failed: {}", job_id, msg);
                    let _ = BackgroundWorker::transaction(|| jobs::fail_job(job_id, &msg));
                    let _ = BackgroundWorker::transaction(|| {
                        jobs::notify_completion(job_id, "failed", &problem, Some(&msg))
                    });
                }
            }
            Ok(None) => {
                // No jobs to process
            }
            Err(e) => {
                pgrx::log!("pg_ortools_solver: error claiming job: {}", e);
            }
        }
    }

    pgrx::log!("pg_ortools_solver: worker stopped");
    SUPERVISOR.exit_clean(SOLVER_SLOT);
}
