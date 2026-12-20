//! Job queue management for async optimization solving
//!
//! Follows the pg_ml async_training pattern: jobs are queued in a PostgreSQL table,
//! claimed atomically by background workers using FOR UPDATE SKIP LOCKED,
//! and notifications are sent on completion via pg_notify.

use crate::error::PgOrtoolsError;
use pgrx::datum::TimestampWithTimeZone;
use pgrx::prelude::*;

// =============================================================================
// Data Structures
// =============================================================================

/// Configuration for a solve job (serialized to JSONB)
#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
pub struct SolveJobConfig {
    pub time_limit_seconds: Option<i32>,
    /// Strategy: "mip", "cpsat", "hill_climbing", "tabu_search",
    /// "simulated_annealing", "late_acceptance", "auto". None defaults to MIP
    /// behavior. "cpsat" (scheduling) requires the `cpsat` build feature.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub strategy: Option<String>,
    /// For a model: the row of `model_solutions` to fill in.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model_solution: Option<i64>,
}

/// A claimed solve job ready for processing
#[derive(Debug, Clone)]
#[allow(dead_code)]
pub struct SolveJob {
    pub id: i64,
    pub problem_name: String,
    pub config: SolveJobConfig,
}

/// Status information for a solve job
#[derive(Debug, Clone)]
pub struct SolveJobStatus {
    pub job_id: i64,
    pub problem_name: String,
    pub state: String,
    pub progress: f64,
    pub current_step: Option<String>,
    pub error_message: Option<String>,
    pub started_at: Option<TimestampWithTimeZone>,
    pub completed_at: Option<TimestampWithTimeZone>,
    pub elapsed_seconds: Option<f64>,
}

// =============================================================================
// Helper
// =============================================================================

fn quote_literal(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

// =============================================================================
// Job Queue Functions
// =============================================================================

/// Queue a new solve job
pub fn queue_solve_job(problem_name: &str, config: &SolveJobConfig) -> Result<i64, PgOrtoolsError> {
    let config_json = serde_json::to_string(config)
        .map_err(|e| PgOrtoolsError::JsonError(format!("Failed to serialize config: {}", e)))?;

    let sql = format!(
        "INSERT INTO pgortools.solve_jobs (problem_name, config)
         VALUES ({}, '{}'::jsonb)
         RETURNING id",
        quote_literal(problem_name),
        config_json.replace('\'', "''")
    );

    Spi::get_one::<i64>(&sql)
        .map_err(|e| PgOrtoolsError::SpiError(format!("Failed to queue job: {}", e)))?
        .ok_or_else(|| PgOrtoolsError::SpiError("No job ID returned".to_string()))
}

/// Claim the next queued job (atomic operation using FOR UPDATE SKIP LOCKED)
pub fn claim_next_job() -> Result<Option<SolveJob>, PgOrtoolsError> {
    // MyProcPid, not std::process::id(): the latter panics on wasm32-wasip1 (WASIX builds).
    let pid = unsafe { pgrx::pg_sys::MyProcPid } as u32;

    let claim_sql = format!(
        "UPDATE pgortools.solve_jobs
         SET state = 'solving', started_at = NOW(), worker_pid = {}
         WHERE id = (
             SELECT id FROM pgortools.solve_jobs
             WHERE state = 'queued'
             ORDER BY created_at ASC
             LIMIT 1
             FOR UPDATE SKIP LOCKED
         )
         RETURNING id",
        pid
    );

    // pg_bgworker::spi: an idle poll claims nothing, so it must take no XID
    // (Spi::get_one would — an empty commit every poll).
    let job_id: Option<i64> = match pg_bgworker::spi::get_one(&claim_sql) {
        Ok(id) => id,
        Err(pgrx::spi::SpiError::InvalidPosition) => return Ok(None),
        Err(e) => {
            return Err(PgOrtoolsError::SpiError(format!(
                "Failed to claim job: {}",
                e
            )));
        }
    };

    let job_id = match job_id {
        Some(id) => id,
        None => return Ok(None),
    };

    let select_sql = format!(
        "SELECT problem_name, config::text
         FROM pgortools.solve_jobs WHERE id = {}",
        job_id
    );

    Spi::connect(|client| {
        let mut result = client.select(&select_sql, None, &[])?;

        if let Some(row) = result.next() {
            let problem_name: String = row.get(1)?.ok_or(pgrx::spi::SpiError::InvalidPosition)?;
            let config_json: String = row.get(2)?.ok_or(pgrx::spi::SpiError::InvalidPosition)?;

            let config: SolveJobConfig = serde_json::from_str(&config_json).unwrap_or_default();

            return Ok(Some(SolveJob {
                id: job_id,
                problem_name,
                config,
            }));
        }
        Ok(None)
    })
    .map_err(|e: pgrx::spi::SpiError| {
        PgOrtoolsError::SpiError(format!("Failed to fetch job: {}", e))
    })
}

/// Update job progress
pub fn update_job_progress(
    job_id: i64,
    state: &str,
    progress: f64,
    current_step: Option<&str>,
) -> Result<(), PgOrtoolsError> {
    let current_step_sql = match current_step {
        Some(s) => quote_literal(s),
        None => "NULL".to_string(),
    };

    let sql = format!(
        "UPDATE pgortools.solve_jobs
         SET state = {}, progress = {}, current_step = {}
         WHERE id = {}",
        quote_literal(state),
        progress,
        current_step_sql,
        job_id
    );

    Spi::run(&sql)
        .map_err(|e| PgOrtoolsError::SpiError(format!("Failed to update progress: {}", e)))
}

/// Complete a job successfully
pub fn complete_job(job_id: i64) -> Result<(), PgOrtoolsError> {
    let sql = format!(
        "UPDATE pgortools.solve_jobs
         SET state = 'completed', progress = 1.0, completed_at = NOW()
         WHERE id = {}",
        job_id
    );

    Spi::run(&sql).map_err(|e| PgOrtoolsError::SpiError(format!("Failed to complete job: {}", e)))
}

/// Mark a job as failed
pub fn fail_job(job_id: i64, error: &str) -> Result<(), PgOrtoolsError> {
    let sql = format!(
        "UPDATE pgortools.solve_jobs
         SET state = 'failed', error_message = {}, completed_at = NOW()
         WHERE id = {}",
        quote_literal(error),
        job_id
    );

    Spi::run(&sql)
        .map_err(|e| PgOrtoolsError::SpiError(format!("Failed to mark job failed: {}", e)))
}

/// Cancel a job. Returns `true` if a queued/solving job was moved to
/// `cancelled`, `false` if there was nothing to cancel (already completed,
/// failed, already cancelled, or no such job).
///
/// The `WHERE … RETURNING id` matches zero rows whenever the job is not
/// cancellable, and pgrx's `Spi::get_one` reports an empty result set as
/// `Err(InvalidPosition)` ("SpiTupleTable positioned before the start or after
/// the end") rather than `Ok(None)`. Treat that empty result as "nothing
/// cancelled" — surfacing it as an error is the bug that made `cancel_solve`
/// throw on any already-finished job.
pub fn cancel_job(job_id: i64) -> Result<bool, PgOrtoolsError> {
    let sql = format!(
        "UPDATE pgortools.solve_jobs
         SET state = 'cancelled', completed_at = NOW()
         WHERE id = {} AND state IN ('queued', 'solving')
         RETURNING id",
        job_id
    );

    match Spi::get_one::<i64>(&sql) {
        Ok(Some(_)) => Ok(true),
        Ok(None) | Err(pgrx::spi::SpiError::InvalidPosition) => Ok(false),
        Err(e) => Err(PgOrtoolsError::SpiError(format!(
            "Failed to cancel job: {}",
            e
        ))),
    }
}

/// Check if a job was cancelled
pub fn is_job_cancelled(job_id: i64) -> Result<bool, PgOrtoolsError> {
    let sql = format!(
        "SELECT state = 'cancelled' FROM pgortools.solve_jobs WHERE id = {}",
        job_id
    );

    Spi::get_one::<bool>(&sql)
        .map_err(|e| PgOrtoolsError::SpiError(format!("Failed to check cancellation: {}", e)))?
        .ok_or(PgOrtoolsError::JobNotFound(job_id))
}

/// Get job status
pub fn get_job_status(job_id: i64) -> Result<Option<SolveJobStatus>, PgOrtoolsError> {
    let sql = format!(
        "SELECT id, problem_name, state, progress::double precision, current_step,
                error_message, started_at, completed_at,
                EXTRACT(EPOCH FROM (COALESCE(completed_at, NOW()) - started_at))::double precision as elapsed_seconds
         FROM pgortools.solve_jobs WHERE id = {}",
        job_id
    );

    Spi::connect(|client| {
        let mut result = client.select(&sql, None, &[])?;

        if let Some(row) = result.next() {
            let job_id: i64 = row.get(1)?.ok_or(pgrx::spi::SpiError::InvalidPosition)?;
            let problem_name: String = row.get(2)?.ok_or(pgrx::spi::SpiError::InvalidPosition)?;
            let state: String = row.get(3)?.ok_or(pgrx::spi::SpiError::InvalidPosition)?;
            let progress: f64 = row.get(4)?.unwrap_or(0.0);
            let current_step: Option<String> = row.get(5)?;
            let error_message: Option<String> = row.get(6)?;
            let started_at: Option<TimestampWithTimeZone> = row.get(7)?;
            let completed_at: Option<TimestampWithTimeZone> = row.get(8)?;
            let elapsed_seconds: Option<f64> = row.get(9)?;

            return Ok(Some(SolveJobStatus {
                job_id,
                problem_name,
                state,
                progress,
                current_step,
                error_message,
                started_at,
                completed_at,
                elapsed_seconds,
            }));
        }
        Ok(None)
    })
    .map_err(|e: pgrx::spi::SpiError| {
        PgOrtoolsError::SpiError(format!("Failed to get job status: {}", e))
    })
}

/// Send NOTIFY on job completion
pub fn notify_completion(
    job_id: i64,
    state: &str,
    problem: &str,
    error: Option<&str>,
) -> Result<(), PgOrtoolsError> {
    let payload = serde_json::json!({
        "job_id": job_id,
        "state": state,
        "problem": problem,
        "error": error,
    });

    let sql = format!(
        "SELECT pg_notify('pgortools_solve', {})",
        quote_literal(&payload.to_string())
    );

    Spi::run(&sql)
        .map_err(|e| PgOrtoolsError::SpiError(format!("Failed to send notification: {}", e)))
}

// =============================================================================
// Unit Tests
// =============================================================================

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_solve_job_config_default() {
        let config = SolveJobConfig::default();
        assert!(config.time_limit_seconds.is_none());
        assert!(config.strategy.is_none());
    }

    #[test]
    fn test_solve_job_config_serialization() {
        let config = SolveJobConfig {
            time_limit_seconds: Some(60),
            strategy: None,
            ..Default::default()
        };

        let json = serde_json::to_string(&config).unwrap();
        let parsed: SolveJobConfig = serde_json::from_str(&json).unwrap();

        assert_eq!(parsed.time_limit_seconds, Some(60));
        assert!(parsed.strategy.is_none());
    }

    #[test]
    fn test_quote_literal() {
        assert_eq!(quote_literal("hello"), "'hello'");
        assert_eq!(quote_literal("it's"), "'it''s'");
        assert_eq!(quote_literal(""), "''");
    }

    #[test]
    fn test_solve_job_config_with_strategy() {
        let config = SolveJobConfig {
            time_limit_seconds: Some(30),
            strategy: Some("tabu_search".to_string()),
            ..Default::default()
        };

        let json = serde_json::to_string(&config).unwrap();
        let parsed: SolveJobConfig = serde_json::from_str(&json).unwrap();

        assert_eq!(parsed.time_limit_seconds, Some(30));
        assert_eq!(parsed.strategy, Some("tabu_search".to_string()));
    }

    #[test]
    fn test_solve_job_config_backward_compat() {
        // Old JSON without strategy field should deserialize with strategy=None
        let old_json = r#"{"time_limit_seconds":60}"#;
        let config: SolveJobConfig = serde_json::from_str(old_json).unwrap();
        assert_eq!(config.time_limit_seconds, Some(60));
        assert!(config.strategy.is_none());
    }

    #[test]
    fn test_solve_job_config_all_strategies() {
        let strategies = vec![
            "mip",
            "hill_climbing",
            "tabu_search",
            "simulated_annealing",
            "late_acceptance",
            "auto",
        ];
        for s in strategies {
            let config = SolveJobConfig {
                time_limit_seconds: Some(30),
                strategy: Some(s.to_string()),
                ..Default::default()
            };
            let json = serde_json::to_string(&config).unwrap();
            let parsed: SolveJobConfig = serde_json::from_str(&json).unwrap();
            assert_eq!(parsed.strategy.as_deref(), Some(s));
        }
    }
}
