//! `GET /api/workflows/{workflow_run_id}/timing`: the times of the attempts
//! of the steps of a workflow run.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use axum::extract::{Path, RawQuery, State};
use axum::routing::get;
use axum::{Json, Router};
use chrono::{DateTime, Utc};
use serde::Serialize;

use super::app::WebState;
use super::common::{parse_run_id, ApiError, QueryValues};
use super::routes::{found_run, workflow_absence, workflow_read_error};
use super::time_text::{optional_utc, utc};
use perennial_core_model::catalog::RunEndKind;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::ops::step_times::{
    read_step_times, RunStepTimes, StepAttemptEnd, StepAttemptTimes, StepTimes,
    RETRIED_ATTEMPTS_MAXIMUM,
};
use perennial_core_store::broker::workflow_reads::{absence_without_leaf, read_workflow_run};

const LOG: StatementLog = StatementLog::Off;

/// How an attempt of a step stands.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "kind", rename_all = "SCREAMING_SNAKE_CASE")]
pub(crate) enum AttemptEndView {
    Open,
    Retried {
        #[serde(serialize_with = "utc")]
        ended_at: DateTime<Utc>,
        error_code: String,
    },
    Final {
        #[serde(serialize_with = "utc")]
        ended_at: DateTime<Utc>,
        outcome: RunEndKind,
        error_code: Option<String>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct AttemptTimesView {
    pub attempt: i16,
    /// The due time of the task run, or the end of the backoff before the
    /// attempt.
    #[serde(serialize_with = "utc")]
    pub due_at: DateTime<Utc>,
    #[serde(serialize_with = "optional_utc")]
    pub claimed_at: Option<DateTime<Utc>>,
    #[serde(serialize_with = "optional_utc")]
    pub began_at: Option<DateTime<Utc>>,
    pub worker_id: Option<i32>,
    pub end: AttemptEndView,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct StepTimesView {
    pub step_seq: i32,
    pub attempts: Vec<AttemptTimesView>,
}

/// The steps that have a task run, in step order.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct StepTimingView {
    pub steps: Vec<StepTimesView>,
    /// Whether retried attempts of the first steps are left out.
    pub attempts_truncated: bool,
}

impl From<StepAttemptEnd> for AttemptEndView {
    fn from(end: StepAttemptEnd) -> Self {
        match end {
            StepAttemptEnd::Open => Self::Open,
            StepAttemptEnd::Retried {
                ended_at,
                error_code,
            } => Self::Retried {
                ended_at,
                error_code,
            },
            StepAttemptEnd::Final {
                ended_at,
                outcome,
                error_code,
            } => Self::Final {
                ended_at,
                outcome,
                error_code,
            },
        }
    }
}

impl From<StepAttemptTimes> for AttemptTimesView {
    fn from(times: StepAttemptTimes) -> Self {
        Self {
            attempt: times.attempt,
            due_at: times.due_at,
            claimed_at: times.claimed_at,
            began_at: times.began_at,
            worker_id: times.worker_id,
            end: times.end.into(),
        }
    }
}

impl From<StepTimes> for StepTimesView {
    fn from(step: StepTimes) -> Self {
        Self {
            step_seq: step.step_seq,
            attempts: step.attempts.into_iter().map(Into::into).collect(),
        }
    }
}

impl From<RunStepTimes> for StepTimingView {
    fn from(times: RunStepTimes) -> Self {
        Self {
            steps: times.steps.into_iter().map(Into::into).collect(),
            attempts_truncated: times.retried_left_out,
        }
    }
}

pub(super) fn router() -> Router<WebState> {
    Router::new().route("/workflows/{workflow_run_id}/timing", get(step_timing))
}

async fn step_timing(
    State(state): State<WebState>,
    Path(raw_id): Path<String>,
    RawQuery(raw): RawQuery,
) -> Result<Json<StepTimingView>, ApiError> {
    QueryValues::parse(raw.as_deref()).refuse_unknown(&[])?;
    let run_id = parse_run_id(&raw_id)?;
    let pools = state.open().await?;
    let pool = pools.main();
    let read = read_step_times(pool, LOG, run_id, RETRIED_ATTEMPTS_MAXIMUM)
        .await
        .map_err(|error| workflow_read_error(&error))?;
    match read {
        Some(times) => Ok(Json(times.into())),
        // The read of the run names why it is absent. A run that it finds has
        // lost its steps between the two reads.
        None => {
            let run = found_run(
                run_id,
                read_workflow_run(pool, LOG, run_id, None, None).await,
            )?;
            let lost = (run_id, run.run.retention_class_id);
            let reason = absence_without_leaf(pool, LOG, lost)
                .await
                .map_err(|error| ApiError::from_broker("absent workflow run", &error))?;
            Err(workflow_absence(run_id, reason.into()))
        }
    }
}
