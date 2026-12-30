//! The caller wait for the end of a workflow run (`app.wait` of a workflow
//! run ref) over the shared process listener.
//!
//! - Accepts any wait limit, zero included, or no limit (`WaitLimit::parse`).
//! - Waits through pause and every quarantine: only an end (completed,
//!   failed, cancelled, expired) answers; a run that is open when the limit
//!   passes answers `TimedOut` with its state then.
//! - Reads again at the `run_done` notice that the end of a workflow run owes
//!   with the run id as payload, and at each bounded slice
//!   (`DEFAULT_WORKFLOW_WAIT_REPOLL_SLICE`), which alone wakes a wait with no
//!   listener or while its LISTEN hangs ([`crate::broker::wait_wakes`]).
//! - Holds no pooled connection across a wait: each read checks one out and
//!   returns it.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use tokio::time::Instant;
use uuid::Uuid;

use crate::broker::core_rows::StatementLog;
use crate::broker::good_reads::GoodReads;
use crate::broker::process_listener::{ProcessListener, RUN_DONE_CHANNEL};
use crate::broker::wait_limit::WaitLimit;
use crate::broker::wait_wakes::{NextRead, Rereads, WaitPace};
use crate::broker::workflow_reads::{
    read_workflow_run, WorkflowAbsenceReason, WorkflowReadError, WorkflowReadOutcome,
    WorkflowRunDetail,
};
use perennial_core_db::db::CorePool;
use perennial_core_model::catalog::{WorkflowRunState, WorkflowRunStateCode};
use perennial_core_model::core::value_codec::ValueCodec;

mod change;

pub use change::{
    wait_workflow_run_change, ChangeAfter, ChangeWaitError, ChangeWaitOutcome, ChangeWaitRequest,
    ChangeWaitedFact, NotedReads,
};
use perennial_core_model::core::id_texts::{ChangeToken, ChangeTokenRefused};

/// The slice of a wait between two reads when no notice arrives.
pub const DEFAULT_WORKFLOW_WAIT_REPOLL_SLICE: Duration = Duration::from_secs(1);

/// The shortest slice between two reads: no busy loop.
pub const MIN_WORKFLOW_WAIT_REPOLL_SLICE: Duration = Duration::from_millis(10);

/// The options of [`wait_workflow_run_end`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkflowWaitOptions {
    /// The longest wait (`None`: no limit; zero reads once).
    pub max_wait: Option<Duration>,
    /// The run's retention class when the caller knows it (one leaf read).
    pub known_retention_class_id: Option<i16>,
    /// The slice between two reads (at least `MIN_WORKFLOW_WAIT_REPOLL_SLICE`).
    pub repoll_slice: Duration,
    /// The name of the workflow that the run must be a run of; `None` accepts
    /// any workflow. A run of another workflow ends the wait at its first read.
    pub expected_workflow_name: Option<String>,
    /// Where the wait notes each read that answered.
    pub good_reads: GoodReads,
}

impl Default for WorkflowWaitOptions {
    fn default() -> Self {
        Self {
            max_wait: None,
            known_retention_class_id: None,
            repoll_slice: DEFAULT_WORKFLOW_WAIT_REPOLL_SLICE,
            expected_workflow_name: None,
            good_reads: GoodReads::default(),
        }
    }
}

/// The answer of a workflow run wait.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WorkflowWaitOutcome {
    /// The run ended: its end kind, its outcome and its failure are in the
    /// detail.
    Ended(Box<WorkflowRunDetail>),
    /// The wait limit passed while the run was open, in this state.
    TimedOut {
        workflow_run_id: Uuid,
        state: WorkflowRunStateCode,
    },
    /// No such run.
    Absent {
        workflow_run_id: Uuid,
        reason: WorkflowAbsenceReason,
    },
    /// The run is a run of another workflow than the wait expected.
    OfAnotherDefinition {
        workflow_run_id: Uuid,
        found_name: String,
    },
}

/// Why a workflow run wait did not answer.
#[derive(Debug, thiserror::Error)]
pub enum WorkflowWaitError {
    #[error(transparent)]
    Read(#[from] WorkflowReadError),
}

/// What one read of the run found.
enum Probe {
    Ended(Box<WorkflowRunDetail>),
    Open {
        retention_class_id: i16,
        state: WorkflowRunStateCode,
    },
    Absent(WorkflowAbsenceReason),
    OfAnotherDefinition(String),
}

/// Waits for the end of `workflow_run_id`: reads, and reads again when the
/// subscription to the run end notice is made (no end is lost between the
/// first read and the subscription), at each notice and at each slice, until
/// the end or the limit. The last read begins at the limit.
///
/// Errors: a failed read.
pub async fn wait_workflow_run_end(
    pool: &CorePool,
    listener: Option<&ProcessListener>,
    log: StatementLog,
    workflow_run_id: Uuid,
    options: &WorkflowWaitOptions,
    codec: Option<&dyn ValueCodec>,
) -> Result<WorkflowWaitOutcome, WorkflowWaitError> {
    let limit = WaitLimit::parse(options.max_wait);
    let first_read_at = Instant::now();
    let known_class = options.known_retention_class_id;
    let expected = options.expected_workflow_name.as_deref();
    let first = probe(pool, log, workflow_run_id, known_class, codec, expected).await?;
    options.good_reads.note();
    let (class, state) = match first {
        Probe::Ended(detail) => return Ok(WorkflowWaitOutcome::Ended(detail)),
        Probe::OfAnotherDefinition(found_name) => {
            return Ok(WorkflowWaitOutcome::OfAnotherDefinition {
                workflow_run_id,
                found_name,
            })
        }
        Probe::Absent(reason) => {
            return Ok(WorkflowWaitOutcome::Absent {
                workflow_run_id,
                reason,
            })
        }
        Probe::Open {
            retention_class_id,
            state,
        } => (retention_class_id, state),
    };
    let mut wait = RunWait {
        pool,
        log,
        workflow_run_id,
        codec,
        expected,
        known_class: class,
        last_state: state,
    };
    let pace = WaitPace {
        first_read_at,
        deadline: limit.deadline_from(first_read_at),
        slice: options.repoll_slice.max(MIN_WORKFLOW_WAIT_REPOLL_SLICE),
    };
    let mut rereads = Rereads::of_run(listener, workflow_run_id, &[RUN_DONE_CHANNEL], pace);
    loop {
        match rereads.next().await {
            NextRead::Due => {}
            NextRead::LimitPassed => return Ok(wait.timed_out()),
        }
        let read = wait.read().await?;
        options.good_reads.note();
        if let Some(answer) = read {
            return Ok(answer);
        }
    }
}

/// The reads of one wait, with what the last read found.
struct RunWait<'a> {
    pool: &'a CorePool,
    log: StatementLog,
    workflow_run_id: Uuid,
    codec: Option<&'a dyn ValueCodec>,
    /// The workflow that the run must be a run of.
    expected: Option<&'a str>,
    known_class: i16,
    /// The run's state at the last read: the answer when the limit passes.
    last_state: WorkflowRunStateCode,
}

impl RunWait<'_> {
    /// Reads the run once: its end or its absence answers the wait; an open
    /// run keeps its class and state for the next read.
    async fn read(&mut self) -> Result<Option<WorkflowWaitOutcome>, WorkflowReadError> {
        let class = Some(self.known_class);
        let read = probe(
            self.pool,
            self.log,
            self.workflow_run_id,
            class,
            self.codec,
            self.expected,
        )
        .await?;
        match read {
            Probe::Ended(detail) => Ok(Some(WorkflowWaitOutcome::Ended(detail))),
            Probe::OfAnotherDefinition(found_name) => {
                Ok(Some(WorkflowWaitOutcome::OfAnotherDefinition {
                    workflow_run_id: self.workflow_run_id,
                    found_name,
                }))
            }
            Probe::Absent(reason) => Ok(Some(WorkflowWaitOutcome::Absent {
                workflow_run_id: self.workflow_run_id,
                reason,
            })),
            Probe::Open {
                retention_class_id,
                state,
            } => {
                self.known_class = retention_class_id;
                self.last_state = state;
                Ok(None)
            }
        }
    }

    const fn timed_out(&self) -> WorkflowWaitOutcome {
        WorkflowWaitOutcome::TimedOut {
            workflow_run_id: self.workflow_run_id,
            state: self.last_state,
        }
    }
}

/// One read of the run with its outcome and its failure.
async fn probe(
    pool: &CorePool,
    log: StatementLog,
    workflow_run_id: Uuid,
    known_class: Option<i16>,
    codec: Option<&dyn ValueCodec>,
    expected: Option<&str>,
) -> Result<Probe, WorkflowReadError> {
    let detail = match read_workflow_run(pool, log, workflow_run_id, known_class, codec).await? {
        WorkflowReadOutcome::Absent(reason) => return Ok(Probe::Absent(reason)),
        WorkflowReadOutcome::Found(detail) => detail,
    };
    if let Some(name) = expected {
        if detail.run.workflow_name != name {
            return Ok(Probe::OfAnotherDefinition(detail.run.workflow_name));
        }
    }
    Ok(match detail.run.state {
        WorkflowRunState::Completed
        | WorkflowRunState::Failed
        | WorkflowRunState::Cancelled
        | WorkflowRunState::Expired => Probe::Ended(Box::new(detail)),
        WorkflowRunState::Active
        | WorkflowRunState::Paused
        | WorkflowRunState::Quarantined
        | WorkflowRunState::Ending
        | WorkflowRunState::QuarantinedWhileEnding
        | WorkflowRunState::QuarantinedWhilePaused => Probe::Open {
            retention_class_id: detail.run.retention_class_id,
            state: detail.run.state_code,
        },
    })
}

#[cfg(test)]
mod change_tests;
#[cfg(test)]
mod tests;
