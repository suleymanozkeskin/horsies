//! The caller wait for the end of a workflow run (`app.wait` of a workflow
//! run ref) over the shared process listener.
//!
//! - Accepts any positive wait limit or no limit (`WaitLimit::parse`).
//! - Waits through pause and every quarantine: only an end (completed,
//!   failed, cancelled, expired) answers; a run that is open when the limit
//!   passes answers `TimedOut` with its state then.
//! - Wakes at the `run_done` notice that the end of a workflow run owes with
//!   the run id as payload, filtered to this run, and reads again at each
//!   bounded slice (`DEFAULT_WORKFLOW_WAIT_REPOLL_SLICE`) when no listener is
//!   given or the listener stops.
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
use crate::broker::process_listener::{fixed_channel, ProcessListener, RUN_DONE_CHANNEL};
use crate::broker::wait_limit::{WaitLimit, WaitLimitRefused};
use crate::broker::workflow_reads::{
    read_workflow_run, WorkflowAbsenceReason, WorkflowReadError, WorkflowReadOutcome,
    WorkflowRunDetail,
};
use crate::catalog::{WorkflowRunState, WorkflowRunStateCode};
use crate::core::value_codec::ValueCodec;
use crate::db::{CorePool, PayloadFilter, WakeEvent, WakeSubscription};

mod change;

pub use change::{
    wait_workflow_run_change, ChangeAfter, ChangeSeen, ChangeToken, ChangeTokenRefused,
    ChangeWaitError, ChangeWaitOutcome, ChangeWaitRequest, ChangeWaitedFact, CHANGE_TOKEN_BYTES,
};

/// The slice of a wait between two reads when no notice arrives.
pub const DEFAULT_WORKFLOW_WAIT_REPOLL_SLICE: Duration = Duration::from_secs(1);

/// The shortest slice between two reads: no busy loop.
pub const MIN_WORKFLOW_WAIT_REPOLL_SLICE: Duration = Duration::from_millis(10);

/// The options of [`wait_workflow_run_end`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkflowWaitOptions {
    /// The longest wait (`None`: no limit; zero is refused before any read).
    pub max_wait: Option<Duration>,
    /// The run's retention class when the caller knows it (one leaf read).
    pub known_retention_class_id: Option<i16>,
    /// The slice between two reads (at least `MIN_WORKFLOW_WAIT_REPOLL_SLICE`).
    pub repoll_slice: Duration,
    /// The name of the workflow that the run must be a run of; `None` accepts
    /// any workflow. A run of another workflow ends the wait at its first read.
    pub expected_workflow_name: Option<String>,
}

impl Default for WorkflowWaitOptions {
    fn default() -> Self {
        Self {
            max_wait: None,
            known_retention_class_id: None,
            repoll_slice: DEFAULT_WORKFLOW_WAIT_REPOLL_SLICE,
            expected_workflow_name: None,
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
    InvalidLimit(#[from] WaitLimitRefused),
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

/// Waits for the end of `workflow_run_id`: reads, subscribes to the run end
/// notice, reads again (no end is lost between the first read and the
/// subscription), then reads at each notice or slice until the end or the
/// limit.
///
/// Errors: a zero limit (before any read); a failed read.
pub async fn wait_workflow_run_end(
    pool: &CorePool,
    listener: Option<&ProcessListener>,
    log: StatementLog,
    workflow_run_id: Uuid,
    options: &WorkflowWaitOptions,
    codec: Option<&dyn ValueCodec>,
) -> Result<WorkflowWaitOutcome, WorkflowWaitError> {
    let limit = WaitLimit::parse(options.max_wait)?;
    let deadline = limit.deadline_from(Instant::now());
    let known_class = options.known_retention_class_id;
    let expected = options.expected_workflow_name.as_deref();
    let first = probe(pool, log, workflow_run_id, known_class, codec, expected).await?;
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
    let mut subscription = match listener {
        Some(listener) => subscribe_run_done(listener, workflow_run_id, deadline).await,
        None => Subscription::None,
    };
    match subscription {
        Subscription::LimitPassed => return Ok(wait.timed_out()),
        Subscription::Listening(_) => {
            if let Some(answer) = wait.read().await? {
                return Ok(answer);
            }
        }
        Subscription::None => {}
    }
    let slice = options.repoll_slice.max(MIN_WORKFLOW_WAIT_REPOLL_SLICE);
    loop {
        let wait_for = match deadline {
            Some(at) => match at.checked_duration_since(Instant::now()) {
                Some(left) if !left.is_zero() => left.min(slice),
                Some(_) | None => return Ok(wait.timed_out()),
            },
            None => slice,
        };
        subscription = wait_one_slice(subscription, wait_for).await;
        if let Some(answer) = wait.read().await? {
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

/// The run end notices of a wait.
enum Subscription {
    /// Notices of this run arrive.
    Listening(WakeSubscription),
    /// No listener, or it stopped: the wait reads at each slice.
    None,
    /// The wait limit passed while the subscription was made.
    LimitPassed,
}

/// Subscribes to the run end notices of one run, within the wait's limit. A
/// listener that refuses the subscription leaves the wait on its slices.
async fn subscribe_run_done(
    listener: &ProcessListener,
    workflow_run_id: Uuid,
    deadline: Option<Instant>,
) -> Subscription {
    let channel = fixed_channel(RUN_DONE_CHANNEL);
    let filter = PayloadFilter::Payload(workflow_run_id.to_string());
    let subscribe = listener.subscribe_wake(channel, filter);
    let subscribed = match deadline {
        None => subscribe.await,
        Some(at) => match tokio::time::timeout_at(at, subscribe).await {
            Ok(subscribed) => subscribed,
            Err(_elapsed) => return Subscription::LimitPassed,
        },
    };
    match subscribed {
        Ok(subscription) => Subscription::Listening(subscription),
        Err(_refused) => Subscription::None,
    }
}

/// Waits one slice, or less when a notice of the run arrives.
async fn wait_one_slice(subscription: Subscription, wait_for: Duration) -> Subscription {
    match subscription {
        Subscription::Listening(wake) => {
            tokio::select! {
                event = wake.recv() => match event {
                    WakeEvent::Notified | WakeEvent::Gap => Subscription::Listening(wake),
                    WakeEvent::Stopped => Subscription::None,
                },
                () = tokio::time::sleep(wait_for) => Subscription::Listening(wake),
            }
        }
        Subscription::None | Subscription::LimitPassed => {
            tokio::time::sleep(wait_for).await;
            Subscription::None
        }
    }
}

#[cfg(test)]
mod change_tests;
#[cfg(test)]
mod tests;
