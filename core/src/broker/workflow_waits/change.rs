//! The caller waits for a change of a workflow run (`app.wait_change` and
//! `app.wait_published` on a workflow run ref) over the shared process
//! listener.
//!
//! - A wait registers a waiter row on the run: a row of the change waiters
//!   with the wait's own id as `waiter_run_id` and step 0 (no wait step of a
//!   durable run has step 0). The writers of a change probe those rows, so the
//!   run is noticed: each notice that they write owes the `run_change` notice
//!   with the run id as payload. The change-waiter pass leaves step 0 rows
//!   alone; the wait deletes its own row when it answers.
//! - The wait takes the target's lock S, reads the fact, compares it with the
//!   token, and registers its row when the fact is not past the token, in one
//!   transaction. A change and a registration serialize on that lock, so no
//!   change is missed between the read and the row.
//! - The wait reads again at each `run_change` notice and after each
//!   reconnect of the listener (a gap). It never polls.
//! - The token is the fact that the wait compared: the state of the run for a
//!   state wait, the step of the publish for a published value wait. The wait
//!   answers when the stored fact differs from the token (state), or is past
//!   it (published value).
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

use crate::broker::core_rows::{checkout_batch, column, first_row, query_on, StatementLog};
use crate::broker::error::BrokerError;
use crate::broker::process_listener::{
    fixed_channel, ListenError, ProcessListener, RUN_CHANGE_CHANNEL,
};
use crate::broker::published_values::{
    read_workflow_published_value, PublishedValueData, PublishedValueError,
    ReadWorkflowPublishedValueOutcome,
};
use crate::broker::wait_limit::{WaitLimit, WaitLimitRefused};
use crate::broker::workflow_reads::{
    locate_workflow_run, read_workflow_run, WorkflowAbsenceReason, WorkflowReadError,
    WorkflowReadOutcome, WorkflowRunLocation,
};
use crate::catalog::{WorkflowRunState, WorkflowRunStateCode};
use crate::core::value_codec::ValueCodec;
use crate::db::{
    CorePool, IsolationLevel, ParameterType, PayloadFilter, TypedStatement, WakeEvent,
    WakeSubscription, WorkDeadline,
};
use crate::workflow_engine::change_waiters::{
    read_change_fact_in_tx, register_change_waiter_in_tx, ChangeMemberRefusal,
    ChangeWaiterRegistration, MemberFactRead, ObservedFact, SeenToken, WatchedFact,
    WorkflowRunFact,
};
use crate::workflow_engine::signals::target_run::{lock_runs_in_key_order_in, RunLockMode};

/// The wait step of a caller's waiter row: no wait step of a durable run has it.
const CALLER_WAIT_STEP_SEQ: i32 = 0;

/// The bytes of a [`ChangeToken`]: the run id, a kind byte and the 4-byte value.
pub const CHANGE_TOKEN_BYTES: usize = 21;

const KIND_STATE: u8 = 1;
const KIND_PUBLISHED_STEP: u8 = 2;

/// What a [`ChangeToken`] saw of the run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChangeSeen {
    /// A state wait saw this state.
    State(WorkflowRunState),
    /// A published value wait saw the publish of this step.
    PublishedStep(i32),
}

/// The version of a workflow run that a change wait answered: the next wait
/// of the same fact passes it as `after`. It names its run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChangeToken {
    workflow_run_id: Uuid,
    seen: ChangeSeen,
}

/// Why the bytes of a token do not read.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum ChangeTokenRefused {
    #[error("a change token is {CHANGE_TOKEN_BYTES} bytes, got {actual}")]
    WrongLength { actual: usize },
    #[error("a change token has the unknown kind byte {kind}")]
    UnknownKind { kind: u8 },
    #[error("a change token names the unknown workflow run state {code}")]
    UnknownState { code: i32 },
    #[error("a change token names the publish step {step}, which is below 1")]
    StepBelowOne { step: i32 },
}

impl ChangeToken {
    /// The token of a state that a state wait saw.
    pub const fn of_state(workflow_run_id: Uuid, state: WorkflowRunState) -> Self {
        Self {
            workflow_run_id,
            seen: ChangeSeen::State(state),
        }
    }

    /// The token of the publish step that a published value wait saw.
    pub const fn of_published_step(workflow_run_id: Uuid, step_seq: i32) -> Self {
        Self {
            workflow_run_id,
            seen: ChangeSeen::PublishedStep(step_seq),
        }
    }

    /// The run that the token names.
    pub const fn workflow_run_id(&self) -> Uuid {
        self.workflow_run_id
    }

    /// What the token saw.
    pub const fn seen(&self) -> ChangeSeen {
        self.seen
    }

    /// The bytes of the token (the payload of its opaque text form).
    pub fn to_bytes(self) -> [u8; CHANGE_TOKEN_BYTES] {
        let (kind, value) = match self.seen {
            ChangeSeen::State(state) => (KIND_STATE, i32::from(state.to_db_code())),
            ChangeSeen::PublishedStep(step) => (KIND_PUBLISHED_STEP, step),
        };
        let mut bytes = [0_u8; CHANGE_TOKEN_BYTES];
        bytes[..16].copy_from_slice(self.workflow_run_id.as_bytes());
        bytes[16] = kind;
        bytes[17..].copy_from_slice(&value.to_be_bytes());
        bytes
    }

    /// Reads the bytes of a token.
    ///
    /// Errors: a wrong length, an unknown kind byte, an unknown state code or
    /// a publish step below 1.
    pub fn from_bytes(bytes: &[u8]) -> Result<Self, ChangeTokenRefused> {
        let Ok(fixed) = <[u8; CHANGE_TOKEN_BYTES]>::try_from(bytes) else {
            return Err(ChangeTokenRefused::WrongLength {
                actual: bytes.len(),
            });
        };
        let mut id_bytes = [0_u8; 16];
        id_bytes.copy_from_slice(&fixed[..16]);
        let mut value_bytes = [0_u8; 4];
        value_bytes.copy_from_slice(&fixed[17..]);
        let value = i32::from_be_bytes(value_bytes);
        let workflow_run_id = Uuid::from_bytes(id_bytes);
        match fixed[16] {
            KIND_STATE => {
                let unknown = ChangeTokenRefused::UnknownState { code: value };
                let code = i16::try_from(value).map_err(|_| unknown)?;
                let state = WorkflowRunState::from_db_code(code).ok_or(unknown)?;
                Ok(Self::of_state(workflow_run_id, state))
            }
            KIND_PUBLISHED_STEP if value >= 1 => {
                Ok(Self::of_published_step(workflow_run_id, value))
            }
            KIND_PUBLISHED_STEP => Err(ChangeTokenRefused::StepBelowOne { step: value }),
            kind => Err(ChangeTokenRefused::UnknownKind { kind }),
        }
    }
}

/// What the wait compares: the state of the run, or one declared published
/// value by its name.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChangeWaitedFact<'a> {
    State,
    PublishedValue { value_name: &'a str },
}

/// The version that the wait has already seen.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChangeAfter {
    /// Nothing seen: a state wait answers at once with the current state; a
    /// published value wait answers with the value as soon as one is published.
    NotSeenYet,
    /// The token of an earlier answer.
    Token(ChangeToken),
}

/// One caller wait for a change of a workflow run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChangeWaitRequest<'a> {
    pub workflow_run_id: Uuid,
    pub fact: ChangeWaitedFact<'a>,
    pub after: ChangeAfter,
    /// The longest wait (`None`: no limit; zero is refused before any read).
    pub max_wait: Option<Duration>,
}

/// The answer of a change wait.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ChangeWaitOutcome {
    /// The state of the run differs from the token (or no token was given).
    StateChanged {
        state: WorkflowRunState,
        token: ChangeToken,
    },
    /// A value is published past the token (or no token was given); an
    /// erased value is [`PublishedValueData::Erased`].
    PublishedValue {
        value: PublishedValueData,
        token: ChangeToken,
    },
    /// The limit passed with no change; the run was in this state at the last read.
    TimedOut {
        workflow_run_id: Uuid,
        state: WorkflowRunStateCode,
    },
    /// The token names another run than the wait.
    TokenOfAnotherRun {
        token_run_id: Uuid,
        wait_run_id: Uuid,
    },
    /// The token was made by the other kind of wait.
    TokenOfAnotherFact { workflow_run_id: Uuid },
    /// No such run.
    Absent {
        workflow_run_id: Uuid,
        reason: WorkflowAbsenceReason,
    },
}

/// Why a change wait did not answer.
#[derive(Debug, thiserror::Error)]
pub enum ChangeWaitError {
    #[error(transparent)]
    InvalidLimit(#[from] WaitLimitRefused),
    /// The listener refused the subscription to `run_change`.
    #[error("the change wait of run {workflow_run_id} cannot listen: {cause}")]
    Listen {
        workflow_run_id: Uuid,
        cause: ListenError,
    },
    /// The listener stopped during the wait: no further notice comes.
    #[error("the listener stopped during the change wait of run {workflow_run_id}")]
    ListenerStopped { workflow_run_id: Uuid },
    /// The run's workflow declares no published value of this name.
    #[error("the workflow of run {workflow_run_id} declares no published value {value_name:?}")]
    ValueNameNotDeclared {
        workflow_run_id: Uuid,
        value_name: String,
    },
    /// A published value that the wait saw is not readable any more.
    #[error("the published value of run {workflow_run_id} that a change wait saw is not readable: {reason}")]
    PublishedValueNotReadable {
        workflow_run_id: Uuid,
        reason: String,
    },
    #[error(transparent)]
    Broker(#[from] BrokerError),
    #[error(transparent)]
    Read(#[from] WorkflowReadError),
    #[error(transparent)]
    Published(#[from] PublishedValueError),
}

static CHANGE_WAIT_CHECKOUT: TypedStatement =
    TypedStatement::new("workflow_waits_change_checkout", "SELECT 1", &[]);

static DELETE_CALLER_MARK: TypedStatement = TypedStatement::new(
    "workflow_waits_change_delete_mark",
    "DELETE FROM horsies.horsies_run_change_waiters \
     WHERE waiter_run_id = $1 AND waiter_step_seq = 0",
    &[ParameterType::Uuid],
);

static RESOLVE_VALUE_NAME: TypedStatement = TypedStatement::new(
    "workflow_waits_change_resolve_value_name",
    "SELECT vn.value_name_id \
     FROM horsies.horsies_value_names vn \
     JOIN horsies.horsies_workflow_versions wv ON wv.workflow_id = vn.workflow_id \
     JOIN horsies.horsies_workflow_runs r ON r.workflow_version_id = wv.workflow_version_id \
     WHERE vn.owner_kind = 2 AND vn.name = $3 AND r.id = $1 AND r.retention_class_id = $2",
    &[
        ParameterType::Uuid,
        ParameterType::Int2,
        ParameterType::Text,
    ],
);

/// What one round (one read of the fact) found.
enum Round {
    /// The fact is past the token.
    Answered(ObservedFact),
    /// No change: the waiter row is registered.
    Waiting,
    Refused(ChangeMemberRefusal),
}

/// The wait's target: the run, the fact, and the token that the wait holds.
struct Target {
    watched: WatchedFact,
    token: SeenToken,
    mark: Uuid,
}

/// Waits for a change of a workflow run: the state of the run, or one of its
/// published values. Reads, registers its waiter row, and reads again at each
/// `run_change` notice (and after each gap of the listener) until the fact is
/// past the token or the limit passes.
///
/// The wait leaves no row behind when it answers or fails; a wait whose
/// caller is dropped leaves its row for the next change of the run to find.
///
/// Errors: a zero limit (before any read); a failed read; a listener that
/// refuses the subscription or stops; a value name that the workflow does not
/// declare.
pub async fn wait_workflow_run_change(
    pool: &CorePool,
    listener: &ProcessListener,
    log: StatementLog,
    request: &ChangeWaitRequest<'_>,
    codec: Option<&dyn ValueCodec>,
) -> Result<ChangeWaitOutcome, ChangeWaitError> {
    let limit = WaitLimit::parse(request.max_wait)?;
    let deadline = limit.deadline_from(Instant::now());
    let id = request.workflow_run_id;
    if let Some(refused) = token_refusal(request) {
        return Ok(refused);
    }
    let run = match locate_workflow_run(pool, log, id).await? {
        WorkflowReadOutcome::Found(run) => run,
        WorkflowReadOutcome::Absent(reason) => {
            return Ok(ChangeWaitOutcome::Absent {
                workflow_run_id: id,
                reason,
            })
        }
    };
    let subscription = match subscribe_run_change(listener, id, deadline).await {
        Ok(Some(subscription)) => subscription,
        Ok(None) => return timed_out(pool, log, run).await,
        Err(cause) => {
            return Err(ChangeWaitError::Listen {
                workflow_run_id: id,
                cause,
            })
        }
    };
    let mark = Uuid::new_v4();
    let answer = wait_rounds(pool, log, run, request, mark, &subscription, deadline).await;
    delete_caller_mark(pool, log, mark).await;
    let outcome = answer?;
    match outcome {
        RoundsEnd::Answered(fact) => answer_of(pool, log, run, request, fact, codec).await,
        RoundsEnd::LimitPassed => timed_out(pool, log, run).await,
        RoundsEnd::Refused(refusal) => Ok(absence_of(id, refusal)),
    }
}

/// How the rounds of one wait ended.
enum RoundsEnd {
    Answered(ObservedFact),
    LimitPassed,
    Refused(ChangeMemberRefusal),
}

/// The refusal of a token that does not belong to the wait, or `None`.
fn token_refusal(request: &ChangeWaitRequest<'_>) -> Option<ChangeWaitOutcome> {
    let ChangeAfter::Token(token) = request.after else {
        return None;
    };
    if token.workflow_run_id() != request.workflow_run_id {
        return Some(ChangeWaitOutcome::TokenOfAnotherRun {
            token_run_id: token.workflow_run_id(),
            wait_run_id: request.workflow_run_id,
        });
    }
    match (request.fact, token.seen()) {
        (ChangeWaitedFact::State, ChangeSeen::State(_))
        | (ChangeWaitedFact::PublishedValue { .. }, ChangeSeen::PublishedStep(_)) => None,
        (ChangeWaitedFact::State, ChangeSeen::PublishedStep(_))
        | (ChangeWaitedFact::PublishedValue { .. }, ChangeSeen::State(_)) => {
            Some(ChangeWaitOutcome::TokenOfAnotherFact {
                workflow_run_id: request.workflow_run_id,
            })
        }
    }
}

/// The absence that a refused member names.
fn absence_of(workflow_run_id: Uuid, refusal: ChangeMemberRefusal) -> ChangeWaitOutcome {
    let reason = match refusal {
        ChangeMemberRefusal::RunNotFound => WorkflowAbsenceReason::RunNotFound,
        ChangeMemberRefusal::RunNotFoundMayStillCommit => {
            WorkflowAbsenceReason::RunNotFoundMayStillCommit
        }
        ChangeMemberRefusal::RunDroppedByRetention => WorkflowAbsenceReason::RunDroppedByRetention,
        ChangeMemberRefusal::WaitTargetRunsInsideWakeUp => unreachable!(
            "run {workflow_run_id} is a workflow run: only a task run refuses as a wake-up step"
        ),
    };
    ChangeWaitOutcome::Absent {
        workflow_run_id,
        reason,
    }
}

/// Subscribes to the `run_change` notices of one run, within the wait's limit.
/// `None`: the limit passed during the subscription.
async fn subscribe_run_change(
    listener: &ProcessListener,
    workflow_run_id: Uuid,
    deadline: Option<Instant>,
) -> Result<Option<WakeSubscription>, ListenError> {
    let channel = fixed_channel(RUN_CHANGE_CHANNEL);
    let filter = PayloadFilter::Payload(workflow_run_id.to_string());
    let subscribe = listener.subscribe_wake(channel, filter);
    match deadline {
        None => subscribe.await.map(Some),
        Some(at) => match tokio::time::timeout_at(at, subscribe).await {
            Ok(subscribed) => subscribed.map(Some),
            Err(_elapsed) => Ok(None),
        },
    }
}

/// Runs the rounds of one wait: a round, then a wait for the next notice.
async fn wait_rounds(
    pool: &CorePool,
    log: StatementLog,
    run: WorkflowRunLocation,
    request: &ChangeWaitRequest<'_>,
    mark: Uuid,
    subscription: &WakeSubscription,
    deadline: Option<Instant>,
) -> Result<RoundsEnd, ChangeWaitError> {
    let target = target_of(pool, log, run, request, mark).await?;
    loop {
        match read_round(pool, log, &target).await? {
            Round::Answered(fact) => return Ok(RoundsEnd::Answered(fact)),
            Round::Refused(refusal) => return Ok(RoundsEnd::Refused(refusal)),
            Round::Waiting => {}
        }
        let event = match deadline {
            None => subscription.recv().await,
            Some(at) => match tokio::time::timeout_at(at, subscription.recv()).await {
                Ok(event) => event,
                Err(_elapsed) => return Ok(RoundsEnd::LimitPassed),
            },
        };
        match event {
            WakeEvent::Notified | WakeEvent::Gap => {}
            WakeEvent::Stopped => {
                return Err(ChangeWaitError::ListenerStopped {
                    workflow_run_id: run.workflow_run_id,
                })
            }
        }
    }
}

/// The watched fact and the token of a request.
async fn target_of(
    pool: &CorePool,
    log: StatementLog,
    run: WorkflowRunLocation,
    request: &ChangeWaitRequest<'_>,
    mark: Uuid,
) -> Result<Target, ChangeWaitError> {
    let fact = match request.fact {
        ChangeWaitedFact::State => WorkflowRunFact::State,
        ChangeWaitedFact::PublishedValue { value_name } => WorkflowRunFact::PublishedValue {
            value_name_id: resolve_value_name(pool, log, run, value_name).await?,
        },
    };
    let token = match request.after {
        ChangeAfter::NotSeenYet => SeenToken::NotSeenYet,
        ChangeAfter::Token(token) => match token.seen() {
            ChangeSeen::State(state) => SeenToken::State(state),
            ChangeSeen::PublishedStep(step) => SeenToken::PublishStep(step),
        },
    };
    Ok(Target {
        watched: WatchedFact::WorkflowRun { run, fact },
        token,
        mark,
    })
}

/// The registered id of a value name that the run's workflow declares.
async fn resolve_value_name(
    pool: &CorePool,
    log: StatementLog,
    run: WorkflowRunLocation,
    value_name: &str,
) -> Result<i32, ChangeWaitError> {
    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &CHANGE_WAIT_CHECKOUT, deadline).await?;
    let statement = RESOLVE_VALUE_NAME
        .bind()
        .value(&run.workflow_run_id)
        .value(&run.retention_class_id)
        .value(&value_name)
        .finish();
    let rows = query_on(&mut conn, log, &statement, deadline)
        .await
        .map_err(BrokerError::from)?;
    let Some(row) = first_row(rows) else {
        return Err(ChangeWaitError::ValueNameNotDeclared {
            workflow_run_id: run.workflow_run_id,
            value_name: value_name.to_owned(),
        });
    };
    Ok(column(&row, &RESOLVE_VALUE_NAME, "value_name_id").map_err(BrokerError::from)?)
}

/// One round: under the lock S of the run, reads the fact and compares it
/// with the token; registers the waiter row when the fact is not past it.
async fn read_round(
    pool: &CorePool,
    log: StatementLog,
    target: &Target,
) -> Result<Round, BrokerError> {
    let deadline: WorkDeadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &CHANGE_WAIT_CHECKOUT, deadline).await?;
    let mut tx = conn.begin(IsolationLevel::ReadCommitted, deadline).await?;
    let run_id = target.watched.target_id();
    lock_runs_in_key_order_in(&mut tx, log, &[(run_id, RunLockMode::Shared)], deadline).await?;
    let read = read_change_fact_in_tx(&mut tx, log, target.watched, target.token, deadline).await?;
    let round = match read {
        MemberFactRead::Changed(fact) => Round::Answered(fact),
        MemberFactRead::Refused(refusal) => Round::Refused(refusal),
        MemberFactRead::Unchanged(seen) => {
            let Some(run) = target.watched.workflow_run() else {
                unreachable!("a change wait of a workflow run watches a workflow run");
            };
            let registration = ChangeWaiterRegistration {
                watched: target.watched,
                token: seen,
                waiter: WorkflowRunLocation {
                    workflow_run_id: target.mark,
                    retention_class_id: run.retention_class_id,
                },
                waiter_step_seq: CALLER_WAIT_STEP_SEQ,
            };
            register_change_waiter_in_tx(&mut tx, log, &registration, deadline).await?;
            Round::Waiting
        }
    };
    tx.commit(deadline).await?;
    Ok(round)
}

/// Deletes the waiter row of a finished wait. A failed delete leaves the row:
/// it costs one owed notice per change of the run until the next wait of
/// the run is answered; the failure is logged.
async fn delete_caller_mark(pool: &CorePool, log: StatementLog, mark: Uuid) {
    let deadline = pool.caller_work_deadline();
    let deleted = async {
        let mut conn = checkout_batch(pool, &CHANGE_WAIT_CHECKOUT, deadline).await?;
        let statement = DELETE_CALLER_MARK.bind().value(&mark).finish();
        query_on(&mut conn, log, &statement, deadline)
            .await
            .map_err(BrokerError::from)
    }
    .await;
    if let Err(cause) = deleted {
        tracing::warn!(
            waiter_id = %mark,
            error = %cause,
            "a finished change wait could not delete its waiter row"
        );
    }
}

/// The timeout answer: the state of the run at this read.
async fn timed_out(
    pool: &CorePool,
    log: StatementLog,
    run: WorkflowRunLocation,
) -> Result<ChangeWaitOutcome, ChangeWaitError> {
    let id = run.workflow_run_id;
    match read_workflow_run(pool, log, id, Some(run.retention_class_id), None).await? {
        WorkflowReadOutcome::Found(detail) => Ok(ChangeWaitOutcome::TimedOut {
            workflow_run_id: id,
            state: detail.run.state_code,
        }),
        WorkflowReadOutcome::Absent(reason) => Ok(ChangeWaitOutcome::Absent {
            workflow_run_id: id,
            reason,
        }),
    }
}

/// The answer of a wait whose fact is past the token. A published value is
/// read and decoded once more, so the value and its token are of one publish.
async fn answer_of(
    pool: &CorePool,
    log: StatementLog,
    run: WorkflowRunLocation,
    request: &ChangeWaitRequest<'_>,
    fact: ObservedFact,
    codec: Option<&dyn ValueCodec>,
) -> Result<ChangeWaitOutcome, ChangeWaitError> {
    let id = run.workflow_run_id;
    match (fact, request.fact) {
        (ObservedFact::WorkflowState { state }, ChangeWaitedFact::State)
        | (ObservedFact::WorkflowEnded { state, .. }, ChangeWaitedFact::State) => {
            Ok(ChangeWaitOutcome::StateChanged {
                state,
                token: ChangeToken::of_state(id, state),
            })
        }
        (
            ObservedFact::WorkflowPublished { .. },
            ChangeWaitedFact::PublishedValue { value_name },
        ) => published_answer(pool, log, run, value_name, codec).await,
        (
            ObservedFact::WorkflowState { .. }
            | ObservedFact::WorkflowEnded { .. }
            | ObservedFact::WorkflowPublished { .. }
            | ObservedFact::TaskEnded { .. }
            | ObservedFact::TaskPublished { .. },
            ChangeWaitedFact::State | ChangeWaitedFact::PublishedValue { .. },
        ) => Err(ChangeWaitError::PublishedValueNotReadable {
            workflow_run_id: id,
            reason: "the fact read does not belong to the fact of the wait".to_owned(),
        }),
    }
}

async fn published_answer(
    pool: &CorePool,
    log: StatementLog,
    run: WorkflowRunLocation,
    value_name: &str,
    codec: Option<&dyn ValueCodec>,
) -> Result<ChangeWaitOutcome, ChangeWaitError> {
    let id = run.workflow_run_id;
    match read_workflow_published_value(pool, log, run, value_name, codec).await? {
        ReadWorkflowPublishedValueOutcome::Found(found) => Ok(ChangeWaitOutcome::PublishedValue {
            token: ChangeToken::of_published_step(id, found.step_seq),
            value: found.value,
        }),
        ReadWorkflowPublishedValueOutcome::NotPublishedYet => {
            Err(ChangeWaitError::PublishedValueNotReadable {
                workflow_run_id: id,
                reason: "the value that the wait saw is not published".to_owned(),
            })
        }
        ReadWorkflowPublishedValueOutcome::ValueNameNotDeclared => {
            Err(ChangeWaitError::ValueNameNotDeclared {
                workflow_run_id: id,
                value_name: value_name.to_owned(),
            })
        }
        ReadWorkflowPublishedValueOutcome::RunNotFound
        | ReadWorkflowPublishedValueOutcome::MissingLeaf { .. } => {
            Err(ChangeWaitError::PublishedValueNotReadable {
                workflow_run_id: id,
                reason: "the run is no longer readable".to_owned(),
            })
        }
    }
}

#[cfg(test)]
mod pure_tests {
    use super::*;

    #[test]
    fn a_token_round_trips_through_its_bytes_for_each_kind() {
        let run = Uuid::from_u128(0x0123_4567_89ab_7def_8123_4567_89ab_cdef);
        let state = ChangeToken::of_state(run, WorkflowRunState::Paused);
        assert_eq!(ChangeToken::from_bytes(&state.to_bytes()), Ok(state));
        let step = ChangeToken::of_published_step(run, 7);
        assert_eq!(ChangeToken::from_bytes(&step.to_bytes()), Ok(step));
    }

    #[test]
    fn bytes_of_the_wrong_length_kind_state_or_step_are_refused_each_by_its_own_variant() {
        let run = Uuid::from_u128(1);
        let mut good = ChangeToken::of_published_step(run, 3).to_bytes();
        assert_eq!(
            ChangeToken::from_bytes(&good[..20]),
            Err(ChangeTokenRefused::WrongLength { actual: 20 })
        );
        good[16] = 9;
        assert_eq!(
            ChangeToken::from_bytes(&good),
            Err(ChangeTokenRefused::UnknownKind { kind: 9 })
        );
        let mut state = ChangeToken::of_state(run, WorkflowRunState::Active).to_bytes();
        state[17..].copy_from_slice(&99_i32.to_be_bytes());
        assert_eq!(
            ChangeToken::from_bytes(&state),
            Err(ChangeTokenRefused::UnknownState { code: 99 })
        );
        let mut step = ChangeToken::of_published_step(run, 3).to_bytes();
        step[17..].copy_from_slice(&0_i32.to_be_bytes());
        assert_eq!(
            ChangeToken::from_bytes(&step),
            Err(ChangeTokenRefused::StepBelowOne { step: 0 })
        );
    }
}
