//! The caller waits for a change of a workflow run (`app.wait_change` and
//! `app.wait_published` on a workflow run ref) over the shared process
//! listener.
//!
//! - A wait writes no row. Every state change of a workflow run and every
//!   published value owes the notice `run_change` with the run id as payload;
//!   the wait subscribes to it, reads the run once, and reads it again at each
//!   notice, after each gap of the listener, and at each bounded slice
//!   (`DEFAULT_WORKFLOW_WAIT_REPOLL_SLICE`). With no listener (a caller behind
//!   a transaction pooler) only the slice wakes it.
//! - A read takes no lock: one statement reads the fact and, for a published
//!   value, the value in the same snapshot.
//! - The token of a state wait is the `state_change_seq` of the run; the token
//!   of a published value wait is the name of the value and its
//!   `publish_count`. A wait answers when the stored count is past the
//!   token's. `skipped` of an answer is the stored count less the token's
//!   less 1.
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

use super::{DEFAULT_WORKFLOW_WAIT_REPOLL_SLICE, MIN_WORKFLOW_WAIT_REPOLL_SLICE};
use crate::broker::claims::{load_retention_classes_on, retention_leaf_name};
use crate::broker::core_rows::{
    checkout_batch, column, first_row, query_on, query_unnamed_on, StatementLog,
};
use crate::broker::error::BrokerError;
use crate::broker::process_listener::{fixed_channel, ProcessListener, RUN_CHANGE_CHANNEL};
use crate::broker::published_values::{
    read_workflow_published_snapshot, PublishedValueData, PublishedValueError, RunPublishedValue,
    WorkflowPublishedSnapshotOutcome,
};
use crate::broker::wait_limit::{WaitLimit, WaitLimitRefused};
use crate::broker::workflow_reads::{
    locate_workflow_run, WorkflowAbsenceReason, WorkflowReadError, WorkflowReadOutcome,
    WorkflowRunLocation,
};
use crate::catalog::{WorkflowRunState, WorkflowRunStateCode};
use crate::core::value_codec::ValueCodec;
use crate::db::{
    CorePool, ParameterType, PayloadFilter, TypedStatement, WakeEvent, WakeSubscription,
};

/// The bytes of a [`ChangeToken`]: the run id (16), a kind byte (1), the count
/// (4) and the value name id (4; 0 for a state token).
pub const CHANGE_TOKEN_BYTES: usize = 25;

const KIND_STATE: u8 = 1;
const KIND_PUBLISHED: u8 = 2;

/// What a [`ChangeToken`] saw of the run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChangeSeen {
    /// A state wait saw this `state_change_seq` (at least 1).
    StateChangeSeq(i32),
    /// A published value wait saw this `publish_count` (at least 1) of the
    /// value with this registered name id (at least 1).
    Published {
        value_name_id: i32,
        publish_count: i32,
    },
}

/// The version of a workflow run that a change wait answered: the next wait
/// of the same fact passes it as `after`. It names its run and, for a
/// published value, its value.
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
    #[error("a change token names the count {count}, which is below 1")]
    CountBelowOne { count: i32 },
    #[error("a state change token names the value name id {value_name_id}; it names none")]
    StateTokenNamesAValue { value_name_id: i32 },
    #[error("a published value token names the value name id {value_name_id}, which is below 1")]
    PublishedTokenNamesNoValue { value_name_id: i32 },
}

impl ChangeToken {
    /// The token of the `state_change_seq` that a state wait saw.
    pub const fn of_state_change_seq(workflow_run_id: Uuid, state_change_seq: i32) -> Self {
        Self {
            workflow_run_id,
            seen: ChangeSeen::StateChangeSeq(state_change_seq),
        }
    }

    /// The token of the publish that a published value wait saw.
    pub const fn of_published(
        workflow_run_id: Uuid,
        value_name_id: i32,
        publish_count: i32,
    ) -> Self {
        Self {
            workflow_run_id,
            seen: ChangeSeen::Published {
                value_name_id,
                publish_count,
            },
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
        let (kind, count, value_name_id) = match self.seen {
            ChangeSeen::StateChangeSeq(seq) => (KIND_STATE, seq, 0),
            ChangeSeen::Published {
                value_name_id,
                publish_count,
            } => (KIND_PUBLISHED, publish_count, value_name_id),
        };
        let mut bytes = [0_u8; CHANGE_TOKEN_BYTES];
        bytes[..16].copy_from_slice(self.workflow_run_id.as_bytes());
        bytes[16] = kind;
        bytes[17..21].copy_from_slice(&count.to_be_bytes());
        bytes[21..].copy_from_slice(&value_name_id.to_be_bytes());
        bytes
    }

    /// Reads the bytes of a token.
    ///
    /// Errors: a wrong length, an unknown kind byte, a count below 1, a state
    /// token that names a value, a published value token that names none.
    pub fn from_bytes(bytes: &[u8]) -> Result<Self, ChangeTokenRefused> {
        let Ok(fixed) = <[u8; CHANGE_TOKEN_BYTES]>::try_from(bytes) else {
            return Err(ChangeTokenRefused::WrongLength {
                actual: bytes.len(),
            });
        };
        let mut id_bytes = [0_u8; 16];
        id_bytes.copy_from_slice(&fixed[..16]);
        let mut count_bytes = [0_u8; 4];
        count_bytes.copy_from_slice(&fixed[17..21]);
        let mut name_bytes = [0_u8; 4];
        name_bytes.copy_from_slice(&fixed[21..]);
        let count = i32::from_be_bytes(count_bytes);
        let value_name_id = i32::from_be_bytes(name_bytes);
        let workflow_run_id = Uuid::from_bytes(id_bytes);
        if count < 1 {
            return Err(ChangeTokenRefused::CountBelowOne { count });
        }
        match fixed[16] {
            KIND_STATE if value_name_id == 0 => {
                Ok(Self::of_state_change_seq(workflow_run_id, count))
            }
            KIND_STATE => Err(ChangeTokenRefused::StateTokenNamesAValue { value_name_id }),
            KIND_PUBLISHED if value_name_id >= 1 => {
                Ok(Self::of_published(workflow_run_id, value_name_id, count))
            }
            KIND_PUBLISHED => Err(ChangeTokenRefused::PublishedTokenNamesNoValue { value_name_id }),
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
    /// The slice between two reads when no notice arrives (at least
    /// `MIN_WORKFLOW_WAIT_REPOLL_SLICE`).
    pub repoll_slice: Duration,
}

impl ChangeWaitRequest<'_> {
    /// The default slice between two reads.
    pub const DEFAULT_REPOLL_SLICE: Duration = DEFAULT_WORKFLOW_WAIT_REPOLL_SLICE;

    fn effective_repoll_slice(&self) -> Duration {
        self.repoll_slice.max(MIN_WORKFLOW_WAIT_REPOLL_SLICE)
    }
}

/// The answer of a change wait.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ChangeWaitOutcome {
    /// The run changed state past the token (or no token was given).
    StateChanged {
        state: WorkflowRunState,
        token: ChangeToken,
        /// The state changes between the token and this one.
        skipped: u32,
    },
    /// A value is published past the token (or no token was given); an
    /// erased value is [`PublishedValueData::Erased`].
    PublishedValue {
        value: PublishedValueData,
        token: ChangeToken,
        /// The publishes of the value between the token and this one.
        skipped: u32,
    },
    /// The run has ended and published no value newer than the token (or none,
    /// with no token): it cannot publish again.
    EndedWithoutNewPublish {
        workflow_run_id: Uuid,
        state: WorkflowRunStateCode,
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
    /// The token names another published value than the wait.
    TokenOfAnotherValue {
        workflow_run_id: Uuid,
        token_value_name_id: i32,
        wait_value_name_id: i32,
    },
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
    /// The run's workflow declares no published value of this name.
    #[error("the workflow of run {workflow_run_id} declares no published value {value_name:?}")]
    ValueNameNotDeclared {
        workflow_run_id: Uuid,
        value_name: String,
    },
    /// The run was found at the start of the wait, and a read of it found a
    /// contract that does not hold.
    #[error("a read of run {workflow_run_id} for a change wait found: {reason}")]
    ReadContract {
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

const READ_STATE: &str = "workflow_waits_change_read_state";

/// What one read of the run found.
enum Read {
    Answer(ChangeWaitOutcome),
    /// No change past the token; the run is in this state.
    Pending(WorkflowRunStateCode),
}

/// The token's count, when the wait holds one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SeenCount {
    NotSeenYet,
    Seen(i32),
}

impl SeenCount {
    /// The count that a stored count must pass.
    const fn to_pass(self) -> i32 {
        match self {
            Self::NotSeenYet => 0,
            Self::Seen(count) => count,
        }
    }

    /// The changes between the token and a stored count: stored less token less 1; 0 with no token.
    fn skipped_before(self, stored: i32) -> u32 {
        match self {
            Self::NotSeenYet => 0,
            Self::Seen(count) => u32::try_from(stored - count - 1).unwrap_or(0),
        }
    }
}

/// The wait's fixed facts: the run, the fact, what the token saw.
struct Watch<'a> {
    pool: &'a CorePool,
    log: StatementLog,
    run: WorkflowRunLocation,
    fact: WatchedKind<'a>,
    seen: SeenCount,
    codec: Option<&'a dyn ValueCodec>,
}

/// The fact of a wait, with the value's registered id once resolved.
enum WatchedKind<'a> {
    State,
    PublishedValue {
        value_name: &'a str,
        value_name_id: i32,
    },
}

/// Waits for a change of a workflow run: the state of the run, or one of its
/// published values. Subscribes to `run_change` (when a listener is given),
/// reads, and reads again at each notice, gap and slice until the fact is past
/// the token, the run ended with no newer publish, or the limit passes.
///
/// The wait writes no row and holds no pooled connection across a wait.
///
/// Errors: a zero limit (before any read); a failed read; a value name that
/// the workflow does not declare. A listener that cannot subscribe or that
/// stops is not an error: the wait reads at each slice.
pub async fn wait_workflow_run_change(
    pool: &CorePool,
    listener: Option<&ProcessListener>,
    log: StatementLog,
    request: &ChangeWaitRequest<'_>,
    codec: Option<&dyn ValueCodec>,
) -> Result<ChangeWaitOutcome, ChangeWaitError> {
    let limit = WaitLimit::parse(request.max_wait)?;
    let deadline = limit.deadline_from(Instant::now());
    let id = request.workflow_run_id;
    let run = match locate_workflow_run(pool, log, id).await? {
        WorkflowReadOutcome::Found(run) => run,
        WorkflowReadOutcome::Absent(reason) => {
            return Ok(ChangeWaitOutcome::Absent {
                workflow_run_id: id,
                reason,
            })
        }
    };
    let fact = match request.fact {
        ChangeWaitedFact::State => WatchedKind::State,
        ChangeWaitedFact::PublishedValue { value_name } => WatchedKind::PublishedValue {
            value_name,
            value_name_id: resolve_value_name(pool, log, run, value_name).await?,
        },
    };
    if let Some(refused) = token_refusal(request, &fact) {
        return Ok(refused);
    }
    let watch = Watch {
        pool,
        log,
        run,
        fact,
        seen: seen_count_of(request.after),
        codec,
    };
    let mut subscription = subscribe_run_change(listener, id, deadline).await;
    watch_rounds(&watch, &mut subscription, request, deadline).await
}

/// The count that the token of a request holds.
const fn seen_count_of(after: ChangeAfter) -> SeenCount {
    match after {
        ChangeAfter::NotSeenYet => SeenCount::NotSeenYet,
        ChangeAfter::Token(token) => match token.seen() {
            ChangeSeen::StateChangeSeq(count)
            | ChangeSeen::Published {
                publish_count: count,
                ..
            } => SeenCount::Seen(count),
        },
    }
}

/// The refusal of a token that does not belong to the wait, or `None`.
fn token_refusal(
    request: &ChangeWaitRequest<'_>,
    fact: &WatchedKind<'_>,
) -> Option<ChangeWaitOutcome> {
    let ChangeAfter::Token(token) = request.after else {
        return None;
    };
    let workflow_run_id = request.workflow_run_id;
    if token.workflow_run_id() != workflow_run_id {
        return Some(ChangeWaitOutcome::TokenOfAnotherRun {
            token_run_id: token.workflow_run_id(),
            wait_run_id: workflow_run_id,
        });
    }
    match (fact, token.seen()) {
        (WatchedKind::State, ChangeSeen::StateChangeSeq(_)) => None,
        (
            WatchedKind::PublishedValue { value_name_id, .. },
            ChangeSeen::Published {
                value_name_id: token_value_name_id,
                ..
            },
        ) => (token_value_name_id != *value_name_id).then_some(
            ChangeWaitOutcome::TokenOfAnotherValue {
                workflow_run_id,
                token_value_name_id,
                wait_value_name_id: *value_name_id,
            },
        ),
        (WatchedKind::State, ChangeSeen::Published { .. })
        | (WatchedKind::PublishedValue { .. }, ChangeSeen::StateChangeSeq(_)) => {
            Some(ChangeWaitOutcome::TokenOfAnotherFact { workflow_run_id })
        }
    }
}

/// Subscribes to the `run_change` notices of one run, within the wait's limit.
/// `None`: no listener was given, the subscription failed (the wait then reads
/// at each slice), or the limit passed during it (the first read answers).
async fn subscribe_run_change(
    listener: Option<&ProcessListener>,
    workflow_run_id: Uuid,
    deadline: Option<Instant>,
) -> Option<WakeSubscription> {
    let listener = listener?;
    let channel = fixed_channel(RUN_CHANGE_CHANNEL);
    let filter = PayloadFilter::Payload(workflow_run_id.to_string());
    let subscribe = listener.subscribe_wake(channel, filter);
    let subscribed = match deadline {
        None => subscribe.await,
        Some(at) => match tokio::time::timeout_at(at, subscribe).await {
            Ok(subscribed) => subscribed,
            Err(_elapsed) => return None,
        },
    };
    match subscribed {
        Ok(subscription) => Some(subscription),
        Err(cause) => {
            tracing::warn!(
                workflow_run_id = %workflow_run_id,
                error = %cause,
                "a change wait cannot subscribe to run_change: it reads at each slice"
            );
            None
        }
    }
}

/// The rounds of one wait: a read, then a wait for the next notice, gap or slice.
async fn watch_rounds(
    watch: &Watch<'_>,
    subscription: &mut Option<WakeSubscription>,
    request: &ChangeWaitRequest<'_>,
    deadline: Option<Instant>,
) -> Result<ChangeWaitOutcome, ChangeWaitError> {
    let slice = request.effective_repoll_slice();
    loop {
        let state = match read_once(watch).await? {
            Read::Answer(outcome) => return Ok(outcome),
            Read::Pending(state) => state,
        };
        let wait_for = match deadline {
            None => slice,
            Some(at) => {
                let now = Instant::now();
                if now >= at {
                    return Ok(ChangeWaitOutcome::TimedOut {
                        workflow_run_id: watch.run.workflow_run_id,
                        state,
                    });
                }
                at.saturating_duration_since(now).min(slice)
            }
        };
        wait_for_wake(subscription, wait_for).await;
    }
}

/// Waits for one wake event or the end of the slice. A stopped listener ends the
/// subscription: the wait reads at each slice from then on.
async fn wait_for_wake(subscription: &mut Option<WakeSubscription>, wait_for: Duration) {
    let Some(active) = subscription.as_mut() else {
        tokio::time::sleep(wait_for).await;
        return;
    };
    tokio::select! {
        event = active.recv() => match event {
            WakeEvent::Notified | WakeEvent::Gap => {}
            WakeEvent::Stopped => *subscription = None,
        },
        () = tokio::time::sleep(wait_for) => {}
    }
}

/// One read of the run, as the fact of the wait.
async fn read_once(watch: &Watch<'_>) -> Result<Read, ChangeWaitError> {
    match &watch.fact {
        WatchedKind::State => read_state_once(watch).await,
        WatchedKind::PublishedValue {
            value_name,
            value_name_id,
        } => read_published_once(watch, value_name, *value_name_id).await,
    }
}

async fn read_state_once(watch: &Watch<'_>) -> Result<Read, ChangeWaitError> {
    let id = watch.run.workflow_run_id;
    let class = watch.run.retention_class_id;
    let deadline = watch.pool.caller_work_deadline();
    let mut conn = checkout_batch(watch.pool, &CHANGE_WAIT_CHECKOUT, deadline).await?;
    let classes = load_retention_classes_on(&mut conn, watch.log, &[class], deadline).await?;
    let Some(&meta) = classes.get(&class) else {
        return Err(ChangeWaitError::ReadContract {
            workflow_run_id: id,
            reason: format!("retention_class_id {class} is not registered"),
        });
    };
    let leaf = retention_leaf_name("horsies_workflow_runs", id, class, meta)?;
    let sql = format!(
        "SELECT state, state_change_seq FROM horsies.{leaf} WHERE id = $1 AND retention_class_id = $2"
    );
    let rows = query_unnamed_on(
        &mut conn,
        watch.log,
        READ_STATE,
        &sql,
        &[ParameterType::Uuid, ParameterType::Int2],
        &[&id, &class],
        deadline,
    )
    .await;
    let rows = match rows {
        Ok(rows) => rows,
        Err(failure) if crate::broker::claims::is_undefined_table(&failure) => {
            return absent_now(watch).await;
        }
        Err(failure) => return Err(BrokerError::from(failure).into()),
    };
    let Some(row) = first_row(rows) else {
        return absent_now(watch).await;
    };
    let state_code: i16 = column_of(&row, "state").map_err(BrokerError::from)?;
    let stored: i32 = column_of(&row, "state_change_seq").map_err(BrokerError::from)?;
    let state = WorkflowRunState::from_db_code(state_code).ok_or_else(|| {
        ChangeWaitError::ReadContract {
            workflow_run_id: id,
            reason: format!("unknown workflow run state {state_code}"),
        }
    })?;
    if stored > watch.seen.to_pass() {
        return Ok(Read::Answer(ChangeWaitOutcome::StateChanged {
            state,
            token: ChangeToken::of_state_change_seq(id, stored),
            skipped: watch.seen.skipped_before(stored),
        }));
    }
    Ok(Read::Pending(state.state_code()))
}

fn column_of<'r, T: tokio_postgres::types::FromSql<'r>>(
    row: &'r crate::db::Row,
    name: &'static str,
) -> Result<T, crate::broker::core_rows::RowDecodeError> {
    row.try_get(name)
        .map_err(|cause| crate::broker::core_rows::RowDecodeError::Column {
            statement: READ_STATE,
            column: name,
            cause,
        })
}

/// The answer of a wait whose run is gone at a read: the absence, classified.
async fn absent_now(watch: &Watch<'_>) -> Result<Read, ChangeWaitError> {
    let id = watch.run.workflow_run_id;
    match locate_workflow_run(watch.pool, watch.log, id).await? {
        WorkflowReadOutcome::Absent(reason) => Ok(Read::Answer(ChangeWaitOutcome::Absent {
            workflow_run_id: id,
            reason,
        })),
        WorkflowReadOutcome::Found(_) => Err(ChangeWaitError::ReadContract {
            workflow_run_id: id,
            reason: "the run was found at the start of the wait and is not readable now".to_owned(),
        }),
    }
}

async fn read_published_once(
    watch: &Watch<'_>,
    value_name: &str,
    value_name_id: i32,
) -> Result<Read, ChangeWaitError> {
    let id = watch.run.workflow_run_id;
    let outcome = read_workflow_published_snapshot(
        watch.pool,
        watch.log,
        watch.run,
        value_name,
        watch.seen.to_pass(),
        watch.codec,
    )
    .await?;
    let snapshot = match outcome {
        WorkflowPublishedSnapshotOutcome::Read(snapshot) => snapshot,
        WorkflowPublishedSnapshotOutcome::RunNotFound
        | WorkflowPublishedSnapshotOutcome::MissingLeaf { .. } => return absent_now(watch).await,
    };
    match snapshot.published {
        RunPublishedValue::Past(found) => Ok(Read::Answer(ChangeWaitOutcome::PublishedValue {
            token: ChangeToken::of_published(id, value_name_id, found.publish_count),
            skipped: watch.seen.skipped_before(found.publish_count),
            value: found.value,
        })),
        RunPublishedValue::ValueNameNotDeclared => Err(ChangeWaitError::ValueNameNotDeclared {
            workflow_run_id: id,
            value_name: value_name.to_owned(),
        }),
        RunPublishedValue::NotPublishedYet | RunPublishedValue::NotNewerThanToken { .. } => {
            let state = snapshot.state.state_code();
            if state.is_terminal() {
                return Ok(Read::Answer(ChangeWaitOutcome::EndedWithoutNewPublish {
                    workflow_run_id: id,
                    state,
                }));
            }
            Ok(Read::Pending(state))
        }
    }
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

#[cfg(test)]
mod pure_tests {
    use super::*;

    #[test]
    fn a_token_round_trips_through_its_bytes_for_each_kind() {
        let run = Uuid::from_u128(0x0123_4567_89ab_7def_8123_4567_89ab_cdef);
        let state = ChangeToken::of_state_change_seq(run, 4);
        assert_eq!(ChangeToken::from_bytes(&state.to_bytes()), Ok(state));
        let published = ChangeToken::of_published(run, 9, 7);
        assert_eq!(
            ChangeToken::from_bytes(&published.to_bytes()),
            Ok(published)
        );
    }

    #[test]
    fn bytes_of_the_wrong_length_kind_count_or_value_are_refused_each_by_its_own_variant() {
        let run = Uuid::from_u128(1);
        let mut good = ChangeToken::of_published(run, 2, 3).to_bytes();
        assert_eq!(
            ChangeToken::from_bytes(&good[..20]),
            Err(ChangeTokenRefused::WrongLength { actual: 20 })
        );
        good[16] = 9;
        assert_eq!(
            ChangeToken::from_bytes(&good),
            Err(ChangeTokenRefused::UnknownKind { kind: 9 })
        );
        let mut zero = ChangeToken::of_published(run, 2, 3).to_bytes();
        zero[17..21].copy_from_slice(&0_i32.to_be_bytes());
        assert_eq!(
            ChangeToken::from_bytes(&zero),
            Err(ChangeTokenRefused::CountBelowOne { count: 0 })
        );
        let mut state = ChangeToken::of_state_change_seq(run, 3).to_bytes();
        state[21..].copy_from_slice(&5_i32.to_be_bytes());
        assert_eq!(
            ChangeToken::from_bytes(&state),
            Err(ChangeTokenRefused::StateTokenNamesAValue { value_name_id: 5 })
        );
        let mut nameless = ChangeToken::of_published(run, 2, 3).to_bytes();
        nameless[21..].copy_from_slice(&0_i32.to_be_bytes());
        assert_eq!(
            ChangeToken::from_bytes(&nameless),
            Err(ChangeTokenRefused::PublishedTokenNamesNoValue { value_name_id: 0 })
        );
    }

    #[test]
    fn skipped_is_the_stored_count_less_the_token_less_one() {
        assert_eq!(SeenCount::NotSeenYet.skipped_before(5), 0);
        assert_eq!(SeenCount::Seen(2).skipped_before(3), 0);
        assert_eq!(SeenCount::Seen(2).skipped_before(6), 3);
    }
}
