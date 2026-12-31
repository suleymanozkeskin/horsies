//! Signal or start by key: signal the open run of a key, or start a run with the
//! key and the signal, in one transaction.
//!
//! 1. Read the key row with no lock: the run R that it names, or none.
//! 2. Take every lock that comes before a key row: X(R) when step 1 found R;
//!    then, when the row lets the call start, the locks of the start (its root
//!    start id, id range and limit key locks and its route priority row).
//! 3. Lock the key row; when it does not say what step 1 read (another run, or
//!    an end of R that lets the call start), roll back and try again, at most
//!    `SIGNAL_OR_START_TRIES` times.
//! 4. Act by the key's run: signal the open run, refuse an ending run or an ended
//!    run inside its window, else start the run with the key and the signal. A
//!    refused run that holds a signal with the dedup key of the call gives the
//!    answer of that signal: the same call again is a duplicate for as long as
//!    the key refuses a new start.
//!
//! A call that is made again after a lost reply first finds what its earlier
//! copy wrote, before the key's run decides: its signal in the new run, then its
//! signal in the open run that the copy signaled ([`SignaledRun`]), and, under
//! X(R), its signal in R. The key's run says nothing about that copy: it can be
//! ending or ended, or the key can name a later run.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::{Arc, Mutex, PoisonError};

use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::broker::contract_breach::ContractBreach;
use crate::broker::core_rows::{
    checkout_batch, column, first_row, query_in, roll_back, StatementLog,
};
use crate::broker::error::BrokerError;
use crate::broker::pools::OpenPools;
use crate::broker::repeat::{end_of_start, wait_for_open_start_on, EndOfRepeat};
use crate::broker::workflow_reads::WorkflowRunLocation;
use crate::workflow_engine::signals::apply::{
    apply_signal_locked_in_tx, apply_signal_with_target_in_tx, probe_dedup_row,
    wait_for_replication, LockedSignalTarget, SignalApplyOutcome,
};
use crate::workflow_engine::signals::target_run::{
    locate_run_with_leaves_in_tx, lock_run_exclusive_in, read_target_run_facts_in,
    workflow_run_leaves_in, RunRowLock, WorkflowRunLeaves,
};
use crate::workflow_engine::signals::{
    classify_found_signal_at, commit_signal_tx, poke_notices, prepare_signal, PreparedSignal,
    SentSignalRef, SignalDedup, SignalDelivery, SignalMatchKey, SignalRefusal, SignalSendAnswer,
    SignalSendError, SignalSendRequest, SignalSender, SignalValidationError,
};
use crate::workflow_engine::start::PreparedWorkflowStart;
use crate::workflow_engine::start_statement::{
    apply_locked_start_items_on_tx, lock_start_items_on_tx, LockedStarts, StartLimitDisposition,
    StartLineage, StartMode, StartWorkflowError, StartWorkflowItemOutcome,
};
use perennial_core_db::db::{
    CorePool, IsolationLevel, ParameterType, PooledConnection, Transaction, TypedStatement,
    WorkDeadline,
};
use perennial_core_model::catalog::WorkflowRunState;
use perennial_core_model::compiled_once::compiled_once;
use perennial_core_model::core::defaults::SIGNAL_OR_START_TRIES;
use perennial_core_model::core::value_codec::ValueCodec;

static READ_KEY_ROW: TypedStatement = TypedStatement::new(
    "signal_or_start_read_key_row",
    "SELECT subject_id, state, \
            CASE WHEN expires_at IS NOT NULL AND isfinite(expires_at) THEN expires_at END \
                AS expires_at, \
            (state = 1 OR (state = 2 AND expires_at IS NOT NULL \
                           AND perennial.perennial_clock_timestamp() < expires_at)) AS still_active \
     FROM perennial.perennial_idempotency_keys WHERE key_digest = $1 AND subject_kind = 2",
    &[ParameterType::Uuid],
);

static LOCK_KEY_ROW: TypedStatement = TypedStatement::new(
    "signal_or_start_lock_key_row",
    "SELECT subject_id, state, \
            CASE WHEN expires_at IS NOT NULL AND isfinite(expires_at) THEN expires_at END \
                AS expires_at, \
            (state = 1 OR (state = 2 AND expires_at IS NOT NULL \
                           AND perennial.perennial_clock_timestamp() < expires_at)) AS still_active \
     FROM perennial.perennial_idempotency_keys WHERE key_digest = $1 AND subject_kind = 2 FOR UPDATE",
    &[ParameterType::Uuid],
);

/// One signal-or-start call, as the caller gives it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SignalOrStartRequest {
    /// The keyed start (its `once` names the key). Its run id is the request id of the call.
    pub start: PreparedWorkflowStart,
    pub signal_name: String,
    /// The plain canonical signal payload.
    pub payload: Vec<u8>,
    pub match_key: SignalMatchKey,
    pub dedup: SignalDedup,
}

/// The answer of signal-or-start.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SignalOrStartAnswer {
    /// A new run started with the key, and the signal waits in its inbox.
    /// `delivery` and `buffered`: the send path's answer for the new run.
    StartedWithSignal {
        workflow_run_id: Uuid,
        signal_seq: i64,
        delivery: SignalDelivery,
        buffered: u32,
        limit: StartLimitDisposition,
        /// The signal as a reply wait names it: the new run with its
        /// retention class, and the identity of the signal in it.
        sent: SentSignalRef,
    },
    /// An earlier copy of this call, with the same ids, started the run with the
    /// key and the signal. This copy found the signal and wrote nothing. The run
    /// can have ended since.
    StartedByEarlierCopy {
        workflow_run_id: Uuid,
        signal_seq: i64,
        delivery: SignalDelivery,
        /// The count that the first answer gave; none when it was not buffered.
        buffered: Option<u32>,
        sent: SentSignalRef,
    },
    /// The key's open run took the signal by the send path, and this call
    /// started no run. With the signal answer `AlreadyApplied` or `Duplicate`
    /// the run took it at an earlier call and can have ended since.
    SignaledOpenRun {
        workflow_run_id: Uuid,
        /// The retention class of the open run (it names the run's leaves).
        retention_class_id: i16,
        signal: SignalSendAnswer,
    },
}

impl SignalOrStartAnswer {
    /// The answer of a call whose signal the run at `location` took, now or at
    /// an earlier copy of the call. The request id of the signal is the id of
    /// the new run, so a copy that finds its own signal in the run with that id
    /// finds the run that an earlier copy started. Pure.
    fn of_signal_in_run(
        signal: &PreparedSignal,
        location: WorkflowRunLocation,
        answer: SignalSendAnswer,
    ) -> Self {
        match answer {
            SignalSendAnswer::AlreadyApplied {
                signal_seq,
                delivery,
                buffered,
                sent,
            } if location.workflow_run_id == signal.request_id => Self::StartedByEarlierCopy {
                workflow_run_id: location.workflow_run_id,
                signal_seq,
                delivery,
                buffered,
                sent,
            },
            SignalSendAnswer::Accepted { .. }
            | SignalSendAnswer::AlreadyApplied { .. }
            | SignalSendAnswer::Duplicate { .. } => Self::SignaledOpenRun {
                workflow_run_id: location.workflow_run_id,
                retention_class_id: location.retention_class_id,
                signal: answer,
            },
        }
    }
}

/// A signal-or-start that the key's run refuses; nothing is written.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum SignalOrStartRefusal {
    /// The key's run is ending; after it ends, a call with a window of 0 starts a new run.
    KeyRunEnding { workflow_run_id: Uuid },
    /// The key's run ended and its key window has not passed.
    KeyRunEndedInsideWindow {
        workflow_run_id: Uuid,
        window_ends_at: Option<DateTime<Utc>>,
    },
    /// The run that the signal was for (the key's open run, or the new run)
    /// refused it.
    Signal {
        workflow_run_id: Uuid,
        refusal: SignalRefusal,
    },
}

/// Why signal-or-start did not answer.
#[derive(Debug, thiserror::Error)]
pub enum SignalOrStartError {
    #[error("signal or start refused: {0:?}")]
    Refused(SignalOrStartRefusal),
    #[error("signal or start needs a keyed start (Once)")]
    KeyRequired,
    #[error(transparent)]
    Validation(#[from] SignalValidationError),
    #[error("the key moved during the call {tries} times")]
    KeyMovedDuringCall { tries: u32 },
    #[error(transparent)]
    Start(StartWorkflowError),
    #[error(transparent)]
    Signal(SignalSendError),
    #[error("the key names run {workflow_run_id}, which has no row")]
    KeyRunHasNoRow { workflow_run_id: Uuid },
    #[error(transparent)]
    Broker(#[from] BrokerError),
}

impl From<perennial_core_db::db::row_decode::RowDecodeError> for SignalOrStartError {
    fn from(error: perennial_core_db::db::row_decode::RowDecodeError) -> Self {
        Self::Broker(BrokerError::from(error))
    }
}

impl From<perennial_core_db::db::StatementFailure> for SignalOrStartError {
    fn from(failure: perennial_core_db::db::StatementFailure) -> Self {
        Self::Broker(BrokerError::from(failure))
    }
}

impl From<ContractBreach> for SignalOrStartError {
    fn from(breach: ContractBreach) -> Self {
        Self::Broker(BrokerError::from(breach))
    }
}

/// The open run that a copy of one call signaled. The copies of the call share
/// it in the memory of the process, because no stored fact leads from the key to
/// that run when the key names a later run.
///
/// It is no part of the request: it does not count when two calls are compared.
#[derive(Debug, Clone, Default)]
struct SignaledRun(Arc<Mutex<NotedRun>>);

/// What the copies of a call noted.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
enum NotedRun {
    /// No copy signaled an open run.
    #[default]
    NoRun,
    /// The last copy that wrote its signal wrote it to this run. The reply of
    /// its commit can be lost, so the signal can be there or not.
    Signaled(WorkflowRunLocation),
}

impl PartialEq for SignaledRun {
    fn eq(&self, _other: &Self) -> bool {
        true
    }
}

impl Eq for SignaledRun {}

impl SignaledRun {
    /// Notes the run of the answer of a copy that is about to commit: after the
    /// commit the answer can be lost. A copy that starts the new run of the call
    /// notes nothing: each repeat looks in that run.
    fn note(&self, answer: &SignalOrStartAnswer) {
        match answer {
            SignalOrStartAnswer::SignaledOpenRun {
                workflow_run_id,
                retention_class_id,
                ..
            } => {
                let run = WorkflowRunLocation {
                    workflow_run_id: *workflow_run_id,
                    retention_class_id: *retention_class_id,
                };
                *self.0.lock().unwrap_or_else(PoisonError::into_inner) = NotedRun::Signaled(run);
            }
            SignalOrStartAnswer::StartedWithSignal { .. }
            | SignalOrStartAnswer::StartedByEarlierCopy { .. } => {}
        }
    }

    fn noted(&self) -> NotedRun {
        *self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// A validated signal-or-start call. A clone is another copy of the same call.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PreparedSignalOrStart {
    pub start: PreparedWorkflowStart,
    pub key_digest: Uuid,
    /// The signal, aimed at the new run; a call that meets an open run re-aims it.
    pub signal: PreparedSignal,
    /// How the new run's id is admitted: a caller's direct call checks it
    /// against the clock skew bound; an id that a durable run minted at its
    /// frontier, or that a held call carried to the relay, by its range alone.
    pub(crate) start_mode: StartMode,
    signaled: SignaledRun,
}

impl PreparedSignalOrStart {
    pub fn new_run_id(&self) -> Uuid {
        self.start.workflow_run_id
    }
}

/// Validates a call: a keyed start and a valid signal. The signal's request id
/// is the new run's id. Pure.
pub fn prepare_signal_or_start(
    request: SignalOrStartRequest,
    sender: SignalSender,
) -> Result<PreparedSignalOrStart, SignalOrStartError> {
    let Some(once) = &request.start.once else {
        return Err(SignalOrStartError::KeyRequired);
    };
    let key_digest = once.key_digest;
    let new_run = WorkflowRunLocation {
        workflow_run_id: request.start.workflow_run_id,
        retention_class_id: request.start.retention_class_id,
    };
    let signal = prepare_signal(
        SignalSendRequest {
            target: new_run,
            expected: crate::workflow_engine::expected_run::ExpectedWorkflowRun::named(
                request.start.workflow_name.clone(),
            ),
            signal_name: request.signal_name,
            payload: request.payload,
            match_key: request.match_key,
            dedup: request.dedup,
            request_id: request.start.workflow_run_id,
        },
        sender,
    )?;
    Ok(PreparedSignalOrStart {
        start: request.start,
        key_digest,
        signal,
        start_mode: start_mode_of(sender),
        signaled: SignaledRun::default(),
    })
}

/// The call of a held signal-or-start, as the relay applies it: the decoded
/// keyed start and its signal (aimed at the new run). The new run's id was
/// minted at the call, so the relay admits it by its range alone. A start
/// with no key is [`SignalOrStartError::KeyRequired`]. Pure.
pub fn prepare_held_signal_or_start(
    start: PreparedWorkflowStart,
    signal: PreparedSignal,
) -> Result<PreparedSignalOrStart, SignalOrStartError> {
    let Some(once) = &start.once else {
        return Err(SignalOrStartError::KeyRequired);
    };
    Ok(PreparedSignalOrStart {
        key_digest: once.key_digest,
        start,
        signal,
        start_mode: StartMode::Repeat,
        signaled: SignaledRun::default(),
    })
}

/// Signals the open run of the key, or starts a run with the key and the signal.
pub async fn signal_or_start(
    pool: &CorePool,
    log: StatementLog,
    notice_pump: Option<&Arc<OpenPools>>,
    codec: Option<&dyn ValueCodec>,
    prepared: &PreparedSignalOrStart,
) -> Result<SignalOrStartAnswer, SignalOrStartError> {
    run_tries(
        pool,
        log,
        notice_pump,
        codec,
        prepared,
        EarlierCopy::NoneRan,
    )
    .await
}

/// Makes a call again after a copy of it, with the same ids, lost its reply:
/// answers what that copy wrote, or signals or starts now when it wrote
/// nothing.
///
/// Limit: the run that a copy signaled is known here when `prepared` is that
/// copy or a clone of it. A copy of another process is found only while the key
/// names its run. After the run ended and the key moved to a later run, no
/// stored fact names it, and the call acts on the later run.
pub async fn signal_or_start_again(
    pool: &CorePool,
    log: StatementLog,
    notice_pump: Option<&Arc<OpenPools>>,
    codec: Option<&dyn ValueCodec>,
    prepared: &PreparedSignalOrStart,
) -> Result<SignalOrStartAnswer, SignalOrStartError> {
    run_tries(
        pool,
        log,
        notice_pump,
        codec,
        prepared,
        EarlierCopy::MayHaveCommitted,
    )
    .await
}

/// Whether an earlier copy of the call, with the same ids, can have committed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum EarlierCopy {
    /// The ids of the call are new.
    NoneRan,
    /// A copy ran and lost its reply.
    MayHaveCommitted,
}

/// Runs the call in one transaction a try until the key stays the same during
/// a try, at most `SIGNAL_OR_START_TRIES` times, and commits what it wrote.
async fn run_tries(
    pool: &CorePool,
    log: StatementLog,
    notice_pump: Option<&Arc<OpenPools>>,
    codec: Option<&dyn ValueCodec>,
    prepared: &PreparedSignalOrStart,
    earlier: EarlierCopy,
) -> Result<SignalOrStartAnswer, SignalOrStartError> {
    let deadline = pool.caller_work_deadline();
    for _try in 0..SIGNAL_OR_START_TRIES {
        let mut conn = checkout_batch(pool, &READ_KEY_ROW, deadline).await?;
        let mut tx = conn
            .begin_owing_permit_returns(IsolationLevel::ReadCommitted, deadline)
            .await
            .map_err(BrokerError::from)?;
        let attempt = match earlier {
            EarlierCopy::NoneRan => {
                signal_or_start_in_tx(&mut tx, log, codec, prepared, deadline).await
            }
            EarlierCopy::MayHaveCommitted => {
                signal_or_start_again_in_tx(&mut tx, log, codec, prepared, deadline).await
            }
        };
        let attempt = match attempt {
            Ok(attempt) => attempt,
            Err(SignalOrStartError::Start(error))
                if earlier == EarlierCopy::MayHaveCommitted
                    && end_of_start(&error) != EndOfRepeat::SaysNothing =>
            {
                roll_back(tx, deadline).await?;
                if let Some(answer) =
                    wait_and_probe_started_copy(&mut conn, log, prepared, deadline).await?
                {
                    wait_for_replication(&mut conn, log, deadline).await?;
                    return Ok(answer);
                }
                return Err(SignalOrStartError::Start(error));
            }
            Err(error) => return Err(error),
        };
        match attempt {
            SignalOrStartTry::Written(answer) => {
                prepared.signaled.note(&answer);
                commit_signal_tx(tx, deadline)
                    .await
                    .map_err(SignalOrStartError::Signal)?;
                poke_notices(notice_pump);
                return Ok(answer);
            }
            SignalOrStartTry::NothingWritten(answer) => {
                roll_back(tx, deadline).await?;
                wait_for_replication(&mut conn, log, deadline).await?;
                return answer.map_err(SignalOrStartError::Refused);
            }
            SignalOrStartTry::KeyMoved => roll_back(tx, deadline).await?,
        }
    }
    Err(SignalOrStartError::KeyMovedDuringCall {
        tries: SIGNAL_OR_START_TRIES,
    })
}

/// Waits until no copy of the call holds the root start lock of its new run,
/// then looks for the call's signal in that run in a fresh snapshot.
async fn wait_and_probe_started_copy(
    conn: &mut PooledConnection,
    log: StatementLog,
    prepared: &PreparedSignalOrStart,
    deadline: WorkDeadline,
) -> Result<Option<SignalOrStartAnswer>, SignalOrStartError> {
    wait_for_open_start_on(conn, log, prepared.start.workflow_run_id, deadline).await?;
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .map_err(BrokerError::from)?;
    let found = own_signal_in_run(&mut tx, log, prepared, prepared.signal.target, deadline).await;
    roll_back(tx, deadline).await?;
    found
}

/// What one try of signal-or-start did.
#[derive(Debug)]
pub enum SignalOrStartTry {
    /// Rows were written: commit.
    Written(SignalOrStartAnswer),
    /// The call writes nothing: roll the try back, then give this answer. A
    /// refusal that came after the first rows of a start leaves them in the
    /// transaction, so a caller that commits work of its own opens a savepoint
    /// before the try and rolls back to it.
    NothingWritten(Result<SignalOrStartAnswer, SignalOrStartRefusal>),
    /// The key row says something else than its unlocked read: roll back and
    /// try again.
    KeyMoved,
}

/// What the key row says about the key's run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KeyRow {
    NoRow,
    OpenRun {
        run: Uuid,
    },
    EndedInsideWindow {
        run: Uuid,
        window_ends_at: Option<DateTime<Utc>>,
    },
    EndedWindowPassed {
        run: Uuid,
    },
}

impl KeyRow {
    /// The run that the row names.
    pub const fn run(self) -> Option<Uuid> {
        match self {
            Self::NoRow => None,
            Self::OpenRun { run }
            | Self::EndedInsideWindow { run, .. }
            | Self::EndedWindowPassed { run } => Some(run),
        }
    }
}

/// One try of signal-or-start in the caller's transaction.
pub async fn signal_or_start_in_tx(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    codec: Option<&dyn ValueCodec>,
    prepared: &PreparedSignalOrStart,
    deadline: WorkDeadline,
) -> Result<SignalOrStartTry, SignalOrStartError> {
    let read = read_key_unlocked_in(tx, log, prepared.key_digest, deadline).await?;
    if let Some(run) = read.run() {
        lock_run_exclusive_in(tx, log, run, deadline).await?;
    }
    signal_or_start_by_read_in_tx(tx, log, codec, prepared, read, deadline).await
}

/// One try of a call whose earlier copy can have committed: the answer of that
/// copy, or a try of the call.
///
/// The probes of the new run and of a noted run come after the read of the key:
/// a copy locks the key row until its end, so when the key names a later run,
/// the copy that wrote to one of these runs ended before that read. A copy that
/// still commits holds X(R), or the root start id lock of the new run. The try
/// waits for that lock, and then finds the signal of the copy in R, or a key row
/// that changed, or the id of the new run in use. The last two run the try
/// again.
async fn signal_or_start_again_in_tx(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    codec: Option<&dyn ValueCodec>,
    prepared: &PreparedSignalOrStart,
    deadline: WorkDeadline,
) -> Result<SignalOrStartTry, SignalOrStartError> {
    let read = read_key_unlocked_in(tx, log, prepared.key_digest, deadline).await?;
    let new_run = prepared.signal.target;
    let noted_run = match prepared.signaled.noted() {
        NotedRun::NoRun => None,
        NotedRun::Signaled(run) => Some(run),
    };
    for run in std::iter::once(new_run).chain(noted_run) {
        if let Some(answer) = own_signal_in_run(tx, log, prepared, run, deadline).await? {
            return Ok(SignalOrStartTry::NothingWritten(Ok(answer)));
        }
    }
    if let Some(run) = read.run() {
        lock_run_exclusive_in(tx, log, run, deadline).await?;
        if let Some((location, leaves)) =
            locate_run_with_leaves_in_tx(tx, log, run, deadline).await?
        {
            if let Some(answer) =
                own_signal_in_run_with_leaves(tx, log, prepared, location, &leaves, deadline)
                    .await?
            {
                return Ok(SignalOrStartTry::NothingWritten(Ok(answer)));
            }
        }
    }
    match signal_or_start_by_read_with_mode_in_tx(
        tx,
        log,
        codec,
        prepared,
        (read, StartMode::Repeat),
        deadline,
    )
    .await
    {
        Err(SignalOrStartError::Start(StartWorkflowError::WorkflowRunIdConflict { .. })) => {
            Ok(SignalOrStartTry::KeyMoved)
        }
        tried => tried,
    }
}

/// The answer of this call's own signal in the run at `location`, whatever
/// the state of the run: the signal row with the request id of the call, which
/// an earlier copy wrote. `None`: the run holds no such row, or retention
/// dropped the run. Reads only.
async fn own_signal_in_run(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    prepared: &PreparedSignalOrStart,
    location: WorkflowRunLocation,
    deadline: WorkDeadline,
) -> Result<Option<SignalOrStartAnswer>, SignalOrStartError> {
    let Some(leaves) = workflow_run_leaves_in(tx, log, location, deadline).await? else {
        return Ok(None);
    };
    own_signal_in_run_with_leaves(tx, log, prepared, location, &leaves, deadline).await
}

async fn own_signal_in_run_with_leaves(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    prepared: &PreparedSignalOrStart,
    location: WorkflowRunLocation,
    leaves: &WorkflowRunLeaves,
    deadline: WorkDeadline,
) -> Result<Option<SignalOrStartAnswer>, SignalOrStartError> {
    let found = probe_dedup_row(tx, log, leaves, location, &prepared.signal, deadline)
        .await
        .map_err(SignalOrStartError::Signal)?;
    let Some(stored) = found else {
        return Ok(None);
    };
    match classify_found_signal_at(&prepared.signal, location, &stored, None) {
        Ok(applied @ SignalSendAnswer::AlreadyApplied { .. }) => Ok(Some(
            SignalOrStartAnswer::of_signal_in_run(&prepared.signal, location, applied),
        )),
        // The row of another request with the same dedup key.
        Ok(SignalSendAnswer::Accepted { .. } | SignalSendAnswer::Duplicate { .. }) | Err(_) => {
            Ok(None)
        }
    }
}

/// The locks that a try holds beside X(R) when it locks the key row, by what
/// the unlocked read of the row said.
enum StartLocks<'start> {
    /// The key's run is open or inside its window: the call does not start.
    NotTaken,
    /// The call can start its run.
    Held(LockedStarts<'start>),
}

/// The steps 2 to 4 of a try whose caller read the key row with no lock
/// (`read`) and holds X(R) of the run that the row named then.
pub async fn signal_or_start_by_read_in_tx(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    codec: Option<&dyn ValueCodec>,
    prepared: &PreparedSignalOrStart,
    read: KeyRow,
    deadline: WorkDeadline,
) -> Result<SignalOrStartTry, SignalOrStartError> {
    signal_or_start_by_read_with_mode_in_tx(
        tx,
        log,
        codec,
        prepared,
        (read, prepared.start_mode),
        deadline,
    )
    .await
}

/// As [`signal_or_start_by_read_in_tx`], with an explicit `start_mode` so a
/// repeat overrides [`StartMode::Fresh`] without cloning `prepared`.
async fn signal_or_start_by_read_with_mode_in_tx(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    codec: Option<&dyn ValueCodec>,
    prepared: &PreparedSignalOrStart,
    (read, start_mode): (KeyRow, StartMode),
    deadline: WorkDeadline,
) -> Result<SignalOrStartTry, SignalOrStartError> {
    let start_locks = match read {
        KeyRow::OpenRun { .. } | KeyRow::EndedInsideWindow { .. } => StartLocks::NotTaken,
        KeyRow::NoRow | KeyRow::EndedWindowPassed { .. } => {
            let starts = std::slice::from_ref(&prepared.start);
            lock_start_items_on_tx(tx, log, starts, start_mode, deadline)
                .await
                .map(StartLocks::Held)
                .map_err(SignalOrStartError::Start)?
        }
    };
    let locked = read_key_row(tx, log, &LOCK_KEY_ROW, prepared.key_digest, deadline).await?;
    if locked.run() != read.run() {
        return Ok(SignalOrStartTry::KeyMoved);
    }
    match (locked, start_locks) {
        (KeyRow::OpenRun { run }, _) => {
            signal_open_run(tx, log, codec, prepared, run, deadline).await
        }
        (
            KeyRow::EndedInsideWindow {
                run,
                window_ends_at,
            },
            _,
        ) => {
            let closed = SignalOrStartRefusal::KeyRunEndedInsideWindow {
                workflow_run_id: run,
                window_ends_at,
            };
            answer_of_closed_run(tx, log, codec, prepared, run, closed, deadline).await
        }
        (KeyRow::NoRow | KeyRow::EndedWindowPassed { .. }, StartLocks::Held(start)) => {
            start_with_signal(tx, log, codec, prepared, start, deadline).await
        }
        // The run ended, or its window passed, after the unlocked read: the
        // next try takes the locks of the start before it locks the key row.
        (KeyRow::NoRow | KeyRow::EndedWindowPassed { .. }, StartLocks::NotTaken) => {
            Ok(SignalOrStartTry::KeyMoved)
        }
    }
}

/// The key row, read with no lock. A frontier takes X(R) of the run that it
/// names among its other run locks, then calls
/// [`signal_or_start_by_read_in_tx`].
pub async fn read_key_unlocked_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    key_digest: Uuid,
    deadline: WorkDeadline,
) -> Result<KeyRow, SignalOrStartError> {
    read_key_row(tx, log, &READ_KEY_ROW, key_digest, deadline).await
}

#[compiled_once]
async fn read_key_row(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    statement: &TypedStatement,
    key_digest: Uuid,
    deadline: WorkDeadline,
) -> Result<KeyRow, SignalOrStartError> {
    let rows = query_in(
        tx,
        log,
        &statement.bind().value(&key_digest).finish(),
        deadline,
    )
    .await?;
    let Some(row) = first_row(rows) else {
        return Ok(KeyRow::NoRow);
    };
    let run: Uuid = column(&row, statement, "subject_id")?;
    let state: i16 = column(&row, statement, "state")?;
    let still_active: bool = column(&row, statement, "still_active")?;
    let window_ends_at: Option<DateTime<Utc>> = column(&row, statement, "expires_at")?;
    Ok(match (state, still_active) {
        (1, _) => KeyRow::OpenRun { run },
        (2, true) => KeyRow::EndedInsideWindow {
            run,
            window_ends_at,
        },
        (2, false) => KeyRow::EndedWindowPassed { run },
        (other, _) => {
            let key = format!("the idempotency key {key_digest}");
            return Err(ContractBreach::outside_its_set(key, "state", other).into());
        }
    })
}

/// The key's run is open (by its key row): the signal by the send path, or the
/// refusal of an ending run.
async fn signal_open_run(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    codec: Option<&dyn ValueCodec>,
    prepared: &PreparedSignalOrStart,
    run: Uuid,
    deadline: WorkDeadline,
) -> Result<SignalOrStartTry, SignalOrStartError> {
    let Some((location, leaves)) = locate_run_with_leaves_in_tx(tx, log, run, deadline).await?
    else {
        return Err(SignalOrStartError::KeyRunHasNoRow {
            workflow_run_id: run,
        });
    };
    let facts =
        read_target_run_facts_in(tx, log, &leaves, location, RunRowLock::NoRowLock, deadline)
            .await?
            .ok_or(SignalOrStartError::KeyRunHasNoRow {
                workflow_run_id: run,
            })?;
    let target = LockedSignalTarget {
        location,
        leaves: &leaves,
        facts: &facts,
    };
    match facts.state {
        WorkflowRunState::Ending | WorkflowRunState::QuarantinedWhileEnding => {
            let closed = SignalOrStartRefusal::KeyRunEnding {
                workflow_run_id: run,
            };
            return answer_of_closed_run_with_target(
                tx, log, codec, prepared, target, closed, deadline,
            )
            .await;
        }
        // An open run takes the signal; an ended run's key is in state 2, so the
        // send path's own state rule answers for the remaining states.
        WorkflowRunState::Active
        | WorkflowRunState::Paused
        | WorkflowRunState::Quarantined
        | WorkflowRunState::QuarantinedWhilePaused
        | WorkflowRunState::Completed
        | WorkflowRunState::Failed
        | WorkflowRunState::Cancelled
        | WorkflowRunState::Expired => {}
    }
    let outcome =
        apply_signal_with_target_in_tx(tx, log, codec, &prepared.signal, target, deadline)
            .await
            .map_err(SignalOrStartError::Signal)?;
    open_run_try(&prepared.signal, location, outcome)
}

/// The key's run `run` takes no new signal, and `closed` says why: the answer
/// of the signal in it that has the dedup key of the call, or `closed` when it
/// holds none. The caller holds X(R). Writes nothing.
async fn answer_of_closed_run(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    codec: Option<&dyn ValueCodec>,
    prepared: &PreparedSignalOrStart,
    run: Uuid,
    closed: SignalOrStartRefusal,
    deadline: WorkDeadline,
) -> Result<SignalOrStartTry, SignalOrStartError> {
    let Some((location, leaves)) = locate_run_with_leaves_in_tx(tx, log, run, deadline).await?
    else {
        return Ok(SignalOrStartTry::NothingWritten(Err(closed)));
    };
    let Some(facts) =
        read_target_run_facts_in(tx, log, &leaves, location, RunRowLock::NoRowLock, deadline)
            .await?
    else {
        return Ok(SignalOrStartTry::NothingWritten(Err(closed)));
    };
    let target = LockedSignalTarget {
        location,
        leaves: &leaves,
        facts: &facts,
    };
    answer_of_closed_run_with_target(tx, log, codec, prepared, target, closed, deadline).await
}

#[compiled_once]
async fn answer_of_closed_run_with_target(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    codec: Option<&dyn ValueCodec>,
    prepared: &PreparedSignalOrStart,
    target: LockedSignalTarget<'_>,
    closed: SignalOrStartRefusal,
    deadline: WorkDeadline,
) -> Result<SignalOrStartTry, SignalOrStartError> {
    let run = target.location.workflow_run_id;
    // The send path looks for the dedup key before the state of the run.
    let outcome =
        apply_signal_with_target_in_tx(tx, log, codec, &prepared.signal, target, deadline)
            .await
            .map_err(SignalOrStartError::Signal)?;
    match outcome {
        SignalApplyOutcome::DedupRowFound { .. } => {
            open_run_try(&prepared.signal, target.location, outcome)
        }
        SignalApplyOutcome::Refused(_) | SignalApplyOutcome::Absent(_) => {
            Ok(SignalOrStartTry::NothingWritten(Err(closed)))
        }
        SignalApplyOutcome::Written(_) => Err(ContractBreach::impossible(
            format!("workflow run {run}"),
            "it took a signal after it began to end",
        )
        .into()),
    }
}

/// The try of a signal to the key's open run at `location`, by the send
/// path's outcome. Pure.
fn open_run_try(
    signal: &PreparedSignal,
    location: WorkflowRunLocation,
    outcome: SignalApplyOutcome,
) -> Result<SignalOrStartTry, SignalOrStartError> {
    let run = location.workflow_run_id;
    let signaled = |answer| SignalOrStartAnswer::of_signal_in_run(signal, location, answer);
    let refused = |refusal| SignalOrStartRefusal::Signal {
        workflow_run_id: run,
        refusal,
    };
    Ok(match outcome {
        SignalApplyOutcome::Written(written) => {
            SignalOrStartTry::Written(signaled(SignalSendAnswer::Accepted {
                signal_seq: written.signal_seq,
                delivery: written.delivery,
                buffered: written.buffered,
                sent: signal.sent_ref_at(location),
            }))
        }
        SignalApplyOutcome::DedupRowFound {
            stored,
            signal_name_id,
        } => SignalOrStartTry::NothingWritten(
            classify_found_signal_at(signal, location, &stored, signal_name_id)
                .map(signaled)
                .map_err(refused),
        ),
        SignalApplyOutcome::Refused(refusal) => {
            SignalOrStartTry::NothingWritten(Err(refused(refusal)))
        }
        SignalApplyOutcome::Absent(_) => {
            return Err(SignalOrStartError::KeyRunHasNoRow {
                workflow_run_id: run,
            })
        }
    })
}

/// Who starts the run of a signal-or-start.
const fn start_lineage_of(sender: SignalSender) -> StartLineage {
    match sender {
        SignalSender::Caller => StartLineage::Caller,
        SignalSender::DurableRun {
            workflow_run_id,
            step_seq,
        } => StartLineage::StartedByDurableRun {
            started_by_workflow_run_id: workflow_run_id,
            started_by_step_seq: step_seq,
        },
        SignalSender::TaskRun { task_run_id } => StartLineage::StartedByTaskRun { task_run_id },
    }
}

/// How a direct call admits the new run's id: a caller's or task attempt's id
/// is checked against the clock skew bound; an id that a durable run minted at
/// its frontier is admitted by its range alone.
const fn start_mode_of(sender: SignalSender) -> StartMode {
    match sender {
        SignalSender::Caller | SignalSender::TaskRun { .. } => StartMode::Fresh,
        SignalSender::DurableRun { .. } => StartMode::Repeat,
    }
}

/// No open run holds the key: the keyed start, whose locks are held, then the
/// signal to the new run before its first wake-up. A start that meets a key
/// taken meanwhile is a moved key.
async fn start_with_signal(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    codec: Option<&dyn ValueCodec>,
    prepared: &PreparedSignalOrStart,
    start: LockedStarts<'_>,
    deadline: WorkDeadline,
) -> Result<SignalOrStartTry, SignalOrStartError> {
    let lineage = start_lineage_of(prepared.signal.sender);
    let applied = match apply_locked_start_items_on_tx(tx, log, start, lineage, deadline).await {
        Ok(applied) => applied,
        Err(StartWorkflowError::KeyConflict { .. }) => return Ok(SignalOrStartTry::KeyMoved),
        Err(other) => return Err(SignalOrStartError::Start(other)),
    };
    let limit = match applied.answer.items.first() {
        Some(StartWorkflowItemOutcome::Started { limit, .. }) => *limit,
        Some(StartWorkflowItemOutcome::Replayed { .. }) => return Ok(SignalOrStartTry::KeyMoved),
        None => {
            let start = format!(
                "the start of workflow run {}",
                prepared.start.workflow_run_id
            );
            return Err(ContractBreach::impossible(start, "it answered no item").into());
        }
    };
    let outcome = apply_signal_locked_in_tx(tx, log, codec, &prepared.signal, deadline)
        .await
        .map_err(SignalOrStartError::Signal)?;
    match outcome {
        SignalApplyOutcome::Written(written) => Ok(SignalOrStartTry::Written(
            SignalOrStartAnswer::StartedWithSignal {
                workflow_run_id: prepared.start.workflow_run_id,
                signal_seq: written.signal_seq,
                delivery: written.delivery,
                buffered: written.buffered,
                limit,
                sent: prepared.signal.sent_ref(),
            },
        )),
        // The new run is unknown to every other transaction, so its first
        // signal can only be written or refused for its own facts.
        SignalApplyOutcome::Refused(refusal) => Ok(SignalOrStartTry::NothingWritten(Err(
            SignalOrStartRefusal::Signal {
                workflow_run_id: prepared.start.workflow_run_id,
                refusal,
            },
        ))),
        SignalApplyOutcome::DedupRowFound { .. } | SignalApplyOutcome::Absent(_) => {
            Err(ContractBreach::impossible(
                format!("the new workflow run {}", prepared.start.workflow_run_id),
                "its first signal met a signal row or no run row in the transaction of its start",
            )
            .into())
        }
    }
}
