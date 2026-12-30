//! Replies to signals as the sender sees them: the reply fact of one sent
//! signal, read in one snapshot (the reply row, else the receiver's end and the
//! signal's consumption), and the caller's wait for it. A reply owes the notice
//! `run_reply` and the end of the receiver owes `run_done`: a wait with a
//! listener wakes at both and reads at once. A wait without one polls that read
//! with a bounded backoff until its bound.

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

use crate::broker::core_rows::{
    checkout_batch, first_row, query_unnamed_in, roll_back, StatementLog,
};
use crate::broker::error::BrokerError;
use crate::broker::good_reads::GoodReads;
use crate::broker::process_listener::{ProcessListener, RUN_DONE_CHANNEL, RUN_REPLY_CHANNEL};
use crate::broker::wait_wakes::{NextRead, Rereads, WaitPace};
use crate::broker::workflow_reads::{
    classify_absent_run_in, LeafPresence, WorkflowAbsenceReason, WorkflowRunLocation,
};
use crate::broker::workflow_waits::DEFAULT_WORKFLOW_WAIT_REPOLL_SLICE;
use crate::history::partitions::drop_order::leaves_in_drop_order;
use crate::workflow_engine::signals::target_run::{workflow_run_leaves_in, WorkflowRunLeaves};
use perennial_core_db::db::row_decode::RowDecodeError;
use perennial_core_db::db::{
    CorePool, IsolationLevel, ParameterType, Row, Transaction, TypedStatement, WorkDeadline,
};
use perennial_core_model::catalog::WorkflowRunState;
use perennial_core_model::core::value_codec::{
    decode_stored_bytes, CodecContext, CodecRole, CodecRoot, ValueCodec, ValueCodecError,
};

/// The first pause between two reads of a caller's reply wait.
const REPLY_POLL_FIRST_PAUSE: Duration = Duration::from_millis(10);
/// The longest pause between two reads of a caller's reply wait.
const REPLY_POLL_LONGEST_PAUSE: Duration = Duration::from_secs(1);

const READ_REPLY_FACT: &str = "signals_read_reply_fact";
const READ_REPLY_FACTS: &str = "signals_read_reply_facts_of_receiver";

static CHECKOUT_TAG: TypedStatement = TypedStatement::new(READ_REPLY_FACT, "SELECT 1", &[]);

/// A signal that a sender sent and can wait on for a reply: the receiving run
/// and the identity of the signal in it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct SentSignalRef {
    pub receiver: WorkflowRunLocation,
    pub dedup_digest: Uuid,
}

/// Why no reply can come.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum ReplyNotComingCause {
    /// The receiver ended before any wait took the signal.
    SignalNotConsumed,
    /// A wait took the signal, and the receiver ended with no reply.
    ConsumedWithNoReply,
}

/// A stored value that a read left in the database.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct LeftInDatabase {
    pub(crate) bytes: usize,
}

/// The reply state of one sent signal, from one snapshot. `Value` is what the read
/// took of the value of a reply: the stored value, or [`LeftInDatabase`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ReplyFact<Value> {
    /// The receiver replied: the stored reply value (its reply step's outcome)
    /// and the receiver's root, which the codec context of the value names.
    Replied {
        reply_step_seq: i32,
        stored_value: Value,
        receiver_root: Uuid,
    },
    /// The receiver ended with no reply.
    NotComing {
        cause: ReplyNotComingCause,
        receiver_end: WorkflowRunState,
    },
    /// The receiver is open and has not replied.
    NotYet { receiver_state: WorkflowRunState },
    /// The receiver holds no signal of this identity.
    SignalNotFound,
    /// The receiver's row or leaf is gone.
    ReceiverAbsent(WorkflowAbsenceReason),
}

/// Reads the reply fact of one sent signal in one statement. A receiver with no
/// row is classified by the id range that covers its id, in a second one.
pub(crate) async fn read_reply_fact_in_tx(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    sent: SentSignalRef,
    deadline: WorkDeadline,
) -> Result<ReplyFact<Vec<u8>>, BrokerError> {
    let Some(leaves) = workflow_run_leaves_in(tx, log, sent.receiver, deadline).await? else {
        let receiver = (
            sent.receiver.workflow_run_id,
            sent.receiver.retention_class_id,
        );
        let gone = LeafPresence::Missing;
        let reason = classify_absent_run_in(tx, log, receiver, gone, deadline).await?;
        return Ok(ReplyFact::ReceiverAbsent(reason));
    };
    let rows = query_unnamed_in(
        tx,
        log,
        READ_REPLY_FACT,
        &reply_fact_sql(&leaves),
        &[
            ParameterType::Uuid,
            ParameterType::Uuid,
            ParameterType::Int2,
        ],
        &[
            &sent.receiver.workflow_run_id,
            &sent.dedup_digest,
            &sent.receiver.retention_class_id,
        ],
        deadline,
    )
    .await?;
    let Some(row) = first_row(rows) else {
        let reason = absence_of_receiver_in(tx, log, sent.receiver, deadline).await?;
        return Ok(ReplyFact::ReceiverAbsent(reason));
    };
    let stored = |value: Vec<u8>| value;
    Ok(decode_reply_fact(&row, READ_REPLY_FACT, stored)?)
}

/// Why `receiver`, whose leaf exists, has no row in it: by the id range that covers
/// its id. The purge removes an ended run from a leaf that an open run pins, so the leaf
/// is there and the row is not. Reads only.
///
/// Errors: the statement failed.
async fn absence_of_receiver_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    receiver: WorkflowRunLocation,
    deadline: WorkDeadline,
) -> Result<WorkflowAbsenceReason, BrokerError> {
    let run = (receiver.workflow_run_id, receiver.retention_class_id);
    classify_absent_run_in(tx, log, run, LeafPresence::Present, deadline).await
}

fn reply_fact_sql(leaves: &WorkflowRunLeaves) -> String {
    // The unused WITH part takes the locks of the leaves in the order of their drop
    // (`leaves_in_drop_order`): without it the joins below take them in another order. The
    // scan `core/tests/leaf_lock_order.rs` accepts this statement because of it.
    format!(
        "{in_drop_order}\
         SELECT r.state, r.root_workflow_run_id, rep.step_seq AS reply_step, \
                o.envelope AS reply_value, \
                sg.signal_seq, sg.consumed_by_step_seq \
         FROM perennial.{runs} r \
         LEFT JOIN perennial.{signals} sg \
           ON sg.workflow_run_id = r.id AND sg.dedup_digest = $2 AND sg.retention_class_id = $3 \
         LEFT JOIN perennial.{replies} rep \
           ON rep.workflow_run_id = r.id AND rep.dedup_digest = $2 AND rep.retention_class_id = $3 \
         LEFT JOIN perennial.{outcomes} o \
           ON o.workflow_run_id = r.id AND o.step_seq = rep.step_seq AND o.retention_class_id = $3 \
         WHERE r.id = $1 AND r.retention_class_id = $3",
        in_drop_order = leaves_in_drop_order(&[
            ("perennial_workflow_runs", &leaves.run),
            ("perennial_workflow_run_step_outcomes", &leaves.outcomes),
            ("perennial_workflow_run_signals", &leaves.signals),
            ("perennial_workflow_run_signal_replies", &leaves.replies),
        ]),
        runs = leaves.run,
        signals = leaves.signals,
        replies = leaves.replies,
        outcomes = leaves.outcomes,
    )
}

/// Reads the reply facts of the signals `dedup_digests`, sent to `receiver` with the
/// tables `leaves`, in their order and in one statement. The values of the replies stay
/// in the database. A receiver with no row gives each signal the same answer, from a
/// second statement ([`absence_of_receiver_in`]).
///
/// Errors: a statement failed, or a row breaks its contract.
pub(crate) async fn read_reply_facts_in_tx(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    leaves: &WorkflowRunLeaves,
    receiver: WorkflowRunLocation,
    dedup_digests: &[Uuid],
    deadline: WorkDeadline,
) -> Result<Vec<ReplyFact<LeftInDatabase>>, BrokerError> {
    let rows = query_unnamed_in(
        tx,
        log,
        READ_REPLY_FACTS,
        &reply_facts_sql(leaves),
        &[
            ParameterType::Uuid,
            ParameterType::UuidArray,
            ParameterType::Int2,
        ],
        &[
            &receiver.workflow_run_id,
            &dedup_digests,
            &receiver.retention_class_id,
        ],
        deadline,
    )
    .await?;
    if rows.is_empty() {
        let reason = absence_of_receiver_in(tx, log, receiver, deadline).await?;
        return Ok(vec![ReplyFact::ReceiverAbsent(reason); dedup_digests.len()]);
    }
    if rows.len() != dedup_digests.len() {
        return Err(RowDecodeError::Shape {
            statement: READ_REPLY_FACTS,
            reason: format!(
                "{} rows for {} signals of one receiver",
                rows.len(),
                dedup_digests.len()
            ),
        }
        .into());
    }
    let left = |bytes: i32| LeftInDatabase {
        bytes: usize::try_from(bytes.unsigned_abs()).unwrap_or(usize::MAX),
    };
    let facts = rows
        .iter()
        .map(|row| decode_reply_fact(row, READ_REPLY_FACTS, left));
    Ok(facts.collect::<Result<Vec<_>, RowDecodeError>>()?)
}

/// The statement of [`read_reply_facts_in_tx`]: for each signal, one probe of an index of
/// each table. `OFFSET 0` keeps the planner from a join over all rows of the receiver.
fn reply_facts_sql(leaves: &WorkflowRunLeaves) -> String {
    // The unused WITH part takes the locks of the leaves in the order of their drop
    // (`leaves_in_drop_order`): without it the joins below take them in another order. The
    // scan `core/tests/leaf_lock_order.rs` accepts this statement because of it.
    format!(
        "{in_drop_order}\
         SELECT r.state, r.root_workflow_run_id, sg.signal_seq, sg.consumed_by_step_seq, \
                rep.step_seq AS reply_step, o.reply_bytes AS reply_value \
         FROM perennial.{runs} r \
         CROSS JOIN unnest($2::uuid[]) WITH ORDINALITY AS u(dedup_digest, place) \
         LEFT JOIN LATERAL ( \
             SELECT s.signal_seq, s.consumed_by_step_seq FROM perennial.{signals} s \
             WHERE s.workflow_run_id = $1 AND s.dedup_digest = u.dedup_digest \
               AND s.retention_class_id = $3 \
             OFFSET 0 \
         ) AS sg ON true \
         LEFT JOIN LATERAL ( \
             SELECT p.step_seq FROM perennial.{replies} p \
             WHERE p.workflow_run_id = $1 AND p.dedup_digest = u.dedup_digest \
               AND p.retention_class_id = $3 \
             OFFSET 0 \
         ) AS rep ON true \
         LEFT JOIN LATERAL ( \
             SELECT octet_length(e.envelope) AS reply_bytes FROM perennial.{outcomes} e \
             WHERE e.workflow_run_id = $1 AND e.step_seq = rep.step_seq \
               AND e.retention_class_id = $3 \
             OFFSET 0 \
         ) AS o ON true \
         WHERE r.id = $1 AND r.retention_class_id = $3 \
         ORDER BY u.place",
        in_drop_order = leaves_in_drop_order(&[
            ("perennial_workflow_runs", &leaves.run),
            ("perennial_workflow_run_step_outcomes", &leaves.outcomes),
            ("perennial_workflow_run_signals", &leaves.signals),
            ("perennial_workflow_run_signal_replies", &leaves.replies),
        ]),
        runs = leaves.run,
        signals = leaves.signals,
        replies = leaves.replies,
        outcomes = leaves.outcomes,
    )
}

/// The reply fact of `row`, a row of `statement`. `of_column` makes the value of a reply
/// from the column `reply_value`. Pure.
///
/// Errors: a column that does not decode, an unknown run state, or a reply step with no
/// outcome.
fn decode_reply_fact<'row, Column, Value>(
    row: &'row Row,
    statement: &'static str,
    of_column: impl FnOnce(Column) -> Value,
) -> Result<ReplyFact<Value>, RowDecodeError>
where
    Column: tokio_postgres::types::FromSql<'row>,
{
    let state_code: i16 = value(row, statement, "state")?;
    let state = WorkflowRunState::from_db_code(state_code).ok_or(RowDecodeError::Shape {
        statement,
        reason: format!("unknown workflow run state {state_code}"),
    })?;
    let signal_seq: Option<i64> = value(row, statement, "signal_seq")?;
    let reply_step: Option<i32> = value(row, statement, "reply_step")?;
    let consumed_by: Option<i32> = value(row, statement, "consumed_by_step_seq")?;
    if signal_seq.is_none() {
        return Ok(ReplyFact::SignalNotFound);
    }
    if let Some(reply_step_seq) = reply_step {
        let stored: Option<Column> = value(row, statement, "reply_value")?;
        let stored = stored.ok_or(RowDecodeError::Shape {
            statement,
            reason: format!("reply step {reply_step_seq} has no outcome row"),
        })?;
        return Ok(ReplyFact::Replied {
            reply_step_seq,
            stored_value: of_column(stored),
            receiver_root: value(row, statement, "root_workflow_run_id")?,
        });
    }
    Ok(match state {
        WorkflowRunState::Completed
        | WorkflowRunState::Failed
        | WorkflowRunState::Cancelled
        | WorkflowRunState::Expired => ReplyFact::NotComing {
            cause: match consumed_by {
                Some(_) => ReplyNotComingCause::ConsumedWithNoReply,
                None => ReplyNotComingCause::SignalNotConsumed,
            },
            receiver_end: state,
        },
        WorkflowRunState::Active
        | WorkflowRunState::Paused
        | WorkflowRunState::Quarantined
        | WorkflowRunState::Ending
        | WorkflowRunState::QuarantinedWhileEnding
        | WorkflowRunState::QuarantinedWhilePaused => ReplyFact::NotYet {
            receiver_state: state,
        },
    })
}

fn value<'row, T: tokio_postgres::types::FromSql<'row>>(
    row: &'row Row,
    statement: &'static str,
    name: &'static str,
) -> Result<T, RowDecodeError> {
    row.try_get(name).map_err(|cause| RowDecodeError::Column {
        statement,
        column: name,
        cause,
    })
}

/// The answer of a caller's reply wait.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReplyWaitAnswer {
    /// The plain reply value.
    Replied(Vec<u8>),
    /// No reply can come.
    NotComing {
        cause: ReplyNotComingCause,
        receiver_end: WorkflowRunState,
    },
    /// The bound passed first; the receiver's state at the last read.
    TimedOut { receiver_state: WorkflowRunState },
}

/// Why a reply wait did not answer.
#[derive(Debug, thiserror::Error)]
pub enum ReplyWaitError {
    #[error("the receiving run is absent: {0:?}")]
    ReceiverAbsent(WorkflowAbsenceReason),
    /// The run holds no row of the signal: retention dropped it with its part of the run.
    #[error("the receiving run holds no signal of this identity")]
    SignalNotFound,
    #[error("the reply value did not decode: {0}")]
    ReplyNotDecodable(ValueCodecError),
    #[error(transparent)]
    Broker(#[from] BrokerError),
}

/// Waits up to `max_wait` for the reply to `sent`, with no listener: every
/// wait between two reads is a sleep of the backoff. Each read checks out a
/// connection for one statement and returns it, so no pooled connection is
/// held between reads.
pub async fn wait_for_reply(
    pool: &CorePool,
    log: StatementLog,
    codec: Option<&dyn ValueCodec>,
    sent: SentSignalRef,
    max_wait: Duration,
) -> Result<ReplyWaitAnswer, ReplyWaitError> {
    wait_for_reply_listening(
        pool,
        None,
        log,
        codec,
        (sent, max_wait),
        &GoodReads::default(),
    )
    .await
}

/// Waits up to `max_wait` for the reply to `sent`. With a listener, the wait
/// reads again at each notice of the receiver, a reply or its end, and at the
/// slice of the run waits. Without one, it reads at the backoff. Each read that
/// answered is noted in `good_reads`.
///
/// Errors: a failed read; a receiver or a
/// signal that is not there; a reply that does not decode.
pub async fn wait_for_reply_listening(
    pool: &CorePool,
    listener: Option<&ProcessListener>,
    log: StatementLog,
    codec: Option<&dyn ValueCodec>,
    (sent, max_wait): (SentSignalRef, Duration),
    good_reads: &GoodReads,
) -> Result<ReplyWaitAnswer, ReplyWaitError> {
    let first_read_at = Instant::now();
    // None: a limit that the clock cannot hold never passes
    let deadline = first_read_at.checked_add(max_wait);
    let mut rereads = match listener {
        Some(listener) => {
            let pace = WaitPace {
                first_read_at,
                deadline,
                slice: DEFAULT_WORKFLOW_WAIT_REPOLL_SLICE,
            };
            ReplyRereads::Listening(rereads_at_notices(listener, sent, pace))
        }
        None => ReplyRereads::Polling {
            pause: REPLY_POLL_FIRST_PAUSE,
            deadline,
        },
    };
    let source = ReplySource {
        pool,
        log,
        codec,
        good_reads,
    };
    wait_with(source, sent, &mut rereads).await
}

/// Where a wait reads the reply, and where it notes its good reads.
#[derive(Clone, Copy)]
pub(crate) struct ReplySource<'a> {
    pub(crate) pool: &'a CorePool,
    pub(crate) log: StatementLog,
    pub(crate) codec: Option<&'a dyn ValueCodec>,
    pub(crate) good_reads: &'a GoodReads,
}

/// When a wait reads the reply again.
pub(crate) enum ReplyRereads<'a> {
    /// At a reply notice of the receiver, at its end, and at each slice.
    Listening(Rereads<'a>),
    /// The process has no listener: at a pause that doubles up to
    /// [`REPLY_POLL_LONGEST_PAUSE`].
    Polling {
        pause: Duration,
        deadline: Option<Instant>,
    },
}

impl ReplyRereads<'_> {
    pub(crate) async fn next(&mut self) -> NextRead {
        match self {
            Self::Listening(rereads) => rereads.next().await,
            Self::Polling { pause, deadline } => {
                let now = Instant::now();
                let longest = match *deadline {
                    None => *pause,
                    Some(limit) if now >= limit => return NextRead::LimitPassed,
                    Some(limit) => limit.saturating_duration_since(now).min(*pause),
                };
                tokio::time::sleep(longest).await;
                *pause = (*pause * 2).min(REPLY_POLL_LONGEST_PAUSE);
                NextRead::Due
            }
        }
    }
}

/// The reads of a wait for the reply to `sent` at the notices of its receiver.
pub(crate) fn rereads_at_notices(
    listener: &ProcessListener,
    sent: SentSignalRef,
    pace: WaitPace,
) -> Rereads<'_> {
    let channels = [RUN_REPLY_CHANNEL, RUN_DONE_CHANNEL];
    Rereads::of_run(
        Some(listener),
        sent.receiver.workflow_run_id,
        &channels,
        pace,
    )
}

/// Reads the reply to `sent` now and at each read of `rereads`, until an answer or the limit.
pub(crate) async fn wait_with(
    source: ReplySource<'_>,
    sent: SentSignalRef,
    rereads: &mut ReplyRereads<'_>,
) -> Result<ReplyWaitAnswer, ReplyWaitError> {
    loop {
        let fact = read_reply_fact(source.pool, source.log, sent).await?;
        source.good_reads.note();
        let receiver_state = match fact {
            ReplyFact::Replied {
                stored_value,
                receiver_root,
                ..
            } => return decode_reply(source.codec, &stored_value, receiver_root),
            ReplyFact::NotComing {
                cause,
                receiver_end,
            } => {
                return Ok(ReplyWaitAnswer::NotComing {
                    cause,
                    receiver_end,
                })
            }
            ReplyFact::SignalNotFound => return Err(ReplyWaitError::SignalNotFound),
            ReplyFact::ReceiverAbsent(reason) => {
                return Err(ReplyWaitError::ReceiverAbsent(reason))
            }
            ReplyFact::NotYet { receiver_state } => receiver_state,
        };
        match rereads.next().await {
            NextRead::Due => {}
            NextRead::LimitPassed => return Ok(ReplyWaitAnswer::TimedOut { receiver_state }),
        }
    }
}

async fn read_reply_fact(
    pool: &CorePool,
    log: StatementLog,
    sent: SentSignalRef,
) -> Result<ReplyFact<Vec<u8>>, BrokerError> {
    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &CHECKOUT_TAG, deadline).await?;
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .map_err(BrokerError::from)?;
    let fact = read_reply_fact_in_tx(&mut tx, log, sent, deadline).await?;
    roll_back(tx, deadline).await?;
    Ok(fact)
}

fn decode_reply(
    codec: Option<&dyn ValueCodec>,
    stored: &[u8],
    receiver_root: Uuid,
) -> Result<ReplyWaitAnswer, ReplyWaitError> {
    let context = CodecContext {
        root: CodecRoot::workflow_run(receiver_root),
        role: CodecRole::Reply,
    };
    decode_stored_bytes(codec, stored, &context)
        .map(ReplyWaitAnswer::Replied)
        .map_err(ReplyWaitError::ReplyNotDecodable)
}
