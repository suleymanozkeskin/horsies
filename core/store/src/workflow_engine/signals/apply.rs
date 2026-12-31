//! The body of the signal send under the target run's lock X: the dedup probe,
//! the state rule, the declared name, the encoded payload, the matching, the
//! buffer limit, and the signal row with its feed event, inbox item and wake.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::broker::cluster_value_limit::ClusterValueLimit;
use crate::broker::contract_breach::ContractBreach;
use crate::broker::core_rows::{
    column, first_row, query_in, query_unnamed_in, read_on, StatementLog,
};
use crate::broker::error::BrokerError;
use crate::broker::workflow_reads::{
    classify_absent_run_in, LeafPresence, WorkflowAbsenceReason, WorkflowRunLocation,
};
use crate::workflow_engine::engine_clock::read_run_locked_clock_and_limit_in;
use crate::workflow_engine::expected_run::DefinitionFit;
use crate::workflow_engine::signals::matching::{
    match_signals, read_matching_inputs_in_tx, UnconsumedSignal,
};
use crate::workflow_engine::signals::target_run::{
    arm_run_wake_in_tx, read_target_run_facts_in, workflow_run_leaves_in, EndWindow, RunRowLock,
    RunWake, TargetRunFacts, WorkflowRunLeaves,
};
use crate::workflow_engine::signals::{
    PreparedMatchKey, PreparedSignal, SignalDelivery, SignalNameKind, SignalRefusal,
    SignalSendError, SignalSender,
};
use perennial_core_db::db::row_decode::RowDecodeError;
use perennial_core_db::db::{
    ParameterType, PooledConnection, Transaction, TypedStatement, WorkDeadline,
};
use perennial_core_model::catalog::WorkflowRunState;
use perennial_core_model::compiled_once::compiled_once;
use perennial_core_model::core::declarations::RESERVED_END_REQUEST_SIGNAL;
use perennial_core_model::core::defaults::MATCH_KEY_STORED_MAXIMUM;
use perennial_core_model::core::value_codec::{
    encode_stored_bytes, CodecContext, CodecRole, CodecRoot, ValueCodec, ValueCodecError,
};

/// The provisional sequence of the signal being sent: it is matched last. The
/// signal has no inbox item yet, so it comes after every item of the inbox too.
const NEW_SIGNAL_SEQ: i64 = i64::MAX;

static LOOKUP_SIGNAL_NAME: TypedStatement = TypedStatement::new(
    "signals_lookup_signal_name",
    "SELECT n.signal_name_id, n.buffer_limit, \
            EXISTS ( \
                SELECT 1 FROM perennial.perennial_workflow_versions v \
                WHERE v.workflow_version_id IN ($3, $4) \
                  AND n.signal_name_id = ANY (v.signal_name_ids) \
            ) AS is_accepted \
     FROM perennial.perennial_signal_names n \
     WHERE n.workflow_id = $1 AND n.name = $2",
    &[
        ParameterType::Int4,
        ParameterType::Text,
        ParameterType::Int4,
        ParameterType::Int4,
    ],
);

static INSERT_SIGNAL_INBOX_ITEM: TypedStatement = TypedStatement::new(
    "signals_insert_inbox_item",
    "INSERT INTO perennial.perennial_workflow_run_inbox ( \
         workflow_run_id, seq, other_run_id, signal_seq, step_seq, \
         kind, outcome_kind, command, fact_kind, ending_task_policy \
     ) VALUES ($1, pg_catalog.nextval('perennial.perennial_workflow_run_inbox_seq'::regclass), NULL, $2, NULL, \
               2::smallint, NULL, NULL, NULL, NULL)",
    &[ParameterType::Uuid, ParameterType::Int8],
);

static COMMIT_WAITS_FOR_REPLICATION: TypedStatement = TypedStatement::new(
    "signals_commit_waits_for_replication",
    "SELECT perennial.perennial_commit_waits_for_replication()",
    &[],
);

/// The row of an earlier accepted signal with the same dedup digest.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredSignalRequest {
    pub request_id: Uuid,
    pub signal_seq: i64,
    pub delivery: SignalDelivery,
    pub buffered: Option<u32>,
    pub signal_name_id: i32,
    pub match_key_digest: Option<Uuid>,
    pub payload_digest: Uuid,
    pub arrived_at: DateTime<Utc>,
}

/// A signal that this transaction wrote.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WrittenSignal {
    pub signal_seq: i64,
    pub delivery: SignalDelivery,
    pub buffered: u32,
    pub wake: RunWake,
}

/// What the locked send did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SignalApplyOutcome {
    Written(WrittenSignal),
    /// A row with this dedup digest exists; nothing was written. The caller
    /// classifies it. `signal_name_id`: the id of this request's name.
    DedupRowFound {
        stored: StoredSignalRequest,
        signal_name_id: Option<i32>,
    },
    Refused(SignalRefusal),
    Absent(WorkflowAbsenceReason),
}

/// A signal name of the target's workflow with its buffer limit.
#[derive(Debug, Clone, Copy)]
struct DeclaredSignalName {
    signal_name_id: i32,
    buffer_limit: u32,
    /// Whether the version of the run, or the version that a pending move
    /// names, accepts the signal. Another version of the workflow can declare a
    /// name that no wait of the run takes.
    is_accepted: bool,
}

/// The stored forms of a signal's values and its arrival time.
struct EncodedSignal {
    payload: Vec<u8>,
    match_key_text: Option<Vec<u8>>,
    arrived_at: DateTime<Utc>,
}

/// The target of a locked send, read under its lock.
struct LockedTarget {
    leaves: WorkflowRunLeaves,
    facts: TargetRunFacts,
}

/// The count of buffered signals that the row of a signal stores: only a buffered
/// signal has one. Pure.
///
/// Errors: a count that the column does not hold.
fn stored_buffered_count(
    delivery: SignalDelivery,
    buffered: u32,
) -> Result<Option<i16>, BrokerError> {
    match delivery {
        SignalDelivery::Delivered => Ok(None),
        SignalDelivery::Buffered => i16::try_from(buffered).map(Some).map_err(|_| {
            BrokerError::RowDecode(RowDecodeError::Shape {
                statement: "signals_insert_signal_with_feed",
                reason: format!("buffered signal count {buffered} does not fit smallint"),
            })
        }),
    }
}

/// Already-locked target run leaves and facts passed by callers that read them
/// under X(R) earlier in the same transaction.
#[derive(Clone, Copy)]
pub(crate) struct LockedSignalTarget<'a> {
    pub location: WorkflowRunLocation,
    pub leaves: &'a WorkflowRunLeaves,
    pub facts: &'a TargetRunFacts,
}

/// Applies one prepared signal. The caller holds the target's lock X and owns
/// the transaction: it commits a [`SignalApplyOutcome::Written`] and rolls back
/// every other outcome (this function wrote nothing for them).
#[compiled_once]
pub async fn apply_signal_locked_in_tx(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    codec: Option<&dyn ValueCodec>,
    prepared: &PreparedSignal,
    deadline: WorkDeadline,
) -> Result<SignalApplyOutcome, SignalSendError> {
    let target = match read_locked_target(tx, log, prepared.target, deadline).await? {
        Ok(target) => target,
        Err(reason) => return Ok(SignalApplyOutcome::Absent(reason)),
    };
    let locked = LockedSignalTarget {
        location: prepared.target,
        leaves: &target.leaves,
        facts: &target.facts,
    };
    apply_signal_with_target_in_tx(tx, log, codec, prepared, locked, deadline).await
}

/// Applies one prepared signal against a target whose leaves and run facts the
/// caller already read under X(R) in the same transaction. Uses
/// `target.location` instead of `prepared.target` so callers need not clone
/// `prepared` to retarget a signal.
#[compiled_once]
pub(crate) async fn apply_signal_with_target_in_tx(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    codec: Option<&dyn ValueCodec>,
    prepared: &PreparedSignal,
    target: LockedSignalTarget<'_>,
    deadline: WorkDeadline,
) -> Result<SignalApplyOutcome, SignalSendError> {
    match prepared
        .expected
        .fit(&target.facts.workflow_name, target.facts.form)?
    {
        DefinitionFit::Fits => {}
        DefinitionFit::AnotherDefinition { found } => {
            return Ok(SignalApplyOutcome::Refused(
                SignalRefusal::RunOfAnotherDefinition { found },
            ))
        }
    }
    let name = lookup_signal_name(tx, log, target.facts, &prepared.name, deadline).await?;
    if let Some(stored) =
        probe_dedup_row(tx, log, target.leaves, target.location, prepared, deadline).await?
    {
        return Ok(SignalApplyOutcome::DedupRowFound {
            stored,
            signal_name_id: name.map(|declared| declared.signal_name_id),
        });
    }
    let run = target.location.workflow_run_id;
    if let Some(refusal) = refusal_by_state(run, target.facts.state, target.facts.ended_at)? {
        return Ok(SignalApplyOutcome::Refused(refusal));
    }
    let Some(name) = name.filter(|declared| declared.is_accepted) else {
        return Ok(SignalApplyOutcome::Refused(SignalRefusal::NotDeclared));
    };
    let encoded = match encode_signal(tx, log, codec, prepared, target.facts, deadline).await? {
        Ok(encoded) => encoded,
        Err(refusal) => return Ok(SignalApplyOutcome::Refused(refusal)),
    };
    let (delivery, buffered) =
        match decide_delivery(tx, log, target, prepared, name, &encoded, deadline).await? {
            Ok(decided) => decided,
            Err(refusal) => return Ok(SignalApplyOutcome::Refused(refusal)),
        };
    let row = NewSignalRow {
        prepared,
        location: target.location,
        signal_name_id: name.signal_name_id,
        delivery,
        buffered_count: stored_buffered_count(delivery, buffered)?,
        encoded: &encoded,
        end_window: target.facts.end_window,
    };
    let signal_seq = insert_signal_row(tx, log, target.leaves, &row, deadline).await?;
    let inbox = INSERT_SIGNAL_INBOX_ITEM
        .bind()
        .value(&target.location.workflow_run_id)
        .value(&signal_seq)
        .finish();
    let _inserted_items = query_in(tx, log, &inbox, deadline).await?;
    let wake = arm_run_wake_in_tx(tx, log, target.location, target.facts, deadline).await?;
    Ok(SignalApplyOutcome::Written(WrittenSignal {
        signal_seq,
        delivery,
        buffered,
        wake,
    }))
}

async fn read_locked_target(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    location: WorkflowRunLocation,
    deadline: WorkDeadline,
) -> Result<Result<LockedTarget, WorkflowAbsenceReason>, SignalSendError> {
    let absent_id = (location.workflow_run_id, location.retention_class_id);
    let Some(leaves) = workflow_run_leaves_in(tx, log, location, deadline).await? else {
        let reason =
            classify_absent_run_in(tx, log, absent_id, LeafPresence::Missing, deadline).await?;
        return Ok(Err(reason));
    };
    let facts =
        read_target_run_facts_in(tx, log, &leaves, location, RunRowLock::NoRowLock, deadline)
            .await?;
    match facts {
        Some(facts) => Ok(Ok(LockedTarget { leaves, facts })),
        None => {
            let reason =
                classify_absent_run_in(tx, log, absent_id, LeafPresence::Present, deadline).await?;
            Ok(Err(reason))
        }
    }
}

/// The refusal of a send that the state of the run `workflow_run_id` gives (no
/// dedup row was found). Pure.
///
/// Errors: an ended run that stores no end time is a broken row.
fn refusal_by_state(
    workflow_run_id: Uuid,
    state: WorkflowRunState,
    ended_at: Option<DateTime<Utc>>,
) -> Result<Option<SignalRefusal>, ContractBreach> {
    let refusal = match state {
        // A paused or quarantined run accepts signals: its waits resolve after
        // a resume or an unblock.
        WorkflowRunState::Active
        | WorkflowRunState::Paused
        | WorkflowRunState::Quarantined
        | WorkflowRunState::QuarantinedWhilePaused => None,
        WorkflowRunState::Ending | WorkflowRunState::QuarantinedWhileEnding => {
            Some(SignalRefusal::RunEnding)
        }
        WorkflowRunState::Completed
        | WorkflowRunState::Failed
        | WorkflowRunState::Cancelled
        | WorkflowRunState::Expired => {
            let (Some(end), Some(ended_at)) = (state.end_kind(), ended_at) else {
                return Err(ContractBreach::fact_missing(
                    format!("workflow run {workflow_run_id} in the ended state {state:?}"),
                    "end time",
                ));
            };
            Some(SignalRefusal::RunEnded { end, ended_at })
        }
    };
    Ok(refusal)
}

async fn lookup_signal_name(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    run: &TargetRunFacts,
    name: &SignalNameKind,
    deadline: WorkDeadline,
) -> Result<Option<DeclaredSignalName>, SignalSendError> {
    let text = match name {
        SignalNameKind::Declared(text) => text.as_str(),
        SignalNameKind::EndRequest { .. } => RESERVED_END_REQUEST_SIGNAL,
    };
    let statement = LOOKUP_SIGNAL_NAME
        .bind()
        .value(&run.workflow_id)
        .value(&text)
        .value(&run.workflow_version_id)
        .value(&run.wake_version_id)
        .finish();
    let rows = query_in(tx, log, &statement, deadline).await?;
    let Some(row) = first_row(rows) else {
        return Ok(None);
    };
    Ok(Some(DeclaredSignalName {
        signal_name_id: column(&row, &LOOKUP_SIGNAL_NAME, "signal_name_id")?,
        buffer_limit: crate::broker::core_rows::count_column(
            LOOKUP_SIGNAL_NAME.name(),
            "buffer_limit",
            column::<i32>(&row, &LOOKUP_SIGNAL_NAME, "buffer_limit")?,
        )?,
        is_accepted: column(&row, &LOOKUP_SIGNAL_NAME, "is_accepted")?,
    }))
}

/// The stored signal with the dedup digest of `prepared` in its target run,
/// whose leaves are `leaves`. `None`: the run holds no such signal. Reads
/// only, in every state of the run.
pub(super) async fn probe_dedup_row(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    leaves: &WorkflowRunLeaves,
    location: WorkflowRunLocation,
    prepared: &PreparedSignal,
    deadline: WorkDeadline,
) -> Result<Option<StoredSignalRequest>, SignalSendError> {
    let sql = format!(
        "SELECT request_id, signal_seq, accept_answer, buffered_count, signal_name_id, \
                match_key_digest, payload_digest, arrived_at \
         FROM perennial.{} WHERE workflow_run_id = $1 AND dedup_digest = $2 AND retention_class_id = $3",
        leaves.signals
    );
    let rows = query_unnamed_in(
        tx,
        log,
        "signals_probe_dedup_row",
        &sql,
        &[
            ParameterType::Uuid,
            ParameterType::Uuid,
            ParameterType::Int2,
        ],
        &[
            &location.workflow_run_id,
            &prepared.dedup_digest,
            &location.retention_class_id,
        ],
        deadline,
    )
    .await?;
    let Some(row) = first_row(rows) else {
        return Ok(None);
    };
    Ok(Some(decode_stored_signal(&row)?))
}

fn decode_stored_signal(
    row: &perennial_core_db::db::Row,
) -> Result<StoredSignalRequest, RowDecodeError> {
    let accept_answer: i16 = stored_value(row, "accept_answer")?;
    let delivery = SignalDelivery::from_db_code(accept_answer).ok_or(RowDecodeError::Shape {
        statement: "signals_probe_dedup_row",
        reason: format!("unknown accept_answer {accept_answer}"),
    })?;
    let buffered_count: Option<i16> = stored_value(row, "buffered_count")?;
    let buffered = match (delivery, buffered_count) {
        (SignalDelivery::Delivered, None) => None,
        (SignalDelivery::Buffered, Some(count)) if count >= 1 => {
            Some(u32::try_from(count).map_err(|_| RowDecodeError::Shape {
                statement: "signals_probe_dedup_row",
                reason: format!("negative buffered_count {count}"),
            })?)
        }
        (delivery, count) => {
            return Err(RowDecodeError::Shape {
                statement: "signals_probe_dedup_row",
                reason: format!(
                    "buffered_count {count:?} does not match accept_answer {delivery:?}"
                ),
            });
        }
    };
    Ok(StoredSignalRequest {
        request_id: stored_value(row, "request_id")?,
        signal_seq: stored_value(row, "signal_seq")?,
        delivery,
        buffered,
        signal_name_id: stored_value(row, "signal_name_id")?,
        match_key_digest: stored_value(row, "match_key_digest")?,
        payload_digest: stored_value(row, "payload_digest")?,
        arrived_at: stored_value(row, "arrived_at")?,
    })
}

fn stored_value<'row, T: tokio_postgres::types::FromSql<'row>>(
    row: &'row perennial_core_db::db::Row,
    name: &'static str,
) -> Result<T, RowDecodeError> {
    row.try_get(name).map_err(|cause| RowDecodeError::Column {
        statement: "signals_probe_dedup_row",
        column: name,
        cause,
    })
}

/// Encodes the payload and the match key, and reads the arrival time. A payload
/// over the registered limit is the refusal [`SignalRefusal::PayloadOverLimit`].
async fn encode_signal(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    codec: Option<&dyn ValueCodec>,
    prepared: &PreparedSignal,
    facts: &TargetRunFacts,
    deadline: WorkDeadline,
) -> Result<Result<EncodedSignal, SignalRefusal>, SignalSendError> {
    let (arrived_at, limit) = read_run_locked_clock_and_limit_in(tx, log, deadline).await?;
    let limit_bytes = match limit {
        ClusterValueLimit::Registered { bytes } => bytes,
        ClusterValueLimit::NoSettingsRow => {
            return Err(SignalSendError::ClusterSettingsNotRegistered)
        }
    };
    let root = CodecRoot::workflow_run(facts.root_workflow_run_id);
    let payload = match encode_value(
        codec,
        &prepared.payload_plain,
        root,
        CodecRole::SignalPayload,
        limit_bytes,
    ) {
        Ok(stored) => stored,
        Err(ValueCodecError::StoredSizeExceeded { actual, limit, .. }) => {
            return Ok(Err(SignalRefusal::PayloadOverLimit {
                stored_bytes: actual,
                limit_bytes: limit,
            }));
        }
        Err(other) => return Err(SignalSendError::NotEncodable(other)),
    };
    let match_key_text = match &prepared.match_key {
        PreparedMatchKey::NoKey => None,
        PreparedMatchKey::Key { text, .. } => Some(
            encode_value(
                codec,
                text.as_bytes(),
                root,
                CodecRole::MatchKeyText,
                MATCH_KEY_STORED_MAXIMUM,
            )
            .map_err(SignalSendError::NotEncodable)?,
        ),
    };
    Ok(Ok(EncodedSignal {
        payload,
        match_key_text,
        arrived_at,
    }))
}

fn encode_value(
    codec: Option<&dyn ValueCodec>,
    plain: &[u8],
    root: CodecRoot,
    role: CodecRole,
    limit_bytes: usize,
) -> Result<Vec<u8>, ValueCodecError> {
    encode_stored_bytes(
        codec,
        plain,
        &CodecContext { root, role },
        Some(limit_bytes),
    )
}

/// Runs the matching with this signal last: its delivery, and the signals of
/// its name that the matching leaves without a wait (this one counted). Past
/// the buffer limit: [`SignalRefusal::BufferFull`].
async fn decide_delivery(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    target: LockedSignalTarget<'_>,
    prepared: &PreparedSignal,
    name: DeclaredSignalName,
    encoded: &EncodedSignal,
    deadline: WorkDeadline,
) -> Result<Result<(SignalDelivery, u32), SignalRefusal>, SignalSendError> {
    let mut inputs =
        read_matching_inputs_in_tx(tx, log, target.leaves, target.location, deadline).await?;
    inputs.signals.push(UnconsumedSignal {
        signal_seq: NEW_SIGNAL_SEQ,
        name_id: name.signal_name_id,
        match_key_digest: prepared.match_key.digest(),
        arrived_at: encoded.arrived_at,
    });
    let matched = match_signals(&inputs.waits, &inputs.signals, &inputs.items);
    let left_without_wait = inputs
        .signals
        .iter()
        .filter(|signal| signal.name_id == name.signal_name_id)
        .filter(|signal| !matched.contains_key(&signal.signal_seq))
        .count();
    let buffer_limit = name.buffer_limit;
    let buffered = u32::try_from(left_without_wait).unwrap_or(u32::MAX);
    if buffered > buffer_limit {
        return Ok(Err(SignalRefusal::BufferFull { buffer_limit }));
    }
    let delivery = if matched.contains_key(&NEW_SIGNAL_SEQ) {
        SignalDelivery::Delivered
    } else {
        SignalDelivery::Buffered
    };
    Ok(Ok((delivery, buffered)))
}

/// The columns of one new signal row.
struct NewSignalRow<'a> {
    prepared: &'a PreparedSignal,
    location: WorkflowRunLocation,
    signal_name_id: i32,
    delivery: SignalDelivery,
    buffered_count: Option<i16>,
    encoded: &'a EncodedSignal,
    /// The end window of the target run, read under the run lock. The feed
    /// event of an end request carries it.
    end_window: EndWindow,
}

/// Inserts the signal row and its feed event (kind 5) in one statement.
async fn insert_signal_row(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    leaves: &WorkflowRunLeaves,
    row: &NewSignalRow<'_>,
    deadline: WorkDeadline,
) -> Result<i64, SignalSendError> {
    let prepared = row.prepared;
    let (sent_by_run, sent_by_step) = match prepared.sender {
        SignalSender::Caller | SignalSender::TaskRun { .. } => (None, None),
        SignalSender::DurableRun {
            workflow_run_id,
            step_seq,
        } => (Some(workflow_run_id), Some(step_seq)),
    };
    let reason: Option<&str> = match &prepared.name {
        SignalNameKind::Declared(_) => None,
        SignalNameKind::EndRequest { reason } => Some(reason.as_str()),
    };
    let end_window_ends_at: Option<DateTime<Utc>> = match row.end_window {
        EndWindow::EndsAt(window_ends_at) => Some(window_ends_at),
        EndWindow::NotRequested => None,
    };
    let sql = insert_signal_sql(&leaves.signals);
    let rows = query_unnamed_in(
        tx,
        log,
        "signals_insert_signal_with_feed",
        &sql,
        &[
            ParameterType::Uuid,
            ParameterType::Uuid,
            ParameterType::Uuid,
            ParameterType::Uuid,
            ParameterType::Uuid,
            ParameterType::Uuid,
            ParameterType::Timestamptz,
            ParameterType::Int4,
            ParameterType::Int4,
            ParameterType::Int2,
            ParameterType::Int2,
            ParameterType::Int2,
            ParameterType::Bytea,
            ParameterType::Bytea,
            ParameterType::Text,
            ParameterType::Timestamptz,
        ],
        &[
            &row.location.workflow_run_id,
            &prepared.dedup_digest,
            &prepared.request_id,
            &prepared.payload_digest,
            &sent_by_run,
            &prepared.match_key.digest(),
            &row.encoded.arrived_at,
            &row.signal_name_id,
            &sent_by_step,
            &row.location.retention_class_id,
            &row.delivery.to_db_code(),
            &row.buffered_count,
            &row.encoded.payload,
            &row.encoded.match_key_text,
            &reason,
            &end_window_ends_at,
        ],
        deadline,
    )
    .await?;
    let inserted = first_row(rows)
        .ok_or(RowDecodeError::NoRow {
            statement: "signals_insert_signal_with_feed",
        })
        .map_err(BrokerError::from)?;
    Ok(stored_value(&inserted, "signal_seq")?)
}

fn insert_signal_sql(signals_leaf: &str) -> String {
    format!(
        "WITH ins AS ( \
             INSERT INTO perennial.{signals_leaf} ( \
                 workflow_run_id, dedup_digest, request_id, payload_digest, sent_by_workflow_run_id, \
                 match_key_digest, signal_seq, arrived_at, signal_name_id, consumed_by_step_seq, \
                 sent_by_step_seq, retention_class_id, accept_answer, buffered_count, payload, match_key_text \
             ) VALUES ( \
                 $1, $2, $3, $4, $5, $6, pg_catalog.nextval('perennial.perennial_workflow_run_signal_seq'::regclass), $7, $8, NULL, \
                 $9, $10, $11, $12, $13, $14 \
             ) \
             RETURNING workflow_run_id, sent_by_workflow_run_id, accept_answer, signal_seq, \
                       arrived_at, signal_name_id \
         ), feed AS ( \
             INSERT INTO perennial.perennial_feed_pending (xact_id, seq, event_count, events) \
             SELECT pg_current_xact_id()::text::bigint, pg_catalog.nextval('perennial.perennial_feed_pending_seq'::regclass), \
                    1::smallint, \
                    perennial.perennial_feed_event(5::smallint, ins.workflow_run_id, ins.sent_by_workflow_run_id, \
                        ins.accept_answer, NULL::smallint, ins.signal_seq, ins.arrived_at, \
                        int4send(ins.signal_name_id) || coalesce(CASE WHEN $15::text IS NOT NULL THEN \
                            timestamptz_send($16::timestamptz) END, ''::bytea), \
                        $15::text) \
             FROM ins \
         ) \
         SELECT signal_seq FROM ins"
    )
}

/// Waits until the committed state that a read-only answer reports is
/// replicated (the answer reads a commit of another transaction).
pub async fn wait_for_replication(
    conn: &mut PooledConnection,
    log: StatementLog,
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    let _replicated_rows = read_on(
        conn,
        log,
        &COMMIT_WAITS_FOR_REPLICATION.bind().finish(),
        deadline,
    )
    .await?;
    Ok(())
}
