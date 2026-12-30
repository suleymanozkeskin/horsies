//! Held signals of a caller's transaction: a signal (caller command kind 2)
//! and a signal-or-start (kind 5), as a held row on the Perennial database or
//! as an outbox row on a separate app database.
//!
//! A signal takes the receiving run's lock X, and a signal-or-start also the
//! root start id lock and a key row that other writers can name, so neither
//! runs in the caller's transaction: the call stores one row with the typed
//! payload, and the relay applies it after the commit.
//!
//! The codec root of the stored values: at the call, the root of the run that
//! will receive the signal is not known (for a signal-or-start it is the key's
//! open run or the new run). The payload (role `SIGNAL_PAYLOAD`) and the match
//! key text (role `MATCH_KEY_TEXT`) are stored encoded with the call id as a
//! synthetic root; the relay decodes them with that root and encodes them
//! again for the receiving run's tree in its apply transaction. A plain value
//! is never stored. The dedup key is stored as its digest only.
//!
//! This module holds the payload forms and the writes of kinds 2 and 5. It
//! does not commit: the caller owns the transaction.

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

#[cfg(test)]
use super::held_workflow_calls::test_definition_of;
use super::held_workflow_calls::{
    admit_and_hold_starts, check_items_at_clock, insert_held_row, read_clock_and_limit,
};
use super::{
    AppOutbox, CallerCommandKind, DeferredCallRecord, DeferredCallStorage, HeldCallOrigin,
    HeldWorkflowCall, HeldWriteError, OutboxError, CALLER_COMMAND_PAYLOAD_MAXIMUM,
    COMMAND_PAYLOAD_VERSION,
};
use crate::broker::caller_transaction::held_call::HeldCallAnswer;
use crate::broker::caller_transaction::held_signal::{
    hold_signal_in_outbox, hold_signal_on_perennial,
};
use crate::broker::caller_transaction::held_signal_or_start::hold_signal_or_start_on_perennial;
use crate::broker::caller_transaction::held_signal_or_start::SignalOrStartHeldError;
use crate::broker::caller_transaction::runner::CallerRun;
use crate::broker::core_rows::StatementLog;
use crate::broker::repeat::{
    read_prepared_workflow_start, write_len_prefixed, write_prepared_workflow_start,
};
use crate::broker::workflow_reads::WorkflowRunLocation;
use crate::history::identity::call_clock::{CallClock, IdTimeTooFar};
use crate::history::identity::uuid7::{is_client_uuid7, uuid7_birth_at};
use crate::history::rerun::caller::CallerTransactionId;
use crate::history::rerun::caller::OwnTransaction;
use crate::workflow_engine::expected_run::ExpectedWorkflowRun;
use crate::workflow_engine::signals::{
    validate_signal_name, PreparedMatchKey, PreparedSignal, PreparedSignalOrStart, SignalNameKind,
    SignalTargetKnowledge,
};
use crate::workflow_engine::start::PreparedWorkflowStart;
use perennial_core_db::db::{Transaction, WorkDeadline};
use perennial_core_model::catalog::{DeployCode, InvalidCallCode, TransientCode};
use perennial_core_model::core::config::app_databases::AppDatabaseName;
use perennial_core_model::core::defaults::MATCH_KEY_STORED_MAXIMUM;
use perennial_core_model::core::defaults::STORED_VALUE_MAXIMUM;
use perennial_core_model::core::id_texts::{BinaryReader, TextFormKind};
use perennial_core_model::core::value_codec::{
    encode_stored_bytes, CodecContext, CodecRole, CodecRoot, ValueCodec, ValueCodecError,
};

/// The held signal kinds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum HeldSignalKind {
    Signal,
    SignalOrStart,
}

impl HeldSignalKind {
    pub(crate) const fn command_kind(self) -> CallerCommandKind {
        match self {
            Self::Signal => CallerCommandKind::Signal,
            Self::SignalOrStart => CallerCommandKind::SignalOrStart,
        }
    }
}

/// The match key of a held signal, as stored.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum HeldMatchKey {
    NoKey,
    /// The stored match key text (role `MATCH_KEY_TEXT`, root the call id).
    Key {
        stored_text: Vec<u8>,
    },
}

/// The signal of a held call as stored: its name, the dedup digest that the
/// call made, and its values encoded with the call id as their codec root.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct HeldSignalValues {
    pub signal_name: String,
    pub dedup_digest: Uuid,
    /// The stored payload (role `SIGNAL_PAYLOAD`, root the call id).
    pub stored_payload: Vec<u8>,
    pub match_key: HeldMatchKey,
}

/// A decoded held signal command; its values are still encoded.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum HeldSignalCommand {
    /// Kind 2: one signal to one run, of the workflow the caller's ref names.
    Signal {
        /// The run, with the class of the run or, when the call did not find
        /// the run, the class of the row that holds the call.
        target: WorkflowRunLocation,
        target_knowledge: SignalTargetKnowledge,
        expected: ExpectedWorkflowRun,
        values: HeldSignalValues,
    },
    /// Kind 5: the keyed start, and the signal for the key's run or the new run.
    SignalOrStart {
        start: Box<PreparedWorkflowStart>,
        values: HeldSignalValues,
    },
}

/// Why a held signal or signal-or-start is refused at the call. Nothing is
/// written; the caller's transaction stays usable.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum HeldSignalCallError {
    /// The value codec panicked, or made a stored match key text over its
    /// stored maximum.
    #[error("the value codec refused the held signal's {role}: {cause}")]
    ValueNotEncodable {
        role: CodecRole,
        cause: ValueCodecError,
    },
    /// The stored payload passes the registered stored value limit.
    #[error(
        "the stored signal payload of {stored_bytes} bytes passes the registered limit of \
         {limit_bytes} bytes"
    )]
    PayloadOverRegisteredLimit {
        stored_bytes: usize,
        limit_bytes: usize,
    },
    /// The stored payload passes the stored value maximum (an outbox call,
    /// which cannot read the registered limit).
    #[error(
        "the stored signal payload of {stored_bytes} bytes passes the stored value maximum of \
         {limit_bytes} bytes"
    )]
    PayloadOverStoredMaximum {
        stored_bytes: usize,
        limit_bytes: usize,
    },
    /// The call id's time is further than the clock skew bound from the database clock.
    #[error(
        "call id {command_id} was made at {id_time}, further than the clock skew bound from \
         the database clock {db_now}"
    )]
    ClientClockSkewTooLarge {
        command_id: Uuid,
        id_time: DateTime<Utc>,
        db_now: DateTime<Utc>,
    },
    #[error("cluster settings are not registered in perennial_cluster_settings")]
    ClusterSettingsNotRegistered,
    /// The call id is not a UUIDv7: its time cannot be read.
    #[error("call id {command_id} is not a client UUIDv7")]
    CallIdNotUuid7 { command_id: Uuid },
    /// The receiving run's retention class is not a registered workflow class.
    #[error("retention class {retention_class_id} is not a registered workflow class")]
    RetentionClassNotRegistered { retention_class_id: i16 },
    /// No open id range covers the call id in the receiving run's class.
    #[error(
        "no open id range covers call id {command_id} in retention class {retention_class_id}"
    )]
    IdRangeNotOpen {
        command_id: Uuid,
        retention_class_id: i16,
        range_id: Option<i32>,
    },
}

// ---------------------------------------------------------------------------
// The stored values
// ---------------------------------------------------------------------------

/// The bound of the stored payload at the call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PayloadBound {
    /// The registered stored value limit (a held row on the Perennial database).
    Registered { limit_bytes: usize },
    /// The stored value maximum (an outbox row: the app database has no limit row).
    StoredMaximum,
}

/// The declared name of a caller's signal. The end request is never a held
/// call, so another form is a defect of the caller.
fn declared_name_of(prepared: &PreparedSignal) -> &str {
    match &prepared.name {
        SignalNameKind::Declared(name) => name.as_str(),
        SignalNameKind::EndRequest { .. } => panic!(
            "held signal call {}: only a caller's declared signal can be held, got {:?}",
            prepared.request_id, prepared.name
        ),
    }
}

/// Encodes the payload and the match key text of `prepared` with the call id
/// as their codec root. Pure (the codec runs).
pub(crate) fn encode_held_values(
    codec: Option<&dyn ValueCodec>,
    prepared: &PreparedSignal,
    command_id: Uuid,
    bound: PayloadBound,
) -> Result<HeldSignalValues, HeldSignalCallError> {
    let signal_name = declared_name_of(prepared);
    let payload_context =
        CodecContext::new(CodecRole::SignalPayload, CodecRoot::HeldCall(command_id));
    let limit_bytes = match bound {
        PayloadBound::Registered { limit_bytes } => limit_bytes,
        PayloadBound::StoredMaximum => STORED_VALUE_MAXIMUM,
    };
    let stored_payload = encode_stored_bytes(
        codec,
        &prepared.payload_plain,
        &payload_context,
        Some(limit_bytes),
    )
    .map_err(|cause| payload_refusal(cause, bound))?;
    let match_key = match &prepared.match_key {
        PreparedMatchKey::NoKey => HeldMatchKey::NoKey,
        PreparedMatchKey::Key { text, .. } => {
            let context =
                CodecContext::new(CodecRole::MatchKeyText, CodecRoot::HeldCall(command_id));
            let stored_text = encode_stored_bytes(
                codec,
                text.as_bytes(),
                &context,
                Some(MATCH_KEY_STORED_MAXIMUM),
            )
            .map_err(|cause| HeldSignalCallError::ValueNotEncodable {
                role: CodecRole::MatchKeyText,
                cause,
            })?;
            HeldMatchKey::Key { stored_text }
        }
    };
    Ok(HeldSignalValues {
        signal_name: signal_name.to_owned(),
        dedup_digest: prepared.dedup_digest,
        stored_payload,
        match_key,
    })
}

/// The refusal of a payload that the codec did not encode within its bound.
fn payload_refusal(cause: ValueCodecError, bound: PayloadBound) -> HeldSignalCallError {
    match (cause, bound) {
        (
            ValueCodecError::StoredSizeExceeded { actual, limit, .. },
            PayloadBound::Registered { .. },
        ) => HeldSignalCallError::PayloadOverRegisteredLimit {
            stored_bytes: actual,
            limit_bytes: limit,
        },
        (
            ValueCodecError::StoredSizeExceeded { actual, limit, .. },
            PayloadBound::StoredMaximum,
        ) => HeldSignalCallError::PayloadOverStoredMaximum {
            stored_bytes: actual,
            limit_bytes: limit,
        },
        (
            cause @ (ValueCodecError::KeyTextTooLong { .. }
            | ValueCodecError::RecordedValueTooLarge { .. }
            | ValueCodecError::CodecPanicked { .. }
            | ValueCodecError::CodecReturnedFailure { .. }
            | ValueCodecError::CodecMissingForEncodedValue { .. }
            | ValueCodecError::MalformedHeader { .. }
            | ValueCodecError::Erased(_)),
            PayloadBound::Registered { .. } | PayloadBound::StoredMaximum,
        ) => HeldSignalCallError::ValueNotEncodable {
            role: CodecRole::SignalPayload,
            cause,
        },
    }
}

/// The call id's time within the clock skew bound of the database clock: the
/// sweep mark test of `call_answer` reads that bound.
pub(crate) fn check_call_id_skew(
    command_id: Uuid,
    db_now: CallClock,
) -> Result<(), HeldSignalCallError> {
    let Some(id_time) = uuid7_birth_at(command_id) else {
        return Err(HeldSignalCallError::CallIdNotUuid7 { command_id });
    };
    db_now
        .check_id_time(id_time)
        .map_err(
            |IdTimeTooFar { from }| HeldSignalCallError::ClientClockSkewTooLarge {
                command_id,
                id_time,
                db_now: from,
            },
        )
}

// ---------------------------------------------------------------------------
// The payload
// ---------------------------------------------------------------------------

/// The payload header: the payload version, then the command kind code (2 or
/// 5) as one byte, as the other held payloads write it.
fn payload_header(kind: HeldSignalKind) -> [u8; 2] {
    let [_, kind_byte] = kind.command_kind().to_db_code().to_be_bytes();
    [COMMAND_PAYLOAD_VERSION, kind_byte]
}

/// A held payload over `CALLER_COMMAND_PAYLOAD_MAXIMUM`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("held payload of {actual_bytes} bytes exceeds the maximum of {limit_bytes} bytes")]
pub struct HeldPayloadTooLarge {
    pub actual_bytes: usize,
    pub limit_bytes: usize,
}

impl From<HeldPayloadTooLarge> for OutboxError {
    fn from(error: HeldPayloadTooLarge) -> Self {
        OutboxError::PayloadOverMaximum {
            actual_bytes: error.actual_bytes,
            limit_bytes: error.limit_bytes,
        }
    }
}

fn payload_over(bytes: usize) -> HeldPayloadTooLarge {
    HeldPayloadTooLarge {
        actual_bytes: bytes,
        limit_bytes: CALLER_COMMAND_PAYLOAD_MAXIMUM,
    }
}

fn malformed(reason: &'static str) -> OutboxError {
    OutboxError::MalformedPayload { reason }
}

fn write_bytes(buf: &mut Vec<u8>, bytes: &[u8]) -> Result<(), HeldPayloadTooLarge> {
    write_len_prefixed(buf, bytes).map_err(|_| payload_over(bytes.len()))
}

pub(super) fn write_values(
    buf: &mut Vec<u8>,
    values: &HeldSignalValues,
) -> Result<(), HeldPayloadTooLarge> {
    write_bytes(buf, values.signal_name.as_bytes())?;
    buf.extend_from_slice(values.dedup_digest.as_bytes());
    write_bytes(buf, &values.stored_payload)?;
    match &values.match_key {
        HeldMatchKey::NoKey => buf.push(0),
        HeldMatchKey::Key { stored_text } => {
            buf.push(1);
            write_bytes(buf, stored_text)?;
        }
    }
    Ok(())
}

fn bounded_payload(buf: Vec<u8>) -> Result<Vec<u8>, HeldPayloadTooLarge> {
    if buf.len() > CALLER_COMMAND_PAYLOAD_MAXIMUM {
        return Err(payload_over(buf.len()));
    }
    Ok(buf)
}

/// The target flag of a held signal whose run the call found.
const TARGET_LOCATED: u8 = 0;
/// The target flag of a held signal whose run the call did not find.
const TARGET_NOT_YET_LOCATED: u8 = 1;

/// The payload of a held signal (kind 2).
/// The signal target, as the payload writes it: the run with its class, and
/// whether the call found the run.
pub(crate) type SignalTarget = (WorkflowRunLocation, SignalTargetKnowledge);

pub(crate) fn encode_signal_payload(
    target: SignalTarget,
    expected: &ExpectedWorkflowRun,
    values: &HeldSignalValues,
    origin: HeldCallOrigin,
) -> Result<Vec<u8>, HeldPayloadTooLarge> {
    let header = payload_header(HeldSignalKind::Signal);
    encode_signal_with_header(header, target, expected, values, origin)
}

/// The payload of a signal in the outbox of a separate app database (kind 2):
/// the header of the names form ([`super::call_names::OUTBOX_PAYLOAD_VERSION`]),
/// then the body of a held signal: the origin, the target run with its class and
/// whether the call found it, the expected workflow and the values. The
/// relay reads it with [`decode_outbox_signal_payload`]. Every writer of an
/// outbox signal row calls this function.
pub(crate) fn encode_outbox_signal_payload(
    target: SignalTarget,
    expected: &ExpectedWorkflowRun,
    values: &HeldSignalValues,
    origin: HeldCallOrigin,
) -> Result<Vec<u8>, HeldPayloadTooLarge> {
    let header = outbox_signal_header();
    encode_signal_with_header(header, target, expected, values, origin)
}

/// The target of a signal whose run the call did not look up: the run with the class 0 and the
/// fact that the call did not find it. The relay locates the run when it applies the row.
pub(crate) fn signal_target_not_yet_located(workflow_run_id: Uuid) -> SignalTarget {
    (
        WorkflowRunLocation {
            workflow_run_id,
            retention_class_id: 0,
        },
        SignalTargetKnowledge::NotYetLocated,
    )
}

/// The first two bytes of an outbox signal payload.
fn outbox_signal_header() -> [u8; 2] {
    let [_, kind_byte] = CallerCommandKind::Signal.to_db_code().to_be_bytes();
    [super::call_names::OUTBOX_PAYLOAD_VERSION, kind_byte]
}

fn encode_signal_with_header(
    header: [u8; 2],
    (target, target_knowledge): SignalTarget,
    expected: &ExpectedWorkflowRun,
    values: &HeldSignalValues,
    origin: HeldCallOrigin,
) -> Result<Vec<u8>, HeldPayloadTooLarge> {
    let mut buf = header.to_vec();
    origin.write(&mut buf);
    buf.extend_from_slice(target.workflow_run_id.as_bytes());
    buf.extend_from_slice(&target.retention_class_id.to_be_bytes());
    buf.push(match target_knowledge {
        SignalTargetKnowledge::Located => TARGET_LOCATED,
        SignalTargetKnowledge::NotYetLocated => TARGET_NOT_YET_LOCATED,
    });
    expected.write(&mut buf, write_bytes)?;
    write_values(&mut buf, values)?;
    bounded_payload(buf)
}

/// The payload of a held signal-or-start (kind 5).
pub(crate) fn encode_signal_or_start_payload(
    start: &PreparedWorkflowStart,
    values: &HeldSignalValues,
    origin: HeldCallOrigin,
) -> Result<Vec<u8>, HeldPayloadTooLarge> {
    let mut buf = payload_header(HeldSignalKind::SignalOrStart).to_vec();
    origin.write(&mut buf);
    write_prepared_workflow_start(&mut buf, start)
        .map_err(|_| payload_over(start.stored_bytes()))?;
    write_values(&mut buf, values)?;
    bounded_payload(buf)
}

/// Decodes the payload of a held signal command of `kind`, written by
/// [`encode_signal_payload`] or [`encode_signal_or_start_payload`] (the header
/// of a held row). An outbox row has another header and is refused here.
pub(crate) fn decode_held_signal_payload(
    kind: HeldSignalKind,
    bytes: &[u8],
) -> Result<(HeldSignalCommand, HeldCallOrigin), OutboxError> {
    let Some(&version) = bytes.first() else {
        return Err(malformed("truncated held signal payload version"));
    };
    if version != COMMAND_PAYLOAD_VERSION {
        return Err(OutboxError::UnsupportedPayloadVersion { found: version });
    }
    let body = bytes
        .strip_prefix(payload_header(kind).as_slice())
        .ok_or_else(|| malformed("held signal payload header does not match its kind"))?;
    decode_held_signal_body(kind, body)
}

/// Decodes the payload of a signal in the outbox of a separate app database,
/// written by [`encode_outbox_signal_payload`]. A held row has another header
/// and is refused here.
pub(crate) fn decode_outbox_signal_payload(
    bytes: &[u8],
) -> Result<(HeldSignalCommand, HeldCallOrigin), OutboxError> {
    let Some(&version) = bytes.first() else {
        return Err(malformed("truncated outbox signal payload version"));
    };
    if version != super::call_names::OUTBOX_PAYLOAD_VERSION {
        return Err(OutboxError::UnsupportedPayloadVersion { found: version });
    }
    let body = bytes
        .strip_prefix(outbox_signal_header().as_slice())
        .ok_or_else(|| malformed("outbox signal payload header does not match a signal"))?;
    decode_held_signal_body(HeldSignalKind::Signal, body)
}

fn decode_held_signal_body(
    kind: HeldSignalKind,
    body: &[u8],
) -> Result<(HeldSignalCommand, HeldCallOrigin), OutboxError> {
    let mut reader = BinaryReader::new(body, TextFormKind::OutcomeUnknown);
    let origin = HeldCallOrigin::read(&mut reader)?;
    let command = match kind {
        HeldSignalKind::Signal => {
            let workflow_run_id = reader
                .read_uuid()
                .map_err(|_| malformed("truncated held signal target"))?;
            let retention_class_id = reader
                .read_i16()
                .map_err(|_| malformed("truncated held signal target class"))?;
            let target_knowledge = match reader
                .read_u8()
                .map_err(|_| malformed("truncated held signal target flag"))?
            {
                TARGET_LOCATED => SignalTargetKnowledge::Located,
                TARGET_NOT_YET_LOCATED => SignalTargetKnowledge::NotYetLocated,
                _ => return Err(malformed("invalid held signal target flag")),
            };
            let expected = ExpectedWorkflowRun::read(&mut reader)
                .map_err(|_| malformed("invalid expected workflow of a held signal"))?;
            HeldSignalCommand::Signal {
                target: WorkflowRunLocation {
                    workflow_run_id,
                    retention_class_id,
                },
                target_knowledge,
                expected,
                values: read_values(&mut reader)?,
            }
        }
        HeldSignalKind::SignalOrStart => {
            let start = read_prepared_workflow_start(&mut reader)
                .map_err(|_| malformed("invalid workflow start in held signal-or-start"))?;
            HeldSignalCommand::SignalOrStart {
                start: Box::new(start),
                values: read_values(&mut reader)?,
            }
        }
    };
    reader
        .finish()
        .map_err(|_| malformed("trailing bytes in held signal payload"))?;
    Ok((command, origin))
}

pub(super) fn read_values(reader: &mut BinaryReader<'_>) -> Result<HeldSignalValues, OutboxError> {
    let signal_name = reader
        .read_string()
        .map_err(|_| malformed("invalid held signal name"))?;
    validate_signal_name(&signal_name).map_err(|_| malformed("held signal name out of bounds"))?;
    let dedup_digest = reader
        .read_uuid()
        .map_err(|_| malformed("truncated held signal dedup digest"))?;
    let stored_payload = reader
        .read_bytes()
        .map_err(|_| malformed("truncated held signal payload"))?;
    let match_key = match reader
        .read_u8()
        .map_err(|_| malformed("truncated held signal match key flag"))?
    {
        0 => HeldMatchKey::NoKey,
        1 => HeldMatchKey::Key {
            stored_text: reader
                .read_bytes()
                .map_err(|_| malformed("truncated held signal match key text"))?,
        },
        _ => return Err(malformed("invalid held signal match key flag")),
    };
    Ok(HeldSignalValues {
        signal_name,
        dedup_digest,
        stored_payload,
        match_key,
    })
}

// ---------------------------------------------------------------------------
// The held write on the Perennial database
// ---------------------------------------------------------------------------

/// Holds one signal in the caller's open transaction on the Perennial database
/// through the core's own transaction: the one implementation of the call is
/// [`hold_signal_in_caller`](crate::operations::caller::signals::held::hold_signal_in_caller),
/// which runs on any caller transaction. Commits nothing.
pub(crate) async fn signal_in_caller_tx(
    tx: &mut Transaction<'_>,
    _log: StatementLog,
    app_database: AppDatabaseName,
    codec: Option<&dyn ValueCodec>,
    prepared: &PreparedSignal,
    deadline: WorkDeadline,
) -> Result<HeldWorkflowCall, OutboxError> {
    let mut own = OwnTransaction::new(tx, deadline);
    let mut run = CallerRun::new(&mut own);
    let held = hold_signal_on_perennial(&mut run, codec, prepared, app_database)
        .await
        .map_err(OutboxError::from)?;
    Ok(HeldWorkflowCall {
        call: held.call,
        caller_transaction: held.caller_transaction,
    })
}

#[cfg(test)]
/// Holds one signal-or-start in the caller's open transaction on the Perennial
/// database through the core's own transaction: the one implementation of the
/// call is
/// [`hold_signal_or_start_on_perennial`](crate::operations::caller::signals::signal_or_start::hold_signal_or_start_on_perennial),
/// which runs on any caller transaction. Commits nothing.
pub(crate) async fn signal_or_start_in_caller_tx(
    tx: &mut Transaction<'_>,
    _log: StatementLog,
    app_database: AppDatabaseName,
    codec: Option<&dyn ValueCodec>,
    prepared: &PreparedSignalOrStart,
    deadline: WorkDeadline,
) -> Result<HeldWorkflowCall, OutboxError> {
    let mut own = OwnTransaction::new(tx, deadline);
    let mut run = CallerRun::new(&mut own);
    let held = hold_signal_or_start_on_perennial(
        &mut run,
        codec,
        prepared,
        &test_definition_of(std::slice::from_ref(&prepared.start)),
        app_database,
    )
    .await
    .map_err(outbox_error_of)?;
    match held {
        HeldCallAnswer::SameDatabase {
            call,
            caller_transaction_xid,
        } => Ok(HeldWorkflowCall {
            call,
            caller_transaction: CallerTransactionId::from_i64(caller_transaction_xid),
        }),
        HeldCallAnswer::AppOutbox { .. } => Err(OutboxError::CallStorageMismatch {
            expected: DeferredCallStorage::SameDbHeld,
            actual: DeferredCallStorage::SeparateAppOutbox,
        }),
    }
}

/// The [`OutboxError`] of a failed held write of a signal-or-start.
fn outbox_error_of(error: SignalOrStartHeldError) -> OutboxError {
    match error {
        SignalOrStartHeldError::Signal(error) => OutboxError::from(error),
        SignalOrStartHeldError::Write(HeldWriteError::Start(error)) => OutboxError::Start(error),
        SignalOrStartHeldError::Write(HeldWriteError::Command(error)) => error,
        SignalOrStartHeldError::Write(HeldWriteError::Statement(error)) => {
            OutboxError::CorruptCommandRecord {
                reason: error.to_string(),
            }
        }
    }
}

// ---------------------------------------------------------------------------
// The outbox write on a separate app database
// ---------------------------------------------------------------------------

/// Writes one signal as an outbox row of kind 2 in the caller's open
/// transaction on a separate app database, through the core's own
/// transaction (see [`signal_in_caller_tx`]). The payload is bounded by the
/// stored value maximum; the relay checks the registered limit when it
/// encodes the payload for the receiving run.
pub(crate) async fn outbox_signal_in_tx(
    app_tx: &mut Transaction<'_>,
    _log: StatementLog,
    outbox: &AppOutbox,
    codec: Option<&dyn ValueCodec>,
    prepared: &PreparedSignal,
    deadline: WorkDeadline,
) -> Result<DeferredCallRecord, OutboxError> {
    let mut own = OwnTransaction::new(app_tx, deadline);
    let mut run = CallerRun::new(&mut own);
    hold_signal_in_outbox(&mut run, codec, prepared, outbox)
        .await
        .map_err(OutboxError::from)
}

#[cfg(test)]
/// The outbox row of kind 5 of `prepared` on `outbox`, in the one form of an
/// outbox signal-or-start: the names form (`encode_outbox_signal_or_start`)
/// with the start item of `prepared`, the retention `retention` (an outbox
/// row names the retention; the relay resolves its class), and the signal
/// values encoded against the stored value maximum. A test of an outbox write
/// gives it to `SignalOrStartWorkflowInCaller::outbox` or writes it with
/// [`outbox_signal_or_start_in_tx`]. Pure.
///
/// # Panics
///
/// When the start of `prepared` names no version: a test start names one.
pub(crate) fn outbox_signal_or_start_row(
    outbox: &AppOutbox,
    codec: Option<&dyn ValueCodec>,
    prepared: &PreparedSignalOrStart,
    retention: super::call_names::OutboxRetention,
) -> Result<super::call_names::OutboxRow, OutboxError> {
    use super::call_names::{
        encode_outbox_signal_or_start, unclassed_entry, OutboxRow, OutboxSignalOrStart,
    };
    use super::DeferredVerb;
    let start = &prepared.start;
    let command_id = start.workflow_run_id;
    let values = encode_held_values(
        codec,
        &prepared.signal,
        command_id,
        PayloadBound::StoredMaximum,
    )
    .map_err(|error| outbox_error_of(SignalOrStartHeldError::from(error)))?;
    let item = super::names_test_rows::outbox_start_item_of(start, retention);
    let payload = encode_outbox_signal_or_start(&OutboxSignalOrStart {
        start: item,
        values,
    })?;
    Ok(OutboxRow {
        outbox: outbox.clone(),
        command_id,
        verb: DeferredVerb::SignalOrStart,
        payload,
        definition: test_definition_of(std::slice::from_ref(start)),
        run_entries: unclassed_entry(command_id),
    })
}

#[cfg(test)]
/// Writes the outbox row of kind 5 of `prepared` ([`outbox_signal_or_start_row`])
/// in the open transaction on a separate app database, under the shared call
/// lock, through the core's own transaction (see [`signal_or_start_in_caller_tx`]).
pub(crate) async fn outbox_signal_or_start_in_tx(
    app_tx: &mut Transaction<'_>,
    _log: StatementLog,
    outbox: &AppOutbox,
    codec: Option<&dyn ValueCodec>,
    prepared: &PreparedSignalOrStart,
    retention: super::call_names::OutboxRetention,
    deadline: WorkDeadline,
) -> Result<DeferredCallRecord, OutboxError> {
    let row = outbox_signal_or_start_row(outbox, codec, prepared, retention)?;
    let mut own = OwnTransaction::new(app_tx, deadline);
    let mut run = CallerRun::new(&mut own);
    row.write(&mut run)
        .await
        .map_err(|error| outbox_error_of(SignalOrStartHeldError::Write(error)))
}

#[cfg(test)]
/// The retention that an outbox row names for the retention class
/// `retention_class_id` of the database at `url`: its period in days, or
/// forever.
///
/// # Panics
///
/// When the class does not exist, or its row breaks the shape check of its
/// table (`perennial_retention_classes_shape_by_kind`).
pub(crate) async fn outbox_retention_of_class(
    url: &str,
    retention_class_id: i16,
) -> super::call_names::OutboxRetention {
    use super::call_names::OutboxRetention;
    use perennial_core_model::core::declarations::RetentionKind;
    let row = crate::test_support::connect(url)
        .await
        .query_one(
            "SELECT kind, period_days FROM perennial.perennial_retention_classes \
             WHERE retention_class_id = $1",
            &[&retention_class_id],
        )
        .await
        .expect("the retention class");
    let (kind, period_days) = (row.get::<_, i16>(0), row.get::<_, Option<i16>>(1));
    match period_days {
        Some(days) if kind == RetentionKind::Period { days }.code() => OutboxRetention::Days(days),
        None if kind == RetentionKind::Forever.code() => OutboxRetention::Forever,
        Some(_) | None => panic!(
            "retention class {retention_class_id} has the kind {kind} and the period \
             {period_days:?}, which its shape check refuses"
        ),
    }
}

#[cfg(test)]
mod pure_tests {
    use super::*;
    use crate::client_calls::refusal_of::stored_code::{stored_code_in_test, StoredRefusalCode};
    use crate::workflow_engine::expected_run::ExpectedForm;
    use crate::workflow_engine::expected_run::RefDefinition;
    use crate::workflow_engine::signals::{
        prepare_signal, SignalDedup, SignalMatchKey, SignalSendRequest, SignalSender,
    };
    use perennial_core_model::core::call_name::CallName;

    fn prepared_signal(match_key: SignalMatchKey) -> PreparedSignal {
        let request_id = crate::history::identity::uuid7::mint_workflow_id().expect("id");
        prepare_signal(
            SignalSendRequest {
                target: WorkflowRunLocation {
                    workflow_run_id: Uuid::from_u128(7),
                    retention_class_id: 3,
                },
                expected: ExpectedWorkflowRun::named("wf.held".to_owned()),
                signal_name: "approval".to_owned(),
                payload: b"\"yes\"".to_vec(),
                match_key,
                dedup: SignalDedup::ByKey("order-1".to_owned()),
                request_id,
            },
            SignalSender::Caller,
        )
        .expect("prepared")
    }

    #[test]
    fn a_held_signal_payload_round_trips_with_its_values_still_encoded_and_a_wrong_kind_is_malformed(
    ) {
        let prepared = prepared_signal(SignalMatchKey::Key("eu".to_owned()));
        let command_id = prepared.request_id;
        let values = encode_held_values(None, &prepared, command_id, PayloadBound::StoredMaximum)
            .expect("values");
        assert_eq!(values.stored_payload, b"\x00\"yes\"".to_vec());
        assert_eq!(
            values.match_key,
            HeldMatchKey::Key {
                stored_text: b"\x00eu".to_vec()
            }
        );
        let bytes = encode_signal_payload(
            (prepared.target, prepared.target_knowledge),
            &ExpectedWorkflowRun::named("wf.held".to_owned()),
            &values,
            HeldCallOrigin::Caller,
        )
        .expect("encode");
        let decoded = decode_held_signal_payload(HeldSignalKind::Signal, &bytes).expect("decode");
        assert_eq!(
            decoded.0,
            HeldSignalCommand::Signal {
                target: prepared.target,
                target_knowledge: SignalTargetKnowledge::Located,
                expected: ExpectedWorkflowRun::named("wf.held".to_owned()),
                values,
            }
        );
        assert!(decode_held_signal_payload(HeldSignalKind::SignalOrStart, &bytes).is_err());
    }

    /// The two forms of a signal payload: the held row of the Perennial database and the outbox row of
    /// a separate app database.
    #[derive(Clone, Copy, Debug)]
    enum SignalPayloadForm {
        Held,
        Outbox,
    }

    const SIGNAL_PAYLOAD_FORMS: [SignalPayloadForm; 2] =
        [SignalPayloadForm::Held, SignalPayloadForm::Outbox];

    /// What a ref can name for its run: the workflow, or none for a ref made from an id alone, and the form.
    fn expected_runs() -> Vec<ExpectedWorkflowRun> {
        let forms = [
            ExpectedForm::Any,
            ExpectedForm::Graph,
            ExpectedForm::DurableFunction,
        ];
        let definitions = [
            RefDefinition::Named("wf.held".to_owned()),
            RefDefinition::NotKnown,
        ];
        forms
            .into_iter()
            .flat_map(|form| {
                definitions
                    .clone()
                    .map(|definition| ExpectedWorkflowRun { definition, form })
            })
            .collect()
    }

    /// The bytes that the writer of `form` makes for `target` and `expected`.
    fn written(
        form: SignalPayloadForm,
        target: SignalTarget,
        expected: &ExpectedWorkflowRun,
        values: &HeldSignalValues,
    ) -> Vec<u8> {
        match form {
            SignalPayloadForm::Held => {
                encode_signal_payload(target, expected, values, HeldCallOrigin::Caller)
            }
            SignalPayloadForm::Outbox => {
                encode_outbox_signal_payload(target, expected, values, HeldCallOrigin::Caller)
            }
        }
        .expect("encode")
    }

    /// What the decoder of `form` reads from `bytes`.
    fn read_by(
        form: SignalPayloadForm,
        bytes: &[u8],
    ) -> Result<(HeldSignalCommand, HeldCallOrigin), OutboxError> {
        match form {
            SignalPayloadForm::Held => decode_held_signal_payload(HeldSignalKind::Signal, bytes),
            SignalPayloadForm::Outbox => decode_outbox_signal_payload(bytes),
        }
    }

    /// Every writer of a signal payload is read by the decoder of its form, with the target fact that
    /// its caller had, and refused by the decoder of the other form.
    #[test]
    fn each_writer_of_a_signal_payload_is_read_by_the_decoder_of_its_form_and_refused_by_the_other()
    {
        let prepared = prepared_signal(SignalMatchKey::NoKey);
        let values = encode_held_values(
            None,
            &prepared,
            prepared.request_id,
            PayloadBound::StoredMaximum,
        )
        .expect("values");
        let located = (prepared.target, SignalTargetKnowledge::Located);
        let not_located = signal_target_not_yet_located(prepared.target.workflow_run_id);
        for form in SIGNAL_PAYLOAD_FORMS {
            let other = match form {
                SignalPayloadForm::Held => SignalPayloadForm::Outbox,
                SignalPayloadForm::Outbox => SignalPayloadForm::Held,
            };
            for (target, expected_run) in [located, not_located]
                .into_iter()
                .flat_map(|target| expected_runs().into_iter().map(move |run| (target, run)))
            {
                let bytes = written(form, target, &expected_run, &values);
                let (command, origin) = read_by(form, &bytes).expect("its own decoder reads it");
                assert_eq!(origin, HeldCallOrigin::Caller, "{form:?}");
                let expected = HeldSignalCommand::Signal {
                    target: target.0,
                    target_knowledge: target.1,
                    expected: expected_run,
                    values: values.clone(),
                };
                assert_eq!(command, expected, "{form:?} {target:?}");
                assert!(
                    read_by(other, &bytes).is_err(),
                    "{other:?} refuses {form:?}"
                );
            }
        }
    }

    #[test]
    fn a_held_signal_for_a_run_not_yet_located_keeps_that_fact_through_its_payload() {
        let prepared = prepared_signal(SignalMatchKey::NoKey).for_run_not_yet_located(9);
        let command_id = prepared.request_id;
        let values = encode_held_values(None, &prepared, command_id, PayloadBound::StoredMaximum)
            .expect("values");
        let bytes = encode_signal_payload(
            (prepared.target, prepared.target_knowledge),
            &ExpectedWorkflowRun::named("wf.held".to_owned()),
            &values,
            HeldCallOrigin::Caller,
        )
        .expect("encode");
        let decoded = decode_held_signal_payload(HeldSignalKind::Signal, &bytes).expect("decode");
        let HeldSignalCommand::Signal {
            target,
            target_knowledge,
            ..
        } = decoded.0
        else {
            panic!("a held signal");
        };
        assert_eq!(target_knowledge, SignalTargetKnowledge::NotYetLocated);
        assert_eq!(
            target.retention_class_id, 9,
            "the class that holds the call"
        );
    }

    #[test]
    fn a_payload_over_its_bound_is_refused_by_the_bound_that_the_call_can_read() {
        let prepared = prepared_signal(SignalMatchKey::NoKey);
        let command_id = prepared.request_id;
        let registered = PayloadBound::Registered { limit_bytes: 3 };
        assert!(matches!(
            encode_held_values(None, &prepared, command_id, registered),
            Err(HeldSignalCallError::PayloadOverRegisteredLimit {
                stored_bytes: 6,
                limit_bytes: 3
            })
        ));
        assert_eq!(
            stored_code_in_test(
                HeldSignalCallError::PayloadOverRegisteredLimit {
                    stored_bytes: 6,
                    limit_bytes: 3
                },
                CallName::Signal
            ),
            Some(StoredRefusalCode::Deploy(
                DeployCode::ValueOverRegisteredLimit
            ))
        );
        let over_maximum = HeldSignalCallError::PayloadOverStoredMaximum {
            stored_bytes: STORED_VALUE_MAXIMUM + 1,
            limit_bytes: STORED_VALUE_MAXIMUM,
        };
        assert_eq!(
            stored_code_in_test(over_maximum, CallName::Signal),
            Some(StoredRefusalCode::InvalidCall(
                InvalidCallCode::ValueTooLarge
            ))
        );
    }
}
