//! Held signals of a caller's transaction: a signal (caller command kind 2)
//! and a signal-or-start (kind 5), as a held row on the horsies database or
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

use chrono::{DateTime, Duration as ChronoDuration, Utc};
use uuid::Uuid;

use super::held_workflow_calls::{
    admit_and_hold_starts, check_items_at_clock, insert_held_row, read_clock_and_limit,
    resolve_period_ranges, run_entries_of, write_outbox_row, EntryRanges, HeldInsert, HeldWrite,
    StoredValueLimit,
};
use super::{
    CallerCommandKind, DeferredCallRecord, DeferredCallStorage, HeldWorkflowCall, OutboxError,
    CALLER_COMMAND_PAYLOAD_MAXIMUM, COMMAND_PAYLOAD_VERSION,
};
use crate::broker::core_rows::StatementLog;
use crate::broker::repeat::{
    read_prepared_workflow_start, write_len_prefixed, write_prepared_workflow_start, BinaryReader,
    TextFormKind,
};
use crate::broker::workflow_reads::WorkflowRunLocation;
use crate::catalog::{DeployCode, InvalidCallCode, TransientCode};
use crate::core::config::app_databases::AppDatabaseName;
use crate::core::defaults::{MATCH_KEY_STORED_MAXIMUM, MAX_CLIENT_CLOCK_SKEW_SECS};
use crate::core::history::identity::uuid7::{is_client_uuid7, uuid7_birth_at};
use crate::core::value_codec::{
    encode_stored_bytes, CodecContext, CodecRole, ValueCodec, ValueCodecError, STORED_VALUE_MAXIMUM,
};
use crate::db::{Transaction, WorkDeadline};
use crate::workflow_engine::signals::{
    validate_signal_name, PreparedMatchKey, PreparedSignal, PreparedSignalOrStart, SignalNameKind,
};
use crate::workflow_engine::start::PreparedWorkflowStart;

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
        target: WorkflowRunLocation,
        expected_workflow_name: String,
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
    #[error("cluster settings are not registered in horsies_cluster_settings")]
    ClusterSettingsNotRegistered,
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

impl HeldSignalCallError {
    pub const fn deploy_code(&self) -> Option<DeployCode> {
        match self {
            Self::ValueNotEncodable { .. } => Some(DeployCode::ValueCodecRefused),
            Self::PayloadOverRegisteredLimit { .. } => Some(DeployCode::ValueOverRegisteredLimit),
            Self::ClientClockSkewTooLarge { .. } => Some(DeployCode::ClientClockSkewTooLarge),
            Self::ClusterSettingsNotRegistered => Some(DeployCode::ClusterSettingsNotRegistered),
            Self::RetentionClassNotRegistered { .. } => {
                Some(DeployCode::RetentionClassNotRegistered)
            }
            Self::PayloadOverStoredMaximum { .. } | Self::IdRangeNotOpen { .. } => None,
        }
    }

    pub const fn invalid_call_code(&self) -> Option<InvalidCallCode> {
        match self {
            Self::PayloadOverStoredMaximum { .. } => Some(InvalidCallCode::ValueTooLarge),
            Self::ValueNotEncodable { .. }
            | Self::PayloadOverRegisteredLimit { .. }
            | Self::ClientClockSkewTooLarge { .. }
            | Self::ClusterSettingsNotRegistered
            | Self::RetentionClassNotRegistered { .. }
            | Self::IdRangeNotOpen { .. } => None,
        }
    }

    pub const fn transient_code(&self) -> Option<TransientCode> {
        match self {
            Self::IdRangeNotOpen { .. } => Some(TransientCode::IdRangeNotOpen),
            Self::ValueNotEncodable { .. }
            | Self::PayloadOverRegisteredLimit { .. }
            | Self::PayloadOverStoredMaximum { .. }
            | Self::ClientClockSkewTooLarge { .. }
            | Self::ClusterSettingsNotRegistered
            | Self::RetentionClassNotRegistered { .. } => None,
        }
    }
}

// ---------------------------------------------------------------------------
// The stored values
// ---------------------------------------------------------------------------

/// The bound of the stored payload at the call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PayloadBound {
    /// The registered stored value limit (a held row on the horsies database).
    Registered { limit_bytes: usize },
    /// The stored value maximum (an outbox row: the app database has no limit row).
    StoredMaximum,
}

/// The declared name and the expected workflow name of a caller's signal.
/// Every caller's prepared signal has both; the end request is never a held
/// call, so another form is a defect of the caller.
fn declared_signal_of(prepared: &PreparedSignal) -> (&str, &str) {
    match (&prepared.name, &prepared.expected_workflow_name) {
        (SignalNameKind::Declared(name), Some(expected)) => (name.as_str(), expected.as_str()),
        (SignalNameKind::Declared(_), None) | (SignalNameKind::EndRequest { .. }, _) => panic!(
            "held signal call {}: only a caller's declared signal with its workflow name can be \
             held, got {:?}",
            prepared.request_id, prepared.name
        ),
    }
}

/// Encodes the payload and the match key text of `prepared` with the call id
/// as their codec root. Pure (the codec runs).
fn encode_held_values(
    codec: Option<&dyn ValueCodec>,
    prepared: &PreparedSignal,
    command_id: Uuid,
    bound: PayloadBound,
) -> Result<HeldSignalValues, HeldSignalCallError> {
    let (signal_name, _) = declared_signal_of(prepared);
    let payload_context = CodecContext::new(CodecRole::SignalPayload, command_id);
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
            let context = CodecContext::new(CodecRole::MatchKeyText, command_id);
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
fn check_call_id_skew(command_id: Uuid, db_now: DateTime<Utc>) -> Result<(), OutboxError> {
    let Some(id_time) = uuid7_birth_at(command_id) else {
        return Err(OutboxError::InvalidCommandId { command_id });
    };
    let skew = ChronoDuration::seconds(i64::try_from(MAX_CLIENT_CLOCK_SKEW_SECS).unwrap_or(300));
    if (id_time - db_now).abs() > skew {
        return Err(HeldSignalCallError::ClientClockSkewTooLarge {
            command_id,
            id_time,
            db_now,
        }
        .into());
    }
    Ok(())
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

fn payload_over(bytes: usize) -> OutboxError {
    OutboxError::PayloadOverMaximum {
        actual_bytes: bytes,
        limit_bytes: CALLER_COMMAND_PAYLOAD_MAXIMUM,
    }
}

fn malformed(reason: &'static str) -> OutboxError {
    OutboxError::MalformedPayload { reason }
}

fn write_bytes(buf: &mut Vec<u8>, bytes: &[u8]) -> Result<(), OutboxError> {
    write_len_prefixed(buf, bytes).map_err(|_| payload_over(bytes.len()))
}

fn write_values(buf: &mut Vec<u8>, values: &HeldSignalValues) -> Result<(), OutboxError> {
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

fn bounded_payload(buf: Vec<u8>) -> Result<Vec<u8>, OutboxError> {
    if buf.len() > CALLER_COMMAND_PAYLOAD_MAXIMUM {
        return Err(payload_over(buf.len()));
    }
    Ok(buf)
}

/// The payload of a held signal (kind 2).
fn encode_signal_payload(
    target: WorkflowRunLocation,
    expected_workflow_name: &str,
    values: &HeldSignalValues,
) -> Result<Vec<u8>, OutboxError> {
    let mut buf = payload_header(HeldSignalKind::Signal).to_vec();
    buf.extend_from_slice(target.workflow_run_id.as_bytes());
    buf.extend_from_slice(&target.retention_class_id.to_be_bytes());
    write_bytes(&mut buf, expected_workflow_name.as_bytes())?;
    write_values(&mut buf, values)?;
    bounded_payload(buf)
}

/// The payload of a held signal-or-start (kind 5).
fn encode_signal_or_start_payload(
    start: &PreparedWorkflowStart,
    values: &HeldSignalValues,
) -> Result<Vec<u8>, OutboxError> {
    let mut buf = payload_header(HeldSignalKind::SignalOrStart).to_vec();
    write_prepared_workflow_start(&mut buf, start)
        .map_err(|_| payload_over(start.stored_bytes()))?;
    write_values(&mut buf, values)?;
    bounded_payload(buf)
}

/// Decodes the payload of a held signal command of `kind`.
pub(crate) fn decode_held_signal_payload(
    kind: HeldSignalKind,
    bytes: &[u8],
) -> Result<HeldSignalCommand, OutboxError> {
    let header = payload_header(kind);
    let body = bytes
        .strip_prefix(header.as_slice())
        .ok_or_else(|| malformed("held signal payload header does not match its kind"))?;
    let mut reader = BinaryReader::new(body, TextFormKind::OutcomeUnknown);
    let command = match kind {
        HeldSignalKind::Signal => {
            let workflow_run_id = reader
                .read_uuid()
                .map_err(|_| malformed("truncated held signal target"))?;
            let retention_class_id = reader
                .read_i16()
                .map_err(|_| malformed("truncated held signal target class"))?;
            let expected_workflow_name = reader
                .read_string()
                .map_err(|_| malformed("invalid held signal workflow name"))?;
            HeldSignalCommand::Signal {
                target: WorkflowRunLocation {
                    workflow_run_id,
                    retention_class_id,
                },
                expected_workflow_name,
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
    Ok(command)
}

fn read_values(reader: &mut BinaryReader<'_>) -> Result<HeldSignalValues, OutboxError> {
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
// The held write on the horsies database
// ---------------------------------------------------------------------------

/// Holds one signal in the caller's open transaction on the horsies database
/// (caller command kind 2; the command id is the signal's request id). The
/// call admits the id range of its command id in the receiving run's class
/// (the shared range lock that a close tries and never waits for), so
/// `call_answer` can tell a call that never committed.
pub(crate) async fn signal_in_caller_tx(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    app_database: AppDatabaseName,
    codec: Option<&dyn ValueCodec>,
    prepared: &PreparedSignal,
    deadline: WorkDeadline,
) -> Result<HeldWorkflowCall, OutboxError> {
    let command_id = prepared.request_id;
    if !is_client_uuid7(command_id) {
        return Err(OutboxError::InvalidCommandId { command_id });
    }
    let (db_now, limit) = read_clock_and_limit(tx, log, deadline).await?;
    let StoredValueLimit::Registered { limit_bytes } = limit else {
        return Err(HeldSignalCallError::ClusterSettingsNotRegistered.into());
    };
    check_call_id_skew(command_id, db_now)?;
    let bound = PayloadBound::Registered { limit_bytes };
    let values = encode_held_values(codec, prepared, command_id, bound)?;
    let (_, expected_workflow_name) = declared_signal_of(prepared);
    let payload = encode_signal_payload(prepared.target, expected_workflow_name, &values)?;
    let entry = (command_id, prepared.target.retention_class_id);
    let held = HeldWrite {
        command_id,
        kind: CallerCommandKind::Signal,
        payload: &payload,
    };
    let caller_transaction = admit_and_hold_entry(tx, log, &held, entry, deadline).await?;
    Ok(HeldWorkflowCall {
        call: DeferredCallRecord {
            app_database,
            storage: DeferredCallStorage::SameDbHeld,
            kind: CallerCommandKind::Signal,
            command_id,
            run_entries: vec![entry],
        },
        caller_transaction,
    })
}

/// Admits the range of the held signal's call id in the receiving run's class
/// and inserts the held row with its relay notice.
async fn admit_and_hold_entry(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    held: &HeldWrite<'_>,
    entry: (Uuid, i16),
    deadline: WorkDeadline,
) -> Result<crate::core::history::rerun::caller::CallerTransactionId, OutboxError> {
    let (command_id, retention_class_id) = entry;
    let ranges = match resolve_period_ranges(tx, log, &[entry], deadline).await? {
        EntryRanges::Resolved(ranges) => ranges,
        EntryRanges::NoOpenRange { .. } => {
            return Err(HeldSignalCallError::IdRangeNotOpen {
                command_id,
                retention_class_id,
                range_id: None,
            }
            .into())
        }
        EntryRanges::NotAWorkflowClass { .. } => {
            return Err(
                HeldSignalCallError::RetentionClassNotRegistered { retention_class_id }.into(),
            )
        }
    };
    match insert_held_row(tx, log, held, &ranges, deadline).await? {
        HeldInsert::Inserted(caller_transaction) => Ok(caller_transaction),
        HeldInsert::RangesNotOpen(not_open) => Err(HeldSignalCallError::IdRangeNotOpen {
            command_id,
            retention_class_id,
            range_id: not_open.first().copied(),
        }
        .into()),
    }
}

/// Holds one signal-or-start in the caller's open transaction on the horsies
/// database (caller command kind 5; the command id is the new run's id, which
/// is also the signal's request id). The start is checked as a held start is.
pub(crate) async fn signal_or_start_in_caller_tx(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    app_database: AppDatabaseName,
    codec: Option<&dyn ValueCodec>,
    prepared: &PreparedSignalOrStart,
    deadline: WorkDeadline,
) -> Result<HeldWorkflowCall, OutboxError> {
    let start = &prepared.start;
    let command_id = start.workflow_run_id;
    if !is_client_uuid7(command_id) {
        return Err(OutboxError::InvalidCommandId { command_id });
    }
    let items = std::slice::from_ref(start);
    let limit_bytes = check_items_at_clock(tx, log, items, deadline).await?;
    let bound = PayloadBound::Registered { limit_bytes };
    let values = encode_held_values(codec, &prepared.signal, command_id, bound)?;
    let payload = encode_signal_or_start_payload(start, &values)?;
    let held = HeldWrite {
        command_id,
        kind: CallerCommandKind::SignalOrStart,
        payload: &payload,
    };
    let caller_transaction = admit_and_hold_starts(tx, log, &held, items, deadline).await?;
    Ok(HeldWorkflowCall {
        call: DeferredCallRecord {
            app_database,
            storage: DeferredCallStorage::SameDbHeld,
            kind: CallerCommandKind::SignalOrStart,
            command_id,
            run_entries: run_entries_of(items),
        },
        caller_transaction,
    })
}

// ---------------------------------------------------------------------------
// The outbox write on a separate app database
// ---------------------------------------------------------------------------

/// Writes one signal as an outbox row of kind 2 in the caller's open
/// transaction on a separate app database, under the shared call lock. The
/// payload is bounded by the stored value maximum; the relay checks the
/// registered limit when it encodes the payload for the receiving run.
pub(crate) async fn outbox_signal_in_tx(
    app_tx: &mut Transaction<'_>,
    log: StatementLog,
    app_database: AppDatabaseName,
    codec: Option<&dyn ValueCodec>,
    prepared: &PreparedSignal,
    deadline: WorkDeadline,
) -> Result<DeferredCallRecord, OutboxError> {
    let command_id = prepared.request_id;
    let values = encode_held_values(codec, prepared, command_id, PayloadBound::StoredMaximum)?;
    let (_, expected_workflow_name) = declared_signal_of(prepared);
    let payload = encode_signal_payload(prepared.target, expected_workflow_name, &values)?;
    let held = HeldWrite {
        command_id,
        kind: CallerCommandKind::Signal,
        payload: &payload,
    };
    let entries = vec![(command_id, prepared.target.retention_class_id)];
    write_outbox_row(app_tx, log, app_database, &held, entries, deadline).await
}

/// Writes one signal-or-start as an outbox row of kind 5 in the caller's open
/// transaction on a separate app database, under the shared call lock.
pub(crate) async fn outbox_signal_or_start_in_tx(
    app_tx: &mut Transaction<'_>,
    log: StatementLog,
    app_database: AppDatabaseName,
    codec: Option<&dyn ValueCodec>,
    prepared: &PreparedSignalOrStart,
    deadline: WorkDeadline,
) -> Result<DeferredCallRecord, OutboxError> {
    let start = &prepared.start;
    let command_id = start.workflow_run_id;
    let bound = PayloadBound::StoredMaximum;
    let values = encode_held_values(codec, &prepared.signal, command_id, bound)?;
    let payload = encode_signal_or_start_payload(start, &values)?;
    let held = HeldWrite {
        command_id,
        kind: CallerCommandKind::SignalOrStart,
        payload: &payload,
    };
    let entries = run_entries_of(std::slice::from_ref(start));
    write_outbox_row(app_tx, log, app_database, &held, entries, deadline).await
}

#[cfg(test)]
mod pure_tests {
    use super::*;
    use crate::workflow_engine::signals::{
        prepare_signal, SignalDedup, SignalMatchKey, SignalSendRequest, SignalSender,
    };

    fn prepared_signal(match_key: SignalMatchKey) -> PreparedSignal {
        let request_id = crate::core::history::identity::uuid7::mint_workflow_id().expect("id");
        prepare_signal(
            SignalSendRequest {
                target: WorkflowRunLocation {
                    workflow_run_id: Uuid::from_u128(7),
                    retention_class_id: 3,
                },
                expected_workflow_name: "wf.held".to_owned(),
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
        let bytes = encode_signal_payload(prepared.target, "wf.held", &values).expect("encode");
        let decoded = decode_held_signal_payload(HeldSignalKind::Signal, &bytes).expect("decode");
        assert_eq!(
            decoded,
            HeldSignalCommand::Signal {
                target: prepared.target,
                expected_workflow_name: "wf.held".to_owned(),
                values,
            }
        );
        assert!(decode_held_signal_payload(HeldSignalKind::SignalOrStart, &bytes).is_err());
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
            HeldSignalCallError::PayloadOverRegisteredLimit {
                stored_bytes: 6,
                limit_bytes: 3
            }
            .deploy_code(),
            Some(DeployCode::ValueOverRegisteredLimit)
        );
        let over_maximum = HeldSignalCallError::PayloadOverStoredMaximum {
            stored_bytes: STORED_VALUE_MAXIMUM + 1,
            limit_bytes: STORED_VALUE_MAXIMUM,
        };
        assert_eq!(
            over_maximum.invalid_call_code(),
            Some(InvalidCallCode::ValueTooLarge)
        );
    }
}
