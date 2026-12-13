//! A signal held in the caller's transaction.
//!
//! A signal takes the receiving run's lock, so it never runs in the caller's
//! transaction: the call writes one row with the typed payload, and the relay
//! applies it after the caller commits. On the horsies database the row is
//! held in `horsies_caller_commands` (kind 2); on a separate app database it
//! is an outbox row. Both writes are statements on the caller's transaction
//! ([`CallerRun`]). Neither commits, rolls back or begins a transaction.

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

use crate::broker::outbox::{
    app_outbox_insert_statement, check_call_id_skew, declared_signal_of, encode_held_values,
    encode_signal_payload, held_caller_command_statement, AppOutbox, CallerCommandKind,
    DeferredCallRecord, DeferredCallStorage, HeldPayloadTooLarge, HeldSignalCallError, OutboxError,
    PayloadBound,
};
use crate::broker::registries::RetentionFamily;
use crate::core::config::app_databases::AppDatabaseName;
use crate::core::history::rerun::caller::CallerTransactionId;
use crate::core::history::rerun::{
    CallerColumn, CallerStatement, CallerStatementRefused, CallerTransaction, CallerType, RowShape,
};
use crate::core::value_codec::{ValueCodec, STORED_VALUE_MAXIMUM};
use crate::db::{ParameterType, TypedStatement};
use crate::operations::caller::runner::{CallerRun, CallerTxError};
use crate::operations::caller::values::{param, read, read_opt};
use crate::workflow_engine::signals::PreparedSignal;

static READ_CLOCK_AND_LIMIT: TypedStatement = TypedStatement::new(
    "signal_held_read_clock",
    "SELECT horsies.horsies_now() AS db_now, cs.stored_value_limit \
     FROM (SELECT 1) AS _probe LEFT JOIN horsies.horsies_cluster_settings cs ON true",
    &[],
);

const CLOCK_COLUMNS: &[CallerColumn] = &[
    CallerColumn {
        name: "db_now",
        value_type: CallerType::Timestamptz,
    },
    CallerColumn {
        name: "stored_value_limit",
        value_type: CallerType::Int8,
    },
];

static RESOLVE_WORKFLOW_RANGE: TypedStatement = TypedStatement::new(
    "signal_held_resolve_range",
    "SELECT u.item_index, c.family, c.kind, p.range_id \
     FROM unnest($1::integer[], $2::smallint[], $3::uuid[]) \
          AS u(item_index, retention_class_id, workflow_run_id) \
     LEFT JOIN horsies.horsies_retention_classes c ON c.retention_class_id = u.retention_class_id \
     LEFT JOIN horsies.horsies_partition_ranges p \
       ON p.retention_class_id = u.retention_class_id \
      AND p.lower_id <= u.workflow_run_id \
      AND p.upper_id > u.workflow_run_id \
     ORDER BY u.item_index",
    &[
        ParameterType::Int4Array,
        ParameterType::Int2Array,
        ParameterType::UuidArray,
    ],
);

const RANGE_COLUMNS: &[CallerColumn] = &[
    CallerColumn {
        name: "item_index",
        value_type: CallerType::Int4,
    },
    CallerColumn {
        name: "family",
        value_type: CallerType::Int2,
    },
    CallerColumn {
        name: "kind",
        value_type: CallerType::Int2,
    },
    CallerColumn {
        name: "range_id",
        value_type: CallerType::Int4,
    },
];

/// The retention class kind code of a period class, and of a forever class,
/// in `horsies_retention_classes.kind`.
const KIND_PERIOD: i16 = 1;
const KIND_FOREVER: i16 = 2;

/// A signal held on the horsies database: the call that `call_answer` reads
/// later and the id of the caller's transaction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HeldSignal {
    pub call: DeferredCallRecord,
    pub(crate) caller_transaction: CallerTransactionId,
}

/// Why a signal was not held. The caller's transaction stays usable except
/// where [`SignalCallerError::Tx`] says the driver failed a statement.
#[derive(Debug, thiserror::Error)]
pub enum SignalCallerError {
    /// The call is refused at the call: nothing is written.
    #[error(transparent)]
    Held(#[from] HeldSignalCallError),
    /// The payload of the held row passes `CALLER_COMMAND_PAYLOAD_MAXIMUM`.
    #[error(transparent)]
    PayloadTooLarge(#[from] HeldPayloadTooLarge),
    /// A statement on the caller's transaction failed.
    #[error(transparent)]
    Tx(#[from] CallerTxError),
    /// The admission listed a range that is not a number.
    #[error("the range admission listed {text:?}, which is not a range id")]
    RangeListUnreadable { text: String },
}

impl From<CallerStatementRefused> for SignalCallerError {
    fn from(error: CallerStatementRefused) -> Self {
        Self::Tx(CallerTxError::StatementBuild(error))
    }
}

impl From<SignalCallerError> for OutboxError {
    fn from(error: SignalCallerError) -> Self {
        match error {
            SignalCallerError::Held(error) => OutboxError::HeldSignal(error),
            SignalCallerError::PayloadTooLarge(error) => OutboxError::from(error),
            SignalCallerError::Tx(error) => OutboxError::CorruptCommandRecord {
                reason: error.to_string(),
            },
            SignalCallerError::RangeListUnreadable { text } => OutboxError::CorruptCommandRecord {
                reason: format!("range admission listed {text:?}"),
            },
        }
    }
}

/// Reads the database clock and the registered stored value limit.
pub(crate) async fn read_clock_and_limit<T: CallerTransaction>(
    run: &mut CallerRun<'_, T>,
) -> Result<(DateTime<Utc>, usize), SignalCallerError> {
    let statement = CallerStatement::with_shape(
        &READ_CLOCK_AND_LIMIT,
        Vec::new(),
        CLOCK_COLUMNS,
        RowShape::One,
    )?;
    let row = run.one(&statement).await?;
    let db_now: DateTime<Utc> = read(&row, &statement, "db_now")?;
    let limit: Option<i64> = read_opt(&row, &statement, "stored_value_limit")?;
    let Some(limit) = limit else {
        return Err(HeldSignalCallError::ClusterSettingsNotRegistered.into());
    };
    let limit_bytes = usize::try_from(limit)
        .unwrap_or(STORED_VALUE_MAXIMUM)
        .min(STORED_VALUE_MAXIMUM);
    Ok((db_now, limit_bytes))
}

/// The period range that covers the call id in the receiving run's class,
/// or none for a forever class.
async fn resolve_range<T: CallerTransaction>(
    run: &mut CallerRun<'_, T>,
    entry: (Uuid, i16),
) -> Result<Option<i32>, SignalCallerError> {
    let (command_id, retention_class_id) = entry;
    let statement = CallerStatement::with_shape(
        &RESOLVE_WORKFLOW_RANGE,
        vec![
            param(vec![0_i32]),
            param(vec![retention_class_id]),
            param(vec![command_id]),
        ],
        RANGE_COLUMNS,
        RowShape::One,
    )?;
    let row = run.one(&statement).await?;
    let family: Option<i16> = read_opt(&row, &statement, "family")?;
    let kind: Option<i16> = read_opt(&row, &statement, "kind")?;
    let range_id: Option<i32> = read_opt(&row, &statement, "range_id")?;
    let workflow_class = family == Some(RetentionFamily::Workflow.as_i16());
    match (workflow_class, kind, range_id) {
        (true, Some(KIND_PERIOD), Some(range)) => Ok(Some(range)),
        (true, Some(KIND_PERIOD), None) => Err(HeldSignalCallError::IdRangeNotOpen {
            command_id,
            retention_class_id,
            range_id: None,
        }
        .into()),
        (true, Some(KIND_FOREVER), _) => Ok(None),
        (true | false, _, _) => {
            Err(HeldSignalCallError::RetentionClassNotRegistered { retention_class_id }.into())
        }
    }
}

/// Admits the range and inserts the held row with its relay notice, in one
/// statement.
async fn insert_held_row<T: CallerTransaction>(
    run: &mut CallerRun<'_, T>,
    entry: (Uuid, i16),
    range: Option<i32>,
    payload: Vec<u8>,
) -> Result<CallerTransactionId, SignalCallerError> {
    let (command_id, retention_class_id) = entry;
    let ranges: Vec<i32> = range.into_iter().collect();
    let statement =
        held_caller_command_statement(command_id, CallerCommandKind::Signal, payload, &ranges)
            .map_err(held_statement_error)?;
    let row = run.one(&statement).await?;
    let inserted: Option<Uuid> = read_opt(&row, &statement, "command_id")?;
    if inserted.is_some() {
        let xid: i64 = read(&row, &statement, "caller_transaction")?;
        return Ok(CallerTransactionId::from_i64(xid));
    }
    let not_open: Option<String> = read_opt(&row, &statement, "not_open_ranges")?;
    let text = not_open.unwrap_or_default();
    let first = match text.split(',').map(str::trim).find(|part| !part.is_empty()) {
        Some(part) => Some(
            part.parse::<i32>()
                .map_err(|_| SignalCallerError::RangeListUnreadable { text: text.clone() })?,
        ),
        None => None,
    };
    Err(HeldSignalCallError::IdRangeNotOpen {
        command_id,
        retention_class_id,
        range_id: first,
    }
    .into())
}

/// The failure of building a held statement: a refused statement build is a
/// defect of the core; a payload over its maximum is the call's own refusal.
/// The statement builder makes only these two and an invalid command id; any
/// other [`OutboxError`] it cannot make is read as the driver failing outside
/// the server.
#[expect(
    clippy::wildcard_enum_match_arm,
    reason = "OutboxError has 17 variants; the statement builder makes three of them"
)]
fn held_statement_error(error: OutboxError) -> SignalCallerError {
    match error {
        OutboxError::StatementBuild(refused) => refused.into(),
        OutboxError::PayloadOverMaximum {
            actual_bytes,
            limit_bytes,
        } => HeldPayloadTooLarge {
            actual_bytes,
            limit_bytes,
        }
        .into(),
        other => SignalCallerError::Tx(CallerTxError::Driver {
            sqlstate: crate::core::history::rerun::SqlStateOf::NotADatabaseError,
            message: other.to_string(),
        }),
    }
}

/// Holds `prepared` in the caller's open transaction on the horsies database
/// (caller command kind 2; the command id is the signal's request id). The
/// call admits the id range of its command id in the receiving run's class,
/// so `call_answer` can tell a call that never committed.
///
/// Writes one row on the caller's transaction and reads two statements before
/// it. Never commits and never rolls back. Errors: [`SignalCallerError`].
pub async fn hold_signal_on_horsies<T: CallerTransaction>(
    run: &mut CallerRun<'_, T>,
    codec: Option<&dyn ValueCodec>,
    prepared: &PreparedSignal,
    app_database: AppDatabaseName,
) -> Result<HeldSignal, SignalCallerError> {
    let command_id = prepared.request_id;
    let (db_now, limit_bytes) = read_clock_and_limit(run).await?;
    check_call_id_skew(command_id, db_now)?;
    let bound = PayloadBound::Registered { limit_bytes };
    let values = encode_held_values(codec, prepared, command_id, bound)?;
    let (_, expected_workflow_name) = declared_signal_of(prepared);
    let payload = encode_signal_payload(
        (prepared.target, prepared.target_knowledge),
        expected_workflow_name,
        &values,
    )?;
    let entry = (command_id, prepared.target.retention_class_id);
    let range = resolve_range(run, entry).await?;
    let caller_transaction = insert_held_row(run, entry, range, payload).await?;
    Ok(HeldSignal {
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

/// Writes `prepared` as an outbox row of kind 2 in the caller's open
/// transaction on the separate app database of `outbox`, under the shared call
/// lock. The payload is bounded by the stored value maximum; the relay checks
/// the registered limit when it encodes the payload for the receiving run.
///
/// Never commits and never rolls back. Errors: [`SignalCallerError`].
pub async fn hold_signal_in_outbox<T: CallerTransaction>(
    run: &mut CallerRun<'_, T>,
    codec: Option<&dyn ValueCodec>,
    prepared: &PreparedSignal,
    outbox: &AppOutbox,
) -> Result<DeferredCallRecord, SignalCallerError> {
    let command_id = prepared.request_id;
    let values = encode_held_values(codec, prepared, command_id, PayloadBound::StoredMaximum)?;
    let (_, expected_workflow_name) = declared_signal_of(prepared);
    let payload = encode_signal_payload(
        (prepared.target, prepared.target_knowledge),
        expected_workflow_name,
        &values,
    )?;
    let statement =
        app_outbox_insert_statement(outbox, command_id, CallerCommandKind::Signal, payload)
            .map_err(held_statement_error)?;
    let _row = run.one(&statement).await?;
    Ok(DeferredCallRecord {
        app_database: outbox.database().clone(),
        storage: DeferredCallStorage::SeparateAppOutbox,
        kind: CallerCommandKind::Signal,
        command_id,
        run_entries: vec![(command_id, prepared.target.retention_class_id)],
    })
}

#[cfg(test)]
mod tests;
