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

use std::collections::BTreeSet;

use uuid::Uuid;

use crate::broker::outbox::{
    app_outbox_insert_statement, check_call_id_skew, declared_signal_of, encode_held_values,
    encode_outbox_signal_payload, encode_signal_payload, held_caller_command_statement, AppOutbox,
    CallerCommandKind, DeferredCallRecord, DeferredCallStorage, DeferredRunEntry, DeferredVerb,
    HeldPayloadTooLarge, HeldSignalCallError, OutboxError, PayloadBound, RunDefinition,
};
use crate::broker::registries::RetentionFamily;
use crate::core::config::app_databases::AppDatabaseName;
use crate::core::defaults::BATCH_ITEM_MAXIMUM;
use crate::core::history::identity::call_clock::CallClock;
use crate::core::history::rerun::caller::CallerTransactionId;
use crate::core::history::rerun::{
    CallerColumn, CallerStatement, CallerStatementRefused, CallerTransaction, CallerType, RowBound,
    RowShape,
};
use crate::core::value_codec::{ValueCodec, STORED_VALUE_MAXIMUM};
use crate::db::{ParameterType, TypedStatement};
use crate::operations::caller::runner::{CallerRun, CallerTxError};
use crate::operations::caller::values::{param, read, read_opt};
use crate::workflow_engine::signals::{PreparedSignal, SignalTargetKnowledge};

static READ_CLOCK_AND_LIMIT: TypedStatement = TypedStatement::new(
    "signal_held_read_clock",
    "SELECT horsies.horsies_now() AS db_now, horsies.horsies_clock_timestamp() AS called_at, \
            cs.stored_value_limit \
     FROM (SELECT 1) AS _probe LEFT JOIN horsies.horsies_cluster_settings cs ON true",
    &[],
);

const CLOCK_COLUMNS: &[CallerColumn] = &[
    CallerColumn {
        name: "db_now",
        value_type: CallerType::Timestamptz,
    },
    CallerColumn {
        name: "called_at",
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

/// The workflow classes, each with the period range that covers a call id.
static RESOLVE_WORKFLOW_CLASS_RANGES: TypedStatement = TypedStatement::new(
    "signal_held_resolve_class_ranges",
    "SELECT c.retention_class_id, c.kind, p.range_id \
     FROM horsies.horsies_retention_classes c \
     LEFT JOIN horsies.horsies_partition_ranges p \
       ON p.retention_class_id = c.retention_class_id \
      AND p.lower_id <= $1 \
      AND p.upper_id > $1 \
      AND p.state = 1 \
     WHERE c.family = $2 \
     ORDER BY c.retention_class_id",
    &[ParameterType::Uuid, ParameterType::Int2],
);

const CLASS_RANGE_COLUMNS: &[CallerColumn] = &[
    CallerColumn {
        name: "retention_class_id",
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
    /// The admission listed a range that is not a number, or listed none.
    #[error("{}", format_unreadable_range_list(.text))]
    RangeListUnreadable { text: String },
    /// The insert was refused and its list of refused ranges is missing.
    #[error("the held insert was refused and its not_open_ranges column is missing")]
    RangeListMissing,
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
            SignalCallerError::RangeListMissing => OutboxError::CorruptCommandRecord {
                reason: "the held insert was refused and its not_open_ranges column is missing"
                    .to_owned(),
            },
        }
    }
}

/// Reads the database clock and the registered stored value limit.
pub(crate) async fn read_clock_and_limit<T: CallerTransaction>(
    run: &mut CallerRun<'_, T>,
) -> Result<(CallClock, usize), SignalCallerError> {
    let statement = CallerStatement::with_shape(
        &READ_CLOCK_AND_LIMIT,
        Vec::new(),
        CLOCK_COLUMNS,
        RowShape::One,
    )?;
    let row = run.one(&statement).await?;
    let db_now = CallClock {
        transaction_start: read(&row, &statement, "db_now")?,
        called_at: read(&row, &statement, "called_at")?,
    };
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

/// What a held signal admits: the entries of the call (the call id in each
/// class that the run may have) and the open period ranges that cover them.
struct Admission {
    command_id: Uuid,
    /// The class that the error of a range that is not open names.
    named_class_id: i16,
    entries: Vec<(Uuid, i16)>,
    ranges: Vec<i32>,
}

/// The admission of a held signal.
///
/// A signal to a run that the call found admits the range of the call id in
/// the class of the run. A signal to a run that the call did not find has no
/// class to name: the run may start in the caller's own transaction, in any
/// workflow class. It admits the range of the call id in every registered
/// workflow class that has one open; a forever class has no range and adds
/// only its entry, so the answer of a lost call stays unknowable while a run
/// of a forever class may hold it.
async fn admission_of<T: CallerTransaction>(
    run: &mut CallerRun<'_, T>,
    prepared: &PreparedSignal,
) -> Result<Admission, SignalCallerError> {
    let command_id = prepared.request_id;
    let holding_class_id = prepared.target.retention_class_id;
    match prepared.target_knowledge {
        SignalTargetKnowledge::Located => {
            let entry = (command_id, holding_class_id);
            let range = resolve_range(run, entry).await?;
            Ok(Admission {
                command_id,
                named_class_id: holding_class_id,
                entries: vec![entry],
                ranges: range.into_iter().collect(),
            })
        }
        SignalTargetKnowledge::NotYetLocated => {
            admission_of_every_workflow_class(run, command_id, holding_class_id).await
        }
    }
}

/// The admission of a call id in every registered workflow class.
async fn admission_of_every_workflow_class<T: CallerTransaction>(
    run: &mut CallerRun<'_, T>,
    command_id: Uuid,
    holding_class_id: i16,
) -> Result<Admission, SignalCallerError> {
    let statement = CallerStatement::with_shape(
        &RESOLVE_WORKFLOW_CLASS_RANGES,
        vec![param(command_id), param(RetentionFamily::Workflow.as_i16())],
        CLASS_RANGE_COLUMNS,
        // The most entries of a deferred call bound the classes that one held
        // signal takes an entry of.
        RowShape::AtMost(RowBound::new(BATCH_ITEM_MAXIMUM).map_err(CallerTxError::from)?),
    )?;
    let rows = run.rows(&statement).await?;
    let mut entries = Vec::new();
    let mut ranges = BTreeSet::new();
    for row in rows.rows() {
        let class_id: i16 = read(row, &statement, "retention_class_id")?;
        let kind: i16 = read(row, &statement, "kind")?;
        let range_id: Option<i32> = read_opt(row, &statement, "range_id")?;
        match (kind, range_id) {
            (KIND_PERIOD, Some(range)) => {
                entries.push((command_id, class_id));
                let _new = ranges.insert(range);
            }
            // A period class with no open range over the call id holds no run
            // of this id: a run is created inside an open range of its class.
            (KIND_PERIOD, None) => {}
            (KIND_FOREVER, _) => entries.push((command_id, class_id)),
            (_, _) => {
                return Err(HeldSignalCallError::RetentionClassNotRegistered {
                    retention_class_id: class_id,
                }
                .into())
            }
        }
    }
    if entries.is_empty() {
        return Err(HeldSignalCallError::IdRangeNotOpen {
            command_id,
            retention_class_id: holding_class_id,
            range_id: None,
        }
        .into());
    }
    Ok(Admission {
        command_id,
        named_class_id: holding_class_id,
        entries,
        ranges: ranges.into_iter().collect(),
    })
}

/// Admits the ranges and inserts the held row with its relay notice, in one
/// statement.
async fn insert_held_row<T: CallerTransaction>(
    run: &mut CallerRun<'_, T>,
    admission: &Admission,
    payload: Vec<u8>,
) -> Result<CallerTransactionId, SignalCallerError> {
    let command_id = admission.command_id;
    let retention_class_id = admission.named_class_id;
    let statement = held_caller_command_statement(
        command_id,
        CallerCommandKind::Signal,
        payload,
        &admission.ranges,
    )
    .map_err(held_statement_error)?;
    let row = run.one(&statement).await?;
    let inserted: Option<Uuid> = read_opt(&row, &statement, "command_id")?;
    if inserted.is_some() {
        let xid: i64 = read(&row, &statement, "caller_transaction")?;
        return Ok(CallerTransactionId::from_i64(xid));
    }
    let not_open: Option<String> = read_opt(&row, &statement, "not_open_ranges")?;
    let text = not_open.ok_or(SignalCallerError::RangeListMissing)?;
    let first = first_refused_range(&text)?;
    Err(HeldSignalCallError::IdRangeNotOpen {
        command_id,
        retention_class_id,
        range_id: Some(first),
    }
    .into())
}

fn format_unreadable_range_list(text: &str) -> String {
    if text.split(',').map(str::trim).all(str::is_empty) {
        format!("the range admission listed no range id ({text:?})")
    } else {
        format!("the range admission listed {text:?}, which is not a range id")
    }
}

/// The first range id of the list that a refused held insert returned. Pure.
///
/// Errors: [`SignalCallerError::RangeListUnreadable`] for a list with no id
/// or with a text that is not a range id.
fn first_refused_range(text: &str) -> Result<i32, SignalCallerError> {
    let unreadable = || SignalCallerError::RangeListUnreadable {
        text: text.to_owned(),
    };
    let first = text
        .split(',')
        .map(str::trim)
        .find(|part| !part.is_empty())
        .ok_or_else(unreadable)?;
    first.parse::<i32>().map_err(|_| unreadable())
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
        prepared.held_origin(),
    )?;
    let admission = admission_of(run, prepared).await?;
    let caller_transaction = insert_held_row(run, &admission, payload).await?;
    Ok(HeldSignal {
        call: DeferredCallRecord {
            app_database,
            storage: DeferredCallStorage::SameDbHeld,
            verb: DeferredVerb::Signal,
            command_id,
            caller_transaction: Some(caller_transaction),
            run_entries: DeferredRunEntry::in_classes(&admission.entries),
            definition: RunDefinition::SignalTarget,
        },
        caller_transaction,
    })
}

/// The entry that an outbox call names for its target: the run in its class
/// when the call found the run, and a target not yet found otherwise. Pure.
fn outbox_entry_of(prepared: &PreparedSignal, command_id: Uuid) -> DeferredRunEntry {
    match prepared.target_knowledge {
        SignalTargetKnowledge::Located => {
            DeferredRunEntry::in_class(command_id, prepared.target.retention_class_id)
        }
        SignalTargetKnowledge::NotYetLocated => DeferredRunEntry::NotYetFound {
            call_id: command_id,
        },
    }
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
    let payload = encode_outbox_signal_payload(
        (prepared.target, prepared.target_knowledge),
        expected_workflow_name,
        &values,
        prepared.held_origin(),
    )?;
    let statement =
        app_outbox_insert_statement(outbox, command_id, CallerCommandKind::Signal, payload)
            .map_err(held_statement_error)?;
    let _row = run.one(&statement).await?;
    Ok(DeferredCallRecord {
        app_database: outbox.database().clone(),
        storage: DeferredCallStorage::SeparateAppOutbox,
        verb: DeferredVerb::Signal,
        command_id,
        caller_transaction: None,
        run_entries: vec![outbox_entry_of(prepared, command_id)],
        definition: RunDefinition::SignalTarget,
    })
}

#[cfg(test)]
/// The caller statements of the held signal, for the declared-column check
/// of the test adapter.
pub(crate) fn caller_statements_for_column_check() -> Vec<CallerStatement> {
    let build = |statement: &TypedStatement, columns: &'static [CallerColumn], shape: RowShape| {
        crate::core::history::rerun::caller::with_ignored_parameters(statement, columns, shape)
            .unwrap_or_else(|refused| panic!("statement `{}` builds: {refused}", statement.name()))
    };
    vec![
        build(&READ_CLOCK_AND_LIMIT, CLOCK_COLUMNS, RowShape::One),
        build(&RESOLVE_WORKFLOW_RANGE, RANGE_COLUMNS, RowShape::One),
        build(
            &RESOLVE_WORKFLOW_CLASS_RANGES,
            CLASS_RANGE_COLUMNS,
            RowShape::AtMost(RowBound::new(BATCH_ITEM_MAXIMUM).expect("the batch bound")),
        ),
    ]
}

#[cfg(test)]
mod tests;
