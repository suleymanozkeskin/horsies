//! A signal-or-start held in the caller's transaction on the Perennial database.
//!
//! One row (caller command kind 5) holds the keyed start and its signal, and
//! the relay applies it after the caller commits. The write is made of
//! statements on the caller's transaction ([`CallerRun`]). It does not commit,
//! roll back or begin a transaction.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::broker::caller_transaction::held_call::HeldCallAnswer;
use crate::broker::caller_transaction::held_signal::{read_clock_and_limit, SignalCallerError};
use crate::broker::caller_transaction::runner::{CallerRun, CallerTxError};
use crate::broker::outbox::{
    encode_held_values, encode_signal_or_start_payload, hold_starts_in_caller, run_entries_of,
    DeferredCallRecord, DeferredCallStorage, DeferredVerb, HeldPayloadTooLarge,
    HeldSignalCallError, HeldWrite, HeldWriteError, PayloadBound, RunDefinition,
};
use crate::core::config::app_databases::AppDatabaseName;
use crate::core::history::rerun::CallerTransaction;
use crate::core::value_codec::ValueCodec;
use crate::workflow_engine::signals::PreparedSignalOrStart;

/// Why the held write of a signal-or-start did not complete.
#[derive(Debug, thiserror::Error)]
pub enum SignalOrStartHeldError {
    /// The signal side: its values, its bounds, or a read of the write.
    #[error(transparent)]
    Signal(#[from] SignalCallerError),
    /// The start side or the row: the start's bounds, the id, the statement.
    #[error(transparent)]
    Write(#[from] HeldWriteError),
}

impl From<HeldSignalCallError> for SignalOrStartHeldError {
    fn from(error: HeldSignalCallError) -> Self {
        Self::Signal(SignalCallerError::Held(error))
    }
}

impl From<HeldPayloadTooLarge> for SignalOrStartHeldError {
    fn from(error: HeldPayloadTooLarge) -> Self {
        Self::Signal(SignalCallerError::PayloadTooLarge(error))
    }
}

impl From<CallerTxError> for SignalOrStartHeldError {
    fn from(error: CallerTxError) -> Self {
        Self::Write(HeldWriteError::Statement(error))
    }
}

/// Holds `prepared` in the caller's open transaction on the Perennial database
/// (caller command kind 5; the command id is the new run's id, which is also
/// the signal's request id). The start is checked as a held start is, and the
/// signal's values are encoded against the registered stored value limit.
///
/// Reads the clock and the limit, writes one row. Never commits and never rolls
/// back. Errors: [`SignalOrStartHeldError`].
pub(crate) async fn hold_signal_or_start_on_perennial<T: CallerTransaction>(
    run: &mut CallerRun<'_, T>,
    codec: Option<&dyn ValueCodec>,
    prepared: &PreparedSignalOrStart,
    definition: &RunDefinition,
    app_database: AppDatabaseName,
) -> Result<HeldCallAnswer, SignalOrStartHeldError> {
    let start = &prepared.start;
    let command_id = start.workflow_run_id;
    let (_, limit_bytes) = read_clock_and_limit(run).await?;
    let bound = PayloadBound::Registered { limit_bytes };
    let values = encode_held_values(codec, &prepared.signal, command_id, bound)?;
    let payload = encode_signal_or_start_payload(start, &values, prepared.signal.held_origin())?;
    let held = HeldWrite {
        command_id,
        verb: DeferredVerb::SignalOrStart,
        payload: &payload,
        definition: definition.clone(),
    };
    let items = std::slice::from_ref(start);
    let caller_transaction = hold_starts_in_caller(run, &held, items).await?;
    Ok(HeldCallAnswer::SameDatabase {
        call: DeferredCallRecord {
            app_database,
            storage: DeferredCallStorage::SameDbHeld,
            verb: DeferredVerb::SignalOrStart,
            command_id,
            caller_transaction: Some(caller_transaction),
            run_entries: run_entries_of(items),
            definition: definition.clone(),
        },
        caller_transaction_xid: caller_transaction.as_i64(),
    })
}
