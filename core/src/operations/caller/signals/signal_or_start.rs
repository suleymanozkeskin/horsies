//! The operation `SignalOrStartWorkflowInCaller`: v9 `signal_or_start` in the
//! caller's transaction (`app.transaction(conn).signal_or_start` and
//! `app.transaction(conn, database=...).signal_or_start`).
//!
//! The call is always deferred: one row (caller command kind 5) holds the
//! keyed start and its signal, on the horsies database or in the outbox of a
//! separate app database. The relay applies it after the caller commits, and
//! `call_answer` reads its answer. The call never commits and never rolls back
//! the caller's transaction.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::broker::outbox::call_names::OutboxRow;
use crate::broker::outbox::{
    encode_held_values, encode_signal_or_start_payload, hold_starts_in_caller, run_entries_of,
    write_outbox_row_in_caller, AppOutbox, DeferredCallRecord, DeferredCallStorage, DeferredVerb,
    HeldCallOrigin, HeldPayloadTooLarge, HeldSignalCallError, HeldWrite, HeldWriteError,
    PayloadBound, RunDefinition,
};
use crate::client::Connected;
use crate::core::config::app_databases::AppDatabaseName;
use crate::core::history::rerun::{CallerCommit, CallerTransaction};
use crate::core::value_codec::ValueCodec;
use crate::operations::caller::runner::{CallerRun, CallerTxError};
use crate::operations::caller::signals::held::{read_clock_and_limit, SignalCallerError};
use crate::operations::caller::workflow_start::answer::{
    held_failure, transaction_site, HeldCallAnswer,
};
use crate::operations::refusal_sets::{DEPLOY_CODES, INVALID_CALL_CODES, TRANSIENT_CODES};
use crate::operations::sends::signals::SignalOrStartWorkflow;
use crate::operations::{sealed, CallName, CallSite, CallerOperation, OperationFuture};
use crate::refusal::{
    Failure, Refusal, RefusalCode, RefusalOf, RunId, SubjectTarget, WorkflowRunId,
};
use crate::refusal_set;
use crate::workflow_engine::signals::{PreparedSignalOrStart, SignalOrStartRequest};

/// Where the call is written.
#[derive(Debug, Clone)]
enum Storage {
    /// Held in `horsies_caller_commands`; `app_database` names the app in the
    /// deferred call that `call_answer` reads.
    Horsies { app_database: AppDatabaseName },
    /// Outboxed on the separate app database from a prepared call.
    Outbox(AppOutbox),
    /// The outbox row written at the call with names and encoded values.
    OutboxRow {
        row: OutboxRow,
        new_run_id: uuid::Uuid,
    },
}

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

impl SignalOrStartHeldError {
    /// The failure of this error at `site`, the site of the statements on the
    /// caller's transaction.
    fn into_failure(self, site: &CallSite) -> Failure {
        match self {
            Self::Signal(error) => error.failure(site),
            Self::Write(error) => held_failure(error, site),
        }
    }
}

/// One signal-or-start in the caller's transaction.
#[derive(Debug, Clone)]
pub struct SignalOrStartWorkflowInCaller {
    prepared: Option<PreparedSignalOrStart>,
    definition: RunDefinition,
    storage: Storage,
    origin: HeldCallOrigin,
}

impl SignalOrStartWorkflowInCaller {
    /// This signal-or-start with its held-call origin (a database step). Pure.
    pub(crate) fn with_origin(mut self, origin: HeldCallOrigin) -> Self {
        self.origin = origin;
        match self.prepared.as_mut() {
            Some(prepared) => prepared.signal.sender = origin.signal_sender(),
            None => assert!(
                matches!(origin, HeldCallOrigin::Caller),
                "a signal-or-start of an outbox row is a call of the caller's own transaction, \
                 never of a database step"
            ),
        }
        self
    }

    pub(crate) async fn apply_with_codec<T: CallerTransaction>(
        self,
        codec: &dyn crate::core::value_codec::ValueCodec,
        caller: &mut T,
    ) -> Result<CallerCommit<HeldCallAnswer>, crate::refusal::Failure> {
        let site = transaction_site(CallName::SignalOrStart);
        let mut run = CallerRun::new(caller);
        match &self.storage {
            Storage::Horsies { app_database } => {
                let prepared = self
                    .prepared
                    .as_ref()
                    .expect("a horsies signal-or-start carries its prepared call");
                hold_signal_or_start_on_horsies(
                    &mut run,
                    Some(codec),
                    prepared,
                    &self.definition,
                    app_database.clone(),
                )
                .await
                .map(HeldCallAnswer::with_owed_notices)
                .map_err(|error| error.into_failure(&site))
            }
            Storage::Outbox(outbox) => {
                let prepared = self
                    .prepared
                    .as_ref()
                    .expect("a prepared outbox signal-or-start carries its prepared call");
                hold_signal_or_start_in_outbox(
                    &mut run,
                    Some(codec),
                    prepared,
                    &self.definition,
                    outbox,
                )
                .await
                .map(HeldCallAnswer::with_owed_notices)
                .map_err(|error| error.into_failure(&site))
            }
            Storage::OutboxRow { row, .. } => row
                .clone()
                .write(&mut run)
                .await
                .map(|call| {
                    CallerCommit::new(
                        HeldCallAnswer::AppOutbox { call },
                        crate::core::history::rerun::caller::OwedAtCommit::Nothing,
                    )
                })
                .map_err(|error| held_failure(error, &site)),
        }
    }

    /// The outbox call `row` with its new run id, written at the call. Pure.
    pub(crate) fn outbox(
        row: OutboxRow,
        definition: RunDefinition,
        new_run_id: uuid::Uuid,
    ) -> Self {
        Self {
            prepared: None,
            definition,
            storage: Storage::OutboxRow { row, new_run_id },
            origin: HeldCallOrigin::Caller,
        }
    }
    /// The call of `request`, held on the horsies database of the caller's
    /// connection. Pure.
    ///
    /// Errors: the [`Refusal`] of a request that its bounds refuse.
    pub(crate) fn on_horsies(
        request: SignalOrStartRequest,
        definition: RunDefinition,
        app_database: AppDatabaseName,
    ) -> Result<Self, Refusal> {
        Ok(Self {
            prepared: Some(SignalOrStartWorkflow::prepared_of(request)?),
            definition,
            storage: Storage::Horsies { app_database },
            origin: HeldCallOrigin::Caller,
        })
    }

    /// The call of `request`, outboxed on the separate app database of
    /// `outbox`. Pure.
    ///
    /// Errors: the [`Refusal`] of a request that its bounds refuse.
    pub(crate) fn on_outbox(
        request: SignalOrStartRequest,
        definition: RunDefinition,
        outbox: AppOutbox,
    ) -> Result<Self, Refusal> {
        Ok(Self {
            prepared: Some(SignalOrStartWorkflow::prepared_of(request)?),
            definition,
            storage: Storage::Outbox(outbox),
            origin: HeldCallOrigin::Caller,
        })
    }
}

/// Holds `prepared` in the caller's open transaction on the horsies database
/// (caller command kind 5; the command id is the new run's id, which is also
/// the signal's request id). The start is checked as a held start is, and the
/// signal's values are encoded against the registered stored value limit.
///
/// Reads the clock and the limit, writes one row. Never commits and never rolls
/// back. Errors: [`SignalOrStartHeldError`].
pub(crate) async fn hold_signal_or_start_on_horsies<T: CallerTransaction>(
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

/// Writes `prepared` as an outbox row of kind 5 in the caller's open
/// transaction on the separate app database of `outbox`, under the shared call
/// lock. The payload is bounded by the stored value maximum; the relay checks
/// the registered limit when it applies the row.
///
/// Never commits and never rolls back. Errors: [`SignalOrStartHeldError`].
pub(crate) async fn hold_signal_or_start_in_outbox<T: CallerTransaction>(
    run: &mut CallerRun<'_, T>,
    codec: Option<&dyn ValueCodec>,
    prepared: &PreparedSignalOrStart,
    definition: &RunDefinition,
    outbox: &AppOutbox,
) -> Result<HeldCallAnswer, SignalOrStartHeldError> {
    let start = &prepared.start;
    let command_id = start.workflow_run_id;
    let values = encode_held_values(
        codec,
        &prepared.signal,
        command_id,
        PayloadBound::StoredMaximum,
    )?;
    let payload = encode_signal_or_start_payload(start, &values, prepared.signal.held_origin())?;
    let held = HeldWrite {
        command_id,
        verb: DeferredVerb::SignalOrStart,
        payload: &payload,
        definition: definition.clone(),
    };
    let call = write_outbox_row_in_caller(
        run,
        outbox,
        &held,
        run_entries_of(std::slice::from_ref(start)),
    )
    .await?;
    Ok(HeldCallAnswer::AppOutbox { call })
}

impl sealed::Sealed for SignalOrStartWorkflowInCaller {}

impl CallerOperation for SignalOrStartWorkflowInCaller {
    const CALL: CallName = CallName::SignalOrStart;

    /// The v9 caller transaction union (`CallerTransactionFailed`,
    /// `InvalidCall`, `DeployError`) and `TransientError` (the lazy connect
    /// failed before the caller's statements ran).
    const REFUSALS: &'static [RefusalCode] = refusal_set![
        &[RefusalCode::CallerTransactionFailed],
        INVALID_CALL_CODES,
        DEPLOY_CODES,
        TRANSIENT_CODES,
    ];

    type Answer = HeldCallAnswer;

    fn target(&self) -> SubjectTarget {
        let run_id = match &self.storage {
            Storage::OutboxRow { new_run_id, .. } => *new_run_id,
            Storage::Horsies { .. } | Storage::Outbox(_) => self
                .prepared
                .as_ref()
                .expect("a prepared signal-or-start carries its new run")
                .new_run_id(),
        };
        SubjectTarget::Run(RunId::Workflow(WorkflowRunId::new(run_id)))
    }

    fn is_outbox_call(&self) -> bool {
        matches!(self.storage, Storage::OutboxRow { .. } | Storage::Outbox(_))
    }

    fn apply<'a, T: CallerTransaction>(
        self,
        on: &'a Connected,
        caller: &'a mut T,
    ) -> OperationFuture<'a, CallerCommit<HeldCallAnswer>> {
        Box::pin(self.apply_with_codec(on.codec().as_ref(), caller))
    }
}

#[cfg(test)]
mod tests;
