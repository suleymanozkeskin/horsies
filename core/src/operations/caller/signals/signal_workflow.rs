//! The operation `SignalWorkflowInCaller`: v9 `signal` in the caller's
//! transaction (`app.transaction(conn).signal` and
//! `app.transaction(conn, database=...).signal`).
//!
//! The call is always deferred: its row is held (Perennial database) or
//! outboxed (separate app database), and `call_answer` reads its answer after
//! the caller commits.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::client_calls::refusal_of::RefusalOf;
use crate::operations::caller::runner::CallerRun;
use crate::operations::caller::signals::held::{
    hold_signal_in_outbox, hold_signal_on_perennial, HeldSignal,
};
use crate::operations::caller::workflow_start::answer::held_failure;
use crate::operations::refusal_sets::{DEPLOY_CODES, INVALID_CALL_CODES, TRANSIENT_CODES};
use crate::operations::sends::signals::SignalWorkflow;
use crate::operations::{
    CallName, CallSite, CallerOperation, LostReplyRepair, OperationFuture, StatementAccess,
};
use crate::refusal_set;
use perennial_core_model::core::config::app_databases::AppDatabaseName;
use perennial_core_model::core::operation_form::sealed;
use perennial_core_model::refusal::{Refusal, RefusalCode, RunId, SubjectTarget, WorkflowRunId};
use perennial_core_store::broker::connected::Connected;
use perennial_core_store::broker::outbox::call_names::OutboxRow;
use perennial_core_store::broker::outbox::{AppOutbox, DeferredCallRecord, HeldCallOrigin};
use perennial_core_store::history::rerun::caller::OwedAtCommit;
use perennial_core_store::history::rerun::{CallerCommit, CallerTransaction};
use perennial_core_store::workflow_engine::signals::{
    PreparedSignal, SignalSendRequest, SignalTargetKnowledge,
};

/// Where the signal is written.
#[derive(Debug, Clone)]
enum Storage {
    /// Held in `perennial_caller_commands`; `app_database` names the app in the
    /// held call that `call_answer` reads.
    Engine { app_database: AppDatabaseName },
    /// Outboxed on the separate app database from a prepared call.
    Outbox(AppOutbox),
    /// The outbox row written at the call with names and encoded values.
    OutboxRow {
        row: OutboxRow,
        target_run_id: uuid::Uuid,
    },
}

/// One signal in the caller's transaction.
#[derive(Debug, Clone)]
pub struct SignalWorkflowInCaller {
    prepared: Option<PreparedSignal>,
    storage: Storage,
    origin: HeldCallOrigin,
}

/// What a signal in the caller's transaction wrote.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SignalInCallerAnswer {
    /// Held on the Perennial database, with the id of the caller's transaction.
    Held(HeldSignal),
    /// Outboxed on the separate app database.
    Outboxed { call: DeferredCallRecord },
}

/// The signal of `request`, prepared. For a run that the call did not find,
/// the class of the request is the class that holds the call. Pure.
///
/// Errors: the [`Refusal`] of a request that its bounds refuse.
fn prepared_for(
    request: SignalSendRequest,
    knowledge: SignalTargetKnowledge,
) -> Result<PreparedSignal, Refusal> {
    let holding_class_id = request.target.retention_class_id;
    let prepared = SignalWorkflow::prepare(request)?.into_prepared();
    Ok(match knowledge {
        SignalTargetKnowledge::Located => prepared,
        SignalTargetKnowledge::NotYetLocated => prepared.for_run_not_yet_located(holding_class_id),
    })
}

impl SignalWorkflowInCaller {
    /// This signal with its held-call origin (a database step). Pure.
    pub(crate) fn with_origin(mut self, origin: HeldCallOrigin) -> Self {
        self.origin = origin;
        match self.prepared.as_mut() {
            Some(prepared) => prepared.sender = origin.signal_sender(),
            None => assert!(
                matches!(origin, HeldCallOrigin::Caller),
                "a signal of an outbox row is a call of the caller's own transaction, never of a \
                 database step"
            ),
        }
        self
    }

    /// Runs this signal on the transaction of `run`.
    pub(crate) async fn apply_with_codec<T: CallerTransaction>(
        self,
        codec: &dyn perennial_core_model::core::value_codec::ValueCodec,
        mut run: CallerRun<'_, T>,
    ) -> Result<CallerCommit<SignalInCallerAnswer>, perennial_core_model::refusal::Failure> {
        let site = CallSite {
            call: CallName::Signal,
            access: StatementAccess::CallerTransaction,
            lost_reply: LostReplyRepair::ReadOnly,
        };
        match &self.storage {
            Storage::Engine { app_database } => {
                let prepared = self
                    .prepared
                    .as_ref()
                    .expect("a Perennial signal carries its prepared call");
                hold_signal_on_perennial(&mut run, Some(codec), prepared, app_database.clone())
                    .await
                    .map(|held| {
                        let owed = OwedAtCommit::Notices(held.caller_transaction);
                        CallerCommit::new(SignalInCallerAnswer::Held(held), owed)
                    })
                    .map_err(|error| error.failure(&site))
            }
            Storage::Outbox(outbox) => {
                let prepared = self
                    .prepared
                    .as_ref()
                    .expect("a prepared outbox signal carries its prepared call");
                hold_signal_in_outbox(&mut run, Some(codec), prepared, outbox)
                    .await
                    .map(|call| {
                        CallerCommit::new(
                            SignalInCallerAnswer::Outboxed { call },
                            OwedAtCommit::Nothing,
                        )
                    })
                    .map_err(|error| error.failure(&site))
            }
            Storage::OutboxRow { row, .. } => row
                .clone()
                .write(&mut run)
                .await
                .map(|call| {
                    CallerCommit::new(
                        SignalInCallerAnswer::Outboxed { call },
                        OwedAtCommit::Nothing,
                    )
                })
                .map_err(|error| held_failure(error, &site)),
        }
    }

    /// The outbox call `row` with its target run id, written at the call. Pure.
    pub(crate) fn outbox(row: OutboxRow, target_run_id: uuid::Uuid) -> Self {
        Self {
            prepared: None,
            storage: Storage::OutboxRow { row, target_run_id },
            origin: HeldCallOrigin::Caller,
        }
    }

    /// The signal of `request`, held on the Perennial database of the caller's
    /// connection. Pure.
    ///
    /// Errors: the [`Refusal`] of a request that its bounds refuse.
    pub(crate) fn on_perennial(
        request: SignalSendRequest,
        knowledge: SignalTargetKnowledge,
        app_database: AppDatabaseName,
    ) -> Result<Self, Refusal> {
        Ok(Self {
            prepared: Some(prepared_for(request, knowledge)?),
            storage: Storage::Engine { app_database },
            origin: HeldCallOrigin::Caller,
        })
    }

    /// The signal of `request`, outboxed on the separate app database of
    /// `outbox`. Pure.
    ///
    /// Errors: the [`Refusal`] of a request that its bounds refuse.
    pub(crate) fn on_outbox(
        request: SignalSendRequest,
        knowledge: SignalTargetKnowledge,
        outbox: AppOutbox,
    ) -> Result<Self, Refusal> {
        Ok(Self {
            prepared: Some(prepared_for(request, knowledge)?),
            storage: Storage::Outbox(outbox),
            origin: HeldCallOrigin::Caller,
        })
    }
}

impl perennial_core_model::core::operation_form::sealed::Sealed for SignalWorkflowInCaller {}

impl CallerOperation for SignalWorkflowInCaller {
    const CALL: CallName = CallName::Signal;

    /// The v9 caller transaction union (`CallerTransactionFailed`,
    /// `InvalidCall`, `DeployError`) and `TransientError` (the lazy connect
    /// failed before the caller's statements ran). An absent run is no
    /// refusal: the signal is held, and `call_answer` names the absence.
    const REFUSALS: &'static [RefusalCode] = refusal_set![
        &[RefusalCode::CallerTransactionFailed],
        INVALID_CALL_CODES,
        DEPLOY_CODES,
        TRANSIENT_CODES,
    ];

    type Answer = SignalInCallerAnswer;

    fn target(&self) -> SubjectTarget {
        let run_id = match &self.storage {
            Storage::OutboxRow { target_run_id, .. } => *target_run_id,
            Storage::Engine { .. } | Storage::Outbox(_) => {
                self.prepared
                    .as_ref()
                    .expect("a prepared signal carries its target")
                    .target()
                    .workflow_run_id
            }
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
    ) -> OperationFuture<'a, CallerCommit<SignalInCallerAnswer>> {
        Box::pin(self.apply_with_codec(on.codec().as_ref(), CallerRun::of_client(caller, on)))
    }
}
