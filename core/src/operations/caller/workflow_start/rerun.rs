//! The operation `RerunWorkflowRunInCaller`: the rerun of a workflow run in
//! the caller's transaction.
//!
//! The call first reads and checks its source on the client's own pool (the
//! prelude: a failure there leaves the caller's transaction untouched and
//! answers `TransientError` or a refusal). Then it writes on the caller's
//! transaction: see [`write_workflow_rerun_in_caller`].

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::broker::outbox::HeldCallOrigin;
use crate::client::Connected;
use crate::core::config::app_databases::AppDatabaseName;
use crate::core::history::rerun::{
    prepare_workflow_rerun_in_caller, write_workflow_rerun_in_caller, CallerCommit,
    CallerRerunWriteError, CallerTransaction, CallerWorkflowRerunOutcome, WorkflowRerunRequest,
};
use crate::operations::caller::database::CallerDatabase;
use crate::operations::caller::runner::CallerRun;
use crate::operations::caller::workflow_start::answer::{held_failure, transaction_site};
use crate::operations::refusal_sets::{DEPLOY_CODES, INVALID_CALL_CODES, TRANSIENT_CODES};
use crate::operations::{
    sealed, CallName, CallSite, CallerOperation, LostReplyRepair, OperationFuture, StatementAccess,
};
use crate::refusal::{Failure, RefusalCode, RefusalOf, RunId, SubjectTarget, WorkflowRunId};
use crate::refusal_set;
use crate::workflow_engine::start_statement::inline::InlineStartError;

/// A rerun of an ended workflow run that did not complete, in the caller's
/// transaction (v9: `transaction.rerun` and `transaction.rerun_keyed` of a
/// workflow run, and the `OutboxTransaction` forms).
#[derive(Debug, Clone)]
pub struct RerunWorkflowRunInCaller {
    request: WorkflowRerunRequest,
    database: CallerDatabase,
    main_database: AppDatabaseName,
    origin: HeldCallOrigin,
}

impl RerunWorkflowRunInCaller {
    /// The rerun of `request` in a transaction on `database`;
    /// `main_database` is the name of the horsies database for its record.
    pub(crate) fn new(
        request: WorkflowRerunRequest,
        database: CallerDatabase,
        main_database: AppDatabaseName,
    ) -> Self {
        Self {
            request,
            database,
            main_database,
            origin: HeldCallOrigin::Caller,
        }
    }

    /// This rerun with its held-call origin (a database step). Pure.
    pub(crate) const fn with_origin(mut self, origin: HeldCallOrigin) -> Self {
        self.origin = origin;
        self
    }

    pub(crate) async fn apply_with_pool<T: CallerTransaction>(
        self,
        pool: &crate::db::CorePool,
        log: crate::broker::core_rows::StatementLog,
        codec: &dyn crate::core::value_codec::ValueCodec,
        caller: &mut T,
    ) -> Result<CallerCommit<CallerWorkflowRerunOutcome>, crate::refusal::Failure> {
        let prelude = prelude_site();
        let (command, definition) =
            prepare_workflow_rerun_in_caller(pool, log, Some(codec), &self.request, &self.database)
                .await
                .map_err(|error| error.failure(&prelude))?;
        let app_database = match &self.database {
            CallerDatabase::Horsies => self.main_database.clone(),
            CallerDatabase::App(outbox) => outbox.database().clone(),
        };
        let mut run = CallerRun::new(caller);
        write_workflow_rerun_in_caller(
            &mut run,
            app_database,
            &self.database,
            &self.request.key,
            &command,
            &definition,
            self.origin,
        )
        .await
        .map_err(|error| write_failure(error, &transaction_site(Self::CALL)))
    }
}

/// The site of the own-pool steps that run before the caller's statements:
/// they read, and write only a pair that is never deleted, so a lost reply is
/// a lost connection.
fn prelude_site() -> CallSite {
    CallSite {
        call: CallName::Rerun,
        access: StatementAccess::ReadOnly,
        lost_reply: LostReplyRepair::ReadOnly,
    }
}

/// The failure of the write on the caller's transaction.
fn write_failure(error: CallerRerunWriteError, site: &CallSite) -> Failure {
    match error {
        CallerRerunWriteError::Held(held) => held_failure(held, site),
        CallerRerunWriteError::Inline(InlineStartError::Start(start)) => start.failure(site),
        CallerRerunWriteError::Inline(InlineStartError::Statement(statement)) => {
            statement.failure(site)
        }
    }
}

impl sealed::Sealed for RerunWorkflowRunInCaller {}

impl CallerOperation for RerunWorkflowRunInCaller {
    const CALL: CallName = CallName::Rerun;
    const REFUSALS: &'static [RefusalCode] = refusal_set![
        &[
            RefusalCode::RerunRefusedSourceCompleted,
            RefusalCode::RerunRefusedSourceNotEnded,
            RefusalCode::RerunSourceIsChild,
            RefusalCode::RunNotFound,
            RefusalCode::RunDroppedByRetention,
            RefusalCode::RunNotFoundMayStillCommit,
            RefusalCode::RunOfAnotherDefinition,
            RefusalCode::CallerTransactionFailed,
        ],
        INVALID_CALL_CODES,
        DEPLOY_CODES,
        TRANSIENT_CODES,
    ];
    type Answer = CallerWorkflowRerunOutcome;

    fn target(&self) -> SubjectTarget {
        SubjectTarget::Run(RunId::Workflow(WorkflowRunId::new(
            self.request.source.workflow_run_id,
        )))
    }

    fn apply<'a, T: CallerTransaction>(
        self,
        on: &'a Connected,
        caller: &'a mut T,
    ) -> OperationFuture<'a, CallerCommit<Self::Answer>> {
        Box::pin(async move {
            let prelude = prelude_site();
            let pools = on.open_pools().map_err(|error| error.failure(&prelude))?;
            self.apply_with_pool(
                pools.main(),
                on.statement_log(),
                on.codec().as_ref(),
                caller,
            )
            .await
        })
    }
}
