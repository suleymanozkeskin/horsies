//! The operation `RerunWorkflowRunInCaller`: the rerun of a workflow run in
//! the caller's transaction.
//!
//! The call first reads and checks its source on the client's own pool (the
//! prelude: a failure there leaves the caller's transaction untouched and
//! answers `TransientError` or a refusal). Then it writes on the caller's
//! transaction: see [`write_workflow_rerun_in_caller`]. A database step reads
//! and checks the source on its own transaction
//! ([`RerunWorkflowRunInCaller::apply_in_tx`]): in an isolated child process
//! that transaction holds the only connection.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::broker::core_rows::StatementLog;
use crate::broker::outbox::call_names::OutboxRow;
use crate::broker::outbox::HeldCallOrigin;
use crate::client::Connected;
use crate::core::config::app_databases::AppDatabaseName;
use crate::core::history::rerun::caller::{OwedAtCommit, OwnTransaction};
use crate::core::history::rerun::workflow::prepare_workflow_rerun_in_tx;
use crate::core::history::rerun::{
    prepare_workflow_rerun_in_caller, write_workflow_rerun_in_caller, CallerCommit,
    CallerRerunWriteError, CallerTransaction, CallerWorkflowRerunOutcome, WorkflowRerunRequest,
};
use crate::core::value_codec::ValueCodec;
use crate::db::{Transaction, WorkDeadline};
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
enum RerunWorkflowSource {
    Prepared {
        request: WorkflowRerunRequest,
        database: CallerDatabase,
        main_database: AppDatabaseName,
    },
    Outbox {
        row: OutboxRow,
        source_workflow_run_id: uuid::Uuid,
    },
}

#[derive(Debug, Clone)]
pub struct RerunWorkflowRunInCaller {
    source: RerunWorkflowSource,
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
            source: RerunWorkflowSource::Prepared {
                request,
                database,
                main_database,
            },
            origin: HeldCallOrigin::Caller,
        }
    }

    /// The outbox call `row` in a transaction on `database`.
    pub(crate) fn new_outbox(
        row: OutboxRow,
        source_workflow_run_id: uuid::Uuid,
        database: CallerDatabase,
        main_database: AppDatabaseName,
    ) -> Self {
        let _ = (database, main_database);
        Self {
            source: RerunWorkflowSource::Outbox {
                row,
                source_workflow_run_id,
            },
            origin: HeldCallOrigin::Caller,
        }
    }

    /// This rerun with its held-call origin (a database step). Pure.
    pub(crate) const fn with_origin(mut self, origin: HeldCallOrigin) -> Self {
        self.origin = origin;
        self
    }

    /// Runs this rerun: the read of the source on `pool`, then the write on
    /// the transaction of `run`.
    pub(crate) async fn apply_with_pool<T: CallerTransaction>(
        self,
        pool: &crate::db::CorePool,
        log: crate::broker::core_rows::StatementLog,
        codec: &dyn crate::core::value_codec::ValueCodec,
        mut run: CallerRun<'_, T>,
    ) -> Result<CallerCommit<CallerWorkflowRerunOutcome>, crate::refusal::Failure> {
        let site = transaction_site(Self::CALL);
        let (request, database, main_database) = match self.source {
            RerunWorkflowSource::Prepared {
                request,
                database,
                main_database,
            } => (request, database, main_database),
            RerunWorkflowSource::Outbox { row, .. } => {
                return row
                    .write(&mut run)
                    .await
                    .map(|call| {
                        CallerCommit::new(
                            CallerWorkflowRerunOutcome::Deferred { call },
                            OwedAtCommit::Nothing,
                        )
                    })
                    .map_err(|error| held_failure(error, &site));
            }
        };
        let prelude = prelude_site();
        let (command, definition) =
            prepare_workflow_rerun_in_caller(pool, log, Some(codec), &request, &database)
                .await
                .map_err(|error| error.failure(&prelude))?;
        let app_database = match &database {
            CallerDatabase::Horsies => main_database,
            CallerDatabase::App(outbox) => outbox.database().clone(),
        };
        write_workflow_rerun_in_caller(
            &mut run,
            app_database,
            &database,
            &request.key,
            &command,
            &definition,
            self.origin,
        )
        .await
        .map_err(|error| write_failure(error, &site))
    }
}

impl RerunWorkflowRunInCaller {
    /// Runs this rerun on the open transaction `tx` of a database step: the
    /// reads of the source, the route priority pair and the write, with no
    /// other connection.
    ///
    /// Panics (a defect) on an outbox call: a step runs on the horsies
    /// database.
    pub(crate) async fn apply_in_tx(
        self,
        tx: &mut Transaction<'_>,
        log: StatementLog,
        codec: &dyn ValueCodec,
        deadline: WorkDeadline,
    ) -> Result<CallerCommit<CallerWorkflowRerunOutcome>, Failure> {
        let site = transaction_site(Self::CALL);
        let RerunWorkflowSource::Prepared {
            request,
            database: CallerDatabase::Horsies,
            main_database,
        } = self.source
        else {
            panic!("RerunWorkflowRunInCaller: a database step has no outbox call")
        };
        let (command, definition) =
            prepare_workflow_rerun_in_tx(tx, log, Some(codec), &request, deadline)
                .await
                .map_err(|error| error.failure(&site))?;
        let mut own = OwnTransaction::new(tx, deadline);
        let mut run = CallerRun::new(&mut own);
        write_workflow_rerun_in_caller(
            &mut run,
            main_database,
            &CallerDatabase::Horsies,
            &request.key,
            &command,
            &definition,
            self.origin,
        )
        .await
        .map_err(|error| write_failure(error, &site))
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
        let source_id = match &self.source {
            RerunWorkflowSource::Prepared { request, .. } => request.source.workflow_run_id,
            RerunWorkflowSource::Outbox {
                source_workflow_run_id,
                ..
            } => *source_workflow_run_id,
        };
        SubjectTarget::Run(RunId::Workflow(WorkflowRunId::new(source_id)))
    }

    fn is_outbox_call(&self) -> bool {
        match &self.source {
            RerunWorkflowSource::Prepared { database, .. } => {
                matches!(database, CallerDatabase::App(_))
            }
            RerunWorkflowSource::Outbox { .. } => true,
        }
    }

    fn apply<'a, T: CallerTransaction>(
        self,
        on: &'a Connected,
        caller: &'a mut T,
    ) -> OperationFuture<'a, CallerCommit<Self::Answer>> {
        Box::pin(async move {
            if matches!(self.source, RerunWorkflowSource::Outbox { .. }) {
                let site = transaction_site(Self::CALL);
                let RerunWorkflowSource::Outbox { row, .. } = self.source else {
                    unreachable!("an outbox rerun was matched above")
                };
                let mut run = CallerRun::new(caller);
                return row
                    .write(&mut run)
                    .await
                    .map(|call| {
                        CallerCommit::new(
                            CallerWorkflowRerunOutcome::Deferred { call },
                            OwedAtCommit::Nothing,
                        )
                    })
                    .map_err(|error| held_failure(error, &site));
            }
            let prelude = prelude_site();
            let pools = on.open_pools().map_err(|error| error.failure(&prelude))?;
            self.apply_with_pool(
                pools.main(),
                on.statement_log(),
                on.codec().as_ref(),
                CallerRun::of_client(caller, on),
            )
            .await
        })
    }
}
