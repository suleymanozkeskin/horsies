//! The caller-transaction form of the task rerun: `RerunTaskRunInCaller` (v9
//! `transaction.rerun` and `rerun_keyed` of a task run).
//!
//! The source run is read on the client's own pool before the caller's
//! statements, so the caller's transaction never locks the old source leaf.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::broker::enqueue_task::RerunLineage;
use crate::broker::enqueue_task::SendMode;
use crate::broker::outbox::call_names::OutboxRow;
use crate::broker::outbox::task_caller::{outbox_rerun_with_origin, rerun_in_caller_with_origin};
use crate::broker::outbox::{CallerSendOutcome, DeferredCallRecord, HeldCallOrigin};
use crate::client::Connected;
use crate::core::config::app_databases::AppDatabaseName;
use crate::core::history::enqueue::PrepareSendConfig;
use crate::core::history::rerun::{
    prepare_task_rerun_on_pool, to_rerun_command_payload, CallerCommit, CallerRerunOutcome,
    CallerTransaction, PrepareTaskRerunOutcome,
};
use crate::operations::caller::database::CallerDatabase;
use crate::operations::caller::runner::CallerRun;
use crate::operations::caller::task_send::refusals::RERUN_TASK_IN_CALLER_REFUSALS;
use crate::operations::caller::task_send::send::{caller_site, prelude_site, queued};
use crate::operations::caller::workflow_start::answer::held_failure;
use crate::operations::sends::task_send::convert::rerun_refusal_failure;
use crate::operations::sends::task_send::RerunTaskRun;
use crate::operations::{sealed, CallCopy, CallName, CallerOperation, OperationFuture};
use crate::refusal::{RefusalCode, RefusalOf, RunId, SubjectTarget, TaskRunId};

/// The task rerun of a caller's transaction: prepared on the horsies
/// database, or an outbox row with names that the relay resolves.
#[derive(Debug, Clone)]
enum RerunSource {
    Prepared(Box<RerunTaskRun>),
    Outbox(Box<OutboxRow>),
}

/// Where a prepared task rerun goes: the caller's database, the app
/// database that it names, and the origin that a held call records.
#[derive(Debug, Clone)]
struct PreparedRerunTarget {
    database: CallerDatabase,
    app_database: AppDatabaseName,
    origin: HeldCallOrigin,
}

/// One task rerun in the caller's transaction.
#[derive(Debug, Clone)]
pub struct RerunTaskRunInCaller {
    source: RerunSource,
    source_task_run_id: uuid::Uuid,
    database: CallerDatabase,
    app_database: AppDatabaseName,
    origin: HeldCallOrigin,
}

/// What a task rerun in the caller's transaction answers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CallerRerunAnswer {
    /// The call ran on the horsies database: written inline, or held.
    Horsies(CallerRerunOutcome),
    /// The call is queued in the outbox of the separate app database.
    Queued {
        lineage: RerunLineage,
        call: DeferredCallRecord,
    },
}

impl RerunTaskRunInCaller {
    /// The rerun `rerun` in the caller's transaction on `database`.
    pub(crate) fn new(
        rerun: RerunTaskRun,
        database: CallerDatabase,
        app_database: AppDatabaseName,
    ) -> Self {
        let source_task_run_id = rerun.request().source_task_run_id;
        Self {
            source: RerunSource::Prepared(Box::new(rerun)),
            source_task_run_id,
            database,
            app_database,
            origin: HeldCallOrigin::Caller,
        }
    }

    /// This rerun with its held-call origin (a database step). Pure.
    pub(crate) const fn with_origin(mut self, origin: HeldCallOrigin) -> Self {
        self.origin = origin;
        self
    }

    /// The outbox call `row` in the caller's transaction on `database`.
    pub(crate) fn new_outbox(
        row: OutboxRow,
        source_task_run_id: uuid::Uuid,
        database: CallerDatabase,
        app_database: AppDatabaseName,
    ) -> Self {
        Self {
            source: RerunSource::Outbox(Box::new(row)),
            source_task_run_id,
            database,
            app_database,
            origin: HeldCallOrigin::Caller,
        }
    }

    pub(crate) async fn apply_with_pool<T: CallerTransaction>(
        self,
        pool: &crate::db::CorePool,
        log: crate::broker::core_rows::StatementLog,
        codec: &dyn crate::core::value_codec::ValueCodec,
        caller: &mut T,
    ) -> Result<CallerCommit<CallerRerunAnswer>, crate::refusal::Failure> {
        let site = caller_site(CallName::Rerun);
        let RerunTaskRunInCaller {
            source,
            source_task_run_id,
            database,
            app_database,
            origin,
        } = self;
        match source {
            RerunSource::Prepared(rerun) => {
                let target = PreparedRerunTarget {
                    database,
                    app_database,
                    origin,
                };
                Self::apply_prepared(*rerun, target, pool, log, codec, caller).await
            }
            RerunSource::Outbox(row) => {
                let mut run = CallerRun::new(caller);
                (*row)
                    .write(&mut run)
                    .await
                    .map(|call| {
                        let lineage = RerunLineage {
                            rerun_of_task_run_id: source_task_run_id,
                            rerun_root_task_run_id: source_task_run_id,
                        };
                        queued(CallerRerunAnswer::Queued { lineage, call })
                    })
                    .map_err(|error| held_failure(error, &site))
            }
        }
    }

    async fn apply_prepared<T: CallerTransaction>(
        rerun: RerunTaskRun,
        target: PreparedRerunTarget,
        pool: &crate::db::CorePool,
        log: crate::broker::core_rows::StatementLog,
        codec: &dyn crate::core::value_codec::ValueCodec,
        caller: &mut T,
    ) -> Result<CallerCommit<CallerRerunAnswer>, crate::refusal::Failure> {
        let PreparedRerunTarget {
            database,
            app_database,
            origin,
        } = target;
        let site = caller_site(CallName::Rerun);
        let prelude = prelude_site(CallName::Rerun);
        let config = PrepareSendConfig::default().with_codec(codec);
        let request = rerun.request();
        let inline = matches!(database, CallerDatabase::Horsies) && request.once.is_none();
        let prepared = match prepare_task_rerun_on_pool(pool, log, request, &config, inline)
            .await
            .map_err(|error| error.failure(&prelude))?
        {
            PrepareTaskRerunOutcome::Ready(prepared) => *prepared,
            PrepareTaskRerunOutcome::Refused(refusal) => {
                return Err(rerun_refusal_failure(
                    refusal,
                    rerun.new_run(),
                    CallCopy::First,
                ));
            }
        };
        let payload = to_rerun_command_payload(&prepared);
        let lineage = prepared.lineage;
        let mut run = CallerRun::new(caller);
        match &database {
            CallerDatabase::Horsies => {
                let outcome = rerun_in_caller_with_origin(
                    &mut run,
                    app_database,
                    prepared.command_id,
                    &payload,
                    SendMode::Fresh,
                    origin,
                )
                .await
                .map_err(|error| error.failure(&site))?;
                Ok(outcome
                    .map(|outcome| CallerRerunAnswer::Horsies(rerun_outcome(outcome, lineage))))
            }
            CallerDatabase::App(outbox) => outbox_rerun_with_origin(
                &mut run,
                outbox,
                prepared.command_id,
                &payload,
                origin,
            )
            .await
            .map(|call| queued(CallerRerunAnswer::Queued { lineage, call }))
            .map_err(|error| error.failure(&site)),
        }
    }
}

impl sealed::Sealed for RerunTaskRunInCaller {}

impl CallerOperation for RerunTaskRunInCaller {
    const CALL: CallName = CallName::Rerun;
    const REFUSALS: &'static [RefusalCode] = RERUN_TASK_IN_CALLER_REFUSALS;
    type Answer = CallerRerunAnswer;

    fn target(&self) -> SubjectTarget {
        SubjectTarget::Run(RunId::Task(TaskRunId::new(self.source_task_run_id)))
    }

    fn is_outbox_call(&self) -> bool {
        matches!(self.database, CallerDatabase::App(_))
            || matches!(self.source, RerunSource::Outbox(_))
    }

    /// Reads the source and prepares the rerun on the own pool, then writes it
    /// inline (unkeyed, same database), holds it (keyed, same database) or
    /// queues it in the outbox (separate app database). A source that cannot
    /// be rerun is a refusal of the call. Never commits and never rolls back
    /// `caller`.
    fn apply<'a, T: CallerTransaction>(
        self,
        on: &'a Connected,
        caller: &'a mut T,
    ) -> OperationFuture<'a, CallerCommit<CallerRerunAnswer>> {
        Box::pin(async move {
            if matches!(self.source, RerunSource::Outbox(_)) {
                let site = caller_site(CallName::Rerun);
                let source_id = self.source_task_run_id;
                let RerunSource::Outbox(row) = self.source else {
                    unreachable!("an outbox rerun was matched above")
                };
                let mut run = CallerRun::new(caller);
                return (*row)
                    .write(&mut run)
                    .await
                    .map(|call| {
                        let lineage = RerunLineage {
                            rerun_of_task_run_id: source_id,
                            rerun_root_task_run_id: source_id,
                        };
                        queued(CallerRerunAnswer::Queued { lineage, call })
                    })
                    .map_err(|error| held_failure(error, &site));
            }
            let prelude = prelude_site(CallName::Rerun);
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

/// The rerun outcome of a send outcome and the lineage of the rerun.
fn rerun_outcome(outcome: CallerSendOutcome, lineage: RerunLineage) -> CallerRerunOutcome {
    match outcome {
        CallerSendOutcome::Written {
            outcome,
            call,
            notice_routes,
        } => CallerRerunOutcome::Written {
            outcome,
            lineage,
            call,
            notice_routes,
        },
        CallerSendOutcome::Deferred {
            call,
            caller_transaction_xid,
        } => CallerRerunOutcome::Deferred {
            lineage,
            call,
            caller_transaction_xid,
        },
    }
}
