//! The caller-transaction form of the task rerun: `RerunTaskRunInCaller` (v9
//! `transaction.rerun` and `rerun_keyed` of a task run).
//!
//! The source run is read on the client's own pool before the caller's
//! statements, so the caller's transaction never locks the old source leaf.
//! A database step reads it on its own transaction
//! ([`RerunTaskRunInCaller::apply_in_tx`]): in an isolated child process that
//! transaction holds the only connection.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::client_calls::refusal_of::RefusalOf;
use crate::operations::caller::database::CallerDatabase;
use crate::operations::caller::runner::CallerRun;
use crate::operations::caller::task_send::refusals::RERUN_TASK_IN_CALLER_REFUSALS;
use crate::operations::caller::task_send::send::{caller_site, prelude_site, queued};
use crate::operations::caller::workflow_start::answer::held_failure;
use crate::operations::sends::task_send::convert::rerun_refusal_failure;
use crate::operations::sends::task_send::RerunTaskRun;
use crate::operations::{CallCopy, CallName, CallerOperation, OperationFuture};
use perennial_core_model::core::config::app_databases::AppDatabaseName;
use perennial_core_model::core::operation_form::sealed;
use perennial_core_model::refusal::{RefusalCode, RunId, SubjectTarget, TaskRunId};
use perennial_core_store::broker::connected::Connected;
use perennial_core_store::broker::enqueue_task::RerunLineage;
use perennial_core_store::broker::enqueue_task::SendMode;
use perennial_core_store::broker::outbox::call_names::OutboxRow;
use perennial_core_store::broker::outbox::task_caller::{
    outbox_rerun_with_origin, rerun_in_caller_with_origin,
};
use perennial_core_store::broker::outbox::{CallerSendOutcome, DeferredCallRecord, HeldCallOrigin};
use perennial_core_store::history::rerun::{
    prepare_task_rerun_on_pool, rerun_send_config, to_rerun_command_payload, CallerCommit,
    CallerRerunOutcome, CallerTransaction, PrepareTaskRerunOutcome,
};

/// The task rerun of a caller's transaction: prepared on the Perennial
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
    /// The call ran on the Perennial database: written inline, or held.
    Engine(CallerRerunOutcome),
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

    /// Runs this rerun: the read of the source on `pool`, then the write on
    /// the transaction of `run`.
    pub(crate) async fn apply_with_pool<T: CallerTransaction>(
        self,
        pool: &perennial_core_db::db::CorePool,
        log: perennial_core_store::broker::core_rows::StatementLog,
        codec: &dyn perennial_core_model::core::value_codec::ValueCodec,
        mut run: CallerRun<'_, T>,
    ) -> Result<CallerCommit<CallerRerunAnswer>, perennial_core_model::refusal::Failure> {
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
                Self::apply_prepared(*rerun, target, pool, log, codec, run).await
            }
            RerunSource::Outbox(row) => (*row)
                .write(&mut run)
                .await
                .map(|call| {
                    let lineage = RerunLineage {
                        rerun_of_task_run_id: source_task_run_id,
                        rerun_root_task_run_id: source_task_run_id,
                    };
                    queued(CallerRerunAnswer::Queued { lineage, call })
                })
                .map_err(|error| held_failure(error, &site)),
        }
    }

    /// Runs this rerun on the open transaction `tx` of a database step: the
    /// read of the source, the route priority pair and the write, with no
    /// other connection. A source that cannot be rerun is a refusal of the
    /// call.
    ///
    /// Panics (a defect) on an outbox call: a step runs on the Perennial
    /// database.
    pub(crate) async fn apply_in_tx(
        self,
        tx: &mut perennial_core_db::db::Transaction<'_>,
        log: perennial_core_store::broker::core_rows::StatementLog,
        codec: &dyn perennial_core_model::core::value_codec::ValueCodec,
        deadline: perennial_core_db::db::WorkDeadline,
    ) -> Result<CallerCommit<CallerRerunAnswer>, perennial_core_model::refusal::Failure> {
        use perennial_core_store::history::rerun::caller::OwnTransaction;
        use perennial_core_store::history::rerun::rerun_in::prepare_task_rerun_in_tx;
        use perennial_core_store::history::rerun::steps::rerun_send_config;

        let site = caller_site(CallName::Rerun);
        let RerunSource::Prepared(rerun) = self.source else {
            panic!("RerunTaskRunInCaller: a database step has no outbox call")
        };
        let config = rerun_send_config(codec);
        let outcome = prepare_task_rerun_in_tx(tx, log, rerun.request(), &config, deadline)
            .await
            .map_err(|error| error.failure(&site))?;
        let prepared = ready_rerun(outcome, &rerun)?;
        let mut own = OwnTransaction::new(tx, deadline);
        let mut run = CallerRun::new(&mut own);
        write_on_perennial(&mut run, &prepared, self.app_database, self.origin).await
    }

    async fn apply_prepared<T: CallerTransaction>(
        rerun: RerunTaskRun,
        target: PreparedRerunTarget,
        pool: &perennial_core_db::db::CorePool,
        log: perennial_core_store::broker::core_rows::StatementLog,
        codec: &dyn perennial_core_model::core::value_codec::ValueCodec,
        mut run: CallerRun<'_, T>,
    ) -> Result<CallerCommit<CallerRerunAnswer>, perennial_core_model::refusal::Failure> {
        let PreparedRerunTarget {
            database,
            app_database,
            origin,
        } = target;
        let site = caller_site(CallName::Rerun);
        let prelude = prelude_site(CallName::Rerun);
        let config = rerun_send_config(codec);
        let request = rerun.request();
        let inline = matches!(database, CallerDatabase::Engine) && request.once.is_none();
        let outcome = prepare_task_rerun_on_pool(pool, log, request, &config, inline)
            .await
            .map_err(|error| error.failure(&prelude))?;
        let prepared = ready_rerun(outcome, &rerun)?;
        match &database {
            CallerDatabase::Engine => {
                write_on_perennial(&mut run, &prepared, app_database, origin).await
            }
            CallerDatabase::App(outbox) => {
                let payload = to_rerun_command_payload(&prepared);
                let lineage = prepared.lineage;
                outbox_rerun_with_origin(&mut run, outbox, prepared.command_id, &payload, origin)
                    .await
                    .map(|call| queued(CallerRerunAnswer::Queued { lineage, call }))
                    .map_err(|error| error.failure(&site))
            }
        }
    }
}

/// The prepared rerun of `outcome`. Pure.
///
/// Errors: the refusal of a source that cannot be rerun.
fn ready_rerun(
    outcome: PrepareTaskRerunOutcome,
    rerun: &RerunTaskRun,
) -> Result<
    Box<perennial_core_store::history::rerun::PreparedTaskRerun>,
    perennial_core_model::refusal::Failure,
> {
    match outcome {
        PrepareTaskRerunOutcome::Ready(prepared) => Ok(prepared),
        PrepareTaskRerunOutcome::Refused(refusal) => Err(rerun_refusal_failure(
            refusal,
            rerun.new_run(),
            CallCopy::First,
        )),
    }
}

/// Writes the rerun `prepared` on the caller's transaction `run` on the Perennial
/// database: inline when it has no key, held when it has one.
async fn write_on_perennial<T: CallerTransaction>(
    run: &mut CallerRun<'_, T>,
    prepared: &perennial_core_store::history::rerun::PreparedTaskRerun,
    app_database: AppDatabaseName,
    origin: HeldCallOrigin,
) -> Result<CallerCommit<CallerRerunAnswer>, perennial_core_model::refusal::Failure> {
    let payload = to_rerun_command_payload(prepared);
    let lineage = prepared.lineage;
    rerun_in_caller_with_origin(
        run,
        app_database,
        prepared.command_id,
        &payload,
        SendMode::Fresh,
        origin,
    )
    .await
    .map(|written| {
        written.map(|outcome| CallerRerunAnswer::Engine(rerun_outcome(outcome, lineage)))
    })
    .map_err(|error| error.failure(&caller_site(CallName::Rerun)))
}

impl perennial_core_model::core::operation_form::sealed::Sealed for RerunTaskRunInCaller {}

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
                CallerRun::of_client(caller, on),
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
