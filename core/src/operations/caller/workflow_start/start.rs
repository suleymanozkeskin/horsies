//! The operations `StartWorkflowInCaller` and `StartWorkflowBatchInCaller`:
//! a start in the caller's transaction.
//!
//! A start takes the root start id lock and a key row that other writers can
//! name, so it never runs in the caller's transaction: it is held as one row
//! on the horsies database, or deferred into the outbox of a separate app
//! database. The relay applies it after the caller's commit. The operations
//! never commit and never roll back the caller's transaction.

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
    batch_keying, encode_start_batch_payload, encode_start_payload, hold_starts_in_caller,
    run_entries_of, write_outbox_row_in_caller, CallerCommandKind, DeferredCallRecord,
    DeferredCallStorage, DeferredVerb, HeldCallOrigin, HeldWrite, HeldWriteError, Keying,
    RunDefinition,
};
use crate::client::Connected;
use crate::core::config::app_databases::AppDatabaseName;
use crate::core::history::rerun::caller::OwedAtCommit;
use crate::core::history::rerun::{CallerCommit, CallerTransaction};
use crate::operations::caller::database::CallerDatabase;
use crate::operations::caller::runner::CallerRun;
use crate::operations::caller::workflow_start::answer::{
    held_failure, transaction_site, HeldCallAnswer,
};
use crate::operations::refusal_sets::{DEPLOY_CODES, INVALID_CALL_CODES, TRANSIENT_CODES};
use crate::operations::{sealed, CallName, CallerOperation, OperationFuture};
use crate::refusal::{RefusalCode, RefusalOf, RunId, SubjectTarget, WorkflowRunId};
use crate::refusal_set;
use crate::workflow_engine::start::{PreparedWorkflowStart, PreparedWorkflowStartBatch};
use uuid::Uuid;

/// What the held write of a start needs: the command, where it goes and the
/// name that `call_answer` finds it under.
struct HeldTarget<'a> {
    database: &'a CallerDatabase,
    main_database: &'a AppDatabaseName,
}

/// Writes `items` as the held row `held`, on the database `target` names,
/// with what the caller's transaction owes at its commit: the relay notice
/// of a row on the horsies database, nothing for an outbox row.
async fn write_held<T: CallerTransaction>(
    run: &mut CallerRun<'_, T>,
    target: &HeldTarget<'_>,
    held: &HeldWrite<'_>,
    items: &[PreparedWorkflowStart],
) -> Result<CallerCommit<HeldCallAnswer>, HeldWriteError> {
    match target.database {
        CallerDatabase::Horsies => {
            let caller_transaction = hold_starts_in_caller(run, held, items).await?;
            Ok(CallerCommit::new(
                HeldCallAnswer::SameDatabase {
                    call: DeferredCallRecord {
                        app_database: target.main_database.clone(),
                        storage: DeferredCallStorage::SameDbHeld,
                        verb: held.verb,
                        command_id: held.command_id,
                        caller_transaction: Some(caller_transaction),
                        run_entries: run_entries_of(items),
                        definition: held.definition.clone(),
                    },
                    caller_transaction_xid: caller_transaction.as_i64(),
                },
                OwedAtCommit::Notices(caller_transaction),
            ))
        }
        CallerDatabase::App(outbox) => {
            let call = write_outbox_row_in_caller(run, outbox, held, run_entries_of(items)).await?;
            Ok(CallerCommit::new(
                HeldCallAnswer::AppOutbox { call },
                OwedAtCommit::Nothing,
            ))
        }
    }
}

/// A start of one root workflow run in the caller's transaction (v9: Python
/// `transaction.start`, TypeScript `transaction.start`, Rust
/// `CallerTransaction::start`, `start_keyed` and the `OutboxTransaction`
/// forms).
#[derive(Debug, Clone)]
enum StartSource {
    Prepared(PreparedWorkflowStart),
    Outbox(OutboxRow),
}

#[derive(Debug, Clone)]
pub struct StartWorkflowInCaller {
    source: StartSource,
    definition: RunDefinition,
    database: CallerDatabase,
    main_database: AppDatabaseName,
    origin: HeldCallOrigin,
}

impl StartWorkflowInCaller {
    /// The start of `prepared` in a transaction on `database`;
    /// `main_database` is the name of the horsies database for its record.
    pub(crate) fn new(
        prepared: PreparedWorkflowStart,
        definition: RunDefinition,
        database: CallerDatabase,
        main_database: AppDatabaseName,
    ) -> Self {
        Self {
            source: StartSource::Prepared(prepared),
            definition,
            database,
            main_database,
            origin: HeldCallOrigin::Caller,
        }
    }

    /// The outbox call `row` in a transaction on `database`.
    pub(crate) fn new_outbox(
        row: OutboxRow,
        definition: RunDefinition,
        database: CallerDatabase,
        main_database: AppDatabaseName,
    ) -> Self {
        Self {
            source: StartSource::Outbox(row),
            definition,
            database,
            main_database,
            origin: HeldCallOrigin::Caller,
        }
    }

    /// This start with its held-call origin (a database step). Pure.
    pub(crate) const fn with_origin(mut self, origin: HeldCallOrigin) -> Self {
        self.origin = origin;
        self
    }

    pub(crate) async fn apply_on_caller<T: CallerTransaction>(
        self,
        caller: &mut T,
    ) -> Result<CallerCommit<HeldCallAnswer>, crate::refusal::Failure> {
        let site = transaction_site(Self::CALL);
        let origin = self.origin;
        let prepared = match self.source {
            StartSource::Prepared(prepared) => prepared,
            StartSource::Outbox(row) => {
                let mut run = CallerRun::new(caller);
                return row
                    .write(&mut run)
                    .await
                    .map(|call| {
                        CallerCommit::new(HeldCallAnswer::AppOutbox { call }, OwedAtCommit::Nothing)
                    })
                    .map_err(|error| held_failure(error, &site));
            }
        };
        let payload =
            encode_start_payload(&prepared, origin).map_err(|error| error.failure(&site))?;
        let held = HeldWrite {
            command_id: prepared.workflow_run_id,
            verb: DeferredVerb::of(
                CallerCommandKind::WorkflowStart,
                Keying::of_once(&prepared.once),
            ),
            payload: &payload,
            definition: self.definition.clone(),
        };
        let target = HeldTarget {
            database: &self.database,
            main_database: &self.main_database,
        };
        let mut run = CallerRun::new(caller);
        write_held(&mut run, &target, &held, std::slice::from_ref(&prepared))
            .await
            .map_err(|error| held_failure(error, &site))
    }
}

impl sealed::Sealed for StartWorkflowInCaller {}

impl CallerOperation for StartWorkflowInCaller {
    const CALL: CallName = CallName::Start;
    const REFUSALS: &'static [RefusalCode] = refusal_set![
        &[RefusalCode::CallerTransactionFailed],
        INVALID_CALL_CODES,
        DEPLOY_CODES,
        TRANSIENT_CODES,
    ];
    type Answer = HeldCallAnswer;

    fn target(&self) -> SubjectTarget {
        let run_id = match &self.source {
            StartSource::Prepared(prepared) => prepared.workflow_run_id,
            StartSource::Outbox(row) => row.command_id,
        };
        SubjectTarget::Run(RunId::Workflow(WorkflowRunId::new(run_id)))
    }

    fn is_outbox_call(&self) -> bool {
        matches!(self.database, CallerDatabase::App(_))
    }

    fn apply<'a, T: CallerTransaction>(
        self,
        _on: &'a Connected,
        caller: &'a mut T,
    ) -> OperationFuture<'a, CallerCommit<Self::Answer>> {
        Box::pin(self.apply_on_caller(caller))
    }
}

/// A start of 1 to 1,000 root workflow runs, all or none, in the caller's
/// transaction (v9: `transaction.start_batch`).
#[derive(Debug, Clone)]
enum StartBatchSource {
    Prepared(PreparedWorkflowStartBatch),
    Outbox(OutboxRow),
}

#[derive(Debug, Clone)]
pub struct StartWorkflowBatchInCaller {
    source: StartBatchSource,
    definition: RunDefinition,
    database: CallerDatabase,
    main_database: AppDatabaseName,
    origin: HeldCallOrigin,
}

impl StartWorkflowBatchInCaller {
    /// The start of the batch `prepared` in a transaction on `database`.
    pub(crate) fn new(
        prepared: PreparedWorkflowStartBatch,
        definition: RunDefinition,
        database: CallerDatabase,
        main_database: AppDatabaseName,
    ) -> Self {
        Self {
            source: StartBatchSource::Prepared(prepared),
            definition,
            database,
            main_database,
            origin: HeldCallOrigin::Caller,
        }
    }

    /// The outbox call `row` in a transaction on `database`.
    pub(crate) fn new_outbox(
        row: OutboxRow,
        definition: RunDefinition,
        database: CallerDatabase,
        main_database: AppDatabaseName,
    ) -> Self {
        Self {
            source: StartBatchSource::Outbox(row),
            definition,
            database,
            main_database,
            origin: HeldCallOrigin::Caller,
        }
    }

    /// This start with its held-call origin (a database step). Pure.
    pub(crate) const fn with_origin(mut self, origin: HeldCallOrigin) -> Self {
        self.origin = origin;
        self
    }

    pub(crate) async fn apply_on_caller<T: CallerTransaction>(
        self,
        caller: &mut T,
    ) -> Result<CallerCommit<HeldCallAnswer>, crate::refusal::Failure> {
        let site = transaction_site(Self::CALL);
        let origin = self.origin;
        let prepared = match self.source {
            StartBatchSource::Prepared(prepared) => prepared,
            StartBatchSource::Outbox(row) => {
                let mut run = CallerRun::new(caller);
                return row
                    .write(&mut run)
                    .await
                    .map(|call| {
                        CallerCommit::new(HeldCallAnswer::AppOutbox { call }, OwedAtCommit::Nothing)
                    })
                    .map_err(|error| held_failure(error, &site));
            }
        };
        let payload =
            encode_start_batch_payload(&prepared, origin).map_err(|error| error.failure(&site))?;
        let held = HeldWrite {
            command_id: Self::command_id(&prepared),
            verb: DeferredVerb::of(
                CallerCommandKind::WorkflowStartBatch,
                batch_keying(&prepared.items),
            ),
            payload: &payload,
            definition: self.definition.clone(),
        };
        let target = HeldTarget {
            database: &self.database,
            main_database: &self.main_database,
        };
        let mut run = CallerRun::new(caller);
        write_held(&mut run, &target, &held, &prepared.items)
            .await
            .map_err(|error| held_failure(error, &site))
    }

    /// The id of the held row: the run id of the first item.
    fn command_id(prepared: &PreparedWorkflowStartBatch) -> Uuid {
        prepared
            .items
            .first()
            .map_or_else(Uuid::nil, |item| item.workflow_run_id)
    }
}

impl sealed::Sealed for StartWorkflowBatchInCaller {}

impl CallerOperation for StartWorkflowBatchInCaller {
    const CALL: CallName = CallName::StartBatch;
    const REFUSALS: &'static [RefusalCode] = refusal_set![
        &[
            RefusalCode::BatchItemRefused,
            RefusalCode::BatchItemKeyConflict,
            RefusalCode::CallerTransactionFailed,
        ],
        INVALID_CALL_CODES,
        DEPLOY_CODES,
        TRANSIENT_CODES,
    ];
    type Answer = HeldCallAnswer;

    fn target(&self) -> SubjectTarget {
        SubjectTarget::NoTarget
    }

    fn is_outbox_call(&self) -> bool {
        matches!(self.database, CallerDatabase::App(_))
    }

    fn apply<'a, T: CallerTransaction>(
        self,
        _on: &'a Connected,
        caller: &'a mut T,
    ) -> OperationFuture<'a, CallerCommit<Self::Answer>> {
        Box::pin(self.apply_on_caller(caller))
    }
}
