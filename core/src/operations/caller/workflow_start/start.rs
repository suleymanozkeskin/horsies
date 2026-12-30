//! The operations `StartWorkflowInCaller` and `StartWorkflowBatchInCaller`:
//! a start in the caller's transaction.
//!
//! - Unkeyed on the Perennial database: the runs are written inline in the
//!   caller's transaction, so they exist when, and only when, it commits. A
//!   refusal comes before the commit. The own-pool prelude writes the route
//!   priority pairs first; a failure there leaves the caller's transaction
//!   untouched.
//! - Keyed on the Perennial database: the call is held as one row, because other
//!   writers wait for a key row. The relay applies it after the caller's commit.
//! - On a separate app database: the call is one outbox row there.
//!
//! The operations never commit and never roll back the caller's transaction.
//!
//! Each row has one form, by where it is written: a held row on the Perennial
//! database has the prepared form ([`encode_start_payload`],
//! [`encode_start_batch_payload`]), and an outbox row has the names form that
//! the call builds ([`OutboxRow`]): an outbox row stores names, and the relay
//! resolves the ids when it moves the row. A prepared start is never written
//! into an outbox.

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
use crate::operations::caller::task_send::send::prelude_site;
use crate::operations::caller::workflow_start::answer::{
    held_failure, inline_failure, transaction_site, CallerStartAnswer, CallerStartBatchAnswer,
    HeldCallAnswer, WrittenStart,
};
use crate::operations::refusal_sets::{DEPLOY_CODES, INVALID_CALL_CODES, TRANSIENT_CODES};
use crate::operations::{CallName, CallerOperation, OperationFuture};
use crate::refusal_set;
use perennial_core_db::db::{Transaction, WorkDeadline};
use perennial_core_model::core::config::app_databases::AppDatabaseName;
use perennial_core_model::core::operation_form::sealed;
use perennial_core_model::refusal::{Failure, RefusalCode, RunId, SubjectTarget, WorkflowRunId};
use perennial_core_store::broker::connected::Connected;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::outbox::call_names::OutboxRow;
use perennial_core_store::broker::outbox::{
    batch_keying, encode_start_batch_payload, encode_start_payload, hold_starts_owned_in_caller,
    run_entries_of, CallerCommandKind, DeferredCallRecord, DeferredCallStorage, DeferredVerb,
    HeldCallOrigin, HeldWriteError, HeldWriteOwned, Keying, RunDefinition,
};
use perennial_core_store::history::rerun::caller::{OwedAtCommit, OwnTransaction};
use perennial_core_store::history::rerun::{CallerCommit, CallerTransaction};
use perennial_core_store::workflow_engine::start::{
    PreparedWorkflowStart, PreparedWorkflowStartBatch,
};
use perennial_core_store::workflow_engine::start_statement::inline::{
    apply_start_batch_inline_in_caller, InlineStartError,
};
use perennial_core_store::workflow_engine::start_statement::route_pairs::{
    ensure_start_route_pairs, ensure_start_route_pairs_in,
};
use perennial_core_store::workflow_engine::start_statement::StartWorkflowItemOutcome;
use uuid::Uuid;

/// Writes `items` as the held row `held` on the Perennial database, with what
/// the caller's transaction owes at its commit: the relay notice of the row.
/// `main_database` is the name that the held call record holds.
async fn hold_on_perennial<T: CallerTransaction>(
    run: &mut CallerRun<'_, T>,
    main_database: &AppDatabaseName,
    held: HeldWriteOwned,
    items: &[PreparedWorkflowStart],
) -> Result<CallerCommit<HeldCallAnswer>, HeldWriteError> {
    let HeldWriteOwned {
        command_id,
        verb,
        payload,
        definition,
    } = held;
    let caller_transaction =
        hold_starts_owned_in_caller(run, command_id, verb, payload, items).await?;
    Ok(CallerCommit::new(
        HeldCallAnswer::SameDatabase {
            call: DeferredCallRecord {
                app_database: main_database.clone(),
                storage: DeferredCallStorage::SameDbHeld,
                verb,
                command_id,
                caller_transaction: Some(caller_transaction),
                run_entries: run_entries_of(items),
                definition,
            },
            caller_transaction_xid: caller_transaction.as_i64(),
        },
        OwedAtCommit::Notices(caller_transaction),
    ))
}

/// Writes the unkeyed runs `items` inline in the caller's transaction, with the
/// lineage of `origin`. Gives the runs in item order and the routes that owe a
/// notice, with what the caller's transaction owes at its commit.
async fn write_inline<T: CallerTransaction>(
    run: &mut CallerRun<'_, T>,
    items: &[PreparedWorkflowStart],
    origin: HeldCallOrigin,
) -> Result<CallerCommit<(Vec<WrittenStart>, Vec<i32>)>, InlineStartError> {
    let applied = apply_start_batch_inline_in_caller(run, items, origin.start_lineage()).await?;
    Ok(applied.map(|applied| {
        let starts = applied.answer.items.iter().map(written_start);
        (starts.collect(), applied.notice_routes)
    }))
}

/// The one run of a start. Pure.
///
/// Panics (a defect) with no run: a start that is not refused writes its run.
fn one_start(starts: &[WrittenStart]) -> WrittenStart {
    match starts {
        [start] => *start,
        _ => panic!("one start wrote {} runs", starts.len()),
    }
}

/// Writes the outbox row `row` on a separate app database. The caller's
/// transaction owes no notice in `perennial_notice_outbox`.
async fn defer<T: CallerTransaction>(
    row: OutboxRow,
    run: &mut CallerRun<'_, T>,
) -> Result<CallerCommit<HeldCallAnswer>, HeldWriteError> {
    let call = row.write(run).await?;
    Ok(CallerCommit::new(
        HeldCallAnswer::AppOutbox { call },
        OwedAtCommit::Nothing,
    ))
}

/// The run of the inline start `outcome`. Pure.
///
/// Panics (a defect) on a replayed run: an unkeyed start finds no earlier run.
fn written_start(outcome: &StartWorkflowItemOutcome) -> WrittenStart {
    match outcome {
        StartWorkflowItemOutcome::Started {
            workflow_run_id,
            due_at,
            limit,
            ..
        } => WrittenStart {
            workflow_run_id: *workflow_run_id,
            due_at: *due_at,
            limit: *limit,
        },
        StartWorkflowItemOutcome::Replayed {
            workflow_run_id, ..
        } => panic!("an unkeyed start answered the earlier run {workflow_run_id}"),
    }
}

/// Writes the route priority pairs of the unkeyed starts `items` on the pool of
/// the client `on`, before the caller's statements.
async fn write_route_pairs(
    on: &Connected,
    call: CallName,
    items: &[PreparedWorkflowStart],
) -> Result<(), Failure> {
    let prelude = prelude_site(call);
    let pools = on.open_pools().map_err(|error| error.failure(&prelude))?;
    ensure_start_route_pairs(pools.main(), on.statement_log(), items)
        .await
        .map_err(|error| error.failure(&prelude))
}

/// A start of one root workflow run in the caller's transaction (v9: Python
/// `transaction.start`, TypeScript `transaction.start`, Rust
/// `CallerTransaction::start`, `start_keyed` and the `OutboxTransaction`
/// forms).
#[derive(Debug, Clone)]
enum StartSource {
    /// A start on the Perennial database: written inline when it is unkeyed, held
    /// in the prepared form when it is keyed. `main_database` is the name that
    /// the held call record holds.
    Prepared {
        prepared: PreparedWorkflowStart,
        definition: RunDefinition,
        main_database: AppDatabaseName,
    },
    /// The start is the outbox row in the names form, built at the call, on a
    /// separate app database.
    Outbox(OutboxRow),
}

#[derive(Debug, Clone)]
pub struct StartWorkflowInCaller {
    source: StartSource,
    origin: HeldCallOrigin,
}

impl StartWorkflowInCaller {
    /// The start of `prepared` in a transaction on the Perennial database;
    /// `main_database` is the name of the Perennial database for its record.
    pub(crate) fn new(
        prepared: PreparedWorkflowStart,
        definition: RunDefinition,
        main_database: AppDatabaseName,
    ) -> Self {
        Self {
            source: StartSource::Prepared {
                prepared,
                definition,
                main_database,
            },
            origin: HeldCallOrigin::Caller,
        }
    }

    /// The outbox call `row` in a transaction on a separate app database.
    pub(crate) const fn new_outbox(row: OutboxRow) -> Self {
        Self {
            source: StartSource::Outbox(row),
            origin: HeldCallOrigin::Caller,
        }
    }

    /// This start with its held-call origin (a database step). Pure.
    pub(crate) const fn with_origin(mut self, origin: HeldCallOrigin) -> Self {
        self.origin = origin;
        self
    }

    /// The start that this call writes inline: unkeyed, on the Perennial
    /// database. Pure.
    fn inline_item(&self) -> Option<&PreparedWorkflowStart> {
        match &self.source {
            StartSource::Prepared { prepared, .. } if prepared.once.is_none() => Some(prepared),
            StartSource::Prepared { .. } | StartSource::Outbox(_) => None,
        }
    }

    /// Runs this start on the open transaction `tx` of a database step, with no
    /// other connection.
    pub(crate) async fn apply_in_tx(
        self,
        tx: &mut Transaction<'_>,
        log: StatementLog,
        deadline: WorkDeadline,
    ) -> Result<CallerCommit<CallerStartAnswer>, Failure> {
        if let Some(item) = self.inline_item() {
            let site = transaction_site(Self::CALL);
            ensure_start_route_pairs_in(tx, log, std::slice::from_ref(item), deadline)
                .await
                .map_err(|error| error.failure(&site))?;
        }
        let mut own = OwnTransaction::new(tx, deadline);
        self.apply_on_caller(CallerRun::new(&mut own)).await
    }

    /// Runs this call on the transaction of `run`. The route priority pairs of
    /// an inline start exist.
    async fn apply_on_caller<T: CallerTransaction>(
        self,
        mut run: CallerRun<'_, T>,
    ) -> Result<CallerCommit<CallerStartAnswer>, Failure> {
        let site = transaction_site(Self::CALL);
        let origin = self.origin;
        if let Some(item) = self.inline_item() {
            return write_inline(&mut run, std::slice::from_ref(item), origin)
                .await
                .map(|written| {
                    written.map(|(starts, notice_routes)| CallerStartAnswer::Written {
                        start: one_start(&starts),
                        notice_routes,
                    })
                })
                .map_err(|error| inline_failure(error, &site));
        }
        let held = match self.source {
            StartSource::Prepared {
                prepared,
                definition,
                main_database,
            } => {
                let payload = encode_start_payload(&prepared, origin)
                    .map_err(|error| error.failure(&site))?;
                let held = HeldWriteOwned {
                    command_id: prepared.workflow_run_id,
                    verb: DeferredVerb::of(
                        CallerCommandKind::WorkflowStart,
                        Keying::of_once(&prepared.once),
                    ),
                    payload,
                    definition,
                };
                let items = std::slice::from_ref(&prepared);
                hold_on_perennial(&mut run, &main_database, held, items).await
            }
            StartSource::Outbox(row) => defer(row, &mut run).await,
        };
        held.map(|commit| commit.map(CallerStartAnswer::Held))
            .map_err(|error| held_failure(error, &site))
    }
}

impl perennial_core_model::core::operation_form::sealed::Sealed for StartWorkflowInCaller {}

impl CallerOperation for StartWorkflowInCaller {
    const CALL: CallName = CallName::Start;
    const REFUSALS: &'static [RefusalCode] = refusal_set![
        &[RefusalCode::CallerTransactionFailed],
        INVALID_CALL_CODES,
        DEPLOY_CODES,
        TRANSIENT_CODES,
    ];
    type Answer = CallerStartAnswer;

    fn target(&self) -> SubjectTarget {
        let run_id = match &self.source {
            StartSource::Prepared { prepared, .. } => prepared.workflow_run_id,
            StartSource::Outbox(row) => row.command_id,
        };
        SubjectTarget::Run(RunId::Workflow(WorkflowRunId::new(run_id)))
    }

    fn is_outbox_call(&self) -> bool {
        matches!(self.source, StartSource::Outbox(_))
    }

    fn apply<'a, T: CallerTransaction>(
        self,
        on: &'a Connected,
        caller: &'a mut T,
    ) -> OperationFuture<'a, CallerCommit<Self::Answer>> {
        Box::pin(async move {
            if let Some(item) = self.inline_item() {
                write_route_pairs(on, Self::CALL, std::slice::from_ref(item)).await?;
            }
            self.apply_on_caller(CallerRun::of_client(caller, on)).await
        })
    }
}

/// A start of 1 to 1,000 root workflow runs, all or none, in the caller's
/// transaction (v9: `transaction.start_batch`).
#[derive(Debug, Clone)]
enum StartBatchSource {
    /// A batch on the Perennial database: written inline when every item is
    /// unkeyed, held in the prepared form when any item is keyed.
    /// `main_database` is the name that the held call record holds.
    Prepared {
        prepared: PreparedWorkflowStartBatch,
        definition: RunDefinition,
        main_database: AppDatabaseName,
    },
    /// The batch is the outbox row in the names form, built at the call, on a
    /// separate app database.
    Outbox(OutboxRow),
}

#[derive(Debug, Clone)]
pub struct StartWorkflowBatchInCaller {
    source: StartBatchSource,
    origin: HeldCallOrigin,
}

impl StartWorkflowBatchInCaller {
    /// The start of the batch `prepared` in a transaction on the Perennial
    /// database.
    pub(crate) fn new(
        prepared: PreparedWorkflowStartBatch,
        definition: RunDefinition,
        main_database: AppDatabaseName,
    ) -> Self {
        Self {
            source: StartBatchSource::Prepared {
                prepared,
                definition,
                main_database,
            },
            origin: HeldCallOrigin::Caller,
        }
    }

    /// The outbox call `row` in a transaction on a separate app database.
    pub(crate) const fn new_outbox(row: OutboxRow) -> Self {
        Self {
            source: StartBatchSource::Outbox(row),
            origin: HeldCallOrigin::Caller,
        }
    }

    /// This start with its held-call origin (a database step). Pure.
    pub(crate) const fn with_origin(mut self, origin: HeldCallOrigin) -> Self {
        self.origin = origin;
        self
    }

    /// The starts that this call writes inline: every one unkeyed, on the
    /// Perennial database. Pure.
    fn inline_items(&self) -> Option<&[PreparedWorkflowStart]> {
        match &self.source {
            StartBatchSource::Prepared { prepared, .. }
                if prepared.items.iter().all(|item| item.once.is_none()) =>
            {
                Some(&prepared.items)
            }
            StartBatchSource::Prepared { .. } | StartBatchSource::Outbox(_) => None,
        }
    }

    /// Runs this batch on the open transaction `tx` of a database step, with no
    /// other connection.
    pub(crate) async fn apply_in_tx(
        self,
        tx: &mut Transaction<'_>,
        log: StatementLog,
        deadline: WorkDeadline,
    ) -> Result<CallerCommit<CallerStartBatchAnswer>, Failure> {
        if let Some(items) = self.inline_items() {
            let site = transaction_site(Self::CALL);
            ensure_start_route_pairs_in(tx, log, items, deadline)
                .await
                .map_err(|error| error.failure(&site))?;
        }
        let mut own = OwnTransaction::new(tx, deadline);
        self.apply_on_caller(CallerRun::new(&mut own)).await
    }

    /// Runs this call on the transaction of `run`. The route priority pairs of
    /// inline starts exist.
    async fn apply_on_caller<T: CallerTransaction>(
        self,
        mut run: CallerRun<'_, T>,
    ) -> Result<CallerCommit<CallerStartBatchAnswer>, Failure> {
        let site = transaction_site(Self::CALL);
        let origin = self.origin;
        if let Some(items) = self.inline_items() {
            return write_inline(&mut run, items, origin)
                .await
                .map(|written| {
                    written.map(|(starts, notice_routes)| CallerStartBatchAnswer::Written {
                        starts,
                        notice_routes,
                    })
                })
                .map_err(|error| inline_failure(error, &site));
        }
        let held = match self.source {
            StartBatchSource::Prepared {
                prepared,
                definition,
                main_database,
            } => {
                let payload = encode_start_batch_payload(&prepared, origin)
                    .map_err(|error| error.failure(&site))?;
                let held = HeldWriteOwned {
                    command_id: Self::command_id(&prepared),
                    verb: DeferredVerb::of(
                        CallerCommandKind::WorkflowStartBatch,
                        batch_keying(&prepared.items),
                    ),
                    payload,
                    definition,
                };
                hold_on_perennial(&mut run, &main_database, held, &prepared.items).await
            }
            StartBatchSource::Outbox(row) => defer(row, &mut run).await,
        };
        held.map(|commit| commit.map(CallerStartBatchAnswer::Held))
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

impl perennial_core_model::core::operation_form::sealed::Sealed for StartWorkflowBatchInCaller {}

impl CallerOperation for StartWorkflowBatchInCaller {
    const CALL: CallName = CallName::StartBatch;
    const REFUSALS: &'static [RefusalCode] = refusal_set![
        &[
            RefusalCode::BatchItemRefused,
            RefusalCode::CallerTransactionFailed,
        ],
        INVALID_CALL_CODES,
        DEPLOY_CODES,
        TRANSIENT_CODES,
    ];
    type Answer = CallerStartBatchAnswer;

    fn target(&self) -> SubjectTarget {
        SubjectTarget::NoTarget
    }

    fn is_outbox_call(&self) -> bool {
        matches!(self.source, StartBatchSource::Outbox(_))
    }

    fn apply<'a, T: CallerTransaction>(
        self,
        on: &'a Connected,
        caller: &'a mut T,
    ) -> OperationFuture<'a, CallerCommit<Self::Answer>> {
        Box::pin(async move {
            if let Some(items) = self.inline_items() {
                write_route_pairs(on, Self::CALL, items).await?;
            }
            self.apply_on_caller(CallerRun::of_client(caller, on)).await
        })
    }
}
