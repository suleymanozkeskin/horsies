//! The answers of the calls in a caller's transaction on the wire: a call
//! written inline (`SentOnCommit`, `StartedOnCommit`), held on the Perennial database or
//! queued in the outbox of an app database (v9 `DeferredCall`). A held call
//! carries the id of the caller's transaction, which the commit watch of the
//! client reads; an inline call carries the routes whose notices the commit
//! makes due.
//!
//! The member `runs` of a held call copies the runs that the call itself names.
//! A reader takes them from the call.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use chrono::{DateTime, Utc};
use perennial_core_store::broker::wire_forms::caller_answers::{
    notice_routes, routes_of, task_runs, workflow_runs, NoticeRoutes, PreAssignedTaskRuns,
    PreAssignedWorkflowRuns,
};

use crate::operations::caller::signals::{HeldSignal, SignalInCallerAnswer};
use crate::operations::caller::task_send::{
    CallerBatchAnswer, CallerRerunAnswer, CallerSendAnswer,
};
use crate::operations::caller::workflow_start::{
    CallerStartAnswer, CallerStartBatchAnswer, HeldCallAnswer, WrittenStart,
};
use perennial_core_model::core::defaults::BATCH_ITEM_MAXIMUM;
use perennial_core_store::broker::enqueue_task::RerunLineage;
use perennial_core_store::broker::outbox::{
    CallerBatchOutcome, CallerSendOutcome, DeferredCallRecord,
};
use perennial_core_store::history::rerun::caller::CallerTransactionId;
use perennial_core_store::history::rerun::CallerRerunOutcome;

use perennial_core_model::refusal::WorkflowRunId;
use perennial_core_store::broker::wire_forms::sends_answers::Int8;

use perennial_core_model::wire::scalars::{Decimal, Items};

use perennial_core_model::{wire_answer_rw, wire_union, wire_union_rw};
use perennial_core_store::workflow_engine::start_statement::StartLimitDisposition;

wire_answer_rw!(WrittenStart {
    run: WorkflowRunId = |start| WorkflowRunId::new(start.workflow_run_id),
    due_at: DateTime<Utc> = |start| start.due_at,
    limit: StartLimitDisposition = |start| start.limit,
} reads WrittenStart { workflow_run_id: run.uuid(), due_at, limit });

wire_union_rw!(CallerStartAnswer, "kind", {
    CallerStartAnswer::Written { start, notice_routes: routes } => "written" {
        start: WrittenStart = *start,
        notice_routes: NoticeRoutes = notice_routes(routes),
    } => CallerStartAnswer::Written { start, notice_routes: routes_of(notice_routes) },
    CallerStartAnswer::Held(HeldCallAnswer::SameDatabase { call, caller_transaction_xid }) => "same_database" {
        call: DeferredCallRecord = call.clone(),
        runs: PreAssignedWorkflowRuns = workflow_runs(call),
        caller_transaction_xid: Int8 = Decimal(*caller_transaction_xid),
    } => {
        let _copies = runs;
        CallerStartAnswer::Held(HeldCallAnswer::SameDatabase { call, caller_transaction_xid: caller_transaction_xid.0 })
    },
    CallerStartAnswer::Held(HeldCallAnswer::AppOutbox { call }) => "app_outbox" {
        call: DeferredCallRecord = call.clone(),
        runs: PreAssignedWorkflowRuns = workflow_runs(call),
    } => { let _copies = runs; CallerStartAnswer::Held(HeldCallAnswer::AppOutbox { call }) },
});

wire_union_rw!(CallerStartBatchAnswer, "kind", {
    CallerStartBatchAnswer::Written { starts, notice_routes: routes } => "written" {
        starts: Items<WrittenStart, BATCH_ITEM_MAXIMUM> = Items(starts.clone()),
        notice_routes: NoticeRoutes = notice_routes(routes),
    } => CallerStartBatchAnswer::Written { starts: starts.into_items(), notice_routes: routes_of(notice_routes) },
    CallerStartBatchAnswer::Held(HeldCallAnswer::SameDatabase { call, caller_transaction_xid }) => "same_database" {
        call: DeferredCallRecord = call.clone(),
        runs: PreAssignedWorkflowRuns = workflow_runs(call),
        caller_transaction_xid: Int8 = Decimal(*caller_transaction_xid),
    } => {
        let _copies = runs;
        CallerStartBatchAnswer::Held(HeldCallAnswer::SameDatabase { call, caller_transaction_xid: caller_transaction_xid.0 })
    },
    CallerStartBatchAnswer::Held(HeldCallAnswer::AppOutbox { call }) => "app_outbox" {
        call: DeferredCallRecord = call.clone(),
        runs: PreAssignedWorkflowRuns = workflow_runs(call),
    } => { let _copies = runs; CallerStartBatchAnswer::Held(HeldCallAnswer::AppOutbox { call }) },
});

wire_union_rw!(CallerSendAnswer, "kind", {
    CallerSendAnswer::Engine(outcome) => "engine" {
        outcome: CallerSendOutcome = outcome.clone(),
    } => CallerSendAnswer::Engine(outcome),
    CallerSendAnswer::Queued { call } => "queued" {
        call: DeferredCallRecord = call.clone(),
        runs: PreAssignedTaskRuns = task_runs(call),
    } => { let _copies = runs; CallerSendAnswer::Queued { call } },
});

wire_union_rw!(CallerBatchAnswer, "kind", {
    CallerBatchAnswer::Engine(outcome) => "engine" {
        outcome: CallerBatchOutcome = outcome.clone(),
    } => CallerBatchAnswer::Engine(outcome),
    CallerBatchAnswer::Queued { call } => "queued" {
        call: DeferredCallRecord = call.clone(),
        runs: PreAssignedTaskRuns = task_runs(call),
    } => { let _copies = runs; CallerBatchAnswer::Queued { call } },
});

wire_union_rw!(CallerRerunAnswer, "kind", {
    CallerRerunAnswer::Engine(outcome) => "engine" {
        outcome: CallerRerunOutcome = outcome.clone(),
    } => CallerRerunAnswer::Engine(outcome),
    CallerRerunAnswer::Queued { lineage, call } => "queued" {
        lineage: RerunLineage = *lineage,
        call: DeferredCallRecord = call.clone(),
        runs: PreAssignedTaskRuns = task_runs(call),
    } => { let _copies = runs; CallerRerunAnswer::Queued { lineage, call } },
});

wire_union_rw!(SignalInCallerAnswer, "kind", {
    SignalInCallerAnswer::Held(held) => "held" {
        call: DeferredCallRecord = held.call.clone(),
        caller_transaction_xid: Int8 = Decimal(held.caller_transaction.as_i64()),
    } => SignalInCallerAnswer::Held(HeldSignal { call, caller_transaction: CallerTransactionId::from_i64(caller_transaction_xid.0) }),
    SignalInCallerAnswer::Outboxed { call } => "outboxed" {
        call: DeferredCallRecord = call.clone(),
    } => SignalInCallerAnswer::Outboxed { call },
});
