//! The answers of the calls in a caller's transaction on the wire: a call
//! written inline (`SentOnCommit`, `StartedOnCommit`), held on the horsies database or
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

use crate::broker::enqueue_task::{RerunLineage, SendItemOutcome, SendTaskBatchAnswer};
use crate::broker::outbox::{CallerBatchOutcome, CallerSendOutcome, DeferredCallRecord};
use crate::core::defaults::BATCH_ITEM_MAXIMUM;
use crate::core::history::rerun::caller::CallerTransactionId;
use crate::core::history::rerun::{CallerRerunOutcome, CallerWorkflowRerunOutcome};
use crate::operations::caller::signals::{HeldSignal, SignalInCallerAnswer};
use crate::operations::caller::task_send::{
    CallerBatchAnswer, CallerRerunAnswer, CallerSendAnswer,
};
use crate::operations::caller::workflow_start::{
    CallerStartAnswer, CallerStartBatchAnswer, HeldCallAnswer, WrittenStart,
};
use crate::operations::wire::families::sends::answers::{int4_of, raise_unwritable, Int4, Int8};
use crate::operations::wire::read::{ReadFailure, ReadWire, Reader};
use crate::operations::wire::scalars::{Decimal, Int, Items};
use crate::operations::wire::shape::{WireShape, WireType};
use crate::operations::wire::write::{WireOut, WriteWire};
use crate::refusal::{TaskRunId, WorkflowRunId};
use crate::workflow_engine::start_statement::StartLimitDisposition;
use crate::{wire_answer_rw, wire_union, wire_union_rw};

/// The routes whose notices the commit of the caller's transaction makes
/// due: at most one for each item of a batch.
type NoticeRoutes = Items<Int4, BATCH_ITEM_MAXIMUM>;

fn notice_routes(routes: &[i32]) -> NoticeRoutes {
    Items(routes.iter().map(|route| Int(i64::from(*route))).collect())
}

/// The stored routes of `routes`.
fn routes_of(routes: NoticeRoutes) -> Vec<i32> {
    routes.0.into_iter().map(int4_of).collect()
}

/// The pre-assigned runs of a held task call, in call order: a send, a
/// batch or a rerun.
type PreAssignedTaskRuns = Items<TaskRunId, BATCH_ITEM_MAXIMUM>;

/// The pre-assigned runs of a held workflow call, in call order: a start, a
/// batch, a rerun or a signal or start.
type PreAssignedWorkflowRuns = Items<WorkflowRunId, BATCH_ITEM_MAXIMUM>;

fn task_runs(call: &DeferredCallRecord) -> PreAssignedTaskRuns {
    Items(
        call.run_entries
            .iter()
            .map(|entry| TaskRunId::new(entry.id()))
            .collect(),
    )
}

fn workflow_runs(call: &DeferredCallRecord) -> PreAssignedWorkflowRuns {
    Items(
        call.run_entries
            .iter()
            .map(|entry| WorkflowRunId::new(entry.id()))
            .collect(),
    )
}

wire_union_rw!(HeldCallAnswer, "kind", {
    HeldCallAnswer::SameDatabase { call, caller_transaction_xid } => "same_database" {
        call: DeferredCallRecord = call.clone(),
        runs: PreAssignedWorkflowRuns = workflow_runs(call),
        caller_transaction_xid: Int8 = Decimal(*caller_transaction_xid),
    } => { let _copies = runs; HeldCallAnswer::SameDatabase { call, caller_transaction_xid: caller_transaction_xid.0 } },
    HeldCallAnswer::AppOutbox { call } => "app_outbox" {
        call: DeferredCallRecord = call.clone(),
        runs: PreAssignedWorkflowRuns = workflow_runs(call),
    } => { let _copies = runs; HeldCallAnswer::AppOutbox { call } },
});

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

wire_union_rw!(CallerSendOutcome, "kind", {
    CallerSendOutcome::Written { outcome, call, notice_routes: routes } => "written" {
        outcome: SendItemOutcome = outcome.clone(),
        call: DeferredCallRecord = call.clone(),
        notice_routes: NoticeRoutes = notice_routes(routes),
    } => CallerSendOutcome::Written { outcome, call, notice_routes: routes_of(notice_routes) },
    CallerSendOutcome::Deferred { call, caller_transaction_xid } => "deferred" {
        call: DeferredCallRecord = call.clone(),
        runs: PreAssignedTaskRuns = task_runs(call),
        caller_transaction_xid: Int8 = Decimal(*caller_transaction_xid),
    } => { let _copies = runs; CallerSendOutcome::Deferred { call, caller_transaction_xid: caller_transaction_xid.0 } },
});

wire_union_rw!(CallerSendAnswer, "kind", {
    CallerSendAnswer::Horsies(outcome) => "horsies" {
        outcome: CallerSendOutcome = outcome.clone(),
    } => CallerSendAnswer::Horsies(outcome),
    CallerSendAnswer::Queued { call } => "queued" {
        call: DeferredCallRecord = call.clone(),
        runs: PreAssignedTaskRuns = task_runs(call),
    } => { let _copies = runs; CallerSendAnswer::Queued { call } },
});

wire_union_rw!(CallerBatchOutcome, "kind", {
    CallerBatchOutcome::Written { answer, call, notice_routes: routes } => "written" {
        answer: SendTaskBatchAnswer = answer.clone(),
        call: DeferredCallRecord = call.clone(),
        notice_routes: NoticeRoutes = notice_routes(routes),
    } => CallerBatchOutcome::Written { answer, call, notice_routes: routes_of(notice_routes) },
    CallerBatchOutcome::Deferred { call, caller_transaction_xid } => "deferred" {
        call: DeferredCallRecord = call.clone(),
        runs: PreAssignedTaskRuns = task_runs(call),
        caller_transaction_xid: Int8 = Decimal(*caller_transaction_xid),
    } => { let _copies = runs; CallerBatchOutcome::Deferred { call, caller_transaction_xid: caller_transaction_xid.0 } },
});

wire_union_rw!(CallerBatchAnswer, "kind", {
    CallerBatchAnswer::Horsies(outcome) => "horsies" {
        outcome: CallerBatchOutcome = outcome.clone(),
    } => CallerBatchAnswer::Horsies(outcome),
    CallerBatchAnswer::Queued { call } => "queued" {
        call: DeferredCallRecord = call.clone(),
        runs: PreAssignedTaskRuns = task_runs(call),
    } => { let _copies = runs; CallerBatchAnswer::Queued { call } },
});

wire_answer_rw!(RerunLineage {
    rerun_of: TaskRunId = |lineage| TaskRunId::new(lineage.rerun_of_task_run_id),
    rerun_root: TaskRunId = |lineage| TaskRunId::new(lineage.rerun_root_task_run_id),
} reads RerunLineage { rerun_of_task_run_id: rerun_of.uuid(), rerun_root_task_run_id: rerun_root.uuid() });

/// A caller rerun that ran: `apply` turns a refused rerun into a refusal of
/// the call, so an answer never holds `CallerRerunOutcome::Refused`.
enum CallerRerunRan {
    Written {
        outcome: SendItemOutcome,
        lineage: RerunLineage,
        call: DeferredCallRecord,
        notice_routes: Vec<i32>,
    },
    Deferred {
        lineage: RerunLineage,
        call: DeferredCallRecord,
        caller_transaction_xid: i64,
    },
}

/// The rerun of `outcome` that ran. A refused outcome raises the defect
/// `WireAnswerNotWritable`.
fn ran(outcome: CallerRerunOutcome) -> CallerRerunRan {
    match outcome {
        CallerRerunOutcome::Written {
            outcome,
            lineage,
            call,
            notice_routes,
        } => CallerRerunRan::Written {
            outcome,
            lineage,
            call,
            notice_routes,
        },
        CallerRerunOutcome::Deferred {
            lineage,
            call,
            caller_transaction_xid,
        } => CallerRerunRan::Deferred {
            lineage,
            call,
            caller_transaction_xid,
        },
        CallerRerunOutcome::Refused(_) => raise_unwritable(),
    }
}

impl From<CallerRerunRan> for CallerRerunOutcome {
    fn from(ran: CallerRerunRan) -> Self {
        match ran {
            CallerRerunRan::Written {
                outcome,
                lineage,
                call,
                notice_routes,
            } => Self::Written {
                outcome,
                lineage,
                call,
                notice_routes,
            },
            CallerRerunRan::Deferred {
                lineage,
                call,
                caller_transaction_xid,
            } => Self::Deferred {
                lineage,
                call,
                caller_transaction_xid,
            },
        }
    }
}

wire_union_rw!(CallerRerunRan, "kind", {
    CallerRerunRan::Written { outcome, lineage, call, notice_routes: routes } => "written" {
        outcome: SendItemOutcome = outcome.clone(),
        lineage: RerunLineage = *lineage,
        call: DeferredCallRecord = call.clone(),
        notice_routes: NoticeRoutes = notice_routes(routes),
    } => CallerRerunRan::Written { outcome, lineage, call, notice_routes: routes_of(notice_routes) },
    CallerRerunRan::Deferred { lineage, call, caller_transaction_xid } => "deferred" {
        lineage: RerunLineage = *lineage,
        call: DeferredCallRecord = call.clone(),
        runs: PreAssignedTaskRuns = task_runs(call),
        caller_transaction_xid: Int8 = Decimal(*caller_transaction_xid),
    } => {
        let _copies = runs;
        CallerRerunRan::Deferred { lineage, call, caller_transaction_xid: caller_transaction_xid.0 }
    },
});

impl WireShape for CallerRerunOutcome {
    const SHAPE: WireType = <CallerRerunRan as WireShape>::SHAPE;
}

impl WriteWire for CallerRerunOutcome {
    fn write(&self, out: &mut WireOut) -> serde_json::Value {
        ran(self.clone()).write(out)
    }
}

impl ReadWire for CallerRerunOutcome {
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        CallerRerunRan::read(from).map(Self::from)
    }
}

wire_union_rw!(CallerRerunAnswer, "kind", {
    CallerRerunAnswer::Horsies(outcome) => "horsies" {
        outcome: CallerRerunOutcome = outcome.clone(),
    } => CallerRerunAnswer::Horsies(outcome),
    CallerRerunAnswer::Queued { lineage, call } => "queued" {
        lineage: RerunLineage = *lineage,
        call: DeferredCallRecord = call.clone(),
        runs: PreAssignedTaskRuns = task_runs(call),
    } => { let _copies = runs; CallerRerunAnswer::Queued { lineage, call } },
});

wire_union_rw!(CallerWorkflowRerunOutcome, "kind", {
    CallerWorkflowRerunOutcome::Written {
        workflow_run_id, rerun_root_workflow_run_id, due_at, limit, call, notice_routes: routes,
    } => "written" {
        run: WorkflowRunId = WorkflowRunId::new(*workflow_run_id),
        rerun_root: WorkflowRunId = WorkflowRunId::new(*rerun_root_workflow_run_id),
        due_at: DateTime<Utc> = *due_at,
        limit: StartLimitDisposition = *limit,
        call: DeferredCallRecord = call.clone(),
        notice_routes: NoticeRoutes = notice_routes(routes),
    } => CallerWorkflowRerunOutcome::Written { workflow_run_id: run.uuid(), rerun_root_workflow_run_id: rerun_root.uuid(), due_at, limit, call, notice_routes: routes_of(notice_routes) },
    CallerWorkflowRerunOutcome::Held { call, caller_transaction_xid } => "held" {
        call: DeferredCallRecord = call.clone(),
        runs: PreAssignedWorkflowRuns = workflow_runs(call),
        caller_transaction_xid: Int8 = Decimal(*caller_transaction_xid),
    } => { let _copies = runs; CallerWorkflowRerunOutcome::Held { call, caller_transaction_xid: caller_transaction_xid.0 } },
    CallerWorkflowRerunOutcome::Deferred { call } => "deferred" {
        call: DeferredCallRecord = call.clone(),
        runs: PreAssignedWorkflowRuns = workflow_runs(call),
    } => { let _copies = runs; CallerWorkflowRerunOutcome::Deferred { call } },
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
