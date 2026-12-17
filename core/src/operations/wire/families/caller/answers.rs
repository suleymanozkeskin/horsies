//! The answers of the calls in a caller's transaction on the wire: a call
//! written inline (v9 `Sent`, `BatchSent`), held on the horsies database or
//! queued in the outbox of an app database (v9 `DeferredCall`). A held call
//! carries the id of the caller's transaction, which the commit watch of the
//! client reads; an inline call carries the routes whose notices the commit
//! makes due.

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
use crate::core::history::rerun::{CallerRerunOutcome, CallerWorkflowRerunOutcome};
use crate::operations::caller::signals::SignalInCallerAnswer;
use crate::operations::caller::task_send::{
    CallerBatchAnswer, CallerRerunAnswer, CallerSendAnswer,
};
use crate::operations::caller::workflow_start::HeldCallAnswer;
use crate::operations::wire::families::sends::answers::{raise_unwritable, Int4, Int8};
use crate::operations::wire::scalars::{Decimal, Int, Items};
use crate::operations::wire::shape::{WireShape, WireType};
use crate::operations::wire::write::{WireOut, WriteWire};
use crate::refusal::{TaskRunId, WorkflowRunId};
use crate::workflow_engine::start_statement::StartLimitDisposition;
use crate::{wire_answer, wire_union};

/// The routes whose notices the commit of the caller's transaction makes
/// due: at most one for each item of a batch.
type NoticeRoutes = Items<Int4, BATCH_ITEM_MAXIMUM>;

fn notice_routes(routes: &[i32]) -> NoticeRoutes {
    Items(routes.iter().map(|route| Int(i64::from(*route))).collect())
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

wire_union!(HeldCallAnswer, "kind", {
    HeldCallAnswer::SameDatabase { call, caller_transaction_xid } => "same_database" {
        call: DeferredCallRecord = call.clone(),
        runs: PreAssignedWorkflowRuns = workflow_runs(call),
        caller_transaction_xid: Int8 = Decimal(*caller_transaction_xid),
    },
    HeldCallAnswer::AppOutbox { call } => "app_outbox" {
        call: DeferredCallRecord = call.clone(),
        runs: PreAssignedWorkflowRuns = workflow_runs(call),
    },
});

wire_union!(CallerSendOutcome, "kind", {
    CallerSendOutcome::Written { outcome, call, notice_routes: routes } => "written" {
        outcome: SendItemOutcome = outcome.clone(),
        call: DeferredCallRecord = call.clone(),
        notice_routes: NoticeRoutes = notice_routes(routes),
    },
    CallerSendOutcome::Deferred { call, caller_transaction_xid } => "deferred" {
        call: DeferredCallRecord = call.clone(),
        runs: PreAssignedTaskRuns = task_runs(call),
        caller_transaction_xid: Int8 = Decimal(*caller_transaction_xid),
    },
});

wire_union!(CallerSendAnswer, "kind", {
    CallerSendAnswer::Horsies(outcome) => "horsies" {
        outcome: CallerSendOutcome = outcome.clone(),
    },
    CallerSendAnswer::Queued { call } => "queued" {
        call: DeferredCallRecord = call.clone(),
        runs: PreAssignedTaskRuns = task_runs(call),
    },
});

wire_union!(CallerBatchOutcome, "kind", {
    CallerBatchOutcome::Written { answer, call, notice_routes: routes } => "written" {
        answer: SendTaskBatchAnswer = answer.clone(),
        call: DeferredCallRecord = call.clone(),
        notice_routes: NoticeRoutes = notice_routes(routes),
    },
    CallerBatchOutcome::Deferred { call, caller_transaction_xid } => "deferred" {
        call: DeferredCallRecord = call.clone(),
        runs: PreAssignedTaskRuns = task_runs(call),
        caller_transaction_xid: Int8 = Decimal(*caller_transaction_xid),
    },
});

wire_union!(CallerBatchAnswer, "kind", {
    CallerBatchAnswer::Horsies(outcome) => "horsies" {
        outcome: CallerBatchOutcome = outcome.clone(),
    },
    CallerBatchAnswer::Queued { call } => "queued" {
        call: DeferredCallRecord = call.clone(),
        runs: PreAssignedTaskRuns = task_runs(call),
    },
});

wire_answer!(RerunLineage {
    rerun_of: TaskRunId = |lineage| TaskRunId::new(lineage.rerun_of_task_run_id),
    rerun_root: TaskRunId = |lineage| TaskRunId::new(lineage.rerun_root_task_run_id),
});

/// A caller rerun that ran: `apply` turns a refused rerun into a refusal of
/// the call, so an answer never holds `CallerRerunOutcome::Refused`.
enum CallerRerunRan<'a> {
    Written {
        outcome: &'a SendItemOutcome,
        lineage: RerunLineage,
        call: &'a DeferredCallRecord,
        notice_routes: &'a [i32],
    },
    Deferred {
        lineage: RerunLineage,
        call: &'a DeferredCallRecord,
        caller_transaction_xid: i64,
    },
}

/// The rerun of `outcome` that ran. A refused outcome raises the defect
/// `WireAnswerNotWritable`.
fn ran(outcome: &CallerRerunOutcome) -> CallerRerunRan<'_> {
    match outcome {
        CallerRerunOutcome::Written {
            outcome,
            lineage,
            call,
            notice_routes,
        } => CallerRerunRan::Written {
            outcome,
            lineage: *lineage,
            call,
            notice_routes,
        },
        CallerRerunOutcome::Deferred {
            lineage,
            call,
            caller_transaction_xid,
        } => CallerRerunRan::Deferred {
            lineage: *lineage,
            call,
            caller_transaction_xid: *caller_transaction_xid,
        },
        CallerRerunOutcome::Refused(_) => raise_unwritable(),
    }
}

wire_union!(CallerRerunRan<'_>, "kind", {
    CallerRerunRan::Written { outcome, lineage, call, notice_routes: routes } => "written" {
        outcome: SendItemOutcome = (*outcome).clone(),
        lineage: RerunLineage = *lineage,
        call: DeferredCallRecord = (*call).clone(),
        notice_routes: NoticeRoutes = notice_routes(routes),
    },
    CallerRerunRan::Deferred { lineage, call, caller_transaction_xid } => "deferred" {
        lineage: RerunLineage = *lineage,
        call: DeferredCallRecord = (*call).clone(),
        runs: PreAssignedTaskRuns = task_runs(call),
        caller_transaction_xid: Int8 = Decimal(*caller_transaction_xid),
    },
});

impl WireShape for CallerRerunOutcome {
    const SHAPE: WireType = <CallerRerunRan<'static> as WireShape>::SHAPE;
}

impl WriteWire for CallerRerunOutcome {
    fn write(&self, out: &mut WireOut) -> serde_json::Value {
        ran(self).write(out)
    }
}

wire_union!(CallerRerunAnswer, "kind", {
    CallerRerunAnswer::Horsies(outcome) => "horsies" {
        outcome: CallerRerunOutcome = outcome.clone(),
    },
    CallerRerunAnswer::Queued { lineage, call } => "queued" {
        lineage: RerunLineage = *lineage,
        call: DeferredCallRecord = call.clone(),
        runs: PreAssignedTaskRuns = task_runs(call),
    },
});

wire_union!(CallerWorkflowRerunOutcome, "kind", {
    CallerWorkflowRerunOutcome::Written {
        workflow_run_id, rerun_root_workflow_run_id, due_at, limit, call, notice_routes: routes,
    } => "written" {
        run: WorkflowRunId = WorkflowRunId::new(*workflow_run_id),
        rerun_root: WorkflowRunId = WorkflowRunId::new(*rerun_root_workflow_run_id),
        due_at: DateTime<Utc> = *due_at,
        limit: StartLimitDisposition = *limit,
        call: DeferredCallRecord = call.clone(),
        notice_routes: NoticeRoutes = notice_routes(routes),
    },
    CallerWorkflowRerunOutcome::Held { call, caller_transaction_xid } => "held" {
        call: DeferredCallRecord = call.clone(),
        runs: PreAssignedWorkflowRuns = workflow_runs(call),
        caller_transaction_xid: Int8 = Decimal(*caller_transaction_xid),
    },
    CallerWorkflowRerunOutcome::Deferred { call } => "deferred" {
        call: DeferredCallRecord = call.clone(),
        runs: PreAssignedWorkflowRuns = workflow_runs(call),
    },
});

wire_union!(SignalInCallerAnswer, "kind", {
    SignalInCallerAnswer::Held(held) => "held" {
        call: DeferredCallRecord = held.call.clone(),
        caller_transaction_xid: Int8 = Decimal(held.caller_transaction.as_i64()),
    },
    SignalInCallerAnswer::Outboxed { call } => "outboxed" {
        call: DeferredCallRecord = call.clone(),
    },
});
