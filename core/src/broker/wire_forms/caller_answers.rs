//! How types of this layer stand on the wire.

use crate::broker::caller_transaction::held_call::HeldCallAnswer;
use crate::broker::enqueue_task::{RerunLineage, SendItemOutcome, SendTaskBatchAnswer};
use crate::broker::outbox::{CallerBatchOutcome, CallerSendOutcome, DeferredCallRecord};
use crate::broker::wire_forms::sends_answers::{raise_unwritable, Int4, Int8};
use crate::history::rerun::rerun_in::CallerRerunOutcome;
use crate::history::rerun::workflow::CallerWorkflowRerunOutcome;
use crate::workflow_engine::start_statement::StartLimitDisposition;
use chrono::{DateTime, Utc};
use perennial_core_model::core::defaults::BATCH_ITEM_MAXIMUM;
use perennial_core_model::refusal::ids::{TaskRunId, WorkflowRunId};
use perennial_core_model::wire::forms::sends_answers::int4_of;
use perennial_core_model::wire::read::{ReadFailure, ReadWire, Reader};
use perennial_core_model::wire::scalars::{Decimal, Int, Items};
use perennial_core_model::wire::shape::{WireShape, WireType};
use perennial_core_model::wire::write::{WireOut, WriteWire};
use perennial_core_model::{wire_answer_rw, wire_union_rw};

/// The routes whose notices the commit of the caller's transaction makes
/// due: at most one for each item of a batch.
pub(crate) type NoticeRoutes = Items<Int4, BATCH_ITEM_MAXIMUM>;

pub(crate) fn notice_routes(routes: &[i32]) -> NoticeRoutes {
    Items(routes.iter().map(|route| Int(i64::from(*route))).collect())
}

/// The stored routes of `routes`.
pub(crate) fn routes_of(routes: NoticeRoutes) -> Vec<i32> {
    routes.0.into_iter().map(int4_of).collect()
}

/// The pre-assigned runs of a held task call, in call order: a send, a
/// batch or a rerun.
pub(crate) type PreAssignedTaskRuns = Items<TaskRunId, BATCH_ITEM_MAXIMUM>;

/// The pre-assigned runs of a held workflow call, in call order: a start, a
/// batch, a rerun or a signal or start.
pub(crate) type PreAssignedWorkflowRuns = Items<WorkflowRunId, BATCH_ITEM_MAXIMUM>;

pub(crate) fn task_runs(call: &DeferredCallRecord) -> PreAssignedTaskRuns {
    Items(
        call.run_entries
            .iter()
            .map(|entry| TaskRunId::new(entry.id()))
            .collect(),
    )
}

pub(crate) fn workflow_runs(call: &DeferredCallRecord) -> PreAssignedWorkflowRuns {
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

wire_answer_rw!(RerunLineage {
    rerun_of: TaskRunId = |lineage| TaskRunId::new(lineage.rerun_of_task_run_id),
    rerun_root: TaskRunId = |lineage| TaskRunId::new(lineage.rerun_root_task_run_id),
} reads RerunLineage { rerun_of_task_run_id: rerun_of.uuid(), rerun_root_task_run_id: rerun_root.uuid() });

/// A caller rerun that ran: `apply` turns a refused rerun into a refusal of
/// the call, so an answer never holds `CallerRerunOutcome::Refused`.
pub(crate) enum CallerRerunRan {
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
pub(crate) fn ran(outcome: CallerRerunOutcome) -> CallerRerunRan {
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
