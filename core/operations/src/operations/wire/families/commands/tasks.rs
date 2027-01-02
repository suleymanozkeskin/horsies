//! The task operations on the wire: `tasks.state`, `tasks.run_alone` and
//! `tasks.share_again`.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use chrono::{DateTime, Utc};

use super::values::{named, new_command_id, NameArgs, NamedCommandArgs};
use crate::operations::commands::{
    ReadTaskPlacement, RunTaskAlone, RunsAloneCause, ShareTaskAgain, TaskSharing, TaskState,
};
use crate::operations::wire::operation::{
    built, BuildContext, BuildFuture, ReachedFrom, WireCallKind, WireOperation,
};
use crate::operations::wire::shared::count_text;
use perennial_core_model::core::defaults::OPERATOR_REASON_MAXIMUM;
use perennial_core_model::refusal::{NameKind, SubjectTarget, TaskRunId};
use perennial_core_model::wire::forms::feed_ops_kit::bounded_text;
use perennial_core_model::wire::forms::shared::INT8_MAXIMUM;
use perennial_core_model::wire::scalars::{Decimal, Text};
use perennial_core_model::{wire_answer_rw, wire_union_rw};

impl WireOperation for ReadTaskPlacement {
    const NAME: &'static str = "read_task_placement";
    const REACHED_FROM: ReachedFrom = ReachedFrom::AppOnly;
    type Request = NameArgs;
    const KIND: WireCallKind = WireCallKind::Read;

    fn target_of(request: &Self::Request) -> SubjectTarget {
        SubjectTarget::named(NameKind::Task, &request.name)
    }

    fn build<'a>(request: NameArgs, _context: &'a BuildContext<'a>) -> BuildFuture<'a, Self> {
        built(ReadTaskPlacement { task: request.name })
    }
}

/// States a command on one task: `run_alone`, `share_again`.
macro_rules! task_command {
    ($op:ident, $name:literal) => {
        impl WireOperation for $op {
            const NAME: &'static str = $name;
            const REACHED_FROM: ReachedFrom = ReachedFrom::AppOnly;
            type Request = NamedCommandArgs;
            const KIND: WireCallKind = WireCallKind::Write;

            fn target_of(request: &Self::Request) -> SubjectTarget {
                SubjectTarget::named(NameKind::Task, &request.name)
            }

            fn build<'a>(
                request: NamedCommandArgs,
                context: &'a BuildContext<'a>,
            ) -> BuildFuture<'a, Self> {
                Box::pin(async move {
                    let subject = named(NameKind::Task, &request.name);
                    let command_id = new_command_id::<Self>(&subject, context).await?;
                    Ok($op {
                        task: request.name,
                        command_id,
                        reason: request.reason,
                    })
                })
            }
        }
    };
}

task_command!(RunTaskAlone, "run_task_alone");
task_command!(ShareTaskAgain, "share_task_again");

/// The count of runs that a wire count holds. The core wrote it from a `u32`, so a
/// count above 32 bits is a defect of the reply.
fn runs_of(count: Decimal<0, INT8_MAXIMUM>) -> u32 {
    match u32::try_from(count.0) {
        Ok(runs) => runs,
        Err(_) => perennial_core_model::wire::forms::sends_answers::raise_unreadable(),
    }
}

wire_union_rw!(RunsAloneCause, "code", {
    RunsAloneCause::CrashedAlone { task_run } => "CRASHED_ALONE" { task_run: TaskRunId = *task_run } => RunsAloneCause::CrashedAlone { task_run },
    RunsAloneCause::BlockedEventLoop { task_run } => "BLOCKED_EVENT_LOOP" { task_run: TaskRunId = *task_run } => RunsAloneCause::BlockedEventLoop { task_run },
    RunsAloneCause::Stuck { task_run } => "STUCK" { task_run: TaskRunId = *task_run } => RunsAloneCause::Stuck { task_run },
    RunsAloneCause::PassedMemoryLimitAlone { task_run } => "PASSED_MEMORY_LIMIT_ALONE" { task_run: TaskRunId = *task_run } => RunsAloneCause::PassedMemoryLimitAlone { task_run },
    RunsAloneCause::SetByOperator { reason } => "SET_BY_OPERATOR" { reason: Text<OPERATOR_REASON_MAXIMUM> = bounded_text(reason) } => RunsAloneCause::SetByOperator { reason: reason.0 },
});

wire_union_rw!(TaskSharing, "code", {
    TaskSharing::SharesProcess => "SHARES_PROCESS" {} => TaskSharing::SharesProcess,
    TaskSharing::OnTest { runs_left, since } => "ON_TEST" {
        runs_left: Decimal<0, INT8_MAXIMUM> = count_text(u64::from(*runs_left)),
        since: DateTime<Utc> = *since,
    } => TaskSharing::OnTest { runs_left: runs_of(runs_left), since },
    TaskSharing::RunsAlone { cause, since, runs_without_crash } => "RUNS_ALONE" {
        cause: RunsAloneCause = cause.clone(),
        since: DateTime<Utc> = *since,
        runs_without_crash: Decimal<0, INT8_MAXIMUM> = count_text(u64::from(*runs_without_crash)),
    } => TaskSharing::RunsAlone { cause, since, runs_without_crash: runs_of(runs_without_crash) },
});

wire_answer_rw!(TaskState {
    state: TaskSharing = |answer| answer.sharing.clone(),
} reads TaskState { sharing: state });
