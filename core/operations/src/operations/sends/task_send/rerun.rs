//! The operation `RerunTaskRun`: v9 `rerun` and `rerun_keyed` of a task run on
//! the client's own pool.
//!
//! The value holds the request of the rerun with its pre-assigned command id
//! and run id, so a lost reply can be repaired by running the same request
//! again: the command id finds the first call.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use uuid::Uuid;

use crate::client_calls::refusal_of::RefusalOf;
use crate::operations::prepare::refusal_at_prepare;
use crate::operations::sends::made_ids::MadeIds;
use crate::operations::sends::task_send::convert::rerun_refusal_failure;
use crate::operations::sends::task_send::refusals::RERUN_TASK_REFUSALS;
use crate::operations::sends::task_send::send::lost_call_record;
use crate::operations::{
    CallCopy, CallMode, CallName, CallSite, CoreOperation, LostCallKeying, LostCallRecord,
    LostReplyRepair, OperationFuture, StatementAccess,
};
use perennial_core_model::core::operation_form::sealed;
use perennial_core_model::refusal::{
    CallField, Failure, Refusal, RefusalCode, RunId, SubjectTarget, TaskRunId,
};
use perennial_core_store::broker::connected::Connected;
use perennial_core_store::broker::enqueue_task::{SendMode, SendTaskError};
use perennial_core_store::history::identity::placement_group::IdPlacement;
use perennial_core_store::history::identity::uuid7::{is_client_uuid7, mint_task_id_placed};
use perennial_core_store::history::rerun::{
    rerun_send_config, rerun_task, validate_operator_reason, TaskRerunAnswer, TaskRerunError,
    TaskRerunRequest,
};
use perennial_core_store::text_forms::task_rerun::OutcomeUnknownTaskRerun;

/// One rerun of a task run (v9 `rerun` and `rerun_keyed`, call `RERUN`).
#[derive(Debug, Clone)]
pub struct RerunTaskRun {
    request: TaskRerunRequest,
    new_run: TaskRunId,
    lost: LostCallRecord,
    ids: MadeIds,
}

impl RerunTaskRun {
    /// Prepares the rerun that `request` asks for: checks the reason and the
    /// ids, and gives the rerun its command id and its run id when the request
    /// has none. Reads and writes nothing; the source is read in `apply`.
    ///
    /// Errors: the refusal that the v9 `rerun` answers for a call that fails
    /// its boundary check.
    pub fn prepare(mut request: TaskRerunRequest, task_name: String) -> Result<Self, Refusal> {
        let site = CallSite {
            call: CallName::Rerun,
            access: StatementAccess::ReadOnly,
            lost_reply: LostReplyRepair::ReadOnly,
        };
        let target = SubjectTarget::Run(RunId::Task(TaskRunId::new(request.source_task_run_id)));
        let refuse = |failure: Failure| {
            refusal_at_prepare(
                CallName::Rerun,
                target.clone(),
                failure,
                RERUN_TASK_REFUSALS,
            )
        };
        let (command_id, new_run_id) =
            assigned_ids(&request).map_err(|error| refuse(error.failure(&site)))?;
        request.command_id = Some(command_id);
        request.new_task_run_id = Some(new_run_id);
        let new_run = TaskRunId::new(new_run_id);
        let keying = match &request.once {
            Some(_) => LostCallKeying::Keyed,
            None => LostCallKeying::Unkeyed,
        };
        let text = OutcomeUnknownTaskRerun {
            request: request.clone(),
            task_name,
        }
        .checked_text();
        let lost = lost_call_record(
            CallName::Rerun,
            vec![RunId::Task(new_run)],
            text,
            CallField::Reason,
            keying,
        )
        .map_err(refuse)?;
        Ok(Self {
            request,
            new_run,
            lost,
            ids: MadeIds::now(),
        })
    }

    /// The rerun of a call that has retried for `age`.
    #[cfg(any(test, feature = "test-support"))]
    pub fn retried_for(mut self, age: std::time::Duration) -> Self {
        self.ids = MadeIds::ago(age);
        self
    }

    /// The request, with its command id and run id assigned.
    pub fn request(&self) -> &TaskRerunRequest {
        &self.request
    }

    /// The id of the task run that the rerun creates.
    pub fn new_run(&self) -> TaskRunId {
        self.new_run
    }

    fn site(&self) -> CallSite {
        CallSite {
            call: CallName::Rerun,
            access: StatementAccess::Writes,
            lost_reply: LostReplyRepair::Repeat(self.lost.clone()),
        }
    }
}

/// The command id and the run id of a rerun: the ones the request names, or
/// new ones. The run id is the command id when the request names neither.
pub(crate) fn assigned_ids(
    request: &TaskRerunRequest,
) -> Result<(Uuid, Uuid), perennial_core_store::history::rerun::TaskRerunError> {
    use perennial_core_store::history::enqueue::SendValidationError;
    use perennial_core_store::history::rerun::TaskRerunError;
    validate_operator_reason(&request.operator_reason)?;
    let command_id = match request.command_id {
        Some(id) if is_client_uuid7(id) => id,
        Some(id) => return Err(TaskRerunError::InvalidCommandId { command_id: id }),
        // A rerun stays in the group of its source; the command id is its run id
        // when the request names no run id.
        None => mint_task_id_placed(IdPlacement::of_rerun_source(request.source_task_run_id))
            .map_err(SendValidationError::from)?,
    };
    let new_run_id = match request.new_task_run_id {
        Some(id) if is_client_uuid7(id) => id,
        Some(id) => return Err(SendValidationError::InvalidTaskRunId { id }.into()),
        None => command_id,
    };
    Ok((command_id, new_run_id))
}

impl perennial_core_model::core::operation_form::sealed::Sealed for RerunTaskRun {}

impl CoreOperation for RerunTaskRun {
    const CALL: CallName = CallName::Rerun;
    const REFUSALS: &'static [RefusalCode] = RERUN_TASK_REFUSALS;
    type Answer = TaskRerunAnswer;

    /// The new run of the lost copy can hold the place of the run limit: its
    /// recorded command answers before the limit refuses the call.
    const SAME_CALL_AGAIN_RUNS: CallCopy = CallCopy::Repeat;

    fn target(&self) -> SubjectTarget {
        SubjectTarget::Run(RunId::Task(TaskRunId::new(self.request.source_task_run_id)))
    }

    fn lost_reply(&self) -> LostReplyRepair {
        LostReplyRepair::Repeat(self.lost.clone())
    }

    /// Reads the source on the main pool, then writes the new run and the
    /// operator command in one transaction. A repeat first looks for the
    /// command by its id. A domain refusal of the rerun is a refusal of the
    /// call, never an answer.
    fn apply<'a>(self, on: &'a Connected, mode: CallMode) -> OperationFuture<'a, TaskRerunAnswer> {
        Box::pin(async move {
            let site = self.site();
            let pools = on.open_pools().map_err(|error| error.failure(&site))?;
            let config = rerun_send_config(on.codec().as_ref());
            let rerun = |mode: SendMode| {
                rerun_task(
                    pools.main(),
                    on.statement_log(),
                    Some(&pools),
                    &self.request,
                    &config,
                    mode,
                )
            };
            let send_mode = match mode.copy {
                CallCopy::First => SendMode::Fresh,
                CallCopy::Repeat => SendMode::Repeat,
            };
            let answer = match rerun(send_mode).await {
                // The id of the new run is only old, because the call retried
                // for long: the rerun goes on with no test of the clock.
                Err(TaskRerunError::Send(SendTaskError::ClientClockSkewTooLarge {
                    id_time,
                    db_now,
                    ..
                })) if self.ids.are_only_old(id_time, db_now) => rerun(SendMode::Repeat).await,
                answered => answered,
            }
            .map_err(|error| error.failure(&site))?;
            match answer {
                TaskRerunAnswer::Refused(refusal) => {
                    Err(rerun_refusal_failure(refusal, self.new_run, mode.copy))
                }
                TaskRerunAnswer::Enqueued { .. }
                | TaskRerunAnswer::KeyReplayed { .. }
                | TaskRerunAnswer::AlreadyApplied { .. } => Ok(answer),
            }
        })
    }
}
