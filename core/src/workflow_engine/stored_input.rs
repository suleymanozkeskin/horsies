//! The codec context of the stored `input` of a workflow run or a task run:
//! the one rule that every reader of a run's stored input follows.
//!
//! A run's stored input is a value that the value codec encoded under one of
//! two contexts:
//! - the run's tree (role `INPUT`): for a workflow run, the tree's root, for
//!   every start that a client or the engine makes and for the carry that a
//!   durable function's new segment stores in place of its input; for a task
//!   run, its owning workflow run, or the task run itself when it has none;
//! - the schedule that fired the run (origin 2; role `STORED_SCHEDULE_INPUT`,
//!   the schedule's synthetic root): the scheduler runs no user code, so it
//!   stores the definition's input as the schedule's create or registration
//!   encoded it, for a workflow run until a new segment replaces it.
//!
//! An end hook run's input is its subject, not a value: a reference to the rows of
//! the end, or the end itself for a step whose start was refused
//! ([`crate::workflow_engine::hooks::refused_step`]). Its readers resolve it to the
//! end hook input text and never decode it. In a workflow run this holds until a
//! new segment replaces the subject with its carry, which is a value.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use uuid::Uuid;

use crate::broker::contract_breach::ContractBreach;
use crate::history::identity::fingerprint::schedule_codec_root;
use perennial_core_model::catalog::WorkflowOrigin;
use perennial_core_model::core::task::TaskRunOrigin;
use perennial_core_model::core::value_codec::{CodecContext, CodecRole, CodecRoot};

/// The first segment of a durable function run; a graph run has none.
const FIRST_SEGMENT: i32 = 1;

/// The facts of a workflow run that name the encoder of its stored input.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct StoredInputOwner<'a> {
    pub workflow_run_id: Uuid,
    pub root_workflow_run_id: Uuid,
    pub origin: WorkflowOrigin,
    /// `None` for a graph run; the segment number of a durable function run.
    pub segment: Option<i32>,
    /// The name of the schedule that fired the run (origin 2), read by its
    /// `schedule_name_id`; no path deletes a schedule name.
    pub schedule_name: Option<&'a str>,
}

/// What the stored input of a workflow run is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum StoredInputForm {
    /// A value: decode it with this context.
    Value(CodecContext),
    /// The subject of an end hook run, stored until a new segment of the run:
    /// resolve it to the end hook input text; never decode it.
    HookSubject,
}

impl StoredInputOwner<'_> {
    /// The form of the run's stored input. Pure.
    ///
    /// Errors: a scheduled run in its first segment with no schedule name, which
    /// the run table's CHECK pairs with origin 2.
    pub(crate) fn input_form(&self) -> Result<StoredInputForm, ContractBreach> {
        let tree = CodecContext::new(
            CodecRole::Input,
            CodecRoot::workflow_run(self.root_workflow_run_id),
        );
        let first_segment = self.segment.is_none_or(|segment| segment == FIRST_SEGMENT);
        match (self.origin, first_segment, self.schedule_name) {
            (WorkflowOrigin::ScheduleFire, true, Some(name)) => Ok(StoredInputForm::Value(
                CodecContext::new(CodecRole::StoredScheduleInput, schedule_codec_root(name)),
            )),
            (WorkflowOrigin::ScheduleFire, true, None) => {
                let run = format!("the scheduled workflow run {}", self.workflow_run_id);
                Err(ContractBreach::fact_missing(run, "schedule name"))
            }
            (WorkflowOrigin::EndHook, true, _) => Ok(StoredInputForm::HookSubject),
            (WorkflowOrigin::ScheduleFire | WorkflowOrigin::EndHook, false, _)
            | (
                WorkflowOrigin::CallerStart
                | WorkflowOrigin::ChildStart
                | WorkflowOrigin::Rerun
                | WorkflowOrigin::DurableStart
                | WorkflowOrigin::StartedByTaskRun,
                _,
                _,
            ) => Ok(StoredInputForm::Value(tree)),
        }
    }
}

/// The facts of a task run that name the encoder of its stored input.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct StoredTaskInputOwner<'a> {
    pub task_run_id: Uuid,
    pub origin: TaskRunOrigin,
    /// The codec root of the task run's tree, from
    /// [`perennial_core_model::core::value_codec::value_tree_root`].
    pub tree_root: CodecRoot,
    /// The name of the schedule that fired the task run (origin 2), read by
    /// its `schedule_name_id`; no path deletes a schedule name.
    pub schedule_name: Option<&'a str>,
}

impl StoredTaskInputOwner<'_> {
    /// The form of the task run's stored input. Pure.
    ///
    /// Errors: a scheduled task run with no schedule name, which the task run
    /// table's CHECK pairs with origin 2.
    pub(crate) fn input_form(&self) -> Result<StoredInputForm, ContractBreach> {
        match self.origin {
            TaskRunOrigin::ScheduleFire => {
                let name = self.schedule_name.ok_or_else(|| {
                    let run = format!("the scheduled task run {}", self.task_run_id);
                    ContractBreach::fact_missing(run, "schedule name")
                })?;
                Ok(StoredInputForm::Value(CodecContext::new(
                    CodecRole::StoredScheduleInput,
                    schedule_codec_root(name),
                )))
            }
            TaskRunOrigin::Send
            | TaskRunOrigin::Rerun
            | TaskRunOrigin::WorkflowStep
            | TaskRunOrigin::SentByDurableFunction
            | TaskRunOrigin::SentByTaskRun => Ok(StoredInputForm::Value(CodecContext::new(
                CodecRole::Input,
                self.tree_root,
            ))),
            TaskRunOrigin::StepHook | TaskRunOrigin::RunHook => Ok(StoredInputForm::HookSubject),
        }
    }
}

#[cfg(test)]
mod pure_tests {
    use super::*;

    fn owner(
        origin: WorkflowOrigin,
        segment: Option<i32>,
        name: Option<&str>,
    ) -> StoredInputOwner<'_> {
        StoredInputOwner {
            workflow_run_id: Uuid::from_u128(1),
            root_workflow_run_id: Uuid::from_u128(2),
            origin,
            segment,
            schedule_name: name,
        }
    }

    #[test]
    fn a_scheduled_run_decodes_its_first_segment_with_the_schedule_root_and_a_later_one_with_its_tree(
    ) {
        let schedule = CodecContext::new(
            CodecRole::StoredScheduleInput,
            schedule_codec_root("nightly"),
        );
        let tree = CodecContext::new(
            CodecRole::Input,
            CodecRoot::workflow_run(Uuid::from_u128(2)),
        );
        for segment in [None, Some(1)] {
            assert_eq!(
                owner(WorkflowOrigin::ScheduleFire, segment, Some("nightly")).input_form(),
                Ok(StoredInputForm::Value(schedule))
            );
        }
        assert_eq!(
            owner(WorkflowOrigin::ScheduleFire, Some(2), Some("nightly")).input_form(),
            Ok(StoredInputForm::Value(tree)),
            "a new segment's carry is encoded for the tree"
        );
        for origin in [
            WorkflowOrigin::CallerStart,
            WorkflowOrigin::ChildStart,
            WorkflowOrigin::Rerun,
            WorkflowOrigin::DurableStart,
        ] {
            assert_eq!(
                owner(origin, Some(1), None).input_form(),
                Ok(StoredInputForm::Value(tree))
            );
        }
    }

    #[test]
    fn a_hook_run_resolves_its_reference_in_its_first_segment_and_decodes_its_carry_in_a_later_one()
    {
        for segment in [None, Some(1)] {
            assert_eq!(
                owner(WorkflowOrigin::EndHook, segment, None).input_form(),
                Ok(StoredInputForm::HookSubject)
            );
        }
        assert_eq!(
            owner(WorkflowOrigin::EndHook, Some(2), None).input_form(),
            Ok(StoredInputForm::Value(CodecContext::new(
                CodecRole::Input,
                CodecRoot::workflow_run(Uuid::from_u128(2)),
            ))),
            "a new segment's carry replaced the reference"
        );
    }

    fn task_owner(
        origin: TaskRunOrigin,
        workflow_run_id: Option<Uuid>,
        name: Option<&str>,
    ) -> StoredTaskInputOwner<'_> {
        StoredTaskInputOwner {
            task_run_id: Uuid::from_u128(3),
            origin,
            tree_root: workflow_run_id.map_or_else(
                || CodecRoot::task_run(Uuid::from_u128(3)),
                CodecRoot::workflow_run,
            ),
            schedule_name: name,
        }
    }

    #[test]
    fn a_scheduled_task_run_decodes_with_the_schedule_root_and_another_with_its_owner_or_itself() {
        assert_eq!(
            task_owner(TaskRunOrigin::ScheduleFire, None, Some("nightly")).input_form(),
            Ok(StoredInputForm::Value(CodecContext::new(
                CodecRole::StoredScheduleInput,
                schedule_codec_root("nightly"),
            )))
        );
        for origin in [
            TaskRunOrigin::Send,
            TaskRunOrigin::Rerun,
            TaskRunOrigin::SentByDurableFunction,
        ] {
            assert_eq!(
                task_owner(origin, None, None).input_form(),
                Ok(StoredInputForm::Value(CodecContext::new(
                    CodecRole::Input,
                    CodecRoot::task_run(Uuid::from_u128(3)),
                )))
            );
        }
        assert_eq!(
            task_owner(TaskRunOrigin::WorkflowStep, Some(Uuid::from_u128(4)), None).input_form(),
            Ok(StoredInputForm::Value(CodecContext::new(
                CodecRole::Input,
                CodecRoot::workflow_run(Uuid::from_u128(4)),
            )))
        );
        for origin in [TaskRunOrigin::StepHook, TaskRunOrigin::RunHook] {
            assert_eq!(
                task_owner(origin, Some(Uuid::from_u128(4)), None).input_form(),
                Ok(StoredInputForm::HookSubject)
            );
        }
    }

    #[test]
    fn a_scheduled_run_with_no_schedule_name_is_refused_with_its_id() {
        let workflow = owner(WorkflowOrigin::ScheduleFire, Some(1), None).input_form();
        let task = task_owner(TaskRunOrigin::ScheduleFire, None, None).input_form();
        for (form, run) in [
            (workflow, format!("workflow run {}", Uuid::from_u128(1))),
            (task, format!("task run {}", Uuid::from_u128(3))),
        ] {
            let refused = form.expect_err("no schedule name");
            assert_eq!(
                refused.to_string(),
                format!("the scheduled {run} has no schedule name")
            );
        }
    }
}
