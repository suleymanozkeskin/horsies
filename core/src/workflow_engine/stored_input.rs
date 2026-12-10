//! The codec context of the stored `input` of a workflow run.
//!
//! A run's stored input is a value that the value codec encoded under one of
//! two contexts:
//! - the run's tree (role `INPUT`, the tree's root): every start that a
//!   client or the engine makes, and the carry that a durable function's new
//!   segment stores in place of its input;
//! - the schedule that fired the run (origin 2; role `STORED_SCHEDULE_INPUT`,
//!   the schedule's synthetic root): the scheduler runs no user code, so it
//!   stores the definition's input as the schedule's create or registration
//!   encoded it, until a new segment replaces it.
//!
//! An end hook run's input is a reference to its subject, not a value: its
//! readers resolve it to the end hook input text and never decode it.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use uuid::Uuid;

use crate::catalog::WorkflowOrigin;
use crate::core::history::identity::fingerprint::schedule_codec_root;
use crate::core::value_codec::{CodecContext, CodecRole};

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
    /// An end hook run's reference to its subject: resolve it to the end
    /// hook input text; never decode it.
    SubjectReference,
}

impl StoredInputOwner<'_> {
    /// The form of the run's stored input. Pure.
    ///
    /// Panics on a scheduled run in its first segment with no schedule name:
    /// the run table's CHECK pairs origin 2 with its schedule.
    pub(crate) fn input_form(&self) -> StoredInputForm {
        let tree = CodecContext::new(CodecRole::Input, self.root_workflow_run_id);
        let first_segment = self.segment.is_none_or(|segment| segment == FIRST_SEGMENT);
        match (self.origin, first_segment, self.schedule_name) {
            (WorkflowOrigin::ScheduleFire, true, Some(name)) => StoredInputForm::Value(
                CodecContext::new(CodecRole::StoredScheduleInput, schedule_codec_root(name)),
            ),
            (WorkflowOrigin::ScheduleFire, true, None) => panic!(
                "workflow run {} has origin 2 and no schedule name, outside its CHECK",
                self.workflow_run_id
            ),
            (WorkflowOrigin::ScheduleFire, false, _)
            | (
                WorkflowOrigin::CallerStart
                | WorkflowOrigin::ChildStart
                | WorkflowOrigin::Rerun
                | WorkflowOrigin::DurableStart,
                _,
                _,
            ) => StoredInputForm::Value(tree),
            (WorkflowOrigin::EndHook, _, _) => StoredInputForm::SubjectReference,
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
        let tree = CodecContext::new(CodecRole::Input, Uuid::from_u128(2));
        for segment in [None, Some(1)] {
            assert_eq!(
                owner(WorkflowOrigin::ScheduleFire, segment, Some("nightly")).input_form(),
                StoredInputForm::Value(schedule)
            );
        }
        assert_eq!(
            owner(WorkflowOrigin::ScheduleFire, Some(2), Some("nightly")).input_form(),
            StoredInputForm::Value(tree),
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
                StoredInputForm::Value(tree)
            );
        }
        assert_eq!(
            owner(WorkflowOrigin::EndHook, None, None).input_form(),
            StoredInputForm::SubjectReference
        );
    }
}
