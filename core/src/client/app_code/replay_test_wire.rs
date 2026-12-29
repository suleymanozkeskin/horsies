//! The replay test on the wire: its request and its report.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use uuid::Uuid;

use crate::catalog::InvalidCallCode;
use crate::core::defaults::DEFINITION_NAME_MAX_BYTES;
use crate::operations::commands::support::invalid_call;
use crate::operations::ops::replay_test::{
    ReplayCouldNotTestGroup, ReplayCouldNotTestReason, ReplayQuarantineGroup, ReplayReachedStep,
    ReplayReport, REPLAY_GROUP_SAMPLE, REPLAY_RUNS_MAXIMUM, REPLAY_RUNS_MINIMUM,
};
use crate::operations::wire::families::feed_ops::kit::{
    bounded_text, closed_choice, count, cut_text, StoredVersion, UnsignedCount,
};
use crate::operations::wire::families::feed_ops::runs::QUARANTINE_TEXT_WIRE_MAXIMUM;
use crate::operations::wire::families::sends::answers::u32_of;
use crate::operations::wire::scalars::{Int, Items, Text};
use crate::refusal::{CallField, Failure};
use crate::{wire_answer_rw, wire_request, wire_union_rw};

/// The fewest runs of a replay test on the wire.
const REPLAY_RUNS_WIRE_MINIMUM: i64 = REPLAY_RUNS_MINIMUM as i64;

/// The most runs of a replay test on the wire.
const REPLAY_RUNS_WIRE_MAXIMUM: i64 = REPLAY_RUNS_MAXIMUM as i64;

/// The most groups of a replay report: one for each replayed run.
const REPLAY_GROUPS_MAXIMUM: usize = REPLAY_RUNS_MAXIMUM as usize;

/// The members of a `replay_test` call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReplayTestRequest {
    pub max_runs: Int<REPLAY_RUNS_WIRE_MINIMUM, REPLAY_RUNS_WIRE_MAXIMUM>,
}

wire_request!(ReplayTestRequest {
    max_runs: Int<REPLAY_RUNS_WIRE_MINIMUM, REPLAY_RUNS_WIRE_MAXIMUM> => CallField::MaxRuns,
});

impl ReplayTestRequest {
    /// The run count of the call.
    ///
    /// Errors: `COUNT_OUT_OF_RANGE` on `max_runs` for a count that is not a
    /// `u32` (the read bounds it, so this does not occur).
    pub fn max_runs(self) -> Result<u32, Failure> {
        u32::try_from(self.max_runs.0).map_err(|error| {
            invalid_call(
                InvalidCallCode::CountOutOfRange,
                CallField::MaxRuns,
                &error.to_string(),
            )
        })
    }
}

closed_choice!(
    /// Why a live run could not be replayed.
    CouldNotTestWire(ReplayCouldNotTestReason) {
        ReplayCouldNotTestReason::NoBodyInThisBuild => "NO_BODY_IN_THIS_BUILD",
        ReplayCouldNotTestReason::ReadFailed => "READ_FAILED",
        ReplayCouldNotTestReason::RunEndedDuringTest => "RUN_ENDED_DURING_TEST",
        ReplayCouldNotTestReason::BodyNewSegmentRefused => "BODY_NEW_SEGMENT_REFUSED",
        ReplayCouldNotTestReason::BodyWorkflowFailed => "BODY_WORKFLOW_FAILED",
        ReplayCouldNotTestReason::BodyCallInvalid => "BODY_CALL_INVALID",
        ReplayCouldNotTestReason::BodyCallDeferred => "BODY_CALL_DEFERRED",
        ReplayCouldNotTestReason::RecordUnreadable => "RECORD_UNREADABLE",
    }
);

wire_union_rw!(ReplayReachedStep, "kind", {
    ReplayReachedStep::NoStepReached => "no_step_reached" {} => ReplayReachedStep::NoStepReached,
    ReplayReachedStep::Step(number) => "step" { number: UnsignedCount = count(*number) } => ReplayReachedStep::Step(u32_of(number)),
});

wire_answer_rw!(ReplayQuarantineGroup {
    workflow_name: Text<DEFINITION_NAME_MAX_BYTES> = |group| bounded_text(&group.workflow_name),
    workflow_version: StoredVersion = |group| StoredVersion(group.workflow_version),
    first_difference: Text<QUARANTINE_TEXT_WIRE_MAXIMUM> = |group| {
        cut_text(&group.first_difference)
    },
    runs: Items<Uuid, REPLAY_GROUP_SAMPLE> = |group| Items(group.runs.clone()),
    total: UnsignedCount = |group| count(group.total),
} reads ReplayQuarantineGroup { workflow_name: workflow_name.0, workflow_version: workflow_version.0, first_difference: first_difference.0, runs: runs.0, total: u32_of(total) });

wire_answer_rw!(ReplayCouldNotTestGroup {
    workflow_name: Text<DEFINITION_NAME_MAX_BYTES> = |group| bounded_text(&group.workflow_name),
    workflow_version: StoredVersion = |group| StoredVersion(group.workflow_version),
    step: ReplayReachedStep = |group| group.step,
    reason: CouldNotTestWire = |group| CouldNotTestWire(group.reason),
    runs: Items<Uuid, REPLAY_GROUP_SAMPLE> = |group| Items(group.runs.clone()),
    total: UnsignedCount = |group| count(group.total),
} reads ReplayCouldNotTestGroup { workflow_name: workflow_name.0, workflow_version: workflow_version.0, step, reason: reason.0, runs: runs.0, total: u32_of(total) });

wire_answer_rw!(ReplayReport {
    tested: UnsignedCount = |report| count(report.tested),
    not_tested: UnsignedCount = |report| count(report.not_tested),
    groups: Items<ReplayQuarantineGroup, REPLAY_GROUPS_MAXIMUM> = |report| {
        Items(report.groups.clone())
    },
    could_not_test: Items<ReplayCouldNotTestGroup, REPLAY_GROUPS_MAXIMUM> = |report| {
        Items(report.could_not_test.clone())
    },
} reads ReplayReport { tested: u32_of(tested), not_tested: u32_of(not_tested), groups: groups.0, could_not_test: could_not_test.0 });

#[cfg(test)]
mod could_not_test_tests {
    use serde_json::Value;

    use super::*;
    use crate::operations::wire::shape::{WireShape, WireType};
    use crate::operations::wire::write::{WireOut, WriteWire};

    /// Each reason of a group that could not be tested has its own wire text,
    /// and the choice of the wire shape lists exactly those texts.
    #[test]
    fn each_reason_of_a_group_that_could_not_be_tested_has_its_own_wire_text() {
        let cases = [
            (
                ReplayCouldNotTestReason::NoBodyInThisBuild,
                "NO_BODY_IN_THIS_BUILD",
            ),
            (ReplayCouldNotTestReason::ReadFailed, "READ_FAILED"),
            (
                ReplayCouldNotTestReason::RunEndedDuringTest,
                "RUN_ENDED_DURING_TEST",
            ),
            (
                ReplayCouldNotTestReason::BodyNewSegmentRefused,
                "BODY_NEW_SEGMENT_REFUSED",
            ),
            (
                ReplayCouldNotTestReason::BodyWorkflowFailed,
                "BODY_WORKFLOW_FAILED",
            ),
            (
                ReplayCouldNotTestReason::BodyCallInvalid,
                "BODY_CALL_INVALID",
            ),
            (
                ReplayCouldNotTestReason::BodyCallDeferred,
                "BODY_CALL_DEFERRED",
            ),
            (
                ReplayCouldNotTestReason::RecordUnreadable,
                "RECORD_UNREADABLE",
            ),
        ];
        let WireType::Choice(listed) = CouldNotTestWire::SHAPE else {
            panic!("the reason is a closed choice");
        };
        assert_eq!(listed.len(), cases.len());
        for (reason, text) in cases {
            let written = CouldNotTestWire(reason).write(&mut WireOut::new());
            assert_eq!(written, Value::String(text.to_owned()), "{reason:?}");
            assert!(listed.contains(&text), "{text} is not in the choice");
        }
    }
}
