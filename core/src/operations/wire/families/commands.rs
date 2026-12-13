//! The commands on the wire: the commands on one run (v9 `cancel`, `pause`,
//! `resume`, `unblock`, `fail`, `request_end`, `move_to_version`, also on
//! `attempt.app`), the schedules, the queues and the run limits.
//!
//! - `values`: the bounded values of a command request, the command id that
//!   the build mints, and the closed texts.
//! - `shared`: the wire form of the core answers that other families also
//!   answer (`CommandApplied`, a run summary, a feed position, the run
//!   states).
//! - `run_commands`, `schedules`, `fires`, `queues_limits`: the operations.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

/// States the closed texts of an enum once: its shape (a choice), its reader
/// (an unknown text is a shape failure: a generated encoder writes only the
/// texts of the schema) and its writer. Each variant names its text; the
/// writer's `match` is exhaustive, so a new variant fails to compile until it
/// has a text.
macro_rules! wire_choice {
    ($ty:ty { $( $variant:path => $text:literal ),+ $(,)? }) => {
        impl $crate::operations::wire::shape::WireShape for $ty {
            const SHAPE: $crate::operations::wire::shape::WireType =
                $crate::operations::wire::shape::WireType::Choice(&[ $( $text ),+ ]);
        }

        impl $crate::operations::wire::read::ReadWire for $ty {
            fn read(
                from: &$crate::operations::wire::read::Reader<'_>,
            ) -> Result<Self, $crate::operations::wire::read::ReadFailure> {
                match from.text()? {
                    $( $text => Ok($variant), )+
                    _ => Err(from.shape($crate::operations::wire::read::ShapeCause::VariantUnknown)),
                }
            }
        }

        impl $crate::operations::wire::write::WriteWire for $ty {
            fn write(
                &self,
                _out: &mut $crate::operations::wire::write::WireOut,
            ) -> serde_json::Value {
                let text = match *self {
                    $( $variant => $text, )+
                };
                serde_json::Value::String(text.to_owned())
            }
        }
    };
}

mod fires;
mod queues_limits;
mod run_commands;
mod schedules;
pub(crate) mod shared;
mod values;

#[cfg(test)]
mod every_call_tests;
#[cfg(test)]
mod queue_limit_tests;
#[cfg(test)]
mod run_command_tests;
#[cfg(test)]
mod schedule_tests;
#[cfg(test)]
mod test_support;

use crate::operations::commands::{
    CancelTaskRun, CancelWorkflowRun, ChangeSchedule, CreateSchedule, FailWorkflowRun,
    FireSchedule, ListLimitRuns, ListScheduleFires, MoveWorkflowToVersion, PauseQueue,
    PauseSchedule, PauseWorkflowRun, ReadLimitState, ReadQueueState, ReadScheduleState,
    RemoveSchedule, RequestWorkflowEnd, ResumeQueue, ResumeSchedule, ResumeWorkflowRun, SetMaxOpen,
    UnblockWorkflowRun,
};

crate::wire_family!(
    CancelTaskRun,
    CancelWorkflowRun,
    PauseWorkflowRun,
    ResumeWorkflowRun,
    UnblockWorkflowRun,
    FailWorkflowRun,
    RequestWorkflowEnd,
    MoveWorkflowToVersion,
    CreateSchedule,
    ChangeSchedule,
    RemoveSchedule,
    PauseSchedule,
    ResumeSchedule,
    FireSchedule,
    ReadScheduleState,
    ListScheduleFires,
    ReadQueueState,
    PauseQueue,
    ResumeQueue,
    SetMaxOpen,
    ReadLimitState,
    ListLimitRuns,
);
