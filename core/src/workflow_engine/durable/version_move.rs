//! The version move of a durable function run, as its wake-up sees it: the replay
//! of the pending version (`replay`). The command that records a move, the rules
//! of a move and its events are in `workflow_engine::version_move`.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

mod replay;

pub use crate::workflow_engine::version_move::MoveDifference;
#[cfg(test)]
pub(crate) use crate::workflow_engine::version_move::{
    decide_version_move, encode_version_move_event_data, refuse_dropped_signal, MoveDecision,
    MoveTransition, TargetVersion,
};
pub(crate) use crate::workflow_engine::version_move::{
    insert_version_move_event_in, move_to_version_locked_in, read_signal_not_accepted_in,
    version_of_new_segment_in, BufferedSignals, PendingMove, RunAtNewSegment, RunVersions,
    VersionMoveEvent, VersionOfNewSegment, VersionRunLimit,
};
pub(super) use replay::{end_wake_up_of_unsettled_move, UnsettledMove};
pub(crate) use replay::{settle_move_replay, MoveReplay, VersionPair};

#[cfg(test)]
mod pure_tests;
#[cfg(test)]
mod tests;
