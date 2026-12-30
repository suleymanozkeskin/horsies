//! The health report on the wire (v9 `ops.health`): the worker facts, the
//! child process exits and the checks. And the memory of the sequencer check
//! that a health read keeps between calls.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use perennial_core_store::broker::wire_forms::feed_ops_health::ChildStateWire;
pub use perennial_core_store::broker::wire_forms::feed_ops_health::HEALTH_DETAIL_WIRE_MAXIMUM;

use std::sync::{Arc, Mutex, PoisonError};

use perennial_core_store::broker::connected::Connected;
use perennial_core_store::broker::connected::ConnectedScope;
use perennial_core_store::broker::installation::InstallationId;

use perennial_core_store::broker::ops::health_facts::FeedSequencerWatch;

use perennial_core_store::broker::worker_state::ChildState;

use perennial_core_model::wire::shape::WireType;
use perennial_core_model::wire::write::WireOut;

#[cfg(test)]
mod tests {
    use super::*;
    use perennial_core_model::wire::shape::WireShape;
    use perennial_core_model::wire::write::{WireOut, WriteWire};

    /// Health names the two drain states apart: a closed child with healthy
    /// occupants is `CLOSING` (no drain clock), and a stuck child is
    /// `DRAINING` (its drain clock and deadline run).
    #[test]
    fn the_child_state_choice_names_the_two_drain_states() {
        let mut out = WireOut::new();
        let cases = [
            (ChildState::Serving, "SERVING"),
            (ChildState::Closing, "CLOSING"),
            (ChildState::Draining, "DRAINING"),
            (ChildState::Killed, "KILLED_EXIT_NOT_SEEN"),
        ];
        for (state, text) in cases {
            assert_eq!(
                ChildStateWire(state).write(&mut out),
                serde_json::Value::String(text.to_owned())
            );
        }
        assert_eq!(
            ChildStateWire::SHAPE,
            WireType::Choice(&["SERVING", "DRAINING", "KILLED_EXIT_NOT_SEEN", "CLOSING"])
        );
    }
}
