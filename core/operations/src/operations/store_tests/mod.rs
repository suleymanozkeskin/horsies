//! Tests of the store that use a call.

#![cfg_attr(
    test,
    allow(
        clippy::too_many_lines,
        clippy::wildcard_enum_match_arm,
        reason = "the layer that these tests come from does not deny these lints"
    )
)]

#[cfg(test)]
mod caller_transaction_rollback_only;
#[cfg(test)]
mod connect;
#[cfg(test)]
mod enqueue;
#[cfg(test)]
mod enqueue_task;
#[cfg(test)]
mod migrations;
#[cfg(test)]
mod outbox;
#[cfg(test)]
mod outbox_held_signal_calls_pure;
#[cfg(test)]
mod public_state;
#[cfg(test)]
mod public_state_answer;
#[cfg(test)]
mod round_trip_ceilings;
#[cfg(test)]
mod start;
#[cfg(test)]
mod task_contract;
#[cfg(test)]
mod workflow_start;
