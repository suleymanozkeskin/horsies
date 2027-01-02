//! Tests of the store that use the client.

#![cfg_attr(
    test,
    allow(
        clippy::too_many_lines,
        clippy::wildcard_enum_match_arm,
        reason = "the layer that these tests come from does not deny these lints"
    )
)]

#[cfg(test)]
mod health;
#[cfg(test)]
mod hooks_run_by_id;
#[cfg(test)]
mod join_tree;
#[cfg(test)]
mod registries;
#[cfg(test)]
mod round_trip_ceilings;
#[cfg(test)]
mod signals_wait_rule;
