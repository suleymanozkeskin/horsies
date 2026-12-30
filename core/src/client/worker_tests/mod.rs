//! Tests of the worker that use this layer.

#![cfg_attr(
    test,
    allow(
        clippy::too_many_lines,
        clippy::wildcard_enum_match_arm,
        reason = "the layer that these tests come from does not deny these lints"
    )
)]
#[cfg(test)]
pub(crate) mod child_host_stored_form_vector;
#[cfg(test)]
mod core_test_child;
#[cfg(test)]
pub(crate) mod late_call;
#[cfg(test)]
pub(crate) mod relay;
#[cfg(test)]
pub(crate) mod relay_outbox_names;
