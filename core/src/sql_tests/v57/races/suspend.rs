//! Two-session races at the suspend of a durable wake-up and at the timeout
//! of a graph signal wait: a signal or a step end that meets a held suspend
//! re-arms the wake-up and is taken once, in both orders.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]
