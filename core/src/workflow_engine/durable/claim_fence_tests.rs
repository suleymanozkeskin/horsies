//! Tests of the claim fence of the durable engine: a wake-up that lost its
//! claim, or that another wake-up replaced, writes nothing; a lost inline
//! step runs again only by its policy; a stale and a live wake-up commit a
//! database step once; the facts of inline and database step attempts.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]
