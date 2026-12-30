//! The parts that the feed and ops calls share on the wire: the closed
//! choices, the request unions, the bounded texts and counts of the answers,
//! and the request of a call with no argument.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

pub use perennial_core_model::wire::forms::feed_ops_kit::{
    bounded_text, raise_unwritable, SignedNumber, I32_MAXIMUM, I32_MINIMUM,
};
pub use perennial_core_store::broker::wire_forms::feed_ops_kit::{
    count, cut_text, tagged_request, NoArguments, StoredVersion, UnsignedCount, VERSION_MAXIMUM,
};
