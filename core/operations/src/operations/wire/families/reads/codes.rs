//! The stored enums and the stored integers of the reads on the wire.
//!
//! - A stored enum crosses as one text of a closed set ([`Code`]): the v9 text
//!   of its variant. The set is stated once from the variant list and the text
//!   function of the enum ([`wire_code!`]), so the set and the texts cannot
//!   differ.
//! - A stored integer crosses in the range of its column type: `smallint` and
//!   `integer` as JSON integers, `bigint` as decimal text.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

pub use perennial_core_model::wire::forms::reads_codes::{workflow_form_text, WORKFLOW_FORMS};
use perennial_core_store::broker::wire_forms::reads_codes::narrow;
pub use perennial_core_store::broker::wire_forms::reads_codes::{
    bigint, count_of, fail_issuer_text, int_of, integer, output_row_kind_text,
    reply_not_coming_text, schedule_fire_source_text, small_of, smallint, step_kind_text,
    step_state_text, unsigned, StoredBigint, StoredInteger, StoredSmallint, UnsignedCount,
    FAIL_ISSUERS, OUTPUT_ROW_KINDS, REPLY_NOT_COMING_CAUSES, SCHEDULE_FIRE_SOURCES, STEP_KINDS,
    STEP_STATES,
};

use perennial_core_model::wire::scalars::Int;

/// The number of an attempt of a task run: 1 to the largest stored attempt.
pub type AttemptNumberWire = Int<1, { i16::MAX as i64 }>;

/// The wire value of an attempt number.
pub fn attempt_wire(attempt: i16) -> AttemptNumberWire {
    Int(i64::from(attempt))
}

/// The attempt number of a read wire attempt number.
pub fn attempt_of(value: AttemptNumberWire) -> i16 {
    narrow(value.0)
}
