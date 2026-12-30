//! Helpers of the tests of `history::purge::pass_tests`.
#![cfg_attr(
    not(test),
    allow(
        clippy::unwrap_used,
        clippy::wildcard_enum_match_arm,
        clippy::large_futures,
        clippy::large_stack_frames,
        unused_macros,
        reason = "test helpers, open to the tests of another crate"
    )
)]

use crate::history::ddl::runtime_names::period_leaf_name;
use crate::history::periods::uuid_utc_date;
use chrono::NaiveDate;
use uuid::Uuid;

/// The leaf of `table` that holds the run `id` of `class`, a class whose leaves
/// are one day wide.
pub(crate) fn leaf_of(table: &str, class: i16, id: Uuid) -> String {
    let date: NaiveDate = uuid_utc_date(id).expect("a timestamp id");
    period_leaf_name(table, class, date)
        .expect("a leaf name")
        .as_str()
        .to_owned()
}
