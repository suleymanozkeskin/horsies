//! The signed round trip ceilings of the hot and read paths.
//!
//! A round trip is one statement sent to the server and its answer: `BEGIN`,
//! `COMMIT`, `SAVEPOINT` and `RELEASE` count. At 33 ms per round trip the
//! count is the latency of a path on a remote database, which a local
//! benchmark cannot see. Each constant below is the most round trips that one
//! call of its path may take on a warm pool, with the reason for the number.
//! A ceiling moves only with an owner-recorded reason. The tests in
//! `tests.rs` count the statements of one call of each path and fail above
//! its ceiling.

#[cfg(test)]
mod tests;

/// A count of round trips.
pub(crate) type RoundTrips = u64;

/// Placeholder while the base counts are measured.
const UNSET: RoundTrips = RoundTrips::MAX;

pub(crate) const SEND_ONE_UNKEYED: RoundTrips = UNSET;
pub(crate) const SEND_ONE_KEYED: RoundTrips = UNSET;
pub(crate) const CLAIM_UNCAPPED: RoundTrips = UNSET;
pub(crate) const CLAIM_ONE_CAPPED_POOL: RoundTrips = UNSET;
pub(crate) const INPUT_READ_PLAIN: RoundTrips = UNSET;
pub(crate) const INPUT_READ_STEP: RoundTrips = UNSET;
pub(crate) const BEGIN_PLAIN: RoundTrips = UNSET;
pub(crate) const BEGIN_STEP: RoundTrips = UNSET;
pub(crate) const END_BATCH_ONE_ITEM: RoundTrips = UNSET;
pub(crate) const TYPED_WAIT_LIVE: RoundTrips = UNSET;
pub(crate) const TYPED_WAIT_ENDED: RoundTrips = UNSET;
pub(crate) const WORKFLOW_START: RoundTrips = UNSET;
pub(crate) const WAKE_UP_CLAIM: RoundTrips = UNSET;
pub(crate) const WAKE_UP_BEGIN: RoundTrips = UNSET;
pub(crate) const TYPED_WORKFLOW_WAIT_LIVE: RoundTrips = UNSET;
pub(crate) const TYPED_WORKFLOW_WAIT_ENDED: RoundTrips = UNSET;
