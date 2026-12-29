//! The claim of a begun wake-up.

/// The begun wake-up that quarantines a run: the write applies only while it
/// still holds its claim.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WakeUpFence {
    pub worker_id: i32,
    pub claim_generation: i64,
}
