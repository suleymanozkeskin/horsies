//! The queues of an app.

/// Minimum priority value for queues, wake-ups, and schedule targets.
pub const MIN_PRIORITY: i16 = 1;

/// Maximum priority value for queues, wake-ups, and schedule targets.
pub const MAX_PRIORITY: i16 = 100;

/// Queue declaration for `perennial_queues` and its optional permit pool.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueueDeclaration {
    pub name: String,
    pub priority: i16,
    /// `None` registers an uncapped queue (`permit_cap_kind = 1`);
    /// `Some(limit)` registers a capped queue (`permit_cap_kind = 2`) and its permit pool.
    pub permit_limit: Option<i32>,
    /// Optional explicit stripe count (`1..=64` and `<= permit_limit`).
    /// Defaults to `min(64, permit_limit)` when `permit_limit` is `Some`.
    pub stripe_count: Option<i16>,
}
