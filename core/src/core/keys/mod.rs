//! The keys that a caller gives: the idempotency key and its horizon, the key text
//! of a run limit, and the match key rule of a signal.

pub mod key_horizon;
pub mod key_text;
mod match_key;
mod once_key;

pub use match_key::{MatchKeyRefused, MatchKeyRule};
pub use once_key::{PreparedOnceKey, IDEMPOTENCY_KEY_MAX_BYTES};
