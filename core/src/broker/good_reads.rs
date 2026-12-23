//! When a read of one outside wait last answered.
//!
//! A wait reads its run again and again. The retry of the call counts its
//! `give_up_after` from the first fault after the last good read, so each wait
//! notes its good reads here.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::{Arc, Mutex, PoisonError};

use tokio::time::Instant;

/// The last good read of a wait.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum LastGoodRead {
    /// No read of the wait answered yet.
    #[default]
    None,
    /// A read answered at this moment.
    At(Instant),
}

/// The note of the good reads of one wait. A clone shares the note, so the
/// tries of one call write into the same one.
#[derive(Debug, Clone, Default)]
pub struct GoodReads {
    last: Arc<Mutex<LastGoodRead>>,
}

impl GoodReads {
    /// Notes that a read of the wait answered now.
    pub fn note(&self) {
        *self.last.lock().unwrap_or_else(PoisonError::into_inner) =
            LastGoodRead::At(Instant::now());
    }

    /// The last good read.
    pub fn last(&self) -> LastGoodRead {
        *self.last.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// Two notes are equal when they hold the same last good read.
impl PartialEq for GoodReads {
    fn eq(&self, other: &Self) -> bool {
        self.last() == other.last()
    }
}

impl Eq for GoodReads {}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    #[tokio::test(start_paused = true)]
    async fn a_clone_of_the_note_gives_the_last_good_read_of_the_wait() {
        let reads = GoodReads::default();
        let of_the_call = reads.clone();
        assert_eq!(of_the_call.last(), LastGoodRead::None);
        reads.note();
        tokio::time::sleep(Duration::from_secs(3)).await;
        reads.note();
        assert_eq!(of_the_call.last(), LastGoodRead::At(Instant::now()));
    }
}
