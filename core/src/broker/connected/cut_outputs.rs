//! The attempts whose live output was cut, so a later write of them asks no database.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::VecDeque;
use std::sync::{Mutex, PoisonError};

use perennial_core_model::core::lifecycle::AttemptFence;

/// The most attempts that are remembered. Engine tuning: with fewer, a worker that runs more cut
/// attempts than this asks the database once for each write of the forgotten ones; the end marker
/// is in the database, so the answer is the same.
const REMEMBERED_ATTEMPTS: usize = 256;

/// The attempts whose output has its end marker, the last cut one at the end.
#[derive(Default)]
pub(crate) struct CutOutputs(Mutex<VecDeque<AttemptFence>>);

impl CutOutputs {
    /// Whether the output of the attempt of `fence` was cut, as far as this process remembers.
    pub(crate) fn holds(&self, fence: &AttemptFence) -> bool {
        self.lock().contains(fence)
    }

    /// Remembers that the output of the attempt of `fence` was cut. The oldest one goes when
    /// [`REMEMBERED_ATTEMPTS`] are held.
    pub(crate) fn remember(&self, fence: AttemptFence) {
        let mut held = self.lock();
        if held.contains(&fence) {
            return;
        }
        if held.len() >= REMEMBERED_ATTEMPTS {
            let _oldest = held.pop_front();
        }
        held.push_back(fence);
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, VecDeque<AttemptFence>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

#[cfg(test)]
mod tests {
    use uuid::Uuid;

    use super::*;

    fn fence(run: usize, claim_generation: i64) -> AttemptFence {
        let run = Uuid::from_u128(u128::try_from(run).expect("a small number"));
        AttemptFence::new(run, claim_generation, 1, 1).expect("a fence")
    }

    #[test]
    fn a_cut_holds_for_its_own_claim_and_the_oldest_one_is_forgotten() {
        let cut = CutOutputs::default();
        for run in 0..REMEMBERED_ATTEMPTS {
            cut.remember(fence(run, 1));
            cut.remember(fence(run, 1));
        }
        assert!(cut.holds(&fence(0, 1)));
        assert!(!cut.holds(&fence(0, 2)), "a later claim of the same run");
        cut.remember(fence(REMEMBERED_ATTEMPTS, 1));
        assert!(!cut.holds(&fence(0, 1)));
        assert!(cut.holds(&fence(1, 1)));
    }
}
