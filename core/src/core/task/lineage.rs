//! Where an attempt came from: the rerun epoch of its task run, what made the
//! run, and what made the top of its lineage. The claim reads these facts
//! from the stored rows, and the run frame carries them to the body.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::num::NonZeroU32;
use std::sync::Arc;

use chrono::{DateTime, Utc};

use crate::refusal::RunId;

/// The rerun epoch of a task run: the value of `horsies_rerun_epoch` that the
/// insert of a rerun took. A task run that is not a rerun has none.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RerunEpoch {
    /// The task run is not a rerun.
    NotARerun,
    /// The task run is a rerun, made with this epoch (from 1).
    Rerun(NonZeroU32),
}

/// A stored rerun epoch that its CHECK rules out: below 1.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("the stored rerun epoch {stored} is below 1, outside its CHECK")]
pub struct RerunEpochOutsideCheck {
    pub stored: i32,
}

impl RerunEpoch {
    /// The epoch of the stored column `rerun_epoch`.
    ///
    /// Errors: [`RerunEpochOutsideCheck`] for a stored value below 1. Pure.
    pub fn of_stored(stored: Option<i32>) -> Result<Self, RerunEpochOutsideCheck> {
        match stored {
            None => Ok(Self::NotARerun),
            Some(value) => u32::try_from(value)
                .ok()
                .and_then(NonZeroU32::new)
                .map(Self::Rerun)
                .ok_or(RerunEpochOutsideCheck { stored: value }),
        }
    }

    /// The part of a fencing token that the epoch gives: the epoch shifted
    /// left by 16 bits, and nothing for a run that is not a rerun. Pure.
    pub fn token_part(self) -> u64 {
        match self {
            Self::NotARerun => 0,
            Self::Rerun(epoch) => u64::from(epoch.get()) << 16,
        }
    }
}

/// What made a task run, as v9 `Origin` states it.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum AttemptOrigin {
    /// A caller outside every run sent it (origin 1).
    SentByCaller,
    /// A schedule fired it (origin 2).
    ScheduledFire {
        schedule: String,
        fire_time: DateTime<Utc>,
    },
    /// A run made it: a workflow run that recorded it as its step `step`
    /// (origin 4), or the durable function run that recorded its send
    /// (origin 7).
    SentByRun { run: RunId, step: Option<i32> },
    /// A rerun of the task run `source` (origin 3).
    RerunOf { source: RunId },
    /// An end hook of the workflow run `run` (origin 5 of its step `step`,
    /// origin 6 of the run's end).
    EndHookOf { run: RunId, step: Option<i32> },
}

/// What made the top of the lineage of a task run.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum RootOrigin {
    /// The top of the lineage is stored, and this made it.
    Known(AttemptOrigin),
    /// The row of the top of the lineage is gone: its retention ended.
    NoLongerStored,
}

/// The lineage facts of one attempt: its rerun epoch, its origin and its root
/// origin. The facts are shared: a copy is one pointer, so the frames and the
/// attempt facts that carry them stay small.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct AttemptLineage {
    facts: Arc<LineageFacts>,
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct LineageFacts {
    rerun_epoch: RerunEpoch,
    origin: AttemptOrigin,
    root_origin: RootOrigin,
}

impl AttemptLineage {
    /// The lineage of a task run with the rerun epoch `rerun_epoch`, made by
    /// `origin`, whose lineage starts at `root_origin`.
    pub fn new(rerun_epoch: RerunEpoch, origin: AttemptOrigin, root_origin: RootOrigin) -> Self {
        Self {
            facts: Arc::new(LineageFacts {
                rerun_epoch,
                origin,
                root_origin,
            }),
        }
    }

    /// The lineage of a task run that a caller sent, outside every run: not
    /// a rerun, and its own root.
    pub fn of_plain_send() -> Self {
        Self::new(
            RerunEpoch::NotARerun,
            AttemptOrigin::SentByCaller,
            RootOrigin::Known(AttemptOrigin::SentByCaller),
        )
    }

    /// This lineage with the root origin `root_origin`.
    pub fn with_root_origin(&self, root_origin: RootOrigin) -> Self {
        Self::new(self.rerun_epoch(), self.origin().clone(), root_origin)
    }

    /// The rerun epoch of the task run.
    pub fn rerun_epoch(&self) -> RerunEpoch {
        self.facts.rerun_epoch
    }

    /// What made the task run.
    pub fn origin(&self) -> &AttemptOrigin {
        &self.facts.origin
    }

    /// What made the top of the lineage of the task run.
    pub fn root_origin(&self) -> &RootOrigin {
        &self.facts.root_origin
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_stored_epoch_reads_into_its_variant_and_a_value_below_one_is_refused() {
        assert_eq!(RerunEpoch::of_stored(None), Ok(RerunEpoch::NotARerun));
        assert_eq!(
            RerunEpoch::of_stored(Some(7)),
            Ok(RerunEpoch::Rerun(NonZeroU32::new(7).expect("non-zero")))
        );
        for stored in [0, -1, i32::MIN] {
            assert_eq!(
                RerunEpoch::of_stored(Some(stored)),
                Err(RerunEpochOutsideCheck { stored })
            );
        }
    }

    #[test]
    fn the_token_part_of_an_epoch_is_the_epoch_shifted_by_sixteen_bits() {
        assert_eq!(RerunEpoch::NotARerun.token_part(), 0);
        let epoch = RerunEpoch::of_stored(Some(i32::MAX)).expect("an epoch");
        assert_eq!(epoch.token_part(), u64::from(i32::MAX.unsigned_abs()) << 16);
    }
}
