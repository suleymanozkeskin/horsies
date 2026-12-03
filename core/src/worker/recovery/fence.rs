//! The fence of the units of a reaper pass.
//!
//! A reaper pass that holds the cluster-wide reaper gate runs under a lease
//! ([`super::gate::GateLease`]). Before each unit of work, the pass asks its
//! fence to admit the unit by its class ([`PassUnit`]); the fence admits it
//! only when the unit's own bound, the bound of the deadline that the unit
//! builds next, ends before the lease. A refused unit does not run, and the
//! pass stops there ([`Fenced::Stopped`]).
//!
//! The fence is best effort. Correctness does not depend on it: each
//! recovery statement judges its rows again under its own locks, and the
//! on-demand recovery calls run the same steps with no gate. The gate
//! module states the limits of the fence.
//!
//! A pass that runs with no gate (an on-demand recovery call, the worker
//! start, a reaper on a pool of one connection) takes [`Unfenced`]. Its
//! refusal type has no value, so the type of the result shows that such a
//! pass always runs to its end ([`Fenced::ran`], [`PassEnd::completed`]).

use std::convert::Infallible;
use std::fmt::Debug;

use crate::telemetry::labels::RecoveryStep;

/// The fence of the units of one pass.
pub(crate) trait PassFence: Sync {
    /// Why the fence refuses a unit: [`Infallible`] for a fence that admits
    /// every unit.
    type Refusal: Copy + Debug + Send + Sync;

    /// Records that the pass enters `place`, for the report of a long pass.
    /// Records only.
    fn enter(&self, place: PassPlace);

    /// Admits a unit of the class `unit` that starts now: its deadline ends
    /// the bound of its class after now. Reads the monotonic clock.
    ///
    /// Errors: `Self::Refusal` when the unit must not run; the caller stops
    /// before the unit.
    fn admit(&self, unit: PassUnit) -> Result<(), Self::Refusal>;
}

/// The class of a unit of a reaper pass, by the deadline it builds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PassUnit {
    /// A unit of the worker parent (`CorePool::worker_parent_work_deadline`):
    /// every recovery and maintenance statement, the client family read and
    /// the class coverage read of the reaper, but the ones below.
    WorkerParentWork,
    /// One attempt of a partition leaf creation
    /// (`CorePool::leaf_creation_deadline`).
    LeafCreation,
    /// The detach statement of a partition leaf under its server statement
    /// timeout.
    DetachStatement,
}

/// The fence of a pass with no gate: it admits every unit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Unfenced;

impl PassFence for Unfenced {
    type Refusal = Infallible;

    fn enter(&self, _place: PassPlace) {}

    fn admit(&self, _unit: PassUnit) -> Result<(), Infallible> {
        Ok(())
    }
}

/// How a run of units under a fence ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Fenced<T, R> {
    /// The fence admitted every unit, and the run ended on its own with `T`.
    Ran(T),
    /// The fence refused a unit with `R`. The units before it ran and keep
    /// their effects; the refused unit and the rest of the run did not run.
    Stopped(R),
}

impl<T, R> Fenced<T, R> {
    /// The same end with the value of a run that ended on its own mapped by
    /// `map`. Pure.
    pub(crate) fn map<U>(self, map: impl FnOnce(T) -> U) -> Fenced<U, R> {
        match self {
            Fenced::Ran(value) => Fenced::Ran(map(value)),
            Fenced::Stopped(refusal) => Fenced::Stopped(refusal),
        }
    }
}

impl<T> Fenced<T, Infallible> {
    /// The value of a run under a fence that refuses nothing. Pure.
    pub(crate) fn ran(self) -> T {
        match self {
            Fenced::Ran(value) => value,
            Fenced::Stopped(never) => match never {},
        }
    }
}

/// Where a reaper pass is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PassPlace {
    /// The pass took the gate and entered no step yet.
    Started,
    /// A recovery step of the pass.
    Step(RecoveryStep),
    /// The fleet check of the class coverage, after the recovery steps.
    ClassCoverageCheck,
}

impl std::fmt::Display for PassPlace {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            PassPlace::Started => formatter.write_str("its first step"),
            PassPlace::Step(step) => write!(formatter, "step {}", step.as_str()),
            PassPlace::ClassCoverageCheck => formatter.write_str("the class coverage check"),
        }
    }
}

/// How one reaper pass ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PassEnd<R> {
    /// Every step ran.
    Completed,
    /// The fence refused a unit in `place` with `refusal`; the steps after
    /// it did not run.
    StoppedAt { place: PassPlace, refusal: R },
}

impl PassEnd<Infallible> {
    /// The end of a pass under a fence that refuses nothing. Pure.
    pub(crate) fn completed(self) {
        match self {
            PassEnd::Completed => {}
            PassEnd::StoppedAt { refusal, .. } => match refusal {},
        }
    }
}

/// The end of a pass that stops in `place` when `fenced` stopped: `Ok`
/// with the value of a run that ended on its own, `Err` with the end of the
/// pass. Pure.
///
/// Errors: [`PassEnd::StoppedAt`] when the run of `place` stopped.
pub(crate) fn stopped_in<T, R>(place: PassPlace, fenced: Fenced<T, R>) -> Result<T, PassEnd<R>> {
    match fenced {
        Fenced::Ran(value) => Ok(value),
        Fenced::Stopped(refusal) => Err(PassEnd::StoppedAt { place, refusal }),
    }
}

/// A fence of the tests that admits its first `admitted` units and refuses
/// every later one with `()`. It counts the units that it was asked to
/// admit.
#[cfg(test)]
#[derive(Debug)]
pub(crate) struct AdmitFirstUnits {
    admitted: usize,
    asked: std::sync::atomic::AtomicUsize,
}

#[cfg(test)]
impl AdmitFirstUnits {
    /// A fence that admits `admitted` units, then refuses.
    pub(crate) fn new(admitted: usize) -> AdmitFirstUnits {
        AdmitFirstUnits {
            admitted,
            asked: std::sync::atomic::AtomicUsize::new(0),
        }
    }

    /// The count of units that the fence was asked to admit.
    pub(crate) fn asked(&self) -> usize {
        self.asked.load(std::sync::atomic::Ordering::SeqCst)
    }
}

#[cfg(test)]
impl PassFence for AdmitFirstUnits {
    type Refusal = ();

    fn enter(&self, _place: PassPlace) {}

    fn admit(&self, _unit: PassUnit) -> Result<(), ()> {
        let asked = self.asked.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
        match asked <= self.admitted {
            true => Ok(()),
            false => Err(()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_fence_of_the_tests_admits_its_first_units_and_counts_each_ask() {
        let fence = AdmitFirstUnits::new(1);
        assert_eq!(fence.admit(PassUnit::WorkerParentWork), Ok(()));
        assert_eq!(fence.admit(PassUnit::WorkerParentWork), Err(()));
        assert_eq!(fence.asked(), 2);
    }

    #[test]
    fn an_unfenced_pass_admits_every_unit() {
        assert_eq!(Unfenced.admit(PassUnit::DetachStatement), Ok(()));
        assert_eq!(Fenced::<u8, Infallible>::Ran(3).ran(), 3);
    }

    #[test]
    fn a_stopped_run_ends_the_pass_in_its_place() {
        let place = PassPlace::Step(RecoveryStep::PendingExpiry);
        assert_eq!(stopped_in(place, Fenced::<u8, u8>::Ran(1)), Ok(1));
        assert_eq!(
            stopped_in(place, Fenced::<u8, u8>::Stopped(7)),
            Err(PassEnd::StoppedAt { place, refusal: 7 }),
        );
    }
}
