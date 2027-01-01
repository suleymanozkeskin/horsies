//! How a pool grows to its size: at once, or by need.
//!
//! A pool that grows at once opens a connection for each checkout that finds none free, up to its
//! size. One burst of calls then opens all of them, also when a connection would have come back
//! in less than a millisecond, and each open session costs memory on the server.
//!
//! A pool that grows by need opens connections at once only up to its free size. Above it, a
//! checkout waits in a line. The pool measures its own use over intervals of time ([`NeedRule`]):
//!
//! - It grows by one when calls waited during more than the grow share of an interval.
//! - It gets smaller by one when every place was held for less than the shrink share, in each of
//!   several intervals in a row.
//!
//! On a slow network calls wait the whole time, and the pool grows to its size. A pool that grew
//! while the server did not answer gets smaller again, also under load.
//!
//! The places of a pool count what it may have open now. A checkout holds one place from before it
//! takes its connection until after the connection is back in the pool, so each return serves the
//! first call of the line. A free connection always has a free place. The upkeep of the pool judges
//! each interval ([`Places::judge`]), and closes the connection of a place that the pool lost.

use std::num::NonZeroU32;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use tokio::sync::{Notify, Semaphore};
use tokio::time::Instant;

use super::{KeptOpen, PoolSizing};
use perennial_core_model::core::width::usize_of_u32;

/// How a pool opens connections up to its size.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Growth {
    /// A checkout that finds no free connection opens one.
    AtOnce,
    /// Up to `free_size` connections as [`Growth::AtOnce`]. Above it, up and down by `rule`.
    ByNeed {
        free_size: NonZeroU32,
        rule: NeedRule,
    },
}

/// When a pool needs one connection more, and when one less.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct NeedRule {
    /// The time over which the pool measures its use. It changes by at most one connection in it.
    pub interval: Duration,
    /// The pool grows when at least one call waited during more than this part of an interval.
    pub grows_above: IntervalShare,
    /// An interval counts for a smaller pool when every place was held during less than this part.
    pub shrinks_below: IntervalShare,
    /// The pool gets smaller after this many such intervals in a row.
    pub intervals_before_shrink: NonZeroU32,
}

/// A share of an interval, as the fraction `1 / parts`: with two `parts` it is the half.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct IntervalShare {
    /// The equal parts of the interval, of which the share is one.
    pub parts: NonZeroU32,
}

impl IntervalShare {
    /// Whether `part` is more than this part of `whole`. Pure.
    fn is_passed_by(self, part: Duration, whole: Duration) -> bool {
        part.saturating_mul(self.parts.get()) > whole
    }

    /// Whether `part` is less than this part of `whole`. Pure.
    fn is_missed_by(self, part: Duration, whole: Duration) -> bool {
        part.saturating_mul(self.parts.get()) < whole
    }
}

/// The places of a pool.
pub enum Places {
    /// The size of the pool is the only bound: it grows at once.
    NotCounted,
    Counted(Arc<CountedPlaces>),
}

/// What a checkout holds beside its connection. Its drop frees the place.
pub enum Place {
    NotCounted,
    Held(HeldPlace),
}

/// The pool is closed: no checkout gets a place.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PlacesClosed;

/// When the use of a pool is judged next.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum NextJudgement {
    At(Instant),
    /// The pool has its least places and no call waited: nothing to judge before the next call that
    /// waits ([`Places::line_began`]).
    AfterALineBegan,
    /// The pool grows at once: never.
    Never,
}

pub struct CountedPlaces {
    /// One permit for each free place. A held place is not in it.
    free: Semaphore,
    state: Mutex<State>,
    /// Told when a call waits and no interval runs.
    line_began: Notify,
    least: u32,
    most: u32,
    rule: NeedRule,
}

struct State {
    /// The places of the pool now, free and held: from `least` to `most`.
    present: u32,
    /// The places that checkouts hold now.
    held: u32,
    /// The calls that wait for a place now.
    waiting: u32,
    /// The connections that open now.
    opening: u32,
    interval: Interval,
    /// Runs while at least one call waits.
    calls_wait: Stopwatch,
    /// Runs while no place is free for a new call.
    every_place_held: Stopwatch,
    /// The intervals in a row in which the pool was seldom full.
    seldom_full: u32,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Interval {
    /// The pool has its least places, and no call waited since the last interval.
    NoneRuns,
    BeganAt(Instant),
}

/// How much of its places a pool used in one interval.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Use {
    /// Calls waited for more than the grow share: one more would serve them sooner.
    CallsWaited,
    /// Every place was held for less than the shrink share: one fewer would do.
    SeldomFull,
    Fits,
}

/// The time in the running interval during which something was so.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Stopwatch {
    Stands { total: Duration },
    Runs { total: Duration, since: Instant },
}

impl Stopwatch {
    const ZERO: Self = Self::Stands {
        total: Duration::ZERO,
    };

    /// Lets it run or stand from `now`. Pure.
    fn run_when(self, runs: bool, now: Instant) -> Self {
        match (self, runs) {
            (Self::Stands { total }, true) => Self::Runs { total, since: now },
            (Self::Runs { total, since }, false) => Self::Stands {
                total: total + now.saturating_duration_since(since),
            },
            (unchanged @ Self::Stands { .. }, false) | (unchanged @ Self::Runs { .. }, true) => {
                unchanged
            }
        }
    }

    const fn runs(self) -> bool {
        matches!(self, Self::Runs { .. })
    }

    /// The time up to `now`; it goes on from zero.
    fn read_and_restart(&mut self, now: Instant) -> Duration {
        match *self {
            Self::Stands { total } => {
                *self = Self::ZERO;
                total
            }
            Self::Runs { total, since } => {
                *self = Self::Runs {
                    total: Duration::ZERO,
                    since: now,
                };
                total + now.saturating_duration_since(since)
            }
        }
    }
}

/// One held place of [`CountedPlaces`].
pub struct HeldPlace(Arc<CountedPlaces>);

impl Drop for HeldPlace {
    fn drop(&mut self) {
        self.0.change(|state| state.held -= 1);
        self.0.free.add_permits(1);
    }
}

/// One call in the line. Its drop takes it out.
struct WaitingCall<'a>(&'a CountedPlaces);

impl WaitingCall<'_> {
    /// The call got its place. One change of the state: between two of them the place would look free.
    fn gets_its_place(self) {
        self.0.change(|state| {
            state.waiting -= 1;
            state.held += 1;
        });
        std::mem::forget(self);
    }
}

impl Drop for WaitingCall<'_> {
    fn drop(&mut self) {
        self.0.change(|state| state.waiting -= 1);
    }
}

/// One connection of the pool that opens now. Its drop ends the open, done or failed.
pub(super) struct OpeningConnection(Arc<CountedPlaces>);

impl Drop for OpeningConnection {
    /// The interval begins again: what the calls waited for the open says nothing about the pool
    /// that has the new connection.
    fn drop(&mut self) {
        let mut state = self.0.state();
        state.opening -= 1;
        match state.interval {
            Interval::NoneRuns => {}
            Interval::BeganAt(_) => state.begin_interval(Instant::now()),
        }
    }
}

impl Places {
    /// The places of a new pool of `sizing`. A free size that is not below the size grows at once.
    /// The connections that the pool keeps open have places from the start. Pure.
    pub fn of(sizing: PoolSizing) -> Self {
        let most = sizing.size();
        let kept = match sizing.kept_open() {
            KeptOpen::NoConnections => 0,
            KeptOpen::Connections(kept) => kept.get(),
        };
        match sizing.growth() {
            Growth::AtOnce => Self::NotCounted,
            Growth::ByNeed { free_size, .. } if free_size.get().max(kept) >= most => {
                Self::NotCounted
            }
            Growth::ByNeed { free_size, rule } => {
                let least = free_size.get().max(kept);
                Self::Counted(Arc::new(CountedPlaces {
                    free: Semaphore::new(usize_of_u32(least)),
                    state: Mutex::new(State {
                        present: least,
                        held: 0,
                        waiting: 0,
                        opening: 0,
                        interval: Interval::NoneRuns,
                        calls_wait: Stopwatch::ZERO,
                        every_place_held: Stopwatch::ZERO,
                        seldom_full: 0,
                    }),
                    line_began: Notify::new(),
                    least,
                    most,
                    rule,
                }))
            }
        }
    }

    /// A place for one checkout. A free place is taken at once. Without one, waits in the order of
    /// the calls. The wait has no bound of its own. Dropped before its end, it holds no place.
    pub async fn take(&self) -> Result<Place, PlacesClosed> {
        match self {
            Self::NotCounted => Ok(Place::NotCounted),
            Self::Counted(places) => places.take().await.map(Place::Held),
        }
    }

    /// Whether a checkout that starts now gets a place without a wait. A pool that grows at once has
    /// a place for every checkout.
    pub(super) fn has_a_free_one(&self) -> bool {
        match self {
            Self::NotCounted => true,
            Self::Counted(places) => !places.state().is_full(),
        }
    }

    /// Counts a connection of the pool as opening until the answer is dropped. `None` for a pool
    /// that grows at once: it has no use for the count.
    pub(super) fn opening(&self) -> Option<OpeningConnection> {
        match self {
            Self::NotCounted => None,
            Self::Counted(places) => {
                places.state().opening += 1;
                Some(OpeningConnection(Arc::clone(places)))
            }
        }
    }

    /// Judges the interval that ended by `now`: adds one place, takes one free place back, or leaves
    /// the count. An interval that still runs is left as it is. Never waits.
    pub(super) fn judge(&self, now: Instant) -> NextJudgement {
        match self {
            Self::NotCounted => NextJudgement::Never,
            Self::Counted(places) => places.judge(now),
        }
    }

    /// Waits until a call waits and no interval runs; for ever at a pool that grows at once. A call
    /// that came before this wait ends it too.
    pub(super) async fn line_began(&self) {
        match self {
            Self::NotCounted => std::future::pending().await,
            Self::Counted(places) => places.line_began.notified().await,
        }
    }

    /// How many of `open` connections have no place.
    pub(super) fn without_a_place(&self, open: usize) -> usize {
        match self {
            Self::NotCounted => 0,
            Self::Counted(places) => open.saturating_sub(usize_of_u32(places.state().present)),
        }
    }

    /// Ends every wait for a place, and refuses each later one.
    pub fn close(&self) {
        match self {
            Self::NotCounted => {}
            Self::Counted(places) => places.free.close(),
        }
    }
}

impl State {
    /// An interval begins at `now` with nothing measured.
    fn begin_interval(&mut self, now: Instant) {
        self.interval = Interval::BeganAt(now);
        let _measured_before = self.calls_wait.read_and_restart(now);
        let _measured_before = self.every_place_held.read_and_restart(now);
    }

    /// Whether a new call would wait: a place that came back belongs to the line first. Pure.
    const fn is_full(&self) -> bool {
        self.waiting > 0 || self.held >= self.present
    }
}

impl CountedPlaces {
    async fn take(self: &Arc<Self>) -> Result<HeldPlace, PlacesClosed> {
        if let Ok(permit) = self.free.try_acquire() {
            permit.forget();
            self.change(|state| state.held += 1);
            return Ok(HeldPlace(Arc::clone(self)));
        }
        self.change(|state| state.waiting += 1);
        let waiting = WaitingCall(self);
        match self.free.acquire().await {
            Ok(permit) => {
                permit.forget();
                waiting.gets_its_place();
                Ok(HeldPlace(Arc::clone(self)))
            }
            Err(_closed) => Err(PlacesClosed),
        }
    }

    /// Changes the counts by `change`, and lets the two stopwatches follow them. Reads the clock only
    /// when one of them starts or stops.
    fn change(&self, change: impl FnOnce(&mut State)) {
        let mut state = self.state();
        change(&mut state);
        let (waits, full) = (state.waiting > 0, state.is_full());
        if waits == state.calls_wait.runs() && full == state.every_place_held.runs() {
            return;
        }
        let now = Instant::now();
        state.calls_wait = state.calls_wait.run_when(waits, now);
        state.every_place_held = state.every_place_held.run_when(full, now);
        if waits && state.interval == Interval::NoneRuns {
            state.begin_interval(now);
            drop(state);
            self.line_began.notify_one();
        }
    }

    fn judge(&self, now: Instant) -> NextJudgement {
        let mut state = self.state();
        let Interval::BeganAt(began) = state.interval else {
            return NextJudgement::AfterALineBegan;
        };
        let measured = now.saturating_duration_since(began);
        if measured < self.rule.interval {
            return NextJudgement::At(began + self.rule.interval);
        }
        let waited = state.calls_wait.read_and_restart(now);
        let full = state.every_place_held.read_and_restart(now);
        match self.use_of(waited, full, measured) {
            Use::CallsWaited => {
                state.seldom_full = 0;
                self.grow(&mut state);
            }
            Use::SeldomFull => {
                state.seldom_full = state.seldom_full.saturating_add(1);
                self.shrink(&mut state);
            }
            Use::Fits => state.seldom_full = 0,
        }
        let is_full = state.is_full();
        state.every_place_held = state.every_place_held.run_when(is_full, now);
        if state.present == self.least && waited.is_zero() && state.waiting == 0 {
            state.interval = Interval::NoneRuns;
            state.seldom_full = 0;
            return NextJudgement::AfterALineBegan;
        }
        state.interval = Interval::BeganAt(now);
        NextJudgement::At(now + self.rule.interval)
    }

    /// The use of the pool over a time of `measured`, in which calls waited for `waited` and every
    /// place was held for `full`. Pure.
    fn use_of(&self, waited: Duration, full: Duration, measured: Duration) -> Use {
        let calls_waited = self.rule.grows_above.is_passed_by(waited, measured);
        let seldom_full = self.rule.shrinks_below.is_missed_by(full, measured);
        match (calls_waited, seldom_full) {
            (true, _) => Use::CallsWaited,
            (false, true) => Use::SeldomFull,
            (false, false) => Use::Fits,
        }
    }

    /// Adds one free place below the size of the pool. An open in progress is a connection on the
    /// way: no place comes beside it.
    fn grow(&self, state: &mut State) {
        if state.present < self.most && state.opening == 0 {
            state.present += 1;
            self.free.add_permits(1);
        }
    }

    /// Takes one free place back above the least ones, when the pool was seldom full for long enough.
    /// Without a free place now, the next interval tries again.
    fn shrink(&self, state: &mut State) {
        let long_enough = state.seldom_full >= self.rule.intervals_before_shrink.get();
        if long_enough && state.present > self.least && self.free.forget_permits(1) == 1 {
            state.present -= 1;
            state.seldom_full = 0;
        }
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

#[cfg(test)]
mod tests;
