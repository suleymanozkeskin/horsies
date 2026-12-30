//! How a pool grows to its size: at once, or by need.
//!
//! A pool that grows at once opens a connection for each checkout that finds none free, up to its
//! size. One burst of calls then opens all of them, also when a connection would have come back
//! in less than a millisecond, and each open session costs memory on the server.
//!
//! A pool that grows by need opens connections at once only up to its free size. Above it, a
//! checkout waits in a line, and the pool grows by one only when the line stays: over one whole
//! interval, no call got a connection within the target. One long wait among short ones does not
//! grow the pool. On a slow network every call waits long, and the pool grows to its size.
//!
//! The places of a pool count what it may have open now. A checkout holds one place from before it
//! takes its connection until after the connection is back in the pool, so each return serves the
//! first call of the line. A free connection always has a free place. The close of idle connections
//! takes the places back ([`Places::settle`]).

use std::num::NonZeroU32;
use std::pin::pin;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use tokio::sync::Semaphore;
use tokio::time::Instant;

use super::{KeptOpen, PoolSizing};
use crate::core::width::usize_of_u32;

/// How a pool opens connections up to its size.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Growth {
    /// A checkout that finds no free connection opens one.
    AtOnce,
    /// Up to `free_size` connections as [`Growth::AtOnce`]. Above it, by one for each interval in
    /// which the line stays.
    ByNeed {
        free_size: NonZeroU32,
        line: StayingLine,
    },
}

/// When the line of the waiting calls of a pool stays.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StayingLine {
    /// A call that gets its connection within this time shows that the line moves.
    pub target: Duration,
    /// The line stays when no call shows a move for this long.
    pub interval: Duration,
}

/// The places of a pool.
pub(super) enum Places {
    /// The size of the pool is the only bound: it grows at once.
    NotCounted,
    Counted(Arc<CountedPlaces>),
}

/// What a checkout holds beside its connection. Its drop frees the place.
pub(super) enum Place {
    NotCounted,
    Held(HeldPlace),
}

/// The pool is closed: no checkout gets a place.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct PlacesClosed;

pub(super) struct CountedPlaces {
    /// One permit for each free place. A held place is not in it.
    free: Semaphore,
    state: Mutex<State>,
    least: u32,
    most: u32,
    line: StayingLine,
}

struct State {
    /// The places of the pool now, free and held: from `least` to `most`.
    present: u32,
    /// The calls that wait for a place now.
    waiting: u32,
    /// The connections that open now.
    opening: u32,
    pace: Pace,
}

/// How the line of the waiting calls goes on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Pace {
    /// Nobody waits, or no call has waited for the target since the last quick one.
    Moves,
    /// No call was quick since this time.
    StaysSince(Instant),
}

/// One held place of [`CountedPlaces`].
pub(super) struct HeldPlace(Arc<CountedPlaces>);

impl Drop for HeldPlace {
    fn drop(&mut self) {
        self.0.free.add_permits(1);
    }
}

/// What a call finds that has waited for the target.
enum Look {
    /// The line can be judged again at this time.
    AgainAt(Instant),
    /// The pool has its full size.
    AtItsSize,
}

/// One call in the line. Its drop takes it out.
struct WaitingCall<'a>(&'a CountedPlaces);

impl Drop for WaitingCall<'_> {
    fn drop(&mut self) {
        let mut state = self.0.state();
        state.waiting -= 1;
        if state.waiting == 0 {
            state.pace = Pace::Moves;
        }
    }
}

/// One connection of the pool that opens now. Its drop ends the open, done or failed.
pub(super) struct OpeningConnection(Arc<CountedPlaces>);

impl Drop for OpeningConnection {
    fn drop(&mut self) {
        let mut state = self.0.state();
        state.opening -= 1;
        state.begin_interval(Instant::now());
    }
}

impl Places {
    /// The places of a new pool of `sizing`. A free size that is not below the size grows at once.
    /// The connections that the pool keeps open have places from the start. Pure.
    pub(super) fn of(sizing: PoolSizing) -> Self {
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
            Growth::ByNeed { free_size, line } => {
                let least = free_size.get().max(kept);
                Self::Counted(Arc::new(CountedPlaces {
                    free: Semaphore::new(usize_of_u32(least)),
                    state: Mutex::new(State {
                        present: least,
                        waiting: 0,
                        opening: 0,
                        pace: Pace::Moves,
                    }),
                    least,
                    most,
                    line,
                }))
            }
        }
    }

    /// A place for one checkout. A free place is taken at once. Without one, waits in the order of
    /// the calls. While the line stays, the pool grows by one for each interval up to its size, and
    /// the first call of the line gets the new place. The wait has no bound of its own.
    ///
    /// Dropped before its end, it holds no place; a place that it added stays with the pool.
    pub(super) async fn take(&self) -> Result<Place, PlacesClosed> {
        match self {
            Self::NotCounted => Ok(Place::NotCounted),
            Self::Counted(places) => places.take().await.map(Place::Held),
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

    /// Takes free places back until the pool has the larger one of its least places and `open`, its
    /// open connections. A held place stays. Never waits.
    pub(super) fn settle(&self, open: usize) {
        match self {
            Self::NotCounted => {}
            Self::Counted(places) => places.settle(open),
        }
    }

    /// Ends every wait for a place, and refuses each later one.
    pub(super) fn close(&self) {
        match self {
            Self::NotCounted => {}
            Self::Counted(places) => places.free.close(),
        }
    }
}

impl State {
    /// A stay counts from `now`. A line that moves is left as it is.
    fn begin_interval(&mut self, now: Instant) {
        if let Pace::StaysSince(since) = &mut self.pace {
            *since = now;
        }
    }
}

impl CountedPlaces {
    async fn take(self: &Arc<Self>) -> Result<HeldPlace, PlacesClosed> {
        if let Ok(permit) = self.free.try_acquire() {
            permit.forget();
            return Ok(HeldPlace(Arc::clone(self)));
        }
        // On the heap: each checkout holds this future, and few of them wait.
        Box::pin(self.take_in_line()).await
    }

    async fn take_in_line(self: &Arc<Self>) -> Result<HeldPlace, PlacesClosed> {
        let _waiting = self.wait_in_line();
        // One wait for the whole call: it keeps its position in the line.
        let mut next = pin!(self.next_free());
        if let Ok(taken) = tokio::time::timeout(self.line.target, &mut next).await {
            self.state().pace = Pace::Moves;
            return taken;
        }
        while let Look::AgainAt(at) = self.look_at_line(Instant::now()) {
            if let Ok(taken) = tokio::time::timeout_at(at, &mut next).await {
                return taken;
            }
        }
        next.await
    }

    fn wait_in_line(&self) -> WaitingCall<'_> {
        self.state().waiting += 1;
        WaitingCall(self)
    }

    /// The next free place, in the order of the calls.
    async fn next_free(self: &Arc<Self>) -> Result<HeldPlace, PlacesClosed> {
        match self.free.acquire().await {
            Ok(permit) => {
                permit.forget();
                Ok(HeldPlace(Arc::clone(self)))
            }
            Err(_closed) => Err(PlacesClosed),
        }
    }

    /// For a call that has waited for the target: begins the stay of the line when none runs, and
    /// adds one free place when the stay is one interval long and no connection opens.
    fn look_at_line(&self, now: Instant) -> Look {
        let mut state = self.state();
        if state.present >= self.most {
            return Look::AtItsSize;
        }
        if let Pace::StaysSince(since) = state.pace {
            let due = since + self.line.interval;
            if now < due {
                return Look::AgainAt(due);
            }
            if state.opening == 0 {
                state.present += 1;
                self.free.add_permits(1);
            }
        }
        state.pace = Pace::StaysSince(now);
        Look::AgainAt(now + self.line.interval)
    }

    fn settle(&self, open: usize) {
        let mut state = self.state();
        let open = u32::try_from(open).unwrap_or(self.most);
        let wanted = open.clamp(self.least, self.most);
        let above = state.present.saturating_sub(wanted);
        let taken = self.free.forget_permits(usize_of_u32(above));
        let taken = u32::try_from(taken).expect("at most the places above the wanted count");
        state.present -= taken;
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

#[cfg(test)]
mod tests;
