//! How a pool grows to its size: at once, or by need.
//!
//! A pool that grows at once opens a connection for each checkout that finds none free, up to its
//! size. One burst of calls then opens all of them, also when a connection would have come back
//! in less than a millisecond, and each open session costs memory on the server.
//!
//! A pool that grows by need opens connections at once only up to its free size. Above it, a
//! checkout waits for a returned connection for the patience of the pool, and only then the pool
//! grows by one. Near the server a connection comes back in time and the pool stays small. On a
//! slow network the calls queue for longer than the patience, and the pool grows to its size.
//!
//! The places of a pool count what it may have open now. A checkout holds one place from before it
//! takes its connection until after the connection is back in the pool, so each return serves the
//! first call of the line. A free connection always has a free place. The close of idle connections
//! takes the places back ([`Places::settle`]).

use std::num::NonZeroU32;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use tokio::sync::Semaphore;

use super::{KeptOpen, PoolSizing};
use crate::core::width::usize_of_u32;

/// How a pool opens connections up to its size.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Growth {
    /// A checkout that finds no free connection opens one.
    AtOnce,
    /// Up to `free_size` connections as [`Growth::AtOnce`]. Above it, a checkout first waits
    /// `patience` for a returned connection.
    ByNeed {
        free_size: NonZeroU32,
        patience: Duration,
    },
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
    /// The places of the pool now, free and held: from `least` to `most`.
    present: Mutex<u32>,
    least: u32,
    most: u32,
    patience: Duration,
}

/// One held place of [`CountedPlaces`].
pub(super) struct HeldPlace(Arc<CountedPlaces>);

impl Drop for HeldPlace {
    fn drop(&mut self) {
        self.0.free.add_permits(1);
    }
}

/// What a checkout found after its patience ended.
enum Grown {
    /// The pool has one place more, and the checkout holds it.
    ByOne(HeldPlace),
    /// The pool has its full size.
    AtItsSize,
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
            Growth::ByNeed {
                free_size,
                patience,
            } => {
                let least = free_size.get().max(kept);
                Self::Counted(Arc::new(CountedPlaces {
                    free: Semaphore::new(usize_of_u32(least)),
                    present: Mutex::new(least),
                    least,
                    most,
                    patience,
                }))
            }
        }
    }

    /// A place for one checkout. A free place is taken at once. Without one, waits for the patience
    /// of the pool in the order of the calls, then grows the pool by one and takes that place. A pool
    /// at its size waits as long as the caller lets it.
    ///
    /// Dropped before its end, it holds no place; a place that it added stays with the pool.
    pub(super) async fn take(&self) -> Result<Place, PlacesClosed> {
        let places = match self {
            Self::NotCounted => return Ok(Place::NotCounted),
            Self::Counted(places) => places,
        };
        if let Ok(taken) = tokio::time::timeout(places.patience, places.next_free()).await {
            return taken.map(Place::Held);
        }
        match places.grow() {
            Grown::ByOne(place) => Ok(Place::Held(place)),
            Grown::AtItsSize => places.next_free().await.map(Place::Held),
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

impl CountedPlaces {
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

    /// Adds one place, held by the caller, unless the pool has its size.
    fn grow(self: &Arc<Self>) -> Grown {
        let mut present = self.present();
        if *present >= self.most {
            return Grown::AtItsSize;
        }
        *present += 1;
        Grown::ByOne(HeldPlace(Arc::clone(self)))
    }

    fn settle(&self, open: usize) {
        let mut present = self.present();
        let open = u32::try_from(open).unwrap_or(self.most);
        let wanted = open.clamp(self.least, self.most);
        let above = present.saturating_sub(wanted);
        let taken = self.free.forget_permits(usize_of_u32(above));
        let taken = u32::try_from(taken).expect("at most the places above the wanted count");
        *present -= taken;
    }

    fn present(&self) -> MutexGuard<'_, u32> {
        self.present.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

#[cfg(test)]
mod tests;
