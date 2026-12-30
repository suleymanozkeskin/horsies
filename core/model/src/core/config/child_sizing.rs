//! The default sizes of the connection pools of a worker and of the default
//! executor of a shared async child (Python `core/models/child_sizing.py`).
//!
//! An isolated child runs one task at a time, so its pool has a fixed
//! default size. A shared child derives a size from its seats when its
//! profile sets `PoolSizeFromSeats` or `ExecutorThreadsFromSeats`, the
//! defaults. The worker process derives the size of its own pool from the
//! seats of all its children when the profile sets
//! `ParentPool { max_size: PoolSizeFromSeats }`, the default:
//!
//! ```text
//! size = min(cap, max(floor, ceil(seats / seats_per_unit)))
//! ```
//!
//! Each derived size has its own [`SeatRule`]. The measurements behind each
//! constant are in the Python module. Pure.

use std::num::NonZeroU32;
use std::time::Duration;

use super::worker_profile::{
    ExecutorThreadCount, PoolConnectionCount, MAX_CHILD_POOL_CONNECTIONS, MAX_EXECUTOR_THREADS,
};

/// The most relayed calls that the worker parent runs at once, for all its
/// children together: the size of its semaphore.
///
/// Measurement (`the_measurement_of_the_relay_constants`; 200 occupants with 4 calls in flight each): with
/// 1, 2, 4, 6, 8, 12, 16 and 22 places the worker makes 3,200, 5,600, 9,300,
/// 10,400, 11,600, 12,700, 11,300 and 12,400 calls per second, and the
/// slowest call takes 7.8, 8.3, 10.4, 14.6, 19.3, 31.3, 27.7 and 35.8 ms.
/// Eight places reach 91 percent of the best rate. More places add at most 10
/// percent and double the slowest call, and they take connections that a
/// `begin`, the end batch and the beat may need. A worker pool smaller than
/// eight batch connections serves fewer calls at once: the others wait for a
/// batch checkout, which never takes the reserved connections.
pub const ATTEMPT_CALLS_IN_FLIGHT_PER_WORKER: usize = 8;

/// Connections a worker's profile pool keeps free for the reaper and the
/// per-task writes.
pub const WORKER_RESERVED_CONNECTIONS: NonZeroU32 = match NonZeroU32::new(2) {
    Some(count) => count,
    None => panic!("the worker reserve is not zero"),
};

/// The most connections in the pool of an isolated child when its profile
/// does not say. Its two writes run one after the other, so it never uses a
/// second connection.
pub const DEFAULT_ISOLATED_POOL_CONNECTIONS: u32 = 1;

/// The fewest connections of a pool size derived from the seats.
pub const POOL_CONNECTIONS_FLOOR: u32 = 2;

/// Seats of a shared async child per connection of a derived pool size.
pub const SHARED_ASYNC_SEATS_PER_POOL_CONNECTION: u32 = 10;

/// The most connections of a pool size derived from the seats of a shared
/// async child.
pub const SHARED_ASYNC_POOL_CONNECTIONS_CAP: u32 = 40;

/// Seats of a shared async child per connection that its pool opens at once. Above that size the
/// pool grows and gets smaller by need, up to [`SHARED_ASYNC_POOL_RULE`]. Engine tuning, from the durable benchmark
/// of 2026-12-27 (8 children, 96 open runs, the server on the same host): 40 connections gave the
/// throughput of 80. No answer depends on it.
pub const SHARED_ASYNC_SEATS_PER_CONNECTION_OPENED_AT_ONCE: u32 = 20;

/// The time over which the pool of a shared async child measures its use. It opens or closes at most
/// one connection in it. Engine tuning: a shorter one reaches the size sooner on a slow network, and
/// follows each short burst. Correctness does not depend on it, nor on the three values below: each call
/// gets a connection inside the one bound of its checkout or fails there, and the pool never passes its
/// size.
pub const SHARED_ASYNC_POOL_INTERVAL: Duration = Duration::from_secs(1);

/// The pool of a shared async child grows when wake-ups waited for a connection during more than `1 /`
/// this number of an interval. Engine tuning. With 5 connections for each of 8 children, 96 open runs and
/// the server on the same host, at least one call waited for 0.31 to 0.72 of the time, and two or more for
/// at most 0.44. With 3.5 ms added to the network, at least one waited for 0.99. A higher number opens more
/// connections near the server, a lower one lets the calls wait longer. Correctness: see
/// [`SHARED_ASYNC_POOL_INTERVAL`].
pub const SHARED_ASYNC_POOL_GROW_SHARE_PARTS: NonZeroU32 = NonZeroU32::new(2).expect("above 0");

/// An interval counts for a smaller pool of a shared async child when all its connections were in use
/// during less than `1 /` this number of it. Engine tuning. The share stays far below the one at which the
/// pool grows: with one connection less, calls wait for about the time in which all were in use.
/// Correctness: see [`SHARED_ASYNC_POOL_INTERVAL`].
pub const SHARED_ASYNC_POOL_SHRINK_SHARE_PARTS: NonZeroU32 = NonZeroU32::new(8).expect("above 0");

/// The pool of a shared async child closes one connection after this many such intervals in a row. Engine
/// tuning: a larger number holds the sessions longer after the need fell, a smaller one shrinks and grows
/// again more often. Correctness: see [`SHARED_ASYNC_POOL_INTERVAL`].
pub const SHARED_ASYNC_POOL_INTERVALS_BEFORE_SHRINK: NonZeroU32 =
    NonZeroU32::new(10).expect("above 0");

/// Seats of a shared async child per connection of the pool of its database steps, when no
/// setting names the size. A step holds its connection for its whole body, so this size does not
/// follow the pool of the wake-ups. The value is the one of the released version, from the
/// measurement of child pools of 2026-11-11.
pub const DATABASE_STEP_SEATS_PER_CONNECTION: u32 = 10;

/// The most connections of the pool of the database steps that the seats of a shared async child
/// derive: the value of the released version, where the steps had the size of the pool of the
/// wake-ups.
pub const DATABASE_STEP_CONNECTIONS_CAP: u32 = 40;

/// Seats of a shared thread child per connection of a derived pool size.
pub const SHARED_THREAD_SEATS_PER_POOL_CONNECTION: u32 = 10;

/// The most connections of a pool size derived from the seats of a shared
/// thread child: the size that the most seats (256) derive.
pub const SHARED_THREAD_POOL_CONNECTIONS_CAP: u32 = 26;

/// The steady flushers of the worker end batch.
pub const FINALIZE_BATCH_FLUSHERS: u32 = 2;

/// The connection of the parent pool that the claim loop uses while it
/// claims.
pub const PARENT_POOL_CLAIM_CONNECTIONS: u32 = 1;

/// Connections of the parent pool that the claim loop and the steady
/// end-batch flushers leave free for the other users of the pool: the
/// reaper, the worker beat, the worker-state snapshot, and the writes of
/// failures, retries, and workflow transitions.
pub const PARENT_POOL_RESERVE: u32 = 2;

/// The fewest connections of the parent pool: the claim loop, the steady
/// end-batch flushers, and [`PARENT_POOL_RESERVE`]. AppConfig validation
/// refuses an explicit `ParentPool` size below it.
pub const PARENT_POOL_MIN_CONNECTIONS: u32 =
    PARENT_POOL_CLAIM_CONNECTIONS + FINALIZE_BATCH_FLUSHERS + PARENT_POOL_RESERVE;

/// The fewest connections of a parent pool size derived from the seats of
/// the worker: the minimum of an explicit size.
pub const PARENT_POOL_CONNECTIONS_FLOOR: u32 = PARENT_POOL_MIN_CONNECTIONS;

/// The attempt calls relayed from the children that run at once on a parent
/// pool of `pool_connections` connections: at most
/// [`ATTEMPT_CALLS_IN_FLIGHT_PER_WORKER`], and at most the connections that
/// batch work may hold, so the connections of
/// [`WORKER_RESERVED_CONNECTIONS`] stay free. More calls wait for a place;
/// a waiting call fails nothing. A pool at the minimum of
/// [`PARENT_POOL_MIN_CONNECTIONS`] gives 3 places.
pub fn relay_places(pool_connections: u32) -> u32 {
    let batch_limit = pool_connections
        .saturating_sub(WORKER_RESERVED_CONNECTIONS.get())
        .max(1);
    batch_limit.min(ATTEMPT_CALLS_IN_FLIGHT_PER_WORKER as u32)
}

/// Seats of the worker per connection of a derived parent pool size.
pub const PARENT_SEATS_PER_POOL_CONNECTION: u32 = 10;

/// The most connections of a parent pool size derived from the seats of the
/// worker.
pub const PARENT_POOL_CONNECTIONS_CAP: u32 = 20;

/// Default per-child connection count reserved for database steps (`0`
/// disables database steps on the shared child pool).
pub const DEFAULT_DATABASE_STEP_CONNECTIONS: u32 = 0;

/// Validate a shared child's `database_step_connections` setting against the
/// configured `database.pool_size`. Zero disables database steps and is always
/// accepted.
pub fn validate_database_step_connections(
    connections: u32,
    database_pool_size: u32,
) -> Result<u32, String> {
    if connections > database_pool_size {
        return Err(format!(
            "database_step_connections ({connections}) exceeds database.pool_size \
             ({database_pool_size})"
        ));
    }
    Ok(connections)
}

/// The fewest threads of a default executor size derived from the seats.
pub const EXECUTOR_THREADS_FLOOR: u32 = 2;

/// Seats of a shared async child per thread of a derived default executor
/// size.
pub const SHARED_ASYNC_SEATS_PER_EXECUTOR_THREAD: u32 = 1;

/// The most threads of a default executor size derived from the seats of a
/// shared async child: the cap of the asyncio default executor.
pub const SHARED_ASYNC_EXECUTOR_THREADS_CAP: u32 = 32;

// Every derived size fits the bound of the value it becomes.
const _: () = assert!(SHARED_ASYNC_POOL_CONNECTIONS_CAP <= MAX_CHILD_POOL_CONNECTIONS);
const _: () = assert!(DATABASE_STEP_CONNECTIONS_CAP <= MAX_CHILD_POOL_CONNECTIONS);
const _: () = assert!(SHARED_THREAD_POOL_CONNECTIONS_CAP <= MAX_CHILD_POOL_CONNECTIONS);
const _: () = assert!(PARENT_POOL_CONNECTIONS_CAP <= MAX_CHILD_POOL_CONNECTIONS);
const _: () = assert!(SHARED_ASYNC_EXECUTOR_THREADS_CAP <= MAX_EXECUTOR_THREADS);

/// A rule that derives a size from seats:
/// `min(cap, max(floor, ceil(seats / seats_per_unit)))`, with
/// `1 <= floor <= cap`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SeatRule {
    seats_per_unit: NonZeroU32,
    floor: u32,
    cap: u32,
}

impl SeatRule {
    /// A rule of constants. Use it only in a `const` item: a rule with
    /// `seats_per_unit = 0` or without `1 <= floor <= cap` then fails the
    /// build.
    const fn from_constants(seats_per_unit: u32, floor: u32, cap: u32) -> Self {
        assert!(
            1 <= floor && floor <= cap,
            "a seat rule needs 1 <= floor <= cap"
        );
        let Some(seats_per_unit) = NonZeroU32::new(seats_per_unit) else {
            panic!("a seat rule needs seats_per_unit >= 1")
        };
        Self {
            seats_per_unit,
            floor,
            cap,
        }
    }

    /// The size that `seats` seats derive.
    pub fn size(self, seats: NonZeroU32) -> u32 {
        seats
            .get()
            .div_ceil(self.seats_per_unit.get())
            .max(self.floor)
            .min(self.cap)
    }
}

/// The pool size rule of a shared async child.
pub const SHARED_ASYNC_POOL_RULE: SeatRule = SeatRule::from_constants(
    SHARED_ASYNC_SEATS_PER_POOL_CONNECTION,
    POOL_CONNECTIONS_FLOOR,
    SHARED_ASYNC_POOL_CONNECTIONS_CAP,
);

/// The rule of the size up to which the pool of a shared async child opens a connection at once,
/// with the floor and the cap of its size.
pub const SHARED_ASYNC_OPENED_AT_ONCE_RULE: SeatRule = SeatRule::from_constants(
    SHARED_ASYNC_SEATS_PER_CONNECTION_OPENED_AT_ONCE,
    POOL_CONNECTIONS_FLOOR,
    SHARED_ASYNC_POOL_CONNECTIONS_CAP,
);

/// The rule of the pool of the database steps of a shared async child.
pub const DATABASE_STEP_POOL_RULE: SeatRule = SeatRule::from_constants(
    DATABASE_STEP_SEATS_PER_CONNECTION,
    POOL_CONNECTIONS_FLOOR,
    DATABASE_STEP_CONNECTIONS_CAP,
);

/// The pool size rule of a shared thread child.
pub const SHARED_THREAD_POOL_RULE: SeatRule = SeatRule::from_constants(
    SHARED_THREAD_SEATS_PER_POOL_CONNECTION,
    POOL_CONNECTIONS_FLOOR,
    SHARED_THREAD_POOL_CONNECTIONS_CAP,
);

/// The default executor size rule of a shared async child.
pub const SHARED_ASYNC_EXECUTOR_RULE: SeatRule = SeatRule::from_constants(
    SHARED_ASYNC_SEATS_PER_EXECUTOR_THREAD,
    EXECUTOR_THREADS_FLOOR,
    SHARED_ASYNC_EXECUTOR_THREADS_CAP,
);

/// The pool size rule of the worker process.
pub const PARENT_POOL_RULE: SeatRule = SeatRule::from_constants(
    PARENT_SEATS_PER_POOL_CONNECTION,
    PARENT_POOL_CONNECTIONS_FLOOR,
    PARENT_POOL_CONNECTIONS_CAP,
);

/// A derived pool size as the bounded type of a pool size. Every cap is at
/// most [`MAX_CHILD_POOL_CONNECTIONS`] (checked when the program compiles),
/// so a refusal here is a defect.
fn derived_connections(size: u32) -> PoolConnectionCount {
    PoolConnectionCount::try_from(size)
        .expect("a derived pool size is at most its cap, which is inside the pool bound")
}

/// The pool size that a shared async child with `seats` seats derives.
pub fn shared_async_pool_connections(seats: NonZeroU32) -> PoolConnectionCount {
    derived_connections(SHARED_ASYNC_POOL_RULE.size(seats))
}

/// The connections that the pool of a shared async child with `seats` seats opens at once.
pub fn shared_async_connections_opened_at_once(seats: NonZeroU32) -> PoolConnectionCount {
    derived_connections(SHARED_ASYNC_OPENED_AT_ONCE_RULE.size(seats))
}

/// The size of the pool of the database steps that a shared async child with `seats` seats
/// derives.
pub fn shared_async_database_step_connections(seats: NonZeroU32) -> PoolConnectionCount {
    derived_connections(DATABASE_STEP_POOL_RULE.size(seats))
}

/// The pool size that a shared thread child with `seats` seats derives.
pub fn shared_thread_pool_connections(seats: NonZeroU32) -> PoolConnectionCount {
    derived_connections(SHARED_THREAD_POOL_RULE.size(seats))
}

/// The default executor size that a shared async child with `seats` seats
/// derives. The cap is at most [`MAX_EXECUTOR_THREADS`] (checked when the
/// program compiles), so a refusal here is a defect.
pub fn shared_async_executor_threads(seats: NonZeroU32) -> ExecutorThreadCount {
    ExecutorThreadCount::try_from(SHARED_ASYNC_EXECUTOR_RULE.size(seats))
        .expect("a derived executor size is at most its cap, which is inside the thread bound")
}

/// The parent pool size that a worker with `seats` seats derives. A profile
/// with no children (0 seats), which AppConfig validation refuses, gets
/// [`PARENT_POOL_CONNECTIONS_FLOOR`].
pub fn parent_pool_connections(seats: u32) -> PoolConnectionCount {
    match NonZeroU32::new(seats) {
        Some(seats) => derived_connections(PARENT_POOL_RULE.size(seats)),
        None => derived_connections(PARENT_POOL_CONNECTIONS_FLOOR),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn seats(count: u32) -> NonZeroU32 {
        NonZeroU32::new(count).expect("a test seat count is at least 1")
    }

    /// Python `test_worker_profile.py::TestChildPoolResolution::test_a_shared_async_pool_from_seats_is_derived`
    /// and `::test_a_shared_thread_pool_from_seats_is_derived`.
    #[test]
    fn a_shared_pool_size_follows_the_seats_between_floor_and_cap() {
        for (count, connections) in [(1, 2), (20, 2), (21, 3), (100, 10), (400, 40), (1000, 40)] {
            assert_eq!(
                shared_async_pool_connections(seats(count)).get(),
                connections,
                "{count} seats",
            );
        }
        for (count, connections) in [(1, 2), (24, 3), (64, 7), (256, 26)] {
            assert_eq!(
                shared_thread_pool_connections(seats(count)).get(),
                connections,
                "{count} seats",
            );
        }
    }

    #[test]
    fn a_shared_async_pool_opens_half_of_its_size_at_once_above_the_floor() {
        for (count, at_once) in [
            (1, 2),
            (20, 2),
            (40, 2),
            (41, 3),
            (100, 5),
            (800, 40),
            (1000, 40),
        ] {
            assert_eq!(
                shared_async_connections_opened_at_once(seats(count)).get(),
                at_once,
                "{count} seats",
            );
        }
    }

    #[test]
    fn the_database_steps_have_a_connection_for_each_ten_seats() {
        for (count, connections) in [(1, 2), (20, 2), (100, 10), (400, 40), (1000, 40)] {
            assert_eq!(
                shared_async_database_step_connections(seats(count)).get(),
                connections,
                "{count} seats",
            );
        }
    }

    /// Python `test_worker_profile.py::TestChildPoolResolution::test_the_executor_from_seats_is_derived`.
    #[test]
    fn the_executor_size_follows_the_seats_between_floor_and_cap() {
        for (count, threads) in [(1, 2), (2, 2), (3, 3), (32, 32), (1000, 32)] {
            assert_eq!(
                shared_async_executor_threads(seats(count)).get(),
                threads,
                "{count} seats",
            );
        }
    }

    /// Python `test_worker_profile.py::TestParentPool::test_the_examples_of_the_rule`
    /// and `::test_a_profile_with_no_children_resolves_to_the_floor`.
    #[test]
    fn the_parent_pool_follows_every_seat_of_the_worker() {
        for (count, connections) in [(0, 5), (1, 5), (50, 5), (51, 6), (200, 20), (1000, 20)] {
            assert_eq!(
                parent_pool_connections(count).get(),
                connections,
                "{count} seats",
            );
        }
        assert_eq!(PARENT_POOL_MIN_CONNECTIONS, 5);
        assert_eq!(PARENT_POOL_CONNECTIONS_FLOOR, PARENT_POOL_MIN_CONNECTIONS);
    }

    #[test]
    fn the_relay_places_leave_the_reserved_connections_free_and_stop_at_the_worker_bound() {
        for (pool_connections, places) in [(5, 3), (6, 4), (10, 8), (11, 8), (20, 8)] {
            assert_eq!(
                relay_places(pool_connections),
                places,
                "{pool_connections} connections",
            );
        }
    }

    #[test]
    fn database_step_connections_validation() {
        assert_eq!(DEFAULT_DATABASE_STEP_CONNECTIONS, 0);
        assert_eq!(validate_database_step_connections(0, 0), Ok(0));
        assert_eq!(validate_database_step_connections(0, 5), Ok(0));
        assert_eq!(validate_database_step_connections(5, 5), Ok(5));
        assert!(validate_database_step_connections(6, 5).is_err());
    }
}
