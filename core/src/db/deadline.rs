//! The deadline of one unit of work.
//!
//! A [`WorkDeadline`] is one end time for a unit of work: its checkout, its
//! statements and its `COMMIT`. The deadline is built once, before the
//! checkout of the unit ([`crate::db::CorePool::checkout_before`]), and the
//! same value is passed to every statement of the unit. A statement that is
//! still running at the deadline gets a cancel request; the connection that
//! carried a cancel request is discarded ([`crate::db::PooledConnection`]). A
//! `COMMIT` gets none: at the deadline its outcome is unknown.
//!
//! A deadline is built by the constructor of its class, one per class of
//! work. No constructor takes a free bound for unclassed work: a new kind of
//! work gets a new class here. A constructor reads the clock: a unit takes
//! its deadline at its start, never in the middle.
//!
//! Some classes also cap one step of the unit: the wait of the checkout, or
//! the run of each statement ([`StepShare`]). A cap only shortens a step; no
//! step runs past the deadline of its unit.

use std::num::NonZeroU32;
use std::time::Duration;

use tokio::time::Instant;

use super::statement::{CANCEL_GRACE, CANCEL_REQUEST_BOUND};

const CHILD_WRITE_CHECKOUT_WAIT: Duration = Duration::from_secs(30);
const CHILD_STATEMENT_BOUND: Duration = Duration::from_secs(10);
const START_ATTEMPT_BOUND: Duration =
    CHILD_WRITE_CHECKOUT_WAIT.saturating_add(CHILD_STATEMENT_BOUND);
const FINALIZING_MARKER_BOUND: Duration = Duration::from_secs(10);

/// The longest end of a statement after its deadline: the cancel request and
/// the wait for its reply. When the reply does not come, the connection is
/// discarded and the outcome is unknown.
pub(crate) const WORST_END_AFTER_DEADLINE: Duration =
    CANCEL_REQUEST_BOUND.saturating_add(CANCEL_GRACE);

/// The class of the work that a [`WorkDeadline`] bounds.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) enum DeadlineClass {
    /// The fenced runner heartbeat: one runner heartbeat interval from the
    /// start of the attempt.
    RunnerBeat,
    /// Every other unit of the worker parent: one runner heartbeat interval.
    WorkerParentWork,
    /// One send of the durable end path: the runner heartbeat interval, or
    /// the time left in the end-write span when that is shorter.
    EndWrite,
    /// One child write (a start attempt, the rest of a start attempt, the
    /// finalizing marker): its declared bound, with a cap on each checkout
    /// and each statement.
    ChildWrite,
    /// Work for a caller (a send, a start, a read, a web action): the caller
    /// bound of the pool over the whole unit, its checkout included. The
    /// declared `pool_timeout_seconds` bounds the checkout only.
    CallerWork,
    /// Work for a caller whose statement waits for a lock under a server
    /// `lock_timeout`: that lock wait, then the caller bound of the pool for
    /// the rest of the unit (`BEGIN`, the work after the lock, `COMMIT` or
    /// `ROLLBACK`). The server ends the lock wait (55P03) one caller bound
    /// before the client deadline,
    /// so the unit rolls back on its own session; the client deadline only
    /// ends a unit whose server does not answer.
    CallerWorkAfterLockWait,
    /// One unit of the body of a database step: one statement of its own SQL,
    /// or one call of the core in the transaction of the step. The server
    /// ends a statement at its `statement_timeout`, the time budget of the
    /// attempt, and the client deadline comes [`WORST_END_AFTER_DEADLINE`]
    /// later: the transaction stays usable for the end of the attempt, and
    /// the client deadline only ends a statement whose server does not
    /// answer.
    DatabaseStepBody,
    /// The wait of a database step for its connection. The host of the wake-up
    /// ends the wait at the time limit of the wake-up, and this deadline comes
    /// [`WORST_END_AFTER_DEADLINE`] later: it only ends the wait of a wake-up
    /// that nobody stops.
    DatabaseStepWait,
    /// A partition DDL unit ([`PartitionDdlBound`]).
    PartitionDdl,
}

/// The longest share of one step of a unit: a checkout or a statement.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum StepShare {
    /// The step may use the whole time left of the unit.
    WholeUnit,
    /// The step ends after this time, or at the deadline of the unit when
    /// that comes first.
    AtMost(Duration),
}

impl StepShare {
    /// The time of a step that starts with `left` of its unit. Pure.
    fn of(self, left: Duration) -> Duration {
        match self {
            StepShare::WholeUnit => left,
            StepShare::AtMost(cap) => left.min(cap),
        }
    }
}

/// The bound of a partition DDL unit.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PartitionDdlBound {
    /// One statement, or one transaction of statements, whose server time has
    /// this bound: that time, then [`WORST_END_AFTER_DEADLINE`]. A caller that
    /// sets the bound as the `statement_timeout` of the session (a statement of
    /// the leaf upkeep, a detach) or of the transaction (a delete of the purge)
    /// lets the server end the statement first, and the client deadline only
    /// catches a frozen server.
    ServerStatementTimeout(Duration),
    /// The creation of one partition (a class partition, a leaf, a feed leaf)
    /// in one transaction: `lock_steps` waits for a lock of `lock_wait` each,
    /// then `work`, the bound of the unit's own work. The statement that runs
    /// at the deadline is cancelled, and the transaction rolls back.
    LeafCreation {
        lock_wait: Duration,
        lock_steps: NonZeroU32,
        work: Duration,
    },
}

impl PartitionDdlBound {
    /// The time of the unit. Pure.
    pub(crate) fn unit(self) -> Duration {
        match self {
            PartitionDdlBound::ServerStatementTimeout(timeout) => {
                timeout.saturating_add(WORST_END_AFTER_DEADLINE)
            }
            PartitionDdlBound::LeafCreation {
                lock_wait,
                lock_steps,
                work,
            } => lock_wait
                .saturating_mul(lock_steps.get())
                .saturating_add(work),
        }
    }
}

/// The end time of one unit of work.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WorkDeadline {
    at: Instant,
    bound: Duration,
    #[cfg_attr(not(test), allow(dead_code))]
    class: DeadlineClass,
    checkout: StepShare,
    statement: StepShare,
}

impl WorkDeadline {
    /// `bound` from now, in `class`, with no step cap. Reads the monotonic
    /// clock.
    fn after(class: DeadlineClass, bound: Duration) -> WorkDeadline {
        WorkDeadline::with_steps(class, bound, StepShare::WholeUnit, StepShare::WholeUnit)
    }

    /// `bound` from now, in `class`, with the step caps `checkout` and
    /// `statement`. Reads the monotonic clock.
    fn with_steps(
        class: DeadlineClass,
        bound: Duration,
        checkout: StepShare,
        statement: StepShare,
    ) -> WorkDeadline {
        WorkDeadline {
            at: Instant::now() + bound,
            bound,
            class,
            checkout,
            statement,
        }
    }

    /// The runner heartbeat attempt that starts now: one runner heartbeat
    /// interval.
    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn runner_beat(runner_heartbeat_interval: Duration) -> WorkDeadline {
        WorkDeadline::after(DeadlineClass::RunnerBeat, runner_heartbeat_interval)
    }

    /// The runner heartbeat attempt that starts now: `connect_bound` to open a
    /// connection on any host of the URL, then one runner heartbeat interval for
    /// the statement. On an open connection the statement starts at once and still
    /// has the interval alone.
    pub(crate) fn runner_beat_with_connect(
        runner_heartbeat_interval: Duration,
        connect_bound: Duration,
    ) -> WorkDeadline {
        WorkDeadline::with_steps(
            DeadlineClass::RunnerBeat,
            connect_bound.saturating_add(runner_heartbeat_interval),
            StepShare::WholeUnit,
            StepShare::AtMost(runner_heartbeat_interval),
        )
    }

    /// A unit of the worker parent that starts now: one runner heartbeat
    /// interval.
    pub(crate) fn worker_parent_work(runner_heartbeat_interval: Duration) -> WorkDeadline {
        WorkDeadline::after(DeadlineClass::WorkerParentWork, runner_heartbeat_interval)
    }

    /// One send of the durable end path that starts now: the runner heartbeat
    /// interval, or `span_left` when that is shorter.
    pub(crate) fn end_write(
        runner_heartbeat_interval: Duration,
        span_left: Duration,
    ) -> WorkDeadline {
        WorkDeadline::after(
            DeadlineClass::EndWrite,
            runner_heartbeat_interval.min(span_left),
        )
    }

    /// A child write of `bound`: each checkout waits at most
    /// [`CHILD_WRITE_CHECKOUT_WAIT`] and each statement runs at most
    /// [`CHILD_STATEMENT_BOUND`] before its cancel request, within `bound`.
    fn child_write(bound: Duration) -> WorkDeadline {
        WorkDeadline::with_steps(
            DeadlineClass::ChildWrite,
            bound,
            StepShare::AtMost(CHILD_WRITE_CHECKOUT_WAIT),
            StepShare::AtMost(CHILD_STATEMENT_BOUND),
        )
    }

    /// The start attempt of a run that begins now: [`START_ATTEMPT_BOUND`]
    /// (Python `RUNNING_ATTEMPT_TIMEOUT_S`). The start and its miss path
    /// share it. Reads the monotonic clock.
    pub fn start_attempt() -> WorkDeadline {
        WorkDeadline::child_write(START_ATTEMPT_BOUND)
    }

    /// The rest of a start attempt that began `elapsed` ago, as its caller
    /// measured it: the miss path of a start through a child handle. An
    /// attempt older than [`START_ATTEMPT_BOUND`] has no time left. Reads
    /// the monotonic clock.
    pub fn rest_of_start_attempt(elapsed: Duration) -> WorkDeadline {
        WorkDeadline::child_write(START_ATTEMPT_BOUND.saturating_sub(elapsed))
    }

    /// The finalizing marker of a run that begins now:
    /// [`FINALIZING_MARKER_BOUND`] (Python `FINALIZING_MARKER_TIMEOUT_S`).
    /// Reads the monotonic clock.
    pub fn finalizing_marker() -> WorkDeadline {
        WorkDeadline::child_write(FINALIZING_MARKER_BOUND)
    }

    /// A unit of work of `bound` for a caller that starts now.
    pub fn caller_work(bound: Duration) -> WorkDeadline {
        WorkDeadline::after(DeadlineClass::CallerWork, bound)
    }

    /// A unit of work for a caller that starts now and whose statement
    /// waits at most `lock_wait` for a lock (its `lock_timeout`):
    /// `lock_wait`, then `bound` for the rest of the unit
    /// ([`DeadlineClass::CallerWorkAfterLockWait`]). Reads the monotonic
    /// clock.
    pub(crate) fn caller_work_after_lock_wait(
        lock_wait: Duration,
        bound: Duration,
    ) -> WorkDeadline {
        WorkDeadline::after(
            DeadlineClass::CallerWorkAfterLockWait,
            lock_wait.saturating_add(bound),
        )
    }

    /// A unit of the body of a database step that starts now, whose statements
    /// run under the server `statement_timeout` `statement_timeout`
    /// ([`DeadlineClass::DatabaseStepBody`]). Reads the monotonic clock.
    pub(crate) fn database_step_body(statement_timeout: Duration) -> WorkDeadline {
        WorkDeadline::after(
            DeadlineClass::DatabaseStepBody,
            statement_timeout.saturating_add(WORST_END_AFTER_DEADLINE),
        )
    }

    /// The wait of a database step for its connection that starts now, in a
    /// wake-up with `wake_up_left` of its time
    /// ([`DeadlineClass::DatabaseStepWait`]). Reads the monotonic clock.
    pub(crate) fn database_step_wait(wake_up_left: Duration) -> WorkDeadline {
        WorkDeadline::after(
            DeadlineClass::DatabaseStepWait,
            wake_up_left.saturating_add(WORST_END_AFTER_DEADLINE),
        )
    }

    /// A partition DDL unit that starts now ([`PartitionDdlBound`]).
    pub(crate) fn partition_ddl(bound: PartitionDdlBound) -> WorkDeadline {
        WorkDeadline::after(DeadlineClass::PartitionDdl, bound.unit())
    }

    /// The class of the work, for tests that pin which constructor a site uses.
    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn class(self) -> DeadlineClass {
        self.class
    }

    /// The time the unit had when the deadline was built.
    pub(crate) fn bound(self) -> Duration {
        self.bound
    }

    /// The time left, or `None` once the deadline passed. Reads the monotonic
    /// clock.
    pub fn left(self) -> Option<Duration> {
        self.at
            .checked_duration_since(Instant::now())
            .filter(|left| !left.is_zero())
    }

    /// Whether at least half of the time of the unit is left. A unit that
    /// repeats a step can start one more while it is: that step ends before the
    /// deadline when it takes no longer than all the steps before it. Reads the
    /// monotonic clock.
    pub(crate) fn half_is_left(self) -> bool {
        match self.left() {
            Some(left) => left >= self.bound / 2,
            None => false,
        }
    }

    /// The longest wait of a checkout that starts now: the time left, or the
    /// checkout cap of the class when that is shorter. `None` once the
    /// deadline passed. Reads the monotonic clock.
    pub(crate) fn checkout_left(self) -> Option<Duration> {
        self.left().map(|left| self.checkout.of(left))
    }

    /// The time of a statement that starts now before its cancel request:
    /// the time left, or the statement cap of the class when that is
    /// shorter. `None` once the deadline passed. Reads the monotonic clock.
    pub(crate) fn statement_left(self) -> Option<Duration> {
        self.left().map(|left| self.statement.of(left))
    }

    /// The declared bound of one statement, for its error: the statement
    /// cap of the class, or the bound of the unit when the class has none
    /// or it is shorter.
    pub(crate) fn statement_bound(self) -> Duration {
        self.statement.of(self.bound)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const INTERVAL: Duration = Duration::from_secs(30);

    #[tokio::test(start_paused = true)]
    async fn each_constructor_has_its_class_and_bound() {
        let cases = [
            (
                WorkDeadline::runner_beat(INTERVAL),
                DeadlineClass::RunnerBeat,
                INTERVAL,
            ),
            (
                WorkDeadline::worker_parent_work(INTERVAL),
                DeadlineClass::WorkerParentWork,
                INTERVAL,
            ),
            (
                WorkDeadline::end_write(INTERVAL, Duration::from_secs(100)),
                DeadlineClass::EndWrite,
                INTERVAL,
            ),
            (
                WorkDeadline::start_attempt(),
                DeadlineClass::ChildWrite,
                START_ATTEMPT_BOUND,
            ),
            (
                WorkDeadline::finalizing_marker(),
                DeadlineClass::ChildWrite,
                FINALIZING_MARKER_BOUND,
            ),
            (
                WorkDeadline::caller_work(INTERVAL),
                DeadlineClass::CallerWork,
                INTERVAL,
            ),
            (
                WorkDeadline::caller_work_after_lock_wait(Duration::from_secs(20), INTERVAL),
                DeadlineClass::CallerWorkAfterLockWait,
                Duration::from_secs(50),
            ),
            (
                WorkDeadline::database_step_body(Duration::from_secs(300)),
                DeadlineClass::DatabaseStepBody,
                Duration::from_secs(300) + WORST_END_AFTER_DEADLINE,
            ),
            (
                WorkDeadline::database_step_wait(Duration::from_secs(45)),
                DeadlineClass::DatabaseStepWait,
                Duration::from_secs(45) + WORST_END_AFTER_DEADLINE,
            ),
            (
                WorkDeadline::partition_ddl(PartitionDdlBound::ServerStatementTimeout(
                    Duration::from_secs(60),
                )),
                DeadlineClass::PartitionDdl,
                Duration::from_secs(60) + WORST_END_AFTER_DEADLINE,
            ),
            (
                WorkDeadline::partition_ddl(PartitionDdlBound::LeafCreation {
                    lock_wait: Duration::from_secs(2),
                    lock_steps: NonZeroU32::new(4).expect("non-zero"),
                    work: Duration::from_secs(1),
                }),
                DeadlineClass::PartitionDdl,
                Duration::from_secs(9),
            ),
        ];
        for (deadline, class, bound) in cases {
            assert_eq!(deadline.class(), class);
            assert_eq!(deadline.bound(), bound, "{class:?}");
            assert_eq!(deadline.left(), Some(bound), "{class:?}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn an_end_write_takes_the_shorter_of_the_interval_and_the_span_left() {
        let span_left = Duration::from_secs(4);
        assert_eq!(
            WorkDeadline::end_write(INTERVAL, span_left).bound(),
            span_left
        );
    }

    #[tokio::test(start_paused = true)]
    async fn the_time_left_falls_and_ends_at_the_deadline() {
        let deadline = WorkDeadline::caller_work(INTERVAL);
        tokio::time::advance(Duration::from_secs(10)).await;
        assert_eq!(deadline.left(), Some(Duration::from_secs(20)));
        assert_eq!(deadline.checkout_left(), Some(Duration::from_secs(20)));
        assert_eq!(deadline.statement_left(), Some(Duration::from_secs(20)));
        tokio::time::advance(Duration::from_secs(20)).await;
        assert_eq!(deadline.left(), None);
        assert_eq!(deadline.checkout_left(), None);
        assert_eq!(deadline.statement_left(), None);
    }

    #[tokio::test(start_paused = true)]
    async fn a_zero_bound_has_no_time_left() {
        assert_eq!(WorkDeadline::caller_work(Duration::ZERO).left(), None);
    }

    #[tokio::test(start_paused = true)]
    async fn a_child_write_caps_each_checkout_and_each_statement() {
        let deadline = WorkDeadline::start_attempt();
        assert_eq!(deadline.checkout_left(), Some(CHILD_WRITE_CHECKOUT_WAIT));
        assert_eq!(deadline.statement_left(), Some(CHILD_STATEMENT_BOUND));
        assert_eq!(deadline.statement_bound(), CHILD_STATEMENT_BOUND);
        // Near the end of the attempt the deadline of the unit comes first.
        tokio::time::advance(START_ATTEMPT_BOUND - Duration::from_secs(3)).await;
        assert_eq!(deadline.checkout_left(), Some(Duration::from_secs(3)));
        assert_eq!(deadline.statement_left(), Some(Duration::from_secs(3)));
    }

    #[tokio::test(start_paused = true)]
    async fn the_rest_of_an_attempt_is_its_bound_less_what_elapsed() {
        let deadline = WorkDeadline::rest_of_start_attempt(Duration::from_secs(25));
        assert_eq!(deadline.left(), Some(Duration::from_secs(15)));
        assert_eq!(
            WorkDeadline::rest_of_start_attempt(START_ATTEMPT_BOUND).left(),
            None
        );
        assert_eq!(
            WorkDeadline::rest_of_start_attempt(START_ATTEMPT_BOUND * 2).left(),
            None
        );
    }

    #[tokio::test(start_paused = true)]
    async fn runner_beat_with_connect_leaves_room_for_all_hosts_and_caps_statement_to_interval() {
        let interval = Duration::from_secs(5);
        let connect_bound = Duration::from_secs(22);
        let deadline = WorkDeadline::runner_beat_with_connect(interval, connect_bound);
        assert_eq!(deadline.class(), DeadlineClass::RunnerBeat);
        assert_eq!(deadline.bound(), connect_bound + interval);
        assert_eq!(deadline.checkout_left(), Some(connect_bound + interval));
        assert_eq!(deadline.statement_left(), Some(interval));
        assert_eq!(deadline.statement_bound(), interval);
        // After a 10 s host-1 failover dial, the beat statement still has its
        // full `interval` budget left.
        tokio::time::advance(Duration::from_secs(10)).await;
        assert_eq!(deadline.statement_left(), Some(interval));
    }
}
