//! The deadline of one unit of work.
//!
//! A [`WorkDeadline`] is one end time for a unit of work: its checkout, its
//! statements and its `COMMIT`. Every statement of the core takes one. A
//! statement that is still running at the deadline gets a cancel request;
//! the connection that carried a cancel request is discarded
//! ([`crate::db::PooledConnection`]).
//!
//! A deadline is built by the constructor of its class, one per class of
//! work. No constructor takes a free bound for unclassed work: a new kind of
//! work gets a new class here.

use std::time::Duration;

use tokio::time::Instant;

use super::statement::{CANCEL_GRACE, CANCEL_REQUEST_BOUND};

/// The longest end of a statement after its deadline: the cancel request and
/// the wait for its reply. When the reply does not come, the connection is
/// discarded and the outcome is unknown.
pub const WORST_END_AFTER_DEADLINE: Duration = CANCEL_REQUEST_BOUND.saturating_add(CANCEL_GRACE);

/// The class of the work that a [`WorkDeadline`] bounds.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum DeadlineClass {
    /// The fenced runner heartbeat: one runner heartbeat interval from the
    /// start of the attempt.
    RunnerBeat,
    /// The claimer heartbeat and the lease renewal: one claimer heartbeat
    /// interval.
    ClaimerBeat,
    /// Every other statement of the worker parent: one runner heartbeat
    /// interval.
    WorkerParentWork,
    /// One send of the durable end path: the runner heartbeat interval, or
    /// the time left in the end-write span when that is shorter.
    EndWrite,
    /// One statement of a child write: its own bound, or the time left in the
    /// write when that is shorter.
    ChildWrite,
    /// Work for a caller (a send, a start, a read, a web action): the
    /// declared `pool_timeout_seconds` over the whole unit.
    CallerWork,
    /// A read with its own declared bound (cancelled runs, a task workflow
    /// node, the fleet read).
    ExplicitRead,
    /// A statement of a session connection (the liveness lock, the listener,
    /// the advance holder lock).
    SessionStatement,
    /// A partition DDL command: its server `statement_timeout`, then the end
    /// of a cancelled statement.
    PartitionDdl,
}

/// The end time of one unit of work.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WorkDeadline {
    at: Instant,
    bound: Duration,
    class: DeadlineClass,
}

impl WorkDeadline {
    /// `bound` from now, in `class`. Reads the monotonic clock.
    fn after(class: DeadlineClass, bound: Duration) -> WorkDeadline {
        WorkDeadline {
            at: Instant::now() + bound,
            bound,
            class,
        }
    }

    /// The runner heartbeat attempt that starts now: one runner heartbeat
    /// interval.
    pub fn runner_beat(runner_heartbeat_interval: Duration) -> WorkDeadline {
        WorkDeadline::after(DeadlineClass::RunnerBeat, runner_heartbeat_interval)
    }

    /// The claimer heartbeat that starts now: one claimer heartbeat interval.
    pub fn claimer_beat(claimer_heartbeat_interval: Duration) -> WorkDeadline {
        WorkDeadline::after(DeadlineClass::ClaimerBeat, claimer_heartbeat_interval)
    }

    /// A unit of the worker parent that starts now: one runner heartbeat
    /// interval.
    pub fn worker_parent_work(runner_heartbeat_interval: Duration) -> WorkDeadline {
        WorkDeadline::after(DeadlineClass::WorkerParentWork, runner_heartbeat_interval)
    }

    /// One send of the durable end path that starts now: the runner heartbeat
    /// interval, or `span_left` when that is shorter.
    pub fn end_write(runner_heartbeat_interval: Duration, span_left: Duration) -> WorkDeadline {
        WorkDeadline::after(
            DeadlineClass::EndWrite,
            runner_heartbeat_interval.min(span_left),
        )
    }

    /// One statement of a child write that starts now, within `bound`.
    pub fn child_write(bound: Duration) -> WorkDeadline {
        WorkDeadline::after(DeadlineClass::ChildWrite, bound)
    }

    /// A unit of work for a caller that starts now: the declared
    /// `pool_timeout_seconds`.
    pub fn caller_work(pool_timeout: Duration) -> WorkDeadline {
        WorkDeadline::after(DeadlineClass::CallerWork, pool_timeout)
    }

    /// A read with its own declared `bound`, from now.
    pub fn explicit_read(bound: Duration) -> WorkDeadline {
        WorkDeadline::after(DeadlineClass::ExplicitRead, bound)
    }

    /// A statement of a session connection, within `bound` from now.
    pub fn session_statement(bound: Duration) -> WorkDeadline {
        WorkDeadline::after(DeadlineClass::SessionStatement, bound)
    }

    /// A partition DDL command whose server `statement_timeout` is
    /// `server_statement_timeout`: that time plus
    /// [`WORST_END_AFTER_DEADLINE`], so the server ends the command first and
    /// the client deadline only catches a frozen server.
    pub fn partition_ddl(server_statement_timeout: Duration) -> WorkDeadline {
        WorkDeadline::after(
            DeadlineClass::PartitionDdl,
            server_statement_timeout.saturating_add(WORST_END_AFTER_DEADLINE),
        )
    }

    pub fn class(self) -> DeadlineClass {
        self.class
    }

    /// The time the unit had when the deadline was built.
    pub fn bound(self) -> Duration {
        self.bound
    }

    /// The time left, or `None` once the deadline passed. Reads the monotonic
    /// clock.
    pub fn left(self) -> Option<Duration> {
        self.at
            .checked_duration_since(Instant::now())
            .filter(|left| !left.is_zero())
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
                WorkDeadline::claimer_beat(INTERVAL),
                DeadlineClass::ClaimerBeat,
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
                WorkDeadline::child_write(Duration::from_secs(10)),
                DeadlineClass::ChildWrite,
                Duration::from_secs(10),
            ),
            (
                WorkDeadline::caller_work(INTERVAL),
                DeadlineClass::CallerWork,
                INTERVAL,
            ),
            (
                WorkDeadline::explicit_read(Duration::from_secs(2)),
                DeadlineClass::ExplicitRead,
                Duration::from_secs(2),
            ),
            (
                WorkDeadline::session_statement(Duration::from_secs(5)),
                DeadlineClass::SessionStatement,
                Duration::from_secs(5),
            ),
            (
                WorkDeadline::partition_ddl(Duration::from_secs(60)),
                DeadlineClass::PartitionDdl,
                Duration::from_secs(60) + WORST_END_AFTER_DEADLINE,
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
        tokio::time::advance(Duration::from_secs(20)).await;
        assert_eq!(deadline.left(), None);
    }

    #[tokio::test(start_paused = true)]
    async fn a_zero_bound_has_no_time_left() {
        assert_eq!(WorkDeadline::explicit_read(Duration::ZERO).left(), None);
    }
}
