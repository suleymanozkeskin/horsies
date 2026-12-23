//! The passes that wake the runs that wait for a worker's pass: the durable
//! function runs that wait for a change of another run
//! ([`run_change_waiter_pass`]), and the limited runs that are due and have
//! not arrived at their limit ([`run_arrival_pass`],
//! [`run_workflow_arrival_pass`]).
//!
//! A worker runs a round of them ([`WaitingRunPasses::run_round`]) in a
//! service loop of its own: at the notice that the writer of a change, or of
//! a limited run that arrives later, owes; when the first delayed limited run
//! that the last round read is due; at each reconnect of its listener; and
//! every claim poll, which finds a run or a change whose notice was lost. A
//! pass is one bounded batch. A round that leaves work asks for the next round
//! at once, so a backlog takes the time of its passes, not one wake for each
//! batch. The recovery turn runs one pass of each too.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::Arc;

use crate::broker::claims::NextDue;
use crate::broker::core_rows::StatementLog;
use crate::broker::owed_notices::NoticePump;
use crate::broker::pools::OpenPools;
use crate::broker::run_limits::{
    read_next_arrival, run_arrival_pass, run_workflow_arrival_pass, ArrivalPassReport,
};
use crate::broker::BrokerError;
use crate::db::CorePool;
use crate::telemetry::worker::WorkerTelemetry;
use crate::worker::recovery::{ReaperPassReport, StepOutcome};
use crate::workflow_engine::change_waiters::{run_change_waiter_pass, ChangeWaiterPassReport};

/// The waiting runs that a round looks for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WaitingRuns {
    /// The durable function runs that wait for a change of another run.
    ForAChange,
    /// The limited runs that are due and have not arrived at their limit.
    ToArrive,
    /// Both.
    All,
}

/// One pass of a round.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WaitingRunPass {
    ChangeWaiters,
    TaskArrivals,
    WorkflowArrivals,
}

impl WaitingRuns {
    /// The passes of a round, in their order. Pure.
    const fn passes(self) -> &'static [WaitingRunPass] {
        match self {
            Self::ForAChange => &[WaitingRunPass::ChangeWaiters],
            Self::ToArrive => &[
                WaitingRunPass::TaskArrivals,
                WaitingRunPass::WorkflowArrivals,
            ],
            Self::All => &[
                WaitingRunPass::ChangeWaiters,
                WaitingRunPass::TaskArrivals,
                WaitingRunPass::WorkflowArrivals,
            ],
        }
    }
}

/// What a round left.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RoundEnd {
    /// A pass did work and ended at its bound: a round that follows at once
    /// can find more.
    MoreCanWait,
    /// Each pass found less than its bound, did no work, or failed: the next
    /// wake runs the next round.
    NoMoreFound(NextArrival),
}

/// What a round knows of the delayed limited runs that are due later.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum NextArrival {
    /// The first of them is due then, or there is none.
    Read(NextDue),
    /// The round did not look for limited runs: what an earlier round read
    /// stays.
    NotLookedFor,
    /// The read failed: the next round of every pass reads it again. What an
    /// earlier round read can be a time that passed.
    ReadFailed,
}

/// The work of one pass.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PassWork {
    /// The pass changed no row: it owes no notice.
    NoneDone,
    /// The pass changed rows and read fewer than its bound, or it failed: a
    /// pass that settles each run in a transaction of its own can have settled
    /// some before that.
    Done,
    /// The pass changed rows and ended at its bound.
    MoreCanWait,
}

/// What the passes of a worker use.
pub(crate) struct WaitingRunPasses<'a> {
    pub(crate) pool: &'a CorePool,
    pub(crate) log: StatementLog,
    /// Sends the notices that the passes owe (the doorbells of the armed
    /// wake-ups and the arrived entries).
    pub(crate) notice_pump: &'a Arc<OpenPools>,
    pub(crate) telemetry: &'a WorkerTelemetry,
    /// The most task runs, and the most workflow runs, that one arrival pass
    /// takes.
    pub(crate) arrival_batch: i32,
    pub(crate) workflow_arrival_batch: i32,
}

impl WaitingRunPasses<'_> {
    /// Runs each pass of `waiting` once. A pass that changed a row pokes the
    /// notice pump, and its rows count as the rows of a recovery turn do. A
    /// failed pass is logged and counted, and the next pass runs.
    ///
    /// A round that looks for limited runs and leaves no due one reads when the
    /// next of them is due ([`read_next_arrival`]).
    pub(crate) async fn run_round(&self, waiting: WaitingRuns) -> RoundEnd {
        let mut more_can_wait = false;
        for pass in waiting.passes() {
            match self.run_pass(*pass).await {
                PassWork::NoneDone => {}
                PassWork::Done => NoticePump::poke(self.notice_pump),
                PassWork::MoreCanWait => {
                    NoticePump::poke(self.notice_pump);
                    more_can_wait = true;
                }
            }
        }
        match more_can_wait {
            true => RoundEnd::MoreCanWait,
            false => RoundEnd::NoMoreFound(self.next_arrival(waiting).await),
        }
    }

    /// When the next limited run arrives, for a round that looked for `waiting`.
    /// A failed read is logged.
    async fn next_arrival(&self, waiting: WaitingRuns) -> NextArrival {
        match waiting {
            WaitingRuns::ForAChange => NextArrival::NotLookedFor,
            WaitingRuns::ToArrive | WaitingRuns::All => {
                match read_next_arrival(self.pool, self.log).await {
                    Ok(next) => NextArrival::Read(next),
                    Err(error) if error.pool_is_closed() => NextArrival::ReadFailed,
                    Err(error) => {
                        tracing::warn!(
                            %error,
                            "the due time of the next limited run was not read ({error}); the \
                             next round reads it again"
                        );
                        NextArrival::ReadFailed
                    }
                }
            }
        }
    }

    async fn run_pass(&self, pass: WaitingRunPass) -> PassWork {
        let (pool, log) = (self.pool, self.log);
        let mut report = ReaperPassReport::default();
        let work = match pass {
            WaitingRunPass::ChangeWaiters => {
                let ended = run_change_waiter_pass(pool, log).await;
                settle(ended, &mut report.change_waiter_pass, change_work_of)
            }
            WaitingRunPass::TaskArrivals => {
                let batch = self.arrival_batch;
                let ended = run_arrival_pass(pool, log, batch).await;
                settle(ended, &mut report.arrival_pass, |arrived| {
                    arrival_work_of(arrived, batch)
                })
            }
            WaitingRunPass::WorkflowArrivals => {
                let batch = self.workflow_arrival_batch;
                let ended = run_workflow_arrival_pass(pool, log, batch).await;
                settle(ended, &mut report.workflow_arrival_pass, |arrived| {
                    arrival_work_of(arrived, batch)
                })
            }
        };
        for failure in report.failures() {
            tracing::warn!(
                step = failure.step.name(),
                cause = %failure.cause,
                "the pass {} of the waiting runs failed ({}); the next wake runs it again",
                failure.step.name(),
                failure.cause
            );
        }
        self.telemetry.reaper_pass(&report);
        work
    }
}

/// Records how a pass ended in the step `outcome` of its report, and answers
/// its work, which `work_of` reads from the pass report. A pass on a closed
/// pool (the worker stops) is not reached, as in a recovery turn. Pure.
fn settle<T>(
    ended: Result<T, BrokerError>,
    outcome: &mut StepOutcome<T, BrokerError>,
    work_of: impl FnOnce(&T) -> PassWork,
) -> PassWork {
    let (settled, work) = match ended {
        Ok(done) => {
            let work = work_of(&done);
            (StepOutcome::Done(done), work)
        }
        Err(error) if error.pool_is_closed() => (StepOutcome::NotReached, PassWork::NoneDone),
        Err(error) => (StepOutcome::Failed(error), PassWork::Done),
    };
    *outcome = settled;
    work
}

/// The work of a change-waiter pass. Pure.
fn change_work_of(report: &ChangeWaiterPassReport) -> PassWork {
    match (
        report.waiters_woken + report.notices_deleted,
        report.asks_for_another_pass(),
    ) {
        (0, _) => PassWork::NoneDone,
        (_, true) => PassWork::MoreCanWait,
        (_, false) => PassWork::Done,
    }
}

/// The work of an arrival pass that read at most `batch` due entries. A batch
/// in which no entry arrived (another worker arrived them, or they cannot
/// arrive) is no work, so a round never repeats for it. Pure.
fn arrival_work_of(report: &ArrivalPassReport, batch: i32) -> PassWork {
    let arrived = report.total_arrived();
    let read = arrived + report.skipped;
    let batch_is_full = usize::try_from(batch).is_ok_and(|batch| read >= batch);
    match (arrived, batch_is_full) {
        (0, _) => PassWork::NoneDone,
        (_, true) => PassWork::MoreCanWait,
        (_, false) => PassWork::Done,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::broker::core_rows::checkout_batch;
    use crate::broker::enqueue_task::SendMode;
    use crate::broker::outbox::send_in_caller_tx;
    use crate::broker::pools::open_pools_with_held_pump_for_test_url;
    use crate::core::config::app_databases::AppDatabaseName;
    use crate::core::history::enqueue::{
        prepare_task_send, DeclaredRunLimitBinding, PrepareSendConfig, TaskSendItem,
    };
    use crate::db::{IsolationLevel, TypedStatement};
    use crate::test_support::task_send_fixture::TaskSendFixture;

    static TEST_CHECKOUT: TypedStatement =
        TypedStatement::new("waiting_runs_tests_checkout", "SELECT 1", &[]);

    /// Sends `count` limited tasks in one caller's transaction, due at once.
    async fn send_limited_tasks(fx: &TaskSendFixture, count: usize) {
        let deadline = fx.core.caller_work_deadline();
        let mut conn = checkout_batch(&fx.core, &TEST_CHECKOUT, deadline)
            .await
            .expect("a connection");
        let mut tx = conn
            .begin(IsolationLevel::ReadCommitted, deadline)
            .await
            .expect("begin the caller's transaction");
        for _ in 0..count {
            let mut item =
                TaskSendItem::new("wait_whole_task", fx.period_14d_class, b"{}".to_vec());
            item.declared_run_limit = Some(DeclaredRunLimitBinding::whole("wait_whole"));
            let send = prepare_task_send(&item, &PrepareSendConfig::default()).expect("a send");
            let _sent = send_in_caller_tx(
                &mut tx,
                StatementLog::Off,
                AppDatabaseName::parse("main").expect("a database name"),
                &send,
                SendMode::Fresh,
                deadline,
            )
            .await
            .expect("the limited send");
        }
        tx.commit(deadline).await.expect("commit the caller");
    }

    /// The task runs that have not arrived at their limit.
    async fn runs_to_arrive(fx: &TaskSendFixture) -> i64 {
        crate::test_support::connect(fx.pool.url())
            .await
            .query_one(
                "SELECT count(*) FROM horsies.horsies_attempt_queue WHERE state = 7",
                &[],
            )
            .await
            .expect("read the queue entries")
            .get(0)
    }

    #[tokio::test]
    async fn rounds_that_follow_at_once_arrive_more_due_runs_than_one_batch_takes() {
        let fx = TaskSendFixture::new().await;
        send_limited_tasks(&fx, 5).await;
        let pools = open_pools_with_held_pump_for_test_url(fx.pool.url());
        let passes = WaitingRunPasses {
            pool: &fx.core,
            log: StatementLog::Off,
            notice_pump: &pools,
            telemetry: &WorkerTelemetry::Off,
            arrival_batch: 2,
            workflow_arrival_batch: 2,
        };
        let mut rounds = Vec::new();
        for _ in 0..3 {
            let end = passes.run_round(WaitingRuns::ToArrive).await;
            rounds.push((end, runs_to_arrive(&fx).await));
        }
        assert_eq!(
            rounds,
            [
                (RoundEnd::MoreCanWait, 3),
                (RoundEnd::MoreCanWait, 1),
                (
                    RoundEnd::NoMoreFound(NextArrival::Read(NextDue::NoneWaits)),
                    0
                ),
            ]
        );
    }

    fn arrivals(admitted_waiting: usize, skipped: usize) -> ArrivalPassReport {
        ArrivalPassReport {
            admitted_waiting,
            skipped,
            ..ArrivalPassReport::default()
        }
    }

    #[test]
    fn a_full_batch_of_arrivals_asks_for_the_next_and_a_batch_with_no_arrival_never_does() {
        assert_eq!(arrival_work_of(&arrivals(4, 0), 4), PassWork::MoreCanWait);
        assert_eq!(arrival_work_of(&arrivals(1, 3), 4), PassWork::MoreCanWait);
        assert_eq!(arrival_work_of(&arrivals(3, 0), 4), PassWork::Done);
        assert_eq!(arrival_work_of(&arrivals(0, 4), 4), PassWork::NoneDone);
        assert_eq!(arrival_work_of(&arrivals(0, 0), 4), PassWork::NoneDone);
    }

    #[test]
    fn a_change_pass_asks_for_the_next_only_when_it_changed_a_row_and_left_a_notice_or_met_its_bound(
    ) {
        use crate::core::defaults::CHANGE_NOTICE_BATCH;
        let pass = |notices_read, waiters_woken, notices_deleted| {
            change_work_of(&ChangeWaiterPassReport {
                notices_read,
                waiters_woken,
                notices_deleted,
            })
        };
        assert_eq!(pass(0, 0, 0), PassWork::NoneDone);
        assert_eq!(pass(2, 2, 2), PassWork::Done);
        assert_eq!(pass(2, 64, 1), PassWork::MoreCanWait);
        assert_eq!(
            pass(CHANGE_NOTICE_BATCH, 16, CHANGE_NOTICE_BATCH),
            PassWork::MoreCanWait
        );
        assert_eq!(pass(CHANGE_NOTICE_BATCH, 0, 0), PassWork::NoneDone);
    }
}
