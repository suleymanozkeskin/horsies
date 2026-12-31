//! The stop that a worker writes about itself at the end of a clean drain.
//!
//! One statement sets `perennial_workers.stopped_at` of the worker. It matches
//! only while the row is neither dead nor stopped and the worker holds no
//! claimed or begun attempt entry and no claimed wake-up entry (the same
//! reads that the reaper makes before it marks a dead worker reaped). A
//! stopped worker is not live: claims, the beat, the reaper and every reader
//! of live workers pass it by. The same statement deletes the
//! `perennial_worker_workflow_versions` rows of the worker, as the reap of a dead
//! worker does: the worker serves no version, so its versions are no source of a
//! run limit wait cycle any more.
//!
//! The statement is a plain read-then-write under the statement snapshot of
//! `READ COMMITTED`. A claim of this worker that reached the server after the
//! snapshot and committed before the row lock is not seen by it; the worker
//! sends no claim after its claim loop ended, so only a claim statement that
//! the worker gave up on and that is still in flight on the server can
//! do that.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use chrono::{DateTime, Utc};

use perennial_core_db::db::{CheckoutClass, CorePool, ParameterType, TypedStatement};
use perennial_core_store::broker::core_rows::{column, first_row, StatementLog};
use perennial_core_store::broker::registries::WorkerRegistration;
use perennial_core_store::broker::BrokerError;

static WRITE_OWN_STOP: TypedStatement = TypedStatement::new(
    "write_worker_own_stop",
    "WITH stopped AS ( \
         UPDATE perennial.perennial_workers \
         SET stopped_at = greatest(perennial.perennial_now(), alive_at) \
         WHERE worker_id = $1 \
           AND booted_at = $2 \
           AND dead_at IS NULL \
           AND stopped_at IS NULL \
           AND NOT EXISTS ( \
               SELECT 1 FROM perennial.perennial_attempt_queue \
               WHERE claimed_at IS NOT NULL AND worker_id = $1 \
           ) \
           AND NOT EXISTS ( \
               SELECT 1 FROM perennial.perennial_wake_up_queue \
               WHERE worker_id = $1 \
           ) \
         RETURNING worker_id, stopped_at \
     ), \
     served AS ( \
         DELETE FROM perennial.perennial_worker_workflow_versions v \
         USING stopped s \
         WHERE v.worker_id = s.worker_id \
     ) \
     SELECT stopped_at FROM stopped",
    &[ParameterType::Int4, ParameterType::Timestamptz],
);

/// What the write of the own stop of a worker did.
#[derive(Debug)]
pub enum OwnStopWrite {
    /// The worker did not try: its stop was not a clean one.
    NotAttempted,
    /// The row of the worker reads stopped from `stopped_at` on.
    Written { stopped_at: DateTime<Utc> },
    /// The statement matched no row: the worker still holds a claimed or
    /// begun entry, or the reaper already declared it dead, or the row belongs
    /// to another registration of the number. The row is
    /// unchanged, and the reaper path stays.
    NotMatched,
    /// The statement failed (the database is not reachable, the pool is
    /// closed). The outcome is unknown; the row stays as it was or reads
    /// stopped, and the reaper path stays if the write did not commit.
    Failed(Box<BrokerError>),
}

/// Writes the stop of the worker `registration` in one statement.
///
/// Writes `stopped_at` and deletes the rows of the versions that the worker
/// served; never ends, releases or deletes an entry. Does not retry: a failed
/// write leaves the reaper path.
pub async fn write_own_stop(
    pool: &CorePool,
    log: StatementLog,
    registration: WorkerRegistration,
) -> OwnStopWrite {
    let statement = &WRITE_OWN_STOP;
    let bound = statement
        .bind()
        .value(&registration.worker_id)
        .value(&registration.booted_at)
        .finish();
    log.log(statement);
    let rows = match pool
        .query(
            CheckoutClass::Reserved,
            &bound,
            pool.worker_parent_work_deadline(),
        )
        .await
    {
        Ok(rows) => rows,
        Err(error) => return OwnStopWrite::Failed(Box::new(BrokerError::from(error))),
    };
    let Some(row) = first_row(rows) else {
        return OwnStopWrite::NotMatched;
    };
    match column::<DateTime<Utc>>(&row, statement, "stopped_at") {
        Ok(stopped_at) => OwnStopWrite::Written { stopped_at },
        Err(error) => OwnStopWrite::Failed(Box::new(BrokerError::from(error))),
    }
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    use uuid::Uuid;

    use super::{write_own_stop, OwnStopWrite, WorkerRegistration};
    use crate::worker::liveness::{write_worker_beat, BeatOutcome};
    use crate::worker::recovery::owner_gone::{declare_stalled_workers_dead, OwnerDeathTracker};
    use perennial_core_db::db::WorkDeadline;
    use perennial_core_store::broker::core_rows::StatementLog;
    use perennial_core_store::broker::enqueue_task::{
        send_task, NoticeDrain, SendItemOutcome, SendMode,
    };
    use perennial_core_store::history::enqueue::{
        prepare_task_send, PrepareSendConfig, TaskSendItem,
    };
    use perennial_core_store::test_support::registries::registration_of;
    use perennial_core_store::test_support::task_send_fixture::TaskSendFixture;

    async fn row_of(fixture: &TaskSendFixture) -> (bool, bool) {
        let client = perennial_core_store::test_support::connect(fixture.pool.url()).await;
        let row = client
            .query_one(
                "SELECT stopped_at IS NOT NULL, dead_at IS NOT NULL \
                 FROM perennial.perennial_workers WHERE worker_id = $1",
                &[&fixture.ids.worker_id],
            )
            .await
            .expect("read the worker row");
        (row.get(0), row.get(1))
    }

    async fn send_and_hold(fixture: &TaskSendFixture, state: i16) -> Uuid {
        let item = TaskSendItem::new("plain_task", fixture.period_14d_class, b"{}".to_vec());
        let prepared = prepare_task_send(&item, &PrepareSendConfig::default()).expect("prepare");
        let sent = send_task(
            &fixture.core,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &prepared,
            SendMode::Fresh,
        )
        .await
        .expect("send");
        let SendItemOutcome::Sent { task_run_id, .. } = sent.item else {
            panic!("expected Sent, got {:?}", sent.item);
        };
        let client = perennial_core_store::test_support::connect(fixture.pool.url()).await;
        let held = client
            .execute(
                "UPDATE perennial.perennial_attempt_queue \
                 SET state = $3::smallint, worker_id = $2, \
                     claim_generation = nextval('perennial.perennial_claim_generation'), \
                     claimed_at = perennial.perennial_now(), \
                     begun_at = CASE WHEN $3::smallint = 3 THEN perennial.perennial_now() END, \
                     lease_until = perennial.perennial_now() + interval '60 seconds', claims = 1 \
                 WHERE task_run_id = $1",
                &[&task_run_id, &fixture.ids.worker_id, &state],
            )
            .await
            .expect("hold the entry");
        assert_eq!(held, 1);
        task_run_id
    }

    /// The present registration of the worker of `fixture`.
    async fn own(fixture: &TaskSendFixture) -> WorkerRegistration {
        registration_of(&fixture.core, fixture.ids.worker_id).await
    }

    /// The new primary gave the number to another process, which lives on.
    #[tokio::test]
    async fn a_worker_writes_no_stop_into_the_row_of_another_registration_of_its_number() {
        let fixture = TaskSendFixture::new().await;
        let lost = WorkerRegistration {
            booted_at: own(&fixture).await.booted_at - Duration::from_micros(1),
            ..own(&fixture).await
        };
        let written = write_own_stop(&fixture.core, StatementLog::Off, lost).await;
        assert!(matches!(written, OwnStopWrite::NotMatched), "{written:?}");
        assert_eq!(row_of(&fixture).await, (false, false));
    }

    #[tokio::test]
    async fn a_worker_that_holds_nothing_writes_its_stop_once() {
        let fixture = TaskSendFixture::new().await;
        let first = write_own_stop(&fixture.core, StatementLog::Off, own(&fixture).await).await;
        assert!(matches!(first, OwnStopWrite::Written { .. }), "{first:?}");
        assert_eq!(row_of(&fixture).await, (true, false));
        let second = write_own_stop(&fixture.core, StatementLog::Off, own(&fixture).await).await;
        assert!(matches!(second, OwnStopWrite::NotMatched), "{second:?}");
    }

    #[tokio::test]
    async fn a_worker_that_holds_a_claimed_attempt_writes_nothing() {
        let fixture = TaskSendFixture::new().await;
        send_and_hold(&fixture, 2).await;
        let written = write_own_stop(&fixture.core, StatementLog::Off, own(&fixture).await).await;
        assert!(matches!(written, OwnStopWrite::NotMatched), "{written:?}");
        assert_eq!(row_of(&fixture).await, (false, false));
    }

    #[tokio::test]
    async fn a_worker_that_holds_a_begun_attempt_writes_nothing_and_the_reaper_declares_it_dead() {
        let fixture = TaskSendFixture::new().await;
        send_and_hold(&fixture, 3).await;
        let written = write_own_stop(&fixture.core, StatementLog::Off, own(&fixture).await).await;
        assert!(matches!(written, OwnStopWrite::NotMatched), "{written:?}");
        assert_eq!(row_of(&fixture).await, (false, false));
        perennial_core_store::test_support::set_death_spans(
            fixture.pool.url(),
            Duration::from_millis(100),
        )
        .await;
        let mut tracker = OwnerDeathTracker::new();
        let start = Instant::now();
        let first = declare_stalled_workers_dead(
            &fixture.core,
            StatementLog::Off,
            &mut tracker,
            start,
            None,
        )
        .await
        .expect("first read");
        assert!(first.is_empty());
        let second = declare_stalled_workers_dead(
            &fixture.core,
            StatementLog::Off,
            &mut tracker,
            start + Duration::from_millis(150),
            None,
        )
        .await
        .expect("second read");
        assert_eq!(second.len(), 1);
        assert_eq!(row_of(&fixture).await, (false, true));
    }

    #[tokio::test]
    async fn a_worker_that_the_reaper_declared_dead_writes_no_stop() {
        let fixture = TaskSendFixture::new().await;
        let client = perennial_core_store::test_support::connect(fixture.pool.url()).await;
        client
            .execute(
                "UPDATE perennial.perennial_workers SET dead_at = greatest(perennial.perennial_now(), alive_at) \
                 WHERE worker_id = $1",
                &[&fixture.ids.worker_id],
            )
            .await
            .expect("declare dead");
        let written = write_own_stop(&fixture.core, StatementLog::Off, own(&fixture).await).await;
        assert!(matches!(written, OwnStopWrite::NotMatched), "{written:?}");
        assert_eq!(row_of(&fixture).await, (false, true));
    }

    #[tokio::test]
    async fn a_failed_write_leaves_the_row_to_the_reaper() {
        let fixture = TaskSendFixture::new().await;
        let closed =
            perennial_core_store::broker::pools::core_pool_for_test_url(fixture.pool.url());
        closed.close();
        let written = write_own_stop(&closed, StatementLog::Off, own(&fixture).await).await;
        assert!(matches!(written, OwnStopWrite::Failed(_)), "{written:?}");
        assert_eq!(row_of(&fixture).await, (false, false));
        perennial_core_store::test_support::set_death_spans(
            fixture.pool.url(),
            Duration::from_millis(100),
        )
        .await;
        let mut tracker = OwnerDeathTracker::new();
        let start = Instant::now();
        let _first = declare_stalled_workers_dead(
            &fixture.core,
            StatementLog::Off,
            &mut tracker,
            start,
            None,
        )
        .await
        .expect("first read");
        let declared = declare_stalled_workers_dead(
            &fixture.core,
            StatementLog::Off,
            &mut tracker,
            start + Duration::from_millis(150),
            None,
        )
        .await
        .expect("second read");
        assert_eq!(declared.len(), 1, "the reaper declares the worker dead");
        assert_eq!(row_of(&fixture).await, (false, true));
    }

    #[tokio::test]
    async fn the_reaper_never_declares_a_stopped_worker_dead_and_its_beat_matches_no_row() {
        let fixture = TaskSendFixture::new().await;
        let written = write_own_stop(&fixture.core, StatementLog::Off, own(&fixture).await).await;
        assert!(
            matches!(written, OwnStopWrite::Written { .. }),
            "{written:?}"
        );
        perennial_core_store::test_support::set_death_spans(
            fixture.pool.url(),
            Duration::from_millis(100),
        )
        .await;
        let mut tracker = OwnerDeathTracker::new();
        let start = Instant::now();
        for offset in [0_u64, 150, 300] {
            let declared = declare_stalled_workers_dead(
                &fixture.core,
                StatementLog::Off,
                &mut tracker,
                start + Duration::from_millis(offset),
                None,
            )
            .await
            .expect("read");
            assert!(declared.is_empty(), "offset {offset} ms");
        }
        assert_eq!(tracker.tracked_count(), 0, "a stopped worker is not read");
        let beat = write_worker_beat(
            &fixture.core,
            StatementLog::Off,
            own(&fixture).await,
            1,
            WorkDeadline::runner_beat(Duration::from_secs(5)),
        )
        .await
        .expect("beat");
        assert!(matches!(beat, BeatOutcome::DeclaredDead), "{beat:?}");
        assert_eq!(row_of(&fixture).await, (true, false));
    }

    #[tokio::test]
    async fn a_row_cannot_be_stopped_and_dead_and_cannot_stop_before_its_last_beat() {
        let fixture = TaskSendFixture::new().await;
        let client = perennial_core_store::test_support::connect(fixture.pool.url()).await;
        let both = client
            .execute(
                "UPDATE perennial.perennial_workers \
                 SET stopped_at = alive_at, dead_at = alive_at WHERE worker_id = $1",
                &[&fixture.ids.worker_id],
            )
            .await
            .expect_err("stopped and dead together");
        assert!(
            format!("{both:?}").contains("perennial_workers_not_stopped_and_dead"),
            "{both:?}"
        );
        let early = client
            .execute(
                "UPDATE perennial.perennial_workers \
                 SET stopped_at = alive_at - interval '1 second' WHERE worker_id = $1",
                &[&fixture.ids.worker_id],
            )
            .await
            .expect_err("stopped before the last beat");
        assert!(
            format!("{early:?}").contains("perennial_workers_stopped_after_alive"),
            "{early:?}"
        );
    }
}
