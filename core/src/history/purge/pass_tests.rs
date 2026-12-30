//! What one purge pass reaches, on PostgreSQL 18.2: every pinned range, and
//! every ended run of a range, whatever is in front of it. A range or a run
//! that cannot be purged, or that stays, keeps no other one.
#![cfg_attr(
    not(test),
    allow(
        clippy::unwrap_used,
        clippy::wildcard_enum_match_arm,
        clippy::large_futures,
        clippy::large_stack_frames,
        unused_macros,
        reason = "test helpers, open to the tests of another crate"
    )
)]
#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::test_support::purge_pass::leaf_of;
use std::num::NonZeroU32;
use std::time::Duration;

use chrono::NaiveDate;
use tokio_postgres::Client;
use uuid::Uuid;

use super::leaf_sql::{INDEX_ENDED_SUFFIX, TASK_RUNS, TASK_RUN_ENDS};

use super::{run_purge_pass, PurgeOptions, PurgePassReport, PurgePlaces};
use crate::broker::core_rows::StatementLog;
use crate::broker::enqueue_task::{send_task, NoticeDrain, SendMode};
use crate::test_support::purge::plain_rows_of;
use crate::test_support::purge_ranges::range_id_of;

use crate::history::enqueue::{prepare_task_send, PrepareSendConfig, TaskSendItem};
use crate::history::errors::HistoryError;

use crate::history::outcomes::PartitionUnit;
use crate::history::periods::{boundary_uuid, uuid_utc_datetime};
use crate::test_support::partitions::covered_task_range;
use crate::test_support::task_send_fixture::TaskSendFixture;

use perennial_core_db::db::CorePool;

const DAY: Duration = Duration::from_secs(86_400);

/// The idle ranges in front of the range that a test purges: more than a pass
/// with a small bound on the ranges that it reads would get past.
const RANGES_IN_FRONT: u32 = 17;

/// A range of a task class that a waiting run pins, with its ended runs.
pub(super) struct PinnedDay {
    pub(super) ended: Vec<Uuid>,
    pub(super) waiting: Uuid,
}

/// Sends one plain task run whose id is born at the database clock.
async fn send_now(fx: &TaskSendFixture, class: i16) -> Uuid {
    let id = fx.mint_id_at_db_now().await;
    let mut item = TaskSendItem::new("plain_task", class, br#"{"n":1}"#.to_vec());
    item.task_run_id = Some(id);
    let prepared = prepare_task_send(&item, &PrepareSendConfig::default()).expect("prepare");
    let _sent = send_task(
        &fx.core,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &prepared,
        SendMode::Fresh,
    )
    .await
    .expect("send a task");
    id
}

/// Makes `days` ranges of the class of 14 days, oldest first, each with `ended`
/// ended runs and one run that waits, and moves the clock until each range is
/// past the period of its class.
pub(super) async fn pinned_days(fx: &TaskSendFixture, days: usize, ended: usize) -> Vec<PinnedDay> {
    let class = fx.period_14d_class;
    let mut pinned = Vec::with_capacity(days);
    for _day in 0..days {
        fx.ensure_coverage_now().await;
        let mut runs = Vec::with_capacity(ended);
        for _run in 0..ended {
            let id = send_now(fx, class).await;
            fx.end_task_run_completed(id, class).await;
            runs.push(id);
        }
        pinned.push(PinnedDay {
            ended: runs,
            waiting: send_now(fx, class).await,
        });
        fx.advance_clock(2 * DAY).await;
    }
    fx.advance_clock(15 * DAY).await;
    pinned
}

/// Runs one pass of a worker that remembers `places`.
async fn one_pass(
    pool: &CorePool,
    options: &PurgeOptions,
    places: &mut PurgePlaces,
) -> Result<PurgePassReport, HistoryError> {
    run_purge_pass(pool, StatementLog::Off, options, places).await
}

/// The server refuses the delete of the row `id` of `leaf`.
pub(crate) async fn refuse_the_delete_of(client: &Client, leaf: &str, id: Uuid) {
    client
        .batch_execute(&format!(
            "CREATE FUNCTION perennial.refuse_one_delete() RETURNS trigger LANGUAGE plpgsql AS $$ \
             BEGIN \
                 IF OLD.id = '{id}' THEN RAISE EXCEPTION 'this row stays'; END IF; \
                 RETURN OLD; \
             END $$; \
             CREATE TRIGGER refuse_one_delete BEFORE DELETE ON perennial.{leaf} \
             FOR EACH ROW EXECUTE FUNCTION perennial.refuse_one_delete()"
        ))
        .await
        .expect("refuse the delete of one row");
}

/// The delete of one row of `leaf` takes `seconds`.
async fn delete_slowly_from(client: &Client, leaf: &str, seconds: f64) {
    client
        .batch_execute(&format!(
            "CREATE FUNCTION perennial.delete_slowly() RETURNS trigger LANGUAGE plpgsql AS $$ \
             BEGIN PERFORM pg_sleep({seconds}); RETURN OLD; END $$; \
             CREATE TRIGGER delete_slowly BEFORE DELETE ON perennial.{leaf} \
             FOR EACH ROW EXECUTE FUNCTION perennial.delete_slowly()"
        ))
        .await
        .expect("slow the deletes of a leaf down");
}

/// The bounds of a pass that reads one run and deletes one batch.
fn one_by_one() -> PurgeOptions {
    PurgeOptions {
        trees_per_batch: NonZeroU32::MIN,
        plain_task_runs_per_batch: NonZeroU32::MIN,
        max_batches_per_pass: NonZeroU32::MIN,
        ..PurgeOptions::default()
    }
}

/// The deletes in one range do not end the pass before the next range.
#[tokio::test]
async fn one_pass_purges_the_ended_runs_of_every_pinned_range() {
    let fx = TaskSendFixture::new().await;
    let days = pinned_days(&fx, 3, 2).await;
    let client = crate::test_support::connect(fx.pool.url()).await;

    let report = one_pass(
        &fx.core,
        &PurgeOptions::default(),
        &mut PurgePlaces::default(),
    )
    .await;

    for (index, day) in days.iter().enumerate() {
        assert_eq!(
            plain_rows_of(&client, &day.ended).await,
            0,
            "the ended runs of pinned range {index} are gone after one pass: {report:?}"
        );
        assert!(
            plain_rows_of(&client, &[day.waiting]).await > 0,
            "the run that pins range {index} stays"
        );
    }
    let report = report.expect("a purge pass");
    assert!(report.failures.is_empty(), "{:?}", report.failures);
}

/// Writes `count` pinned ranges of `class` with lower range ids than every
/// range of the database. None of them has a leaf, so a pass has nothing to do
/// in them.
async fn plant_ranges_in_front(client: &Client, class: i16, count: u32) {
    client
        .execute(
            "UPDATE perennial.perennial_partition_ranges SET range_id = range_id + 1000",
            &[],
        )
        .await
        .expect("make room for lower range ids");
    let first_day = NaiveDate::from_ymd_opt(2020, 1, 1).expect("a date");
    for index in 1..=count {
        let day = first_day + chrono::Duration::days(i64::from(index));
        let (lower, upper) = (
            boundary_uuid(day),
            boundary_uuid(day + chrono::Duration::days(1)),
        );
        let range_id = i32::try_from(index).expect("a small count");
        client
            .execute(
                "INSERT INTO perennial.perennial_partition_ranges \
                     (lower_id, upper_id, closed_at, purged_at, dropped_at, range_id, \
                      retention_class_id, state) \
                 VALUES ($1, $2, NULL, perennial.perennial_now(), NULL, $3, $4, 5)",
                &[&lower, &upper, &range_id, &class],
            )
            .await
            .expect("write a pinned range");
    }
}

/// Pinned ranges with nothing to delete do not hide the range behind them,
/// whatever their count.
#[tokio::test]
async fn pinned_ranges_with_nothing_to_delete_do_not_hide_the_range_behind_them() {
    let fx = TaskSendFixture::new().await;
    let days = pinned_days(&fx, 1, 2).await;
    let client = crate::test_support::connect(fx.pool.url()).await;
    plant_ranges_in_front(&client, fx.period_14d_class, RANGES_IN_FRONT).await;

    let report = one_pass(
        &fx.core,
        &PurgeOptions::default(),
        &mut PurgePlaces::default(),
    )
    .await;

    assert_eq!(
        plain_rows_of(&client, &days[0].ended).await,
        0,
        "the ended runs behind {RANGES_IN_FRONT} idle ranges are gone: {report:?}"
    );
}

/// A range that cannot be purged (the name of its index is taken by a table)
/// is recorded, and the pass purges the range behind it.
#[tokio::test]
async fn a_range_that_fails_is_recorded_and_the_range_behind_it_is_purged() {
    let fx = TaskSendFixture::new().await;
    let class = fx.period_14d_class;
    let days = pinned_days(&fx, 2, 2).await;
    let client = crate::test_support::connect(fx.pool.url()).await;
    let ends = leaf_of(TASK_RUN_ENDS, class, days[0].waiting);
    client
        .batch_execute(&format!(
            "CREATE TABLE perennial.{ends}{INDEX_ENDED_SUFFIX} (stray integer)"
        ))
        .await
        .expect("take the name of the purge index");
    let failing = range_id_of(&client, days[0].waiting, class).await;

    let report = one_pass(
        &fx.core,
        &PurgeOptions::default(),
        &mut PurgePlaces::default(),
    )
    .await;

    assert_eq!(
        plain_rows_of(&client, &days[1].ended).await,
        0,
        "the range behind the failing one is purged: {report:?}"
    );
    let report = report.expect("a range that fails does not end the pass");
    let [failure] = report.failures.as_slice() else {
        panic!("one failed unit expected: {:?}", report.failures);
    };
    assert_eq!(
        failure.unit,
        PartitionUnit::Range {
            range_id: failing,
            retention_class_id: class
        }
    );
    assert!(plain_rows_of(&client, &days[0].ended).await > 0);
}

/// A run that the server does not delete keeps no other run of its batch: it
/// stays whole, the failure names it, and the runs around it go.
#[tokio::test]
async fn a_run_that_cannot_be_deleted_keeps_no_other_run_of_its_batch() {
    let fx = TaskSendFixture::new().await;
    let class = fx.period_14d_class;
    let days = pinned_days(&fx, 1, 5).await;
    let client = crate::test_support::connect(fx.pool.url()).await;
    let refused = days[0].ended[2];
    refuse_the_delete_of(&client, &leaf_of(TASK_RUNS, class, refused), refused).await;
    let refused_rows = plain_rows_of(&client, &[refused]).await;
    let others: Vec<Uuid> = days[0]
        .ended
        .iter()
        .copied()
        .filter(|id| *id != refused)
        .collect();

    let report = one_pass(
        &fx.core,
        &PurgeOptions::default(),
        &mut PurgePlaces::default(),
    )
    .await;

    assert_eq!(
        plain_rows_of(&client, &others).await,
        0,
        "the other runs of the batch are gone: {report:?}"
    );
    assert_eq!(
        plain_rows_of(&client, &[refused]).await,
        refused_rows,
        "the refused run is whole"
    );
    let report = report.expect("a run that fails does not end the pass");
    let units: Vec<&PartitionUnit> = report.failures.iter().map(|failed| &failed.unit).collect();
    assert_eq!(
        units,
        [&PartitionUnit::EndedRun {
            range_id: range_id_of(&client, refused, class).await,
            retention_class_id: class,
            run_id: refused,
        }]
    );
}

/// A run whose rows are too many for one statement (the server cancels the
/// delete at the statement timeout) goes in parts, over several transactions.
#[tokio::test]
async fn the_rows_of_a_run_that_one_statement_cannot_delete_go_in_parts() {
    let fx = TaskSendFixture::new().await;
    let class = fx.period_14d_class;
    let days = pinned_days(&fx, 1, 1).await;
    let large = days[0].ended[0];
    let born = uuid_utc_datetime(large).expect("a timestamp id");
    let covered = covered_task_range(&fx.core, class, born).await;
    let client = crate::test_support::connect(fx.pool.url()).await;
    client
        .execute(
            "INSERT INTO perennial.perennial_task_run_output \
                 (task_run_id, written_at, bytes_through, seq, attempt, retention_class_id, \
                  kind, data) \
             SELECT $1, perennial.perennial_now(), n, n, 1, $2, 1, '\\x0061'::bytea \
             FROM generate_series(1, 100) AS n",
            &[&large, &covered.retention_class_id],
        )
        .await
        .expect("write the output of the run");
    // All the rows take 4 s, 64 of them 2.6 s and 32 of them 1.3 s.
    let output = leaf_of("perennial_task_run_output", class, large);
    delete_slowly_from(&client, &output, 0.04).await;
    let options = PurgeOptions {
        batch_statement_timeout: Duration::from_secs(2),
        rows_per_delete: NonZeroU32::new(64).expect("a positive count"),
        ..PurgeOptions::default()
    };

    let report = one_pass(&fx.core, &options, &mut PurgePlaces::default()).await;

    assert_eq!(
        plain_rows_of(&client, &[large]).await,
        0,
        "every row of the run is gone: {report:?}"
    );
    let report = report.expect("a purge pass");
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    let totals = report.totals();
    assert_eq!(
        (totals.plain_task_runs, totals.rows >= 102),
        (1, true),
        "the run is counted once, with all its rows: {totals:?}"
    );
}

/// A run that stays (a change notice names it) does not hide the run behind
/// it: the next pass goes on behind the last run that the pass before handled.
#[tokio::test]
async fn a_run_that_stays_does_not_hide_the_run_behind_it() {
    let fx = TaskSendFixture::new().await;
    let days = pinned_days(&fx, 1, 2).await;
    let (stays, goes) = (days[0].ended[0], days[0].ended[1]);
    let client = crate::test_support::connect(fx.pool.url()).await;
    client
        .execute(
            "INSERT INTO perennial.perennial_run_change_notices \
                 (target_id, noticed_at, value_name_id, target_kind, fact_kind) \
             VALUES ($1, perennial.perennial_now(), 0, 1, 1)",
            &[&stays],
        )
        .await
        .expect("name the first run in a change notice");

    let mut places = PurgePlaces::default();
    let mut reports = Vec::new();
    for _pass in 0..2 {
        reports.push(one_pass(&fx.core, &one_by_one(), &mut places).await);
    }

    assert_eq!(
        plain_rows_of(&client, &[goes]).await,
        0,
        "the second pass reaches the run behind the one that stays: {reports:?}"
    );
    assert!(
        plain_rows_of(&client, &[stays]).await > 0,
        "the run that a notice names stays"
    );
}

/// Passes that follow each other while one stopped at its bound delete every ended
/// run of the range, and then stop.
#[tokio::test]
async fn passes_follow_each_other_until_no_range_stopped_at_its_bound() {
    let fx = TaskSendFixture::new().await;
    let days = pinned_days(&fx, 1, 3).await;
    let client = crate::test_support::connect(fx.pool.url()).await;
    let mut places = PurgePlaces::default();
    let mut passes = 0;
    loop {
        let report = one_pass(&fx.core, &one_by_one(), &mut places)
            .await
            .expect("a purge pass");
        passes += 1;
        if !report.stopped_at_a_bound() {
            break;
        }
        assert!(passes < 10, "each pass comes nearer to the end: {report:?}");
    }
    assert!(passes >= 3, "the bound is one run for each pass");
    assert_eq!(plain_rows_of(&client, &days[0].ended).await, 0);
}
