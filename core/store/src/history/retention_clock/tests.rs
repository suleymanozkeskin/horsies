//! What a step of the server clock and a stop of all workers do to the drop and to the purge.

use std::time::Duration;

use chrono::{DateTime, Utc};
use tokio_postgres::Client;
use uuid::Uuid;

use super::{count_time_of_retention, RetentionClock};
use crate::broker::core_rows::StatementLog;
use crate::history::commands::{CloseOptions, DropOptions};
use crate::history::partitions::retirement::{close_eligible_ranges, drop_expired_ranges};
use crate::history::purge::pass_tests::send_now;
use crate::history::purge::{run_purge_pass, PurgeOptions, PurgePlaces};
use crate::test_support::purge::plain_rows_of;
use crate::test_support::task_send_fixture::TaskSendFixture;

const DAY: Duration = Duration::from_secs(86_400);
const FEED_KEEP: Duration = Duration::from_secs(7 * 86_400);

/// Two ranges of the class of 14 days, each with one ended run. The first range is closed: a drop takes it as a whole. A
/// waiting run pins the second one: a purge deletes its ended run.
struct TwoRanges {
    fx: TaskSendFixture,
    client: Client,
    in_closed_range: Uuid,
    in_pinned_range: Uuid,
    pin: Uuid,
}

impl TwoRanges {
    async fn new() -> Self {
        let fx = TaskSendFixture::new().await;
        let class = fx.period_14d_class;
        fx.ensure_coverage_now().await;
        let in_closed_range = send_now(&fx, class).await;
        fx.end_task_run_completed(in_closed_range, class).await;
        fx.advance_clock(2 * DAY).await;
        fx.ensure_coverage_now().await;
        let in_pinned_range = send_now(&fx, class).await;
        fx.end_task_run_completed(in_pinned_range, class).await;
        let pin = send_now(&fx, class).await;
        fx.advance_clock(2 * DAY).await;
        let client = crate::test_support::connect(fx.pool.url()).await;
        let ranges = Self {
            fx,
            client,
            in_closed_range,
            in_pinned_range,
            pin,
        };
        ranges.every_pass().await;
        assert_eq!(
            ranges.kept().await,
            (true, true),
            "both runs are 4 days old at most"
        );
        ranges
    }

    /// The close, the drop and the purge of one worker. Returns the time that retention does not count.
    async fn every_pass(&self) -> Duration {
        let _closed =
            close_eligible_ranges(&self.fx.core, StatementLog::Off, &CloseOptions::default())
                .await
                .expect("a close pass");
        let dropped =
            drop_expired_ranges(&self.fx.core, StatementLog::Off, &DropOptions::default())
                .await
                .expect("a drop pass");
        assert!(dropped.failures.is_empty(), "{:?}", dropped.failures);
        let purged = run_purge_pass(
            &self.fx.core,
            StatementLog::Off,
            &PurgeOptions::default(),
            &mut PurgePlaces::default(),
        )
        .await
        .expect("a purge pass");
        assert!(purged.failures.is_empty(), "{:?}", purged.failures);
        purged.time_not_counted
    }

    /// Whether the run of the closed range, and the ended run of the pinned range, are there.
    async fn kept(&self) -> (bool, bool) {
        assert!(
            plain_rows_of(&self.client, &[self.pin]).await > 0,
            "the open run stays"
        );
        (
            plain_rows_of(&self.client, &[self.in_closed_range]).await > 0,
            plain_rows_of(&self.client, &[self.in_pinned_range]).await > 0,
        )
    }

    /// The server clock moves by `seconds`, and no pass sees it. To the database, a stop of all workers is the same.
    async fn move_the_clock_unseen(&self, seconds: i64) {
        self.client
            .execute(
                "UPDATE perennial.perennial_test_clock SET offset_by = offset_by + make_interval(secs => $1::bigint::double precision)",
                &[&seconds],
            )
            .await
            .expect("move the server clock");
    }

    async fn count_time(&self) -> RetentionClock {
        count_time_of_retention(&self.fx.core, StatementLog::Off, FEED_KEEP)
            .await
            .expect("write the clock of retention")
    }

    async fn gaps(&self) -> i64 {
        self.client
            .query_one(
                "SELECT count(*) FROM perennial.perennial_retention_clock_gaps",
                &[],
            )
            .await
            .expect("count the gaps")
            .get(0)
    }

    async fn seen_at(&self) -> DateTime<Utc> {
        self.client
            .query_one(
                "SELECT seen_at FROM perennial.perennial_retention_clock",
                &[],
            )
            .await
            .expect("read the clock of retention")
            .get(0)
    }
}

fn days(count: i64) -> i64 {
    count * 86_400
}

/// A clock that steps 60 days ahead drops and purges nothing. Both records go when their 14 days have really passed.
#[tokio::test]
async fn a_server_clock_that_steps_ahead_drops_and_purges_nothing_early() {
    let ranges = TwoRanges::new().await;

    ranges.move_the_clock_unseen(days(60)).await;
    let not_counted = ranges.every_pass().await;
    assert_eq!(ranges.kept().await, (true, true), "the step aged no record");
    assert!(
        not_counted >= 60 * DAY,
        "the gap is reported: {not_counted:?}"
    );
    let _again = ranges.every_pass().await;
    assert_eq!(
        ranges.kept().await,
        (true, true),
        "a second pass ages no record"
    );
    assert_eq!(ranges.gaps().await, 1, "the step is recorded once");

    ranges.fx.advance_clock(9 * DAY).await;
    let _counted = ranges.every_pass().await;
    assert_eq!(
        ranges.kept().await,
        (true, true),
        "13 days of the first record passed"
    );

    ranges.fx.advance_clock(8 * DAY).await;
    let _counted = ranges.every_pass().await;
    assert_eq!(
        ranges.kept().await,
        (false, false),
        "both records are older than 14 days"
    );
}

/// The control of the test below: with no stop, both records are gone when the younger one is 14 days old.
#[tokio::test]
async fn records_go_after_their_retention_when_no_worker_stopped() {
    let ranges = TwoRanges::new().await;

    ranges.fx.advance_clock(11 * DAY).await;
    let _pass = ranges.every_pass().await;
    assert!(ranges.kept().await.1, "the younger record is 13 days old");
    ranges.fx.advance_clock(3 * DAY).await;
    let _pass = ranges.every_pass().await;

    assert_eq!(ranges.kept().await, (false, false));
}

/// Records live longer by the length of a stop of all workers, and not longer than that.
#[tokio::test]
async fn a_stop_of_all_workers_keeps_the_records_longer_by_its_length() {
    let ranges = TwoRanges::new().await;

    // The clock goes on by the 14 days after which the control has no record. A stop took 3 of them.
    ranges.move_the_clock_unseen(days(3)).await;
    let _pass = ranges.every_pass().await;
    ranges.fx.advance_clock(11 * DAY).await;
    let _pass = ranges.every_pass().await;
    assert!(
        ranges.kept().await.1,
        "the stop of 3 days does not count for the younger record"
    );

    ranges.fx.advance_clock(3 * DAY).await;
    let _pass = ranges.every_pass().await;
    assert_eq!(
        ranges.kept().await,
        (false, false),
        "3 days later the records are gone too"
    );
}

/// A pause up to the trusted time is time; one second more is a gap.
#[tokio::test]
async fn a_pause_of_an_hour_counts_and_a_longer_one_does_not() {
    let ranges = TwoRanges::new().await;
    let trusted = i64::try_from(super::RETENTION_CLOCK_TRUSTED_SECS).expect("a small number");

    // The passes of the fixture are some real time ago: 60 s are far more than that.
    ranges.move_the_clock_unseen(trusted - 60).await;
    assert_eq!(ranges.count_time().await.not_counted, Duration::ZERO);
    ranges.move_the_clock_unseen(trusted + 1).await;
    assert!(ranges.count_time().await.not_counted > Duration::from_secs(trusted.unsigned_abs()));
    assert_eq!(ranges.gaps().await, 1);
}

/// Two workers that find one gap at the same moment record it once.
#[tokio::test]
async fn two_passes_at_the_same_moment_record_one_gap() {
    let ranges = TwoRanges::new().await;
    ranges.move_the_clock_unseen(days(5)).await;

    let clocks = tokio::join!(
        ranges.count_time(),
        ranges.count_time(),
        ranges.count_time(),
        ranges.count_time()
    );

    assert_eq!(ranges.gaps().await, 1, "{clocks:?}");
}

/// A clock that is set back lowers `seen_at` by nothing, and opens no gap when it goes on.
#[tokio::test]
async fn a_clock_that_is_set_back_opens_no_gap_and_deletes_nothing() {
    let ranges = TwoRanges::new().await;
    ranges.move_the_clock_unseen(days(30)).await;
    let _pass = ranges.every_pass().await;
    let latest = ranges.seen_at().await;

    ranges.move_the_clock_unseen(-days(30)).await;
    let _pass = ranges.every_pass().await;

    assert_eq!(
        ranges.seen_at().await,
        latest,
        "the latest time that a pass saw stays"
    );
    assert_eq!(ranges.gaps().await, 1, "only the step ahead is a gap");
    assert_eq!(ranges.kept().await, (true, true));
}

/// A gap stays while it can move a cutoff of the longest period, and then goes.
#[tokio::test]
async fn a_gap_is_deleted_when_it_moves_no_cutoff_any_more() {
    let ranges = TwoRanges::new().await;
    ranges.move_the_clock_unseen(days(2)).await;
    let _pass = ranges.count_time().await;

    // The longest finite class of the fixture has 30 days.
    ranges.fx.advance_clock(29 * DAY).await;
    assert!(ranges.count_time().await.not_counted > Duration::ZERO);
    ranges.fx.advance_clock(2 * DAY).await;
    let _deleted = ranges.count_time().await;

    assert_eq!(ranges.gaps().await, 0);
    assert_eq!(ranges.count_time().await.not_counted, Duration::ZERO);
}

/// With no row of the clock there is no cutoff, so a comparison with it selects no record.
#[tokio::test]
async fn no_row_of_the_clock_gives_no_cutoff() {
    let ranges = TwoRanges::new().await;
    ranges
        .client
        .execute("DELETE FROM perennial.perennial_retention_clock", &[])
        .await
        .expect("delete the clock of retention");

    let cutoff: Option<DateTime<Utc>> = ranges
        .client
        .query_one(
            "SELECT perennial.perennial_retention_cutoff(interval '1 second')",
            &[],
        )
        .await
        .expect("read a cutoff")
        .get(0);

    assert_eq!(cutoff, None);
}
