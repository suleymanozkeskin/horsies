//! The summary of the newest task runs: its counts, filters, order and ends
//! over rows of the tests, and the one statement of the read.

use chrono::{DateTime, TimeDelta, Utc};
use serde_json::json;
use uuid::Uuid;

use super::db_tests::{get, send_plain_task};
use super::read_count_tests::CountedWeb;
use super::recent_tasks::{
    summary, ErrorFamily, GroupView, RecentFilter, RecentSummaryView, RowsAsked, RunStatus,
    SortDirection, SortKey, StatusCount, WindowView,
};
use super::StatusCode;
use perennial_core_model::catalog::{RunEndKind, TaskRunStateCode};
use perennial_core_model::core::task::TaskRunOrigin;
use perennial_core_store::broker::history_reads::RecentTaskRun;
use perennial_core_store::history::reads::{RunQueue, TaskListEntry};
use perennial_core_store::test_support::task_send_fixture::TaskSendFixture;

fn at(second: i64) -> DateTime<Utc> {
    DateTime::UNIX_EPOCH + TimeDelta::seconds(second)
}

/// Run `number`, sent at that second, claimed one second later, begun two
/// seconds later: it runs on worker 7.
fn running(number: u8) -> RecentTaskRun {
    let sent = i64::from(number);
    RecentTaskRun {
        run: TaskListEntry {
            task_run_id: Uuid::from_u128(u128::from(number)),
            retention_class_id: 1,
            task_name_id: 1,
            task_name: "send_invoice".to_owned(),
            queue: RunQueue::Named("default".to_owned()),
            attempt: Some(1),
            worker_id: Some(7),
            claimed_at: Some(at(sent + 1)),
            began_at: Some(at(sent + 2)),
            error_code: None,
            origin: TaskRunOrigin::Send,
            priority: 50,
            max_attempts: 3,
            sent_at: at(sent),
            due_at: at(sent),
            deadline: None,
            state_code: TaskRunStateCode::Running,
            end_outcome: None,
            ended_at: None,
            rerun_of_task_run_id: None,
            rerun_root_task_run_id: None,
        },
        waits_for_place: false,
        as_of: at(60),
    }
}

/// Run `number`, which ended `seconds` after its begin.
fn ended(number: u8, outcome: RunEndKind, seconds: i64) -> RecentTaskRun {
    let mut recent = running(number);
    recent.run.state_code = TaskRunStateCode::Ended;
    recent.run.end_outcome = Some(outcome);
    recent.run.ended_at = Some(at(i64::from(number) + 2 + seconds));
    recent
}

fn failed(number: u8, code: &str, seconds: i64) -> RecentTaskRun {
    let mut recent = ended(number, RunEndKind::Failed, seconds);
    recent.run.error_code = Some(code.to_owned());
    recent
}

/// Run `number`, which no worker has claimed.
fn waiting(number: u8, waits_for_place: bool) -> RecentTaskRun {
    let mut recent = running(number);
    recent.run.state_code = TaskRunStateCode::Waiting;
    recent.run.worker_id = None;
    recent.run.claimed_at = None;
    recent.run.began_at = None;
    recent.waits_for_place = waits_for_place;
    recent
}

/// Six runs, the newest first.
fn window() -> Vec<RecentTaskRun> {
    let mut declined = failed(3, "CARD_DECLINED", 4);
    declined.run.task_name = "charge".to_owned();
    declined.run.attempt = Some(3);
    vec![
        waiting(6, true),
        waiting(5, false),
        running(4),
        declined,
        failed(2, "WORKER_RESOLUTION_ERROR", 9),
        ended(1, RunEndKind::Completed, 1),
    ]
}

const NEWEST_FIRST: RowsAsked = RowsAsked {
    sort: SortKey::SentAt,
    direction: SortDirection::Desc,
    size: 100,
    offset: 0,
};

fn numbers(view: &RecentSummaryView) -> Vec<u128> {
    view.entries
        .iter()
        .map(|entry| entry.task_run_id.as_u128())
        .collect()
}

fn sorted(sort: SortKey, direction: SortDirection) -> Vec<u128> {
    let asked = RowsAsked {
        sort,
        direction,
        ..NEWEST_FIRST
    };
    numbers(&summary(&window(), 10, &RecentFilter::default(), asked))
}

fn count(status: RunStatus, count: u32) -> StatusCount {
    StatusCount { status, count }
}

#[test]
fn every_run_counts_under_its_state_or_its_end() {
    let view = summary(&window(), 6, &RecentFilter::default(), NEWEST_FIRST);

    assert_eq!(
        view.statuses,
        [
            count(RunStatus::Waiting, 1),
            count(RunStatus::WaitsForPlace, 1),
            count(RunStatus::Running, 1),
            count(RunStatus::Completed, 1),
            count(RunStatus::Failed, 2),
        ]
    );
    assert_eq!(
        view.window,
        WindowView::Newest {
            runs: 6,
            full: true,
            oldest_sent_at: at(1),
            as_of: at(60),
        }
    );
    let families: Vec<_> = view
        .errors
        .iter()
        .map(|error| (error.code.as_str(), error.family))
        .collect();
    assert_eq!(families[0], ("CARD_DECLINED", ErrorFamily::Declared));
    assert_eq!(
        families[1],
        ("WORKER_RESOLUTION_ERROR", ErrorFamily::Operational)
    );
}

/// A group leaves its own filter out: the other statuses stay in the counts of
/// the statuses, and the counts of the tasks follow the status.
#[test]
fn a_filter_narrows_the_rows_and_every_group_but_its_own() {
    let filter = RecentFilter {
        status: Some(RunStatus::Failed),
        ..RecentFilter::default()
    };

    let view = summary(&window(), 10, &filter, NEWEST_FIRST);

    assert_eq!((numbers(&view), view.matching), (vec![3, 2], 2));
    assert_eq!(view.statuses.len(), 5);
    let one_failed = |name: &str| GroupView {
        name: name.to_owned(),
        counts: vec![count(RunStatus::Failed, 1)],
    };
    assert_eq!(
        view.tasks,
        [one_failed("charge"), one_failed("send_invoice")]
    );
}

#[test]
fn each_filter_takes_its_own_runs() {
    let of = |filter: RecentFilter| numbers(&summary(&window(), 10, &filter, NEWEST_FIRST));
    let none = RecentFilter::default;

    let task = Some("charge".to_owned());
    assert_eq!(of(RecentFilter { task, ..none() }), [3]);
    let queue = Some("reports".to_owned());
    assert_eq!(of(RecentFilter { queue, ..none() }), [0_u128; 0]);
    let worker = Some(7);
    assert_eq!(of(RecentFilter { worker, ..none() }), [4, 3, 2, 1]);
    let error_code = Some("CARD_DECLINED".to_owned());
    assert_eq!(
        of(RecentFilter {
            error_code,
            ..none()
        }),
        [3]
    );
    let retried_only = true;
    assert_eq!(
        of(RecentFilter {
            retried_only,
            ..none()
        }),
        [3]
    );
}

#[test]
fn a_run_with_no_value_comes_last_in_both_directions() {
    assert_eq!(
        sorted(SortKey::RunTime, SortDirection::Desc),
        [4, 2, 3, 1, 6, 5]
    );
    assert_eq!(
        sorted(SortKey::RunTime, SortDirection::Asc),
        [1, 3, 2, 4, 6, 5]
    );
    assert_eq!(sorted(SortKey::Task, SortDirection::Asc)[0], 3);
    assert_eq!(sorted(SortKey::Attempt, SortDirection::Desc)[0], 3);
    assert_eq!(
        sorted(SortKey::EndedAt, SortDirection::Asc),
        [1, 3, 2, 6, 5, 4]
    );
}

#[test]
fn a_page_of_the_rows_is_cut_after_the_sort() {
    let asked = RowsAsked {
        size: 2,
        offset: 1,
        ..NEWEST_FIRST
    };

    let view = summary(&window(), 10, &RecentFilter::default(), asked);

    assert_eq!((numbers(&view), view.matching), (vec![5, 4], 6));
}

#[test]
fn each_end_is_in_one_part_of_the_time_of_the_window() {
    let view = summary(&window(), 10, &RecentFilter::default(), NEWEST_FIRST);

    assert_eq!(view.ends.len(), 60);
    assert_eq!(view.ends[0].from, at(1));
    let total: u32 = view
        .ends
        .iter()
        .map(|part| part.completed + part.failed)
        .sum();
    assert_eq!(total, 3);
    let last = view.ends.iter().rposition(|part| part.failed > 0);
    let part = &view.ends[last.expect("a failed run")];
    assert!(part.from <= at(13) && at(13) < part.from + TimeDelta::seconds(1));
}

#[test]
fn a_database_with_no_task_run_has_an_empty_window() {
    let view = summary(&[], 10, &RecentFilter::default(), NEWEST_FIRST);

    assert_eq!(view.window, WindowView::Empty);
    assert!(view.ends.is_empty() && view.entries.is_empty());
}

#[tokio::test]
async fn the_summary_is_one_statement_whatever_the_filters() {
    let fx = TaskSendFixture::new().await;
    let id = send_plain_task(&fx).await;
    fx.end_task_run_completed(id, fx.period_14d_class).await;
    let _waiting = send_plain_task(&fx).await;
    let web = CountedWeb::on(fx.pool.url()).await;

    let (plain, body) = web.count("/api/tasks/recent-summary").await;
    let filtered = "/api/tasks/recent-summary?status=COMPLETED&sort=RUN_TIME&dir=ASC";
    let (with_filters, completed) = web.count(filtered).await;
    let (unknown, _) = get(&web.handler, "/api/tasks/recent-summary?sort=COLOUR").await;

    assert_eq!((plain, with_filters), (1, 1));
    assert_eq!(
        body["statuses"],
        json!([{"status": "WAITING", "count": 1}, {"status": "COMPLETED", "count": 1}])
    );
    assert_eq!(completed["matching"], 1, "{completed}");
    assert_eq!(completed["entries"][0]["state"], "ENDED", "{completed}");
    assert_eq!(unknown, StatusCode::BAD_REQUEST);
}
