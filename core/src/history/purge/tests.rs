//! The purge on PostgreSQL 18.2, over the pinned range of
//! [`super::test_fixture`]: the ended trees go, the live tree and a tree that
//! ended inside its period stay.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use serde_json::json;
use tokio_postgres::Client;
use uuid::Uuid;

use super::test_fixture::{
    absence_of, harness, members_of, move_clock_past_the_day, move_clock_past_the_period,
    purge_until_idle, purged_counts, range_of, rows_of, seconds_past_the_day, valid_purge_indexes,
    Members, PinnedLeaf, DAY_SECONDS, KEEP, MAIN, PASS_LIMIT, PAST_PERIOD_DAYS,
};
use super::{run_purge_pass, PurgeEnd, PurgeOptions, PurgePlaces, RangePurgeOutcome, SealOutcome};
use crate::broker::claims::{release_begun_attempt, ReleaseBegunAttemptOutcome};
use crate::broker::core_rows::StatementLog;
use crate::broker::enqueue_task::{send_task, NoticeDrain, SendItemOutcome, SendMode};
use crate::broker::partition_maintenance::{close_eligible_ranges, drop_expired_ranges};
use crate::broker::pools::session_core_pool_for_test_url;
use crate::broker::workflow_reads::{
    read_workflow_run, WorkflowAbsenceReason, WorkflowReadOutcome,
};
use crate::history::commands::{CloseOptions, DropOptions};
use crate::history::enqueue::{prepare_task_send, PrepareSendConfig, TaskSendItem};
use crate::history::names::TASK_FACT_TABLES;
use crate::test_support::sql;
use crate::test_support::task_send_fixture::TaskSendFixture;
use crate::workflow_engine::lifecycle::WorkflowRunCommandAction;
use crate::workflow_engine::port_tests::support::TaskHandlerOutcome;
use perennial_core_db::db::CorePool;
use perennial_core_model::catalog::EndingTaskPolicy;
use perennial_core_model::catalog::WorkflowRunState;

/// An ended tree of a pinned leaf goes with its rows in every fact table, the
/// run that pins the leaf stays with all its rows, and a tree that ended
/// inside its period stays.
#[tokio::test]
async fn pinned_leaf_ended_trees() {
    let leaf = PinnedLeaf::new(3).await;
    let client = leaf.client();
    let mut ended = Vec::new();
    for root in &leaf.ended {
        let members = members_of(client, *root).await;
        assert_eq!(
            (members.workflow_runs.len(), members.task_runs.len()),
            (2, 2)
        );
        assert!(
            rows_of(client, &members).await >= 8,
            "the tree has its rows"
        );
        ended.push(members);
    }
    let pinning = members_of(client, leaf.pinning).await;
    let fresh = members_of(client, leaf.fresh).await;
    let (pinning_rows, fresh_rows) = (
        rows_of(client, &pinning).await,
        rows_of(client, &fresh).await,
    );

    let outcomes = leaf.purge(&PurgeOptions::default()).await;
    let counts = purged_counts(&outcomes);
    assert_eq!(
        (
            counts.trees,
            counts.workflow_runs,
            counts.workflow_owned_task_runs
        ),
        (3, 6, 6),
        "{outcomes:?}"
    );
    for members in &ended {
        assert_eq!(
            rows_of(client, members).await,
            0,
            "no row of a purged tree is left"
        );
    }
    assert_eq!(rows_of(client, &pinning).await, pinning_rows);
    assert_eq!(rows_of(client, &fresh).await, fresh_rows);
    assert_eq!(
        valid_purge_indexes(client, leaf.h.workflow_class_id).await,
        3
    );

    let (state, purged) = range_of(client, leaf.pinning, leaf.h.workflow_class_id).await;
    assert_eq!((state, purged), (5, true));
    assert!(outcomes.iter().any(|outcome| matches!(
        outcome,
        RangePurgeOutcome::Purged(purged) if purged.seal == SealOutcome::SealedPinned
    )));
    leaf.h.teardown().await;
}

/// The run that pins the leaf keeps working through the purge, ends, and its
/// range closes with `purged_at` kept; the purged trees answer "dropped by
/// retention" before the close, after it, and after the drop.
#[tokio::test]
async fn live_tree_kept_ended_purged() {
    let leaf = PinnedLeaf::new(2).await;
    let class = leaf.h.workflow_class_id;
    let _ = leaf.purge(&PurgeOptions::default()).await;
    for root in &leaf.ended {
        assert_eq!(
            absence_of(&leaf.h.pool, class, *root).await,
            WorkflowAbsenceReason::RunDroppedByRetention
        );
    }

    leaf.end_the_pinning_run().await;
    let close = close_eligible_ranges(&leaf.pool, StatementLog::Off, &CloseOptions::default())
        .await
        .expect("a close pass");
    assert!(close.closed_count() >= 1, "{close:?}");
    let (state, purged) = range_of(leaf.client(), leaf.pinning, class).await;
    assert_eq!((state, purged), (2, true), "the close keeps purged_at");
    assert_eq!(
        leaf.h.read_run(leaf.pinning, None).await.run.state,
        WorkflowRunState::Completed
    );
    for root in &leaf.ended {
        assert_eq!(
            absence_of(&leaf.h.pool, class, *root).await,
            WorkflowAbsenceReason::RunDroppedByRetention
        );
    }

    move_clock_past_the_period(&leaf.h).await;
    let dropped = drop_expired_ranges(&leaf.pool, StatementLog::Off, &DropOptions::default())
        .await
        .expect("a drop pass");
    assert!(!dropped.fact_outcomes.is_empty(), "{dropped:?}");
    let (state, purged) = range_of(leaf.client(), leaf.pinning, class).await;
    assert_eq!((state, purged), (4, true));
    for root in leaf.ended.iter().chain([&leaf.pinning]) {
        assert_eq!(
            absence_of(&leaf.h.pool, class, *root).await,
            WorkflowAbsenceReason::RunDroppedByRetention
        );
    }
    leaf.h.teardown().await;
}

/// Runs passes until one purged a range with at least one committed batch;
/// returns that range pass.
async fn first_purging_pass(pool: &CorePool, options: &PurgeOptions) -> super::RangePurged {
    let mut places = PurgePlaces::default();
    for _ in 0..PASS_LIMIT {
        let report = run_purge_pass(pool, StatementLog::Off, options, &mut places)
            .await
            .expect("a purge pass");
        let purged = report.ranges.into_iter().find_map(|outcome| match outcome {
            RangePurgeOutcome::Purged(purged) if purged.batches_committed > 0 => Some(purged),
            RangePurgeOutcome::Purged(_)
            | RangePurgeOutcome::SealLockHeldByAnotherSession { .. }
            | RangePurgeOutcome::ClosedWithoutLiveWork { .. }
            | RangePurgeOutcome::NoLongerEligible { .. }
            | RangePurgeOutcome::LeafNotAttached { .. }
            | RangePurgeOutcome::IndexBuildWaitedForOlderTransactions { .. }
            | RangePurgeOutcome::IndexWorkHeldByAnotherWorker { .. } => None,
        });
        if let Some(purged) = purged {
            return purged;
        }
    }
    panic!("no pass deleted a batch within {PASS_LIMIT} passes");
}

/// A tree larger than one delete transaction goes in chunks, the deepest
/// workflow runs first and the root last: a pass that stops after its first
/// batch leaves the root, readable; the next pass finishes the tree.
#[tokio::test]
async fn a_tree_over_the_batch_bound_goes_bottom_up_and_the_next_pass_finishes_it() {
    let leaf = PinnedLeaf::new(1).await;
    let client = leaf.client();
    let root = leaf.ended[0];
    let members = members_of(client, root).await;
    let child = *members
        .workflow_runs
        .iter()
        .find(|id| **id != root)
        .expect("a child run");

    let options = PurgeOptions {
        workflow_runs_per_batch: std::num::NonZeroU32::MIN,
        task_runs_per_batch: std::num::NonZeroU32::MIN,
        max_batches_per_pass: std::num::NonZeroU32::MIN,
        ..PurgeOptions::default()
    };

    let first = first_purging_pass(&leaf.pool, &options).await;
    assert_eq!(
        (first.batches_committed, first.end),
        (1, PurgeEnd::BoundSpent)
    );
    let child_only = Members {
        workflow_runs: vec![child],
        task_runs: Vec::new(),
    };
    assert_eq!(
        rows_of(client, &child_only).await,
        0,
        "the child went first"
    );
    assert!(
        matches!(
            read_workflow_run(&leaf.h.pool, StatementLog::Off, root, None, None)
                .await
                .expect("read the root"),
            WorkflowReadOutcome::Found(_)
        ),
        "the root is still readable between the chunks"
    );

    let _ = leaf.purge(&options).await;
    assert_eq!(
        rows_of(client, &members).await,
        0,
        "the next passes finish the tree"
    );
    leaf.h.teardown().await;
}

/// A range that nobody closed in time and that has no live work is closed at
/// the seal; the next pass sees a range that closed late (its own drop is
/// more than one leaf away) and purges the trees past their period.
#[tokio::test]
async fn a_range_closed_late_at_the_seal_is_purged_by_the_next_pass() {
    let h = harness().await;
    let root = h.start_graph(MAIN, 1, br#"{}"#).await;
    let _ = h.drive_until_quiescent(None, 80).await;
    move_clock_past_the_period(&h).await;
    let pool = session_core_pool_for_test_url(h.db.url(), 4);

    let members = members_of(h.db.client(), root).await;
    let outcomes = purge_until_idle(&pool, &PurgeOptions::default()).await;
    assert!(
        outcomes
            .iter()
            .any(|outcome| matches!(outcome, RangePurgeOutcome::ClosedWithoutLiveWork { .. })),
        "{outcomes:?}"
    );
    assert!(
        outcomes.iter().any(|outcome| matches!(
            outcome,
            RangePurgeOutcome::Purged(purged) if purged.seal == SealOutcome::MarkedClosedRange
        )),
        "{outcomes:?}"
    );
    assert_eq!(rows_of(h.db.client(), &members).await, 0);
    assert_eq!(
        range_of(h.db.client(), root, h.workflow_class_id).await,
        (2, true)
    );
    h.teardown().await;
}

/// At each hour of the start, the clock stops one hour after the next midnight.
#[test]
fn the_clock_moves_to_one_hour_after_the_day() {
    for (start, seconds) in [
        ("2026-12-29T00:00:00Z", 25 * 3_600),
        ("2026-12-29T12:00:00Z", 13 * 3_600),
        ("2026-12-29T23:03:00Z", 57 * 60 + 3_600),
        ("2026-12-29T23:59:59Z", 1 + 3_600),
    ] {
        let start = start.parse().expect("a time");
        assert_eq!(seconds_past_the_day(start), seconds, "{start}");
    }
}

/// A range that closed at the end of its own window (the close pass ran in
/// time) is never purged: its rows stay until its leaf drops whole.
#[tokio::test]
async fn a_range_that_closed_in_time_is_not_purged_and_drops_whole() {
    let h = harness().await;
    let root = h.start_graph(MAIN, 1, br#"{}"#).await;
    let _ = h.drive_until_quiescent(None, 80).await;
    move_clock_past_the_day(&h).await;
    let pool = session_core_pool_for_test_url(h.db.url(), 4);
    let close = close_eligible_ranges(&pool, StatementLog::Off, &CloseOptions::default())
        .await
        .expect("a close pass");
    assert!(close.closed_count() >= 1, "{close:?}");

    h.advance_clock(14 * DAY_SECONDS).await;
    let members = members_of(h.db.client(), root).await;
    let rows = rows_of(h.db.client(), &members).await;
    let outcomes = purge_until_idle(&pool, &PurgeOptions::default()).await;
    assert!(
        outcomes.iter().all(|outcome| !outcome.did_work()),
        "{outcomes:?}"
    );
    assert_eq!(rows_of(h.db.client(), &members).await, rows);

    let dropped = drop_expired_ranges(&pool, StatementLog::Off, &DropOptions::default())
        .await
        .expect("a drop pass");
    assert!(!dropped.fact_outcomes.is_empty(), "{dropped:?}");
    assert_eq!(
        range_of(h.db.client(), root, h.workflow_class_id).await,
        (4, false)
    );
    h.teardown().await;
}

/// A range that closed late (the pinning run ended before any purge pass)
/// is marked for purge by a later pass because its own drop is more than one
/// leaf away: the trees past their period go, the trees inside it stay.
#[tokio::test]
async fn a_range_that_closed_late_is_marked_and_purged_while_its_fresh_trees_stay() {
    let leaf = PinnedLeaf::new(2).await;
    let class = leaf.h.workflow_class_id;
    leaf.end_the_pinning_run().await;
    let close = close_eligible_ranges(&leaf.pool, StatementLog::Off, &CloseOptions::default())
        .await
        .expect("a close pass");
    assert!(close.closed_count() >= 1, "{close:?}");
    assert_eq!(
        range_of(leaf.client(), leaf.pinning, class).await,
        (2, false)
    );

    let fresh = members_of(leaf.client(), leaf.fresh).await;
    let pinning = members_of(leaf.client(), leaf.pinning).await;
    let outcomes = leaf.purge(&PurgeOptions::default()).await;
    assert!(
        outcomes.iter().any(|outcome| matches!(
            outcome,
            RangePurgeOutcome::Purged(purged) if purged.seal == SealOutcome::MarkedClosedRange
        )),
        "{outcomes:?}"
    );
    assert_eq!(purged_counts(&outcomes).trees, 2);
    assert!(rows_of(leaf.client(), &fresh).await > 0);
    assert!(
        rows_of(leaf.client(), &pinning).await > 0,
        "the run that pinned the range ended inside its period"
    );
    assert_eq!(
        range_of(leaf.client(), leaf.pinning, class).await,
        (2, true)
    );
    leaf.h.teardown().await;
}

/// Sends one plain task run of class `class` and returns its id.
async fn send_plain_task(fx: &TaskSendFixture, class: i16) -> Uuid {
    let item = TaskSendItem::new("plain_task", class, br#"{"n":1}"#.to_vec());
    let prepared = prepare_task_send(&item, &PrepareSendConfig::default()).expect("prepare");
    match send_task(
        &fx.core,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &prepared,
        SendMode::Fresh,
    )
    .await
    .expect("send a task")
    .item
    {
        SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
        other => panic!("expected Sent, got {other:?}"),
    }
}

/// The rows of the plain task runs `ids` over the six task fact tables.
pub(super) async fn plain_rows_of(client: &Client, ids: &[Uuid]) -> i64 {
    let mut total = 0_i64;
    for spec in TASK_FACT_TABLES {
        let sql = format!(
            "SELECT count(*) FROM perennial.{} WHERE {} = ANY($1)",
            spec.table_name, spec.id_column
        );
        let count: i64 = client
            .query_one(&sql, &[&ids.to_vec()])
            .await
            .expect("count the rows of plain task runs")
            .get(0);
        total += count;
    }
    total
}

/// The ended plain task runs of a pinned task-family leaf go with every row
/// of the six task fact tables; a task run that still waits keeps the leaf
/// pinned and stays; one that ended inside its period stays.
#[tokio::test]
async fn plain_task_runs_of_a_pinned_leaf_purge_and_the_waiting_one_stays() {
    let fx = TaskSendFixture::new().await;
    let class = fx.period_14d_class;
    let mut ended = Vec::new();
    for _ in 0..3 {
        let id = send_plain_task(&fx, class).await;
        fx.end_task_run_completed(id, class).await;
        ended.push(id);
    }
    let waiting = send_plain_task(&fx, class).await;
    let fresh = send_plain_task(&fx, class).await;
    fx.advance_clock(Duration::from_secs(
        u64::try_from(PAST_PERIOD_DAYS * DAY_SECONDS).expect("positive"),
    ))
    .await;
    fx.end_task_run_completed(fresh, class).await;

    let client = crate::test_support::connect(fx.pool.url()).await;
    assert!(plain_rows_of(&client, &ended).await >= 6);
    let kept_rows = plain_rows_of(&client, &[waiting, fresh]).await;

    let outcomes = purge_until_idle(&fx.core, &PurgeOptions::default()).await;
    let counts = purged_counts(&outcomes);
    assert_eq!(counts.plain_task_runs, 3, "{outcomes:?}");
    assert_eq!(plain_rows_of(&client, &ended).await, 0);
    assert_eq!(plain_rows_of(&client, &[waiting, fresh]).await, kept_rows);
    let (state, purged) = range_of(&client, waiting, class).await;
    assert_eq!((state, purged), (5, true));
    assert_eq!(valid_purge_indexes(&client, class).await, 1);
}

/// A drain-release row goes with its run when the retention purge deletes that run.
#[tokio::test]
async fn a_drain_release_row_goes_with_its_run() {
    let fx = TaskSendFixture::new().await;
    let class = fx.period_14d_class;
    let id = send_plain_task(&fx, class).await;
    let generation: i64 = sql::query_scalar(
        "UPDATE perennial.perennial_attempt_queue \
         SET state = 3, worker_id = $2, \
             claim_generation = nextval('perennial.perennial_claim_generation'), \
             claimed_at = perennial.perennial_now(), begun_at = perennial.perennial_now(), \
             lease_until = perennial.perennial_now() + interval '60 seconds', claims = 1 \
         WHERE task_run_id = $1 RETURNING claim_generation",
    )
    .bind(id)
    .bind(fx.ids.worker_id)
    .fetch_one(&fx.pool)
    .await
    .expect("begin the attempt");
    assert_eq!(
        release_begun_attempt(
            &fx.core,
            StatementLog::Off,
            id,
            fx.ids.worker_id,
            generation,
            NoticeDrain::LeaveInOutbox,
        )
        .await
        .expect("release the begun attempt"),
        ReleaseBegunAttemptOutcome::Released
    );
    let before: i64 = sql::query_scalar(
        "SELECT count(*) FROM perennial.perennial_attempt_drain_releases WHERE task_run_id = $1",
    )
    .bind(id)
    .fetch_one(&fx.pool)
    .await
    .expect("count the release rows");
    assert_eq!(before, 1);
    fx.end_task_run_completed(id, class).await;
    fx.advance_clock(Duration::from_secs(
        u64::try_from(PAST_PERIOD_DAYS * DAY_SECONDS).expect("positive"),
    ))
    .await;
    let _outcomes = purge_until_idle(&fx.core, &PurgeOptions::default()).await;
    let after: i64 = sql::query_scalar(
        "SELECT count(*) FROM perennial.perennial_attempt_drain_releases WHERE task_run_id = $1",
    )
    .bind(id)
    .fetch_one(&fx.pool)
    .await
    .expect("count the release rows after the purge");
    let runs: i64 =
        sql::query_scalar("SELECT count(*) FROM perennial.perennial_task_runs WHERE id = $1")
            .bind(id)
            .fetch_one(&fx.pool)
            .await
            .expect("count the run");
    assert_eq!((after, runs), (0, 0));
}

/// A workflow tree keeps its range open until every run of it ended: a parent
/// that ended (cancelled by an operator) while the child that it released is
/// open leaves the range open, and the close pass closes it only after the
/// child ended.
#[tokio::test]
async fn workflow_tree_pins_range_until_all_ended() {
    let h = harness().await;
    let pool = session_core_pool_for_test_url(h.db.url(), 4);
    let root = h.start_graph(KEEP, 1, br#"{}"#).await;
    let report = h.drive_until_quiescent(None, 80).await;
    assert_eq!(report.running_attempts.len(), 1, "the kept child runs");
    h.command_applies(
        root,
        WorkflowRunCommandAction::Cancel {
            running_steps: EndingTaskPolicy::IncludeRunning,
        },
    )
    .await;
    let _ = h.drive_until_quiescent(None, 80).await;
    let parent = h.read_run(root, None).await;
    assert_eq!(
        parent.run.state,
        WorkflowRunState::Cancelled,
        "{:?}",
        parent.run
    );
    move_clock_past_the_day(&h).await;

    let held = close_eligible_ranges(&pool, StatementLog::Off, &CloseOptions::default())
        .await
        .expect("a close pass");
    assert!(held.live_blocked_count() >= 1, "{held:?}");
    assert_eq!(
        range_of(h.db.client(), root, h.workflow_class_id).await,
        (1, false)
    );

    for running in &report.running_attempts {
        h.finish_running_attempt(running, TaskHandlerOutcome::ok_json(&json!(1)), None)
            .await;
    }
    let _ = h.drive_until_quiescent(None, 40).await;
    let closed = close_eligible_ranges(&pool, StatementLog::Off, &CloseOptions::default())
        .await
        .expect("a close pass");
    assert!(closed.closed_count() >= 1, "{closed:?}");
    assert_eq!(
        range_of(h.db.client(), root, h.workflow_class_id).await,
        (2, false)
    );
    h.teardown().await;
}

/// A run that ends while a command that nobody read is in its inbox: the end
/// deletes the row.
async fn the_end_of_a_run_deletes_its_unread_inbox_row(leaf: &PinnedLeaf) {
    let client = leaf.client();
    let unread = leaf.start_in_the_current_range().await;
    client
        .execute(
            "INSERT INTO perennial.perennial_workflow_run_inbox \
             (workflow_run_id, seq, other_run_id, signal_seq, step_seq, kind, outcome_kind, \
              command, fact_kind, ending_task_policy) \
             VALUES ($1, nextval('perennial.perennial_workflow_run_inbox_seq'), NULL, NULL, NULL, \
                     4, NULL, 1, NULL, NULL)",
            &[&unread],
        )
        .await
        .expect("write an unread inbox row");
    let end_status: String = client
        .query_one(
            "SELECT write_status FROM perennial.perennial_end_workflow_run($1, $2, 7::smallint)",
            &[&unread, &leaf.h.workflow_class_id],
        )
        .await
        .expect("end the run")
        .get(0);
    assert_eq!(end_status, "ENDED");
    let inbox_rows: i64 = client
        .query_one(
            "SELECT count(*) FROM perennial.perennial_workflow_run_inbox WHERE workflow_run_id = $1",
            &[&unread],
        )
        .await
        .expect("count the inbox rows of the ended run")
        .get(0);
    assert_eq!(inbox_rows, 0, "the end leaves no inbox row");
}

/// The side tables that name runs (queues, inbox, waits, limits, change
/// waiters and notices, idempotency keys) hold no row of a tree that
/// ended: the purge's own check names them, and the end of a run leaves none.
#[tokio::test]
async fn the_side_tables_hold_no_row_of_an_ended_tree() {
    const NAMING_TABLES: [(&str, &str); 12] = [
        ("perennial_wake_up_queue", "workflow_run_id"),
        ("perennial_attempt_queue", "task_run_id"),
        ("perennial_workflow_run_inbox", "workflow_run_id"),
        ("perennial_workflow_run_open_waits", "workflow_run_id"),
        ("perennial_workflow_run_ready_steps", "workflow_run_id"),
        ("perennial_workflow_run_wait_answers", "workflow_run_id"),
        ("perennial_workflow_run_quarantines", "workflow_run_id"),
        ("perennial_run_limit_places", "holder_id"),
        ("perennial_run_limit_waiters", "subject_id"),
        ("perennial_run_change_waiters", "target_id"),
        ("perennial_run_change_waiters", "waiter_run_id"),
        ("perennial_run_change_notices", "target_id"),
    ];
    let leaf = PinnedLeaf::new(2).await;
    let client = leaf.client();
    for root in &leaf.ended {
        let members = members_of(client, *root).await;
        let mut ids = members.workflow_runs.clone();
        ids.extend(members.task_runs.iter().copied());
        for (table, column) in NAMING_TABLES {
            let sql = format!("SELECT count(*) FROM perennial.{table} WHERE {column} = ANY($1)");
            let count: i64 = client
                .query_one(&sql, &[&ids])
                .await
                .expect("count the rows that name an ended tree")
                .get(0);
            assert_eq!(count, 0, "{table}.{column} names a run of an ended tree");
        }
        let open_keys: i64 = client
            .query_one(
                "SELECT count(*) FROM perennial.perennial_idempotency_keys \
                 WHERE subject_id = ANY($1) AND state = 1",
                &[&ids],
            )
            .await
            .expect("count the open keys")
            .get(0);
        assert_eq!(open_keys, 0);
    }
    the_end_of_a_run_deletes_its_unread_inbox_row(&leaf).await;
    leaf.h.teardown().await;
}
