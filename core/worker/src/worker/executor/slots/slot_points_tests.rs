//! The points of the slots of a worker on scripted children: a child that
//! sends its ready frame is counted as started once; a slot that replaces
//! its child counts the replacement once, with its reason.

use std::num::NonZeroU64;
use std::sync::Arc;
use std::time::Duration;

use super::scripted::{
    act_on_runs, answer_of, answer_runs, async_work, boot, cancel_fired, claimed_at, fail_boot,
    idle_child, isolated_config, isolated_init, layout, loop_blocked, read_frame, reported,
    result_frame, run_ref, send, serving, shared_async_init, shared_cancelled, shared_config,
    shared_thread_init, shell, short_of_descriptors, start_shared, start_shared_with_live,
    submit_isolated, submit_shared, task, thread_work, ticket, tickets, until, Shown,
    SPAWNER_STOP_WAIT, STATE_WAIT,
};
use super::*;
use crate::worker::cancel_router::{AttemptFenceKey, LiveDispatches, StopCause, StopRouting};
use crate::worker::executor::protocol::{CancelledBody, LoopCulprit, CORE_STOPPED_EXIT_CODE};
use crate::worker::executor::supervisor::Spawner;
use crate::worker_test_support::telemetry::WatchedTelemetry;
use perennial_core_model::events::LostClaimEnd;
use perennial_core_model::model_test_support::test_dir::TestDir;
use perennial_core_telemetry::telemetry::catalog::MetricId;
use perennial_core_telemetry::telemetry::registry::SampleValue;

/// An isolated pool of one slot on a board that tells `watched`.
fn watched_pool(
    spawner: &Spawner,
    watched: &WatchedTelemetry,
    script: &str,
) -> (IsolatedPool, Arc<PoolBoard>) {
    watched_isolated(spawner, watched, isolated_config(shell(script)))
}

/// An isolated pool of one slot with `config`, on a board that tells
/// `watched`.
fn watched_isolated(
    spawner: &Spawner,
    watched: &WatchedTelemetry,
    config: IsolatedPoolConfig,
) -> (IsolatedPool, Arc<PoolBoard>) {
    let board = Arc::new(PoolBoard::new(layout(1, 0, 0)).with_telemetry(watched.telemetry.clone()));
    let pool = IsolatedPool::start(
        config,
        Arc::clone(&board),
        spawner.handle(),
        LiveDispatches::default(),
    );
    (pool, board)
}

/// The `perennial.worker.children.replaced` series of `watched`: the kind and
/// reason texts, and the count of each.
fn replacements(watched: &WatchedTelemetry) -> Vec<(Vec<String>, u64)> {
    counts(watched, MetricId::ChildrenReplaced)
}

fn series_key(kind: &str, reason: &str) -> Vec<String> {
    vec![kind.to_owned(), reason.to_owned()]
}

/// Stop `pool`, then check that the stop counted no replacement beyond
/// `replaced`.
async fn stop_without_replacement(
    pool: IsolatedPool,
    spawner: Spawner,
    watched: &WatchedTelemetry,
    replaced: Vec<(Vec<String>, u64)>,
) {
    let _report = pool.stop(Duration::from_secs(5)).await;
    assert_eq!(
        replacements(watched),
        replaced,
        "the stop of the pool replaced a child"
    );
    let _stopped = spawner.stop(SPAWNER_STOP_WAIT);
}

/// Wait until `watched` counts a replacement, within [`STATE_WAIT`].
async fn replacement_counted(watched: &WatchedTelemetry) {
    until("a replacement is counted", STATE_WAIT, &[], || {
        !replacements(watched).is_empty()
    })
    .await;
}

/// The count of each series of a histogram or a counter that counted
/// something.
fn counts(watched: &WatchedTelemetry, metric: MetricId) -> Vec<(Vec<String>, u64)> {
    watched
        .counted_series(metric)
        .into_iter()
        .map(|(labels, value)| match value {
            SampleValue::Histogram { buckets, .. } => (labels, buckets.iter().sum()),
            SampleValue::Counter(count) => (labels, count),
            other => panic!("no gauge here, not {other:?}"),
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_child_that_sends_its_ready_frame_is_started_once() {
    let watched = WatchedTelemetry::new();
    let script = format!("{}{}exit 3", boot(&isolated_init()), read_frame());
    let spawner = Spawner::start().unwrap();
    let (pool, board) = watched_pool(&spawner, &watched, &script);

    let pid = serving(&board, 0).await;

    until("the started child is counted", STATE_WAIT, &[], || {
        !counts(&watched, MetricId::ChildrenStarted).is_empty()
    })
    .await;
    let _pid = pid;
    let isolated = vec!["ISOLATED".to_owned()];
    assert_eq!(
        counts(&watched, MetricId::ChildrenStarted),
        vec![(isolated.clone(), 1)]
    );
    assert_eq!(
        counts(&watched, MetricId::ChildBootDuration),
        vec![(isolated, 1)]
    );
    let _report = pool.stop(Duration::from_secs(5)).await;
    let _stopped = spawner.stop(SPAWNER_STOP_WAIT);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_slot_that_booted_after_a_shortage_counts_one_started_child() {
    let watched = WatchedTelemetry::new();
    let dir = TestDir::new();
    let init = isolated_init();
    let script = format!(
        "{}case $n in 1) {};; *) {}{}exit 3;; esac",
        ticket(&dir),
        fail_boot(&init, &short_of_descriptors()),
        boot(&init),
        read_frame(),
    );
    let spawner = Spawner::start().unwrap();
    let (pool, board) = watched_pool(&spawner, &watched, &script);

    let _pid = serving(&board, 0).await;

    until("the started child is counted", STATE_WAIT, &[], || {
        !counts(&watched, MetricId::ChildrenStarted).is_empty()
    })
    .await;
    assert_eq!(
        counts(&watched, MetricId::ChildrenStarted),
        vec![(vec!["ISOLATED".to_owned()], 1)]
    );
    let _report = pool.stop(Duration::from_secs(5)).await;
    let _stopped = spawner.stop(SPAWNER_STOP_WAIT);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn with_telemetry_off_a_boot_tells_nothing() {
    let mut watched = WatchedTelemetry::new();
    let script = format!("{}{}exit 3", boot(&isolated_init()), read_frame());
    let spawner = Spawner::start().unwrap();
    let board = Arc::new(PoolBoard::new(layout(1, 0, 0)));
    let pool = IsolatedPool::start(
        isolated_config(shell(&script)),
        Arc::clone(&board),
        spawner.handle(),
        LiveDispatches::default(),
    );

    let _pid = serving(&board, 0).await;

    assert!(watched.events().is_empty());
    assert!(watched.counted_series(MetricId::ChildrenStarted).is_empty());
    let _report = pool.stop(Duration::from_secs(5)).await;
    let _stopped = spawner.stop(SPAWNER_STOP_WAIT);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_child_at_its_task_limit_is_replaced_once_for_its_task_count() {
    let watched = WatchedTelemetry::new();
    let dir = TestDir::new();
    let first = task(1, ExecutionMode::Isolated);
    let init = isolated_init();
    let script = format!(
        "{}case $n in 1) {}{};; *) {};; esac",
        ticket(&dir),
        boot(&init),
        answer_runs(&[(&first, vec![result_frame(&first, 1)])], 1),
        idle_child(&init),
    );
    let spawner = Spawner::start().unwrap();
    let config = IsolatedPoolConfig {
        tasks_per_child: TaskLimit::After(NonZeroU64::MIN),
        ..isolated_config(shell(&script))
    };
    let (pool, _board) = watched_isolated(&spawner, &watched, config);

    let answer = answer_of(submit_isolated(&pool, &first, IsolatedDeadline::NoDeadline)).await;
    replacement_counted(&watched).await;

    assert_eq!(answer, reported(1));
    assert_eq!(
        replacements(&watched),
        vec![(series_key("ISOLATED", "task_count"), 1)]
    );
    let replaced = replacements(&watched);
    stop_without_replacement(pool, spawner, &watched, replaced).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_child_that_dies_while_it_waits_is_replaced_once_as_died() {
    let watched = WatchedTelemetry::new();
    let dir = TestDir::new();
    let init = isolated_init();
    let script = format!(
        "{}case $n in 1) {}exit 3;; *) {};; esac",
        ticket(&dir),
        boot(&init),
        idle_child(&init),
    );
    let spawner = Spawner::start().unwrap();
    let (pool, _board) = watched_pool(&spawner, &watched, &script);

    replacement_counted(&watched).await;

    assert_eq!(
        replacements(&watched),
        vec![(series_key("ISOLATED", "child_died"), 1)]
    );
    let replaced = replacements(&watched);
    stop_without_replacement(pool, spawner, &watched, replaced).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_child_that_ends_with_the_core_stopped_code_is_replaced_once_as_core_stopped() {
    let watched = WatchedTelemetry::new();
    let dir = TestDir::new();
    let init = isolated_init();
    let script = format!(
        "{}case $n in 1) {}exit {CORE_STOPPED_EXIT_CODE};; *) {};; esac",
        ticket(&dir),
        boot(&init),
        idle_child(&init),
    );
    let spawner = Spawner::start().unwrap();
    let (pool, _board) = watched_pool(&spawner, &watched, &script);

    replacement_counted(&watched).await;

    assert_eq!(
        replacements(&watched),
        vec![(series_key("ISOLATED", "core_stopped"), 1)]
    );
    let replaced = replacements(&watched);
    stop_without_replacement(pool, spawner, &watched, replaced).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shared_child_killed_for_a_blocked_loop_is_replaced_once_as_loop_blocked() {
    let watched = WatchedTelemetry::new();
    let culprit = task(1, ExecutionMode::SharedAsync);
    let init = shared_async_init(1);
    let blocked = send(&[loop_blocked(LoopCulprit::Run(run_ref(&culprit, 1)))]);
    let script = format!("{}{}", boot(&init), act_on_runs(&[(&culprit, blocked)], 1));
    let spawner = Spawner::start().unwrap();
    let board = Arc::new(PoolBoard::new(layout(0, 1, 0)).with_telemetry(watched.telemetry.clone()));
    let pool = start_shared(&spawner, &board, shared_config(shell(&script), init));

    let answer = answer_of(submit_shared(
        &pool,
        &culprit,
        async_work(60_000_000, 1_000_000),
    ))
    .await;
    replacement_counted(&watched).await;

    assert!(matches!(answer, AttemptEnd::LostWithChild(_)), "{answer:?}");
    assert_eq!(
        replacements(&watched),
        vec![(series_key("SHARED_ASYNC", "loop_blocked"), 1)]
    );
    let replaced = replacements(&watched);
    let _report = pool.stop(Duration::from_secs(5)).await;
    assert_eq!(replacements(&watched), replaced);
    let _stopped = spawner.stop(SPAWNER_STOP_WAIT);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn with_telemetry_off_a_replacement_tells_nothing() {
    let mut watched = WatchedTelemetry::new();
    let dir = TestDir::new();
    let init = isolated_init();
    let script = format!(
        "{}case $n in 1) {}exit 3;; *) {};; esac",
        ticket(&dir),
        boot(&init),
        idle_child(&init),
    );
    let spawner = Spawner::start().unwrap();
    let board = Arc::new(PoolBoard::new(layout(1, 0, 0)));
    let pool = IsolatedPool::start(
        isolated_config(shell(&script)),
        Arc::clone(&board),
        spawner.handle(),
        LiveDispatches::default(),
    );

    until(
        "a second child booted",
        STATE_WAIT,
        &[Shown::Board(&board), Shown::Tickets(&dir)],
        || tickets(&dir) >= 2,
    )
    .await;
    let _pid = serving(&board, 0).await;

    assert!(watched.events().is_empty());
    assert!(watched
        .counted_series(MetricId::ChildrenReplaced)
        .is_empty());
    let _report = pool.stop(Duration::from_secs(5)).await;
    let _stopped = spawner.stop(SPAWNER_STOP_WAIT);
}

/// The cause of the stops of the lost-claim tests below.
const LOST: StopCause = StopCause::ClaimLost;

/// Wait until `live` holds a dispatch of `task`, then route the stop of
/// its lost claim, as the cancel router does.
async fn route_lost_claim(live: &LiveDispatches, task: &ClaimedTask) {
    until("the run of the task is held", STATE_WAIT, &[], || {
        live.held_task_ids().contains(&task.task_id)
    })
    .await;
    assert!(matches!(
        live.request_stop(
            AttemptFenceKey::new(task.task_id, task.claim_generation),
            LOST
        ),
        StopRouting::Routed
    ));
}

/// The child step of a run that reads the stop of its lost claim, then
/// does `after_stop`; any other frame ends the child with exit code 3.
fn on_lost_claim(after_stop: &str) -> String {
    format!(
        "{}case $meta in *cancel_run*claim_lost*) {after_stop};; *) exit 3;; esac; ",
        read_frame()
    )
}

/// An isolated run with no grace whose body ignores the stop of its lost
/// claim: its child is killed at once, and replaced once for the lost
/// claim (`claim_lost`), in the event and in the metric.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_isolated_child_killed_for_a_lost_claim_is_replaced_once_as_claim_lost() {
    let watched = WatchedTelemetry::new();
    let dir = TestDir::new();
    let first = task(1, ExecutionMode::Isolated);
    let init = isolated_init();
    let script = format!(
        "{}case $n in 1) {}{};; *) {};; esac",
        ticket(&dir),
        boot(&init),
        act_on_runs(&[(&first, on_lost_claim("sleep 60"))], 1),
        idle_child(&init),
    );
    let spawner = Spawner::start().unwrap();
    let live = LiveDispatches::default();
    let board = Arc::new(PoolBoard::new(layout(1, 0, 0)).with_telemetry(watched.telemetry.clone()));
    let pool = IsolatedPool::start(
        isolated_config(shell(&script)),
        Arc::clone(&board),
        spawner.handle(),
        live.clone(),
    );

    let receiver = submit_isolated(&pool, &first, IsolatedDeadline::NoDeadline);
    route_lost_claim(&live, &first).await;
    let answer = answer_of(receiver).await;
    replacement_counted(&watched).await;

    assert_eq!(answer, AttemptEnd::ClaimLost(LostClaimEnd::ChildKilled));
    assert_eq!(
        replacements(&watched),
        vec![(series_key("ISOLATED", "claim_lost"), 1)]
    );
    let replaced = replacements(&watched);
    stop_without_replacement(pool, spawner, &watched, replaced).await;
}

/// A thread child whose run gets the stop of its lost claim closes (a
/// thread cannot be stopped); once the run ended, the child retires and is
/// replaced once for the lost claim (`claim_lost`), not as at a deadline.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_thread_child_closed_for_a_lost_claim_is_replaced_once_as_claim_lost() {
    let watched = WatchedTelemetry::new();
    let dir = TestDir::new();
    let first = task(1, ExecutionMode::SharedThread);
    let run = run_ref(&first, 1);
    let init = shared_thread_init(1);
    let stopped = on_lost_claim(&send(&[
        cancel_fired(run),
        shared_cancelled(run, CancelledBody::Ran),
    ]));
    let script = format!(
        "{}case $n in 1) {}{};; *) {};; esac",
        ticket(&dir),
        boot(&init),
        act_on_runs(&[(&first, stopped)], 1),
        idle_child(&init),
    );
    let spawner = Spawner::start().unwrap();
    let live = LiveDispatches::default();
    let board = Arc::new(PoolBoard::new(layout(0, 0, 1)).with_telemetry(watched.telemetry.clone()));
    let pool = start_shared_with_live(
        &spawner,
        &board,
        shared_config(shell(&script), init),
        live.clone(),
    );

    let receiver = submit_shared(&pool, &first, thread_work(60_000_000));
    route_lost_claim(&live, &first).await;
    let answer = answer_of(receiver).await;
    replacement_counted(&watched).await;

    assert!(matches!(answer, AttemptEnd::ClaimLost(_)), "{answer:?}");
    assert_eq!(
        replacements(&watched),
        vec![(series_key("SHARED_THREAD", "claim_lost"), 1)]
    );
    let replaced = replacements(&watched);
    let _report = pool.stop(Duration::from_secs(5)).await;
    assert_eq!(replacements(&watched), replaced);
    let _stopped = spawner.stop(SPAWNER_STOP_WAIT);
}
