//! Live PostgreSQL tests of concurrent wake-up begins in one claim pass:
//! stop while begins are open, a cut begin that leaves the rest for reconcile,
//! a small pool that keeps one begin at a time, and exact round-trip counts.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::HashSet;
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::sync::mpsc;
use tokio_postgres::Client;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::wake_up_begins::wake_up_begin_places;
use super::{
    run_wake_up_claim_and_begin_pass, ClaimPassEnd, PreparedBegunWakeUp,
    RegisteredWorkflowVersions, WakeUpClaimPassOutcome,
};
use perennial_core_db::db::{CheckoutClass, CorePool};
use perennial_core_durable::durable::wake_up::{
    release_unheld_wake_ups, ReleasedUnheldWakeUps, ReleasesEnd,
};
use perennial_core_durable::durable_test_support::graph_harness::{
    GraphTestHarness, HarnessConfig, WorkflowSpecConfig,
};
use perennial_core_model::core::config::bounded::ClaimLimit;
use perennial_core_model::core::declarations::WorkflowForm;
use perennial_core_model::core::defaults::LOCK_NS_WORKFLOW_RUN;
use perennial_core_store::broker::claims::ClaimWakeUpsRequest;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::pools::worker_core_pool_for_test_url;
use perennial_core_store::broker::round_trip_ceilings::{WAKE_UP_BEGIN, WAKE_UP_CLAIM};
use perennial_core_store::broker::terminalization::LostWorkCause;
use perennial_core_store::test_support::fault_proxy::{TaskFaultProxy, WireFaultRule};
use perennial_core_store::test_support::registries::registration_of;
use perennial_core_store::test_support::round_trip_ceilings::counted;

const WORKFLOW: &str = "dur.concurrent_begins";

const OBSERVE_BOUND: Duration = Duration::from_secs(5);
const POLL_INTERVAL: Duration = Duration::from_millis(5);
/// Time to sample a small pool while one begin waits on its 1 s lock.
const SERIAL_SAMPLE_WINDOW: Duration = Duration::from_millis(250);
const SERIAL_SAMPLE_STEP: Duration = Duration::from_millis(25);
/// Margin after the proxy drops a socket so the client sees the reset before
/// the held lock on the sibling open begin is released.
const RESET_SETTLE: Duration = Duration::from_millis(100);

async fn harness() -> GraphTestHarness {
    let spec = WorkflowSpecConfig {
        form: WorkflowForm::DurableFunction,
        ..WorkflowSpecConfig::graph(WORKFLOW)
    };
    GraphTestHarness::new(HarnessConfig::default().with_workflow(spec)).await
}

/// Starts `count` runs ordered strictly from index 0 to `count - 1` by `due_at`.
async fn start_ordered_runs(h: &GraphTestHarness, client: &Client, count: usize) -> Vec<Uuid> {
    let mut runs = Vec::with_capacity(count);
    for index in 0..count {
        let run = h.start_graph(WORKFLOW, 1, b"{}").await;
        let minutes_back = i32::try_from(count - index).expect("small test count");
        let updated = client
            .execute(
                "UPDATE perennial.perennial_wake_up_queue \
                 SET due_at = perennial.perennial_now() - make_interval(mins => $2) \
                 WHERE workflow_run_id = $1",
                &[&run, &minutes_back],
            )
            .await
            .expect("order run due_at");
        assert_eq!(updated, 1);
        runs.push(run);
    }
    runs
}

async fn lock_runs(holder: &Client, runs: &[Uuid]) {
    holder.batch_execute("BEGIN").await.expect("begin");
    for &run in runs {
        let _held = holder
            .execute(
                "SELECT pg_advisory_xact_lock($1, perennial.perennial_workflow_run_lock_key($2))",
                &[&LOCK_NS_WORKFLOW_RUN, &run],
            )
            .await
            .expect("hold workflow run advisory lock");
    }
}

async fn warm_batch_connections(pool: &CorePool, count: usize) {
    let deadline = pool.worker_parent_work_deadline();
    let mut held = Vec::with_capacity(count);
    for _ in 0..count {
        held.push(
            pool.checkout_before(CheckoutClass::Batch, deadline)
                .await
                .expect("warm batch connection"),
        );
    }
    drop(held);
}

async fn locked_begin_count(observer: &Client) -> i64 {
    observer
        .query_one(
            "SELECT count(*) FROM pg_stat_activity \
             WHERE datname = current_database() \
               AND pid <> pg_backend_pid() \
               AND wait_event_type = 'Lock' \
               AND position('perennial_begin_wake_up' IN query) > 0",
            &[],
        )
        .await
        .expect("count locked begin sessions")
        .get(0)
}

async fn active_begin_count(observer: &Client) -> i64 {
    observer
        .query_one(
            "SELECT count(*) FROM pg_stat_activity \
             WHERE datname = current_database() \
               AND pid <> pg_backend_pid() \
               AND state = 'active' \
               AND position('perennial_begin_wake_up' IN query) > 0",
            &[],
        )
        .await
        .expect("count active begin sessions")
        .get(0)
}

async fn wait_for_locked_begins(observer: &Client, expected: i64) {
    let deadline = Instant::now() + OBSERVE_BOUND;
    while Instant::now() < deadline {
        if locked_begin_count(observer).await >= expected {
            return;
        }
        tokio::time::sleep(POLL_INTERVAL).await;
    }
    panic!(
        "expected {expected} locked begin session(s) in pg_stat_activity; saw {}",
        locked_begin_count(observer).await
    );
}

async fn wake_up_state_of(client: &Client, run: Uuid) -> i16 {
    client
        .query_one(
            "SELECT wake_up_state FROM perennial.perennial_workflow_runs WHERE id = $1",
            &[&run],
        )
        .await
        .expect("read wake_up_state")
        .get(0)
}

async fn queue_state_of(client: &Client, run: Uuid) -> i16 {
    client
        .query_one(
            "SELECT state FROM perennial.perennial_wake_up_queue WHERE workflow_run_id = $1",
            &[&run],
        )
        .await
        .expect("read wake-up queue state")
        .get(0)
}

fn collect_received(rx: &mut mpsc::UnboundedReceiver<PreparedBegunWakeUp>) -> Vec<Uuid> {
    let mut ids = Vec::new();
    while let Ok(wake_up) = rx.try_recv() {
        ids.push(wake_up.workflow_run_id);
    }
    ids
}

/// The wire bytes in `Bind` of `perennial_begin_wake_up` for `(run, class_id)`:
/// parameter `$1` (16-byte UUID), parameter `$2` (2-byte class id), and the
/// 4-byte length prefix of parameter `$3` (`worker_id`).
fn begin_bind_needle(run: Uuid, class_id: i16) -> &'static [u8] {
    let mut bytes = Vec::with_capacity(26);
    bytes.extend_from_slice(run.as_bytes());
    bytes.extend_from_slice(&2_i32.to_be_bytes());
    bytes.extend_from_slice(&class_id.to_be_bytes());
    bytes.extend_from_slice(&4_i32.to_be_bytes());
    Box::leak(bytes.into_boxed_slice())
}

fn spawn_pass(
    pool: Arc<CorePool>,
    request: ClaimWakeUpsRequest,
    stop: CancellationToken,
) -> (
    tokio::task::JoinHandle<
        Result<WakeUpClaimPassOutcome, perennial_core_store::broker::error::BrokerError>,
    >,
    mpsc::UnboundedReceiver<PreparedBegunWakeUp>,
) {
    let (tx, rx) = mpsc::unbounded_channel();
    let handle = tokio::spawn(async move {
        run_wake_up_claim_and_begin_pass(
            &pool,
            StatementLog::Off,
            &request,
            &RegisteredWorkflowVersions::default(),
            None,
            &stop,
            move |wake_up| {
                let _sent = tx.send(wake_up);
            },
        )
        .await
    });
    (handle, rx)
}

/// Stop arrives while two begins are open in PostgreSQL and two further claims
/// have not been sent yet (worker pool of 6 gives 2 begin places). The open
/// begins are awaited and handed over; the unsent two go into `unbegun` and are
/// never sent; each of the four claims is in exactly one list.
#[tokio::test]
async fn stop_with_two_begins_open_and_two_not_sent_places_each_claim_in_one_list() {
    let h = harness().await;
    let observer = h.db.connect().await;
    let holder = h.db.connect().await;
    let runs = start_ordered_runs(&h, &observer, 4).await;
    lock_runs(&holder, &runs[0..2]).await;

    let pool = Arc::new(worker_core_pool_for_test_url(h.db.url(), 6));
    assert_eq!(wake_up_begin_places(pool.sizing()), 2);
    warm_batch_connections(&pool, 2).await;
    let request = ClaimWakeUpsRequest {
        registration: registration_of(&pool, h.ids.worker_id).await,
        routes: h.all_wake_up_routes(),
        limit: ClaimLimit::from_constant(16),
        runs_held_by_worker: Vec::new(),
    };
    let stop = CancellationToken::new();
    let (pass_task, mut rx) = spawn_pass(Arc::clone(&pool), request, stop.clone());

    wait_for_locked_begins(&observer, 2).await;
    stop.cancel();
    holder.batch_execute("ROLLBACK").await.expect("unlock runs");

    let outcome = pass_task
        .await
        .expect("pass task joins")
        .expect("pass succeeds");
    let begun: HashSet<Uuid> = collect_received(&mut rx).into_iter().collect();
    let unbegun: HashSet<Uuid> = outcome
        .unbegun
        .iter()
        .map(|entry| entry.workflow_run_id)
        .collect();
    assert_eq!(outcome.begun_count, 2);
    assert_eq!(begun, HashSet::from([runs[0], runs[1]]));
    assert_eq!(unbegun, HashSet::from([runs[2], runs[3]]));
    assert!(begun.is_disjoint(&unbegun));
    assert!(outcome.behind_a_lock.is_empty() && outcome.confirmations.is_empty());
    assert!(outcome.refused.is_empty() && !outcome.left_claimed());
    assert_eq!(outcome.end, ClaimPassEnd::CutAtStop);
    assert_eq!(outcome.reconciled_without_dispatch, 0);
    for &run in &runs[0..2] {
        assert_eq!(wake_up_state_of(&observer, run).await, 2, "open begin ran");
    }
    for &run in &runs[2..4] {
        assert_eq!(wake_up_state_of(&observer, run).await, 1, "not sent");
        assert_eq!(queue_state_of(&observer, run).await, 2, "still claimed");
    }
    pool.close();
    h.teardown().await;
}

/// A worker pool of 5 leaves 1 place for wake-up begins: while the first run's
/// begin waits on a lock, the second (free) run does not open a second begin.
#[tokio::test]
async fn a_pool_of_five_never_opens_two_begins_at_once() {
    let h = harness().await;
    let observer = h.db.connect().await;
    let holder = h.db.connect().await;
    let runs = start_ordered_runs(&h, &observer, 2).await;
    let (locked, free) = (runs[0], runs[1]);
    lock_runs(&holder, &[locked]).await;

    let pool = Arc::new(worker_core_pool_for_test_url(h.db.url(), 5));
    assert_eq!(wake_up_begin_places(pool.sizing()), 1);
    warm_batch_connections(&pool, 2).await;
    let request = ClaimWakeUpsRequest {
        registration: registration_of(&pool, h.ids.worker_id).await,
        routes: h.all_wake_up_routes(),
        limit: ClaimLimit::from_constant(16),
        runs_held_by_worker: Vec::new(),
    };
    let (pass_task, mut rx) = spawn_pass(Arc::clone(&pool), request, CancellationToken::new());

    wait_for_locked_begins(&observer, 1).await;
    let sample_until = Instant::now() + SERIAL_SAMPLE_WINDOW;
    while Instant::now() < sample_until {
        let active = active_begin_count(&observer).await;
        assert!(active <= 1, "saw {active} open begins on a pool of 5");
        assert!(
            rx.try_recv().is_err(),
            "second begin ran before first ended"
        );
        tokio::time::sleep(SERIAL_SAMPLE_STEP).await;
    }
    assert_eq!(wake_up_state_of(&observer, free).await, 1);

    holder.batch_execute("ROLLBACK").await.expect("unlock run");
    let outcome = pass_task
        .await
        .expect("pass task joins")
        .expect("pass succeeds");
    assert_eq!(outcome.begun_count, 2);
    assert_eq!(collect_received(&mut rx), vec![locked, free]);
    pool.close();
    h.teardown().await;
}

async fn wait_for_cut_and_locked_begin(proxy: &TaskFaultProxy, observer: &Client) {
    wait_for_locked_begins(observer, 1).await;
    let fault_deadline = Instant::now() + OBSERVE_BOUND;
    while proxy.intercepted_before_commits() == 0 {
        assert!(Instant::now() < fault_deadline, "proxy cut did not fire");
        tokio::time::sleep(POLL_INTERVAL).await;
    }
    tokio::time::sleep(RESET_SETTLE).await;
}

/// The proxy cuts one of two open begins (pool of 6 -> 2 places, 4 runs): no
/// third or fourth begin is sent, the sibling open begin is awaited and handed
/// over, `left_claimed` is set, and reconcile releases the cut and unsent runs.
#[tokio::test]
async fn a_cut_begin_sends_no_more_begins_awaits_the_open_one_and_reconciles_the_rest() {
    let h = harness().await;
    let observer = h.db.connect().await;
    let holder = h.db.connect().await;
    let runs = start_ordered_runs(&h, &observer, 4).await;
    lock_runs(&holder, &[runs[1]]).await;

    let proxy = TaskFaultProxy::start_for_url(h.db.url()).await;
    let pool = Arc::new(worker_core_pool_for_test_url(
        &proxy.plaintext_url_for(h.db.url()),
        6,
    ));
    assert_eq!(wake_up_begin_places(pool.sizing()), 2);
    warm_batch_connections(&pool, 2).await;
    let request = ClaimWakeUpsRequest {
        registration: registration_of(&pool, h.ids.worker_id).await,
        routes: h.all_wake_up_routes(),
        limit: ClaimLimit::from_constant(16),
        runs_held_by_worker: Vec::new(),
    };
    proxy.arm(WireFaultRule::ResetBeforeNextMessageContaining(
        begin_bind_needle(runs[0], h.workflow_class_id),
    ));
    let (pass_task, mut rx) = spawn_pass(Arc::clone(&pool), request, CancellationToken::new());

    wait_for_cut_and_locked_begin(&proxy, &observer).await;
    holder.batch_execute("ROLLBACK").await.expect("unlock run");

    let outcome = pass_task
        .await
        .expect("pass task joins")
        .expect("a begin failure sets end to Failed instead of returning Err");
    assert_eq!(proxy.intercepted_before_commits(), 1);
    assert!(outcome.left_claimed());
    assert!(
        matches!(&outcome.end, ClaimPassEnd::Failed(failure) if failure.retryable),
        "{:?}",
        outcome.end
    );
    assert_eq!(outcome.begun_count, 1);
    assert_eq!(collect_received(&mut rx), vec![runs[1]]);
    assert!(outcome.unbegun.is_empty());
    assert_eq!(wake_up_state_of(&observer, runs[1]).await, 2);
    for &untouched in &[runs[0], runs[2], runs[3]] {
        assert_eq!(wake_up_state_of(&observer, untouched).await, 1);
    }

    let held = HashSet::from([runs[1]]);
    let reconciled = release_unheld_wake_ups(
        &h.pool,
        StatementLog::Off,
        registration_of(&h.pool, h.ids.worker_id).await,
        &held,
        LostWorkCause::NotHeldByWorker,
    )
    .await
    .expect("reconcile left claims");
    assert!(matches!(
        reconciled,
        ReleasedUnheldWakeUps {
            reconciled: ref summary,
            end: ReleasesEnd::WithoutAFailure,
        } if summary.kept_hosted == 1 && summary.released_unhosted == 3
    ));
    pool.close();
    drop(proxy);
    h.teardown().await;
}

/// Three concurrent begins in one claim pass send the exact round trips of one
/// claim, one replaced-wake-up probe, and one begin for each run.
#[tokio::test]
async fn concurrent_begins_keep_one_round_trip_for_each_begin() {
    let h = harness().await;
    let observer = h.db.connect().await;
    let pool = worker_core_pool_for_test_url(h.db.url(), 10);
    // Warm three connections so each has prepared the claim, probe, and begin statements.
    for _ in 0..3 {
        let _warm = h.start_graph(WORKFLOW, 1, b"{}").await;
    }
    let request = ClaimWakeUpsRequest {
        registration: registration_of(&pool, h.ids.worker_id).await,
        routes: h.all_wake_up_routes(),
        limit: ClaimLimit::from_constant(16),
        runs_held_by_worker: Vec::new(),
    };
    let mut warmed = Vec::new();
    let _warm_pass = run_wake_up_claim_and_begin_pass(
        &pool,
        StatementLog::Off,
        &request,
        &RegisteredWorkflowVersions::default(),
        None,
        &CancellationToken::new(),
        |wake_up| warmed.push(wake_up.workflow_run_id),
    )
    .await
    .expect("warm pass");
    assert_eq!(warmed.len(), 3);

    let runs = start_ordered_runs(&h, &observer, 3).await;
    let request = ClaimWakeUpsRequest {
        registration: registration_of(&pool, h.ids.worker_id).await,
        routes: h.all_wake_up_routes(),
        limit: ClaimLimit::from_constant(16),
        runs_held_by_worker: warmed,
    };
    let mut begun = Vec::new();
    let (round_trips, outcome) = counted(
        &pool,
        run_wake_up_claim_and_begin_pass(
            &pool,
            StatementLog::Off,
            &request,
            &RegisteredWorkflowVersions::default(),
            None,
            &CancellationToken::new(),
            |wake_up| begun.push(wake_up.workflow_run_id),
        ),
    )
    .await;
    let outcome = outcome.expect("measured pass");
    assert_eq!(outcome.begun_count, 3);
    assert_eq!(
        begun.into_iter().collect::<HashSet<Uuid>>(),
        runs.into_iter().collect::<HashSet<Uuid>>()
    );
    // 1 claim + 1 replaced-wake-up probe (all runs share one leaf) + 3 begins.
    assert_eq!(round_trips, WAKE_UP_CLAIM + 1 + 3 * WAKE_UP_BEGIN);
    pool.close();
    h.teardown().await;
}
