//! Live PostgreSQL tests of a claimed wake-up that the worker cannot give back:
//! another session holds the run and the queue entry of the wake-up. The worker
//! keeps the claim and tries the give-back again after the delay of the run, and
//! the stop of the worker releases it. No claim loop runs here: each test calls
//! the give-back of the kept claims where the claim loop calls it.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::HashSet;
use std::time::{Duration, Instant};

use tokio_postgres::Client;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::route_tests::{coordinator, stop};
use crate::worker::from_manifest::reconcile_claimed_wake_ups_at_the_stop;
use crate::worker::locked_runs::{WakeUpClaim, FIRST_DELAY};
use crate::worker::worker::{WorkerCoordinator, WorkerWakeUpClaimTurn};
use perennial_core_durable::durable_test_support::graph_harness::{
    GraphTestHarness, HarnessConfig, WorkflowSpecConfig,
};
use perennial_core_model::core::declarations::WorkflowForm;
use perennial_core_model::core::defaults::LOCK_NS_WORKFLOW_RUN;
use perennial_core_model::core::task::execution::ExecutionMode;

const FLOW: &str = "dur.kept";

/// The state codes of the wake-up queue that these tests read.
const WAITING: i16 = 1;
const CLAIMED: i16 = 2;

/// The bound of the wait for a state of the queue entry. It is above the second
/// delay of a run, 2 s.
const SEEN_WITHIN: Duration = Duration::from_secs(10);

/// The bound of one claim turn or one reconcile. A turn has two lock waits of
/// 1 s each: the begin and the give-back.
const STEP_WITHIN: Duration = Duration::from_secs(20);

/// The time between two reads of the entry. It is far below the 1 s that the
/// begin waits, so the holder arms the wake-up before the give-back starts.
const READ_AGAIN_AFTER: Duration = Duration::from_millis(5);

/// The queue entry of a wake-up.
#[derive(Debug, PartialEq, Eq)]
struct Entry {
    state: i16,
    worker_id: Option<i32>,
    claim_generation: Option<i64>,
    due_later: bool,
}

async fn entry_of(client: &Client, run: Uuid) -> Entry {
    let row = client
        .query_one(
            "SELECT state, worker_id, claim_generation, due_at > perennial.perennial_now() \
             FROM perennial.perennial_wake_up_queue WHERE workflow_run_id = $1",
            &[&run],
        )
        .await
        .expect("the entry of the run");
    Entry {
        state: row.get(0),
        worker_id: row.get(1),
        claim_generation: row.get(2),
        due_later: row.get(3),
    }
}

/// The entry of a claim that went back, due after a delay.
const GIVEN_BACK: Entry = Entry {
    state: WAITING,
    worker_id: None,
    claim_generation: None,
    due_later: true,
};

async fn claim_turn(worker: &WorkerCoordinator) -> WorkerWakeUpClaimTurn {
    let modes = [ExecutionMode::Isolated, ExecutionMode::SharedAsync];
    let never_stops = CancellationToken::new();
    let turn = worker.run_wake_up_claim_turn(&modes, 1, Vec::new(), &never_stops);
    tokio::time::timeout(STEP_WITHIN, turn)
        .await
        .expect("the claim turn ends within its bound")
        .expect("the claim turn")
}

/// Takes the lock of `run` in an open transaction of `holder`.
async fn take_the_run(holder: &Client, run: Uuid) {
    holder.batch_execute("BEGIN").await.expect("begin");
    let _held = holder
        .execute(
            "SELECT pg_advisory_xact_lock($1, perennial.perennial_workflow_run_lock_key($2))",
            &[&LOCK_NS_WORKFLOW_RUN, &run],
        )
        .await
        .expect("the holder takes the run");
}

/// Arms the wake-up of `run` on `holder` once a worker claimed it, as the send
/// of a signal in an open transaction does. The holder then holds the row of the
/// entry too. Returns the answer of the arm.
async fn arm_once_claimed(reader: &Client, holder: &Client, run: Uuid) -> String {
    let started = Instant::now();
    while entry_of(reader, run).await.state != CLAIMED {
        assert!(
            started.elapsed() < SEEN_WITHIN,
            "no turn claimed the wake-up"
        );
        tokio::time::sleep(READ_AGAIN_AFTER).await;
    }
    holder
        .query_one(
            "SELECT perennial.perennial_arm_wake_up( \
                 q.workflow_run_id, q.retention_class_id, q.route_id, q.priority, \
                 perennial.perennial_now()) \
             FROM perennial.perennial_wake_up_queue q WHERE q.workflow_run_id = $1",
            &[&run],
        )
        .await
        .expect("the holder arms the wake-up")
        .get(0)
}

/// A worker that keeps the claim of the wake-up of `run`, whose give-back
/// failed. The session that held the run and the entry has committed.
struct KeptClaim {
    h: GraphTestHarness,
    worker: WorkerCoordinator,
    reader: Client,
    run: Uuid,
    claim_generation: i64,
}

/// A session takes a run. After the worker claimed the wake-up of the run, the
/// session arms that wake-up, so it holds the entry too: the begin and the
/// give-back of the worker end at their lock bounds. The session then commits.
///
/// Asserts that the give-back failed: the turn has nothing for the run, and a
/// second session reads the entry as claimed by the worker. Asserts also that the
/// worker keeps the claim and that the failure asks for no reconcile.
async fn kept_after_a_failed_give_back() -> KeptClaim {
    let spec = WorkflowSpecConfig {
        form: WorkflowForm::DurableFunction,
        ..WorkflowSpecConfig::graph(FLOW)
    };
    let h = GraphTestHarness::new(HarnessConfig::default().with_workflow(spec)).await;
    let worker = coordinator(&h);
    let run = h.start_graph(FLOW, 1, b"{}").await;
    let (holder, reader) = (h.db.connect().await, h.db.connect().await);
    take_the_run(&holder, run).await;

    let (turn, armed) = tokio::join!(claim_turn(&worker), arm_once_claimed(&reader, &holder, run));

    assert_eq!(armed, "ALREADY_CLAIMED");
    assert!(turn.ready_to_dispatch.is_empty(), "{turn:?}");
    assert!(turn.confirmations.is_empty(), "{turn:?}");
    assert!(turn.unbegun.is_empty(), "{turn:?}");
    let entry = entry_of(&reader, run).await;
    assert_eq!(
        (entry.state, entry.worker_id),
        (CLAIMED, Some(worker.worker_id())),
        "the give-back failed"
    );
    assert!(worker.keeps_a_wake_up_claim());
    assert!(
        !worker.take_wake_up_claim_reconcile_needed(),
        "a reconcile would wait for the lock of the run"
    );
    holder
        .batch_execute("COMMIT")
        .await
        .expect("the holder commits");
    KeptClaim {
        h,
        worker,
        reader,
        run,
        claim_generation: entry.claim_generation.expect("a claimed entry has a claim"),
    }
}

/// Gives back the due kept claims of `worker`, as the claim loop of a served
/// worker does at the start of each claim step.
async fn give_back_the_due(worker: &WorkerCoordinator, stop: &CancellationToken) {
    let give_back = worker.give_back_kept_wake_up_claims(stop);
    tokio::time::timeout(STEP_WITHIN, give_back)
        .await
        .expect("the give-backs end within their bound");
}

/// The first claim step after the delay of the run gives the kept claim back, due
/// after the next delay. A later turn begins the wake-up with a new claim.
#[tokio::test]
async fn a_claim_whose_give_back_failed_is_given_back_after_its_delay_and_its_run_wakes_up() {
    let kept = kept_after_a_failed_give_back().await;
    // The delay started before the turn of the failure ended.
    tokio::time::sleep(FIRST_DELAY).await;

    give_back_the_due(&kept.worker, &CancellationToken::new()).await;

    assert_eq!(entry_of(&kept.reader, kept.run).await, GIVEN_BACK);
    assert!(!kept.worker.keeps_a_wake_up_claim());

    let started = Instant::now();
    let begun = loop {
        let turn = claim_turn(&kept.worker).await;
        if let Some(begun) = turn.ready_to_dispatch.into_iter().next() {
            break begun;
        }
        assert!(started.elapsed() < SEEN_WITHIN, "no turn began the wake-up");
        tokio::time::sleep(READ_AGAIN_AFTER).await;
    };
    assert_eq!(begun.workflow_run_id, kept.run);
    assert_ne!(begun.claim_generation, kept.claim_generation, "a new claim");
    stop(kept.worker, kept.h).await;
}

/// Another session holds the run of a kept claim. The reconcile of a serving worker leaves
/// that claim to its own tries: a release would wait for the session, and the claim loop
/// with it. The releases at the stop still take it.
#[tokio::test]
async fn a_reconcile_of_a_serving_worker_does_not_wait_for_the_run_of_a_kept_claim() {
    let kept = kept_after_a_failed_give_back().await;
    let holder = kept.h.db.connect().await;
    holder.batch_execute("BEGIN").await.expect("begin");
    let held = holder
        .execute(
            "SELECT 1 FROM perennial.perennial_wake_up_queue WHERE workflow_run_id = $1 FOR UPDATE",
            &[&kept.run],
        )
        .await
        .expect("the holder takes the entry");
    assert_eq!(held, 1, "the entry of the kept claim");
    let booted_at = kept.worker.booted_at_now().await;

    let reconcile = kept
        .worker
        .reconcile_claimed_wake_ups_while_serving(booted_at, HashSet::new());
    let reconciled = tokio::time::timeout(FIRST_DELAY, reconcile)
        .await
        .expect("the reconcile does not wait for the holder")
        .expect("the reconcile");

    assert_eq!(
        (reconciled.kept_hosted, reconciled.released_unhosted),
        (1, 0)
    );
    assert_eq!(entry_of(&kept.reader, kept.run).await.state, CLAIMED);
    assert!(kept.worker.keeps_a_wake_up_claim());
    holder
        .batch_execute("COMMIT")
        .await
        .expect("the holder commits");
    let at_the_stop = reconcile_claimed_wake_ups_at_the_stop(&kept.worker, booted_at);
    let _releases = tokio::time::timeout(STEP_WITHIN, at_the_stop)
        .await
        .expect("the reconcile ends within its bound");
    assert_ne!(entry_of(&kept.reader, kept.run).await.state, CLAIMED);
    stop(kept.worker, kept.h).await;
}

/// The connection pool is closed, so each give-back fails before it is sent. With
/// two due claims the worker sends one try and ends. It keeps both: the one that
/// it tried until after its delay, and the other one due as before.
#[tokio::test]
async fn a_give_back_that_failed_with_no_wait_in_the_server_leaves_the_other_claims_due() {
    let h = GraphTestHarness::new(HarnessConfig::default()).await;
    let worker = coordinator(&h);
    let claim_of = |run: u128| WakeUpClaim {
        run: Uuid::from_u128(run),
        claim_generation: 1,
    };
    let (tried, other) = (claim_of(1), claim_of(2));
    let first_due_at = Instant::now();
    let both_due_at = first_due_at + READ_AGAIN_AFTER;
    worker.kept_claims.keep_until(tried, first_due_at);
    worker.kept_claims.keep_until(other, both_due_at);
    tokio::time::sleep(READ_AGAIN_AFTER).await;
    h.pool.close();

    give_back_the_due(&worker, &CancellationToken::new()).await;

    assert_eq!(worker.kept_claims.first_due(both_due_at), Some(other));
    worker.kept_claims.forget(other);
    let after_the_delay = Instant::now() + FIRST_DELAY;
    assert_eq!(worker.kept_claims.first_due(after_the_delay), Some(tried));
    stop(worker, h).await;
}

/// Another session holds the entry of the claim that is due first, so its give-back
/// ends at the lock bound of the server. The claim step then tries no other claim:
/// the second one stays due for the next step. Asserts that the first give-back
/// failed: its entry is still claimed.
#[tokio::test]
async fn a_give_back_that_waited_in_the_server_ends_the_tries_of_its_claim_step() {
    let kept = kept_after_a_failed_give_back().await;
    let other = WakeUpClaim {
        run: Uuid::from_u128(2),
        claim_generation: 1,
    };
    // Due after the kept claim, which the worker kept before this line.
    let other_due_at = Instant::now() + FIRST_DELAY;
    kept.worker.kept_claims.keep_until(other, other_due_at);
    let holder = kept.h.db.connect().await;
    holder.batch_execute("BEGIN").await.expect("begin");
    let held = holder
        .execute(
            "SELECT 1 FROM perennial.perennial_wake_up_queue WHERE workflow_run_id = $1 FOR UPDATE",
            &[&kept.run],
        )
        .await
        .expect("the holder takes the entry");
    assert_eq!(held, 1, "the entry of the kept claim");
    tokio::time::sleep(FIRST_DELAY + READ_AGAIN_AFTER).await;

    give_back_the_due(&kept.worker, &CancellationToken::new()).await;

    assert_eq!(
        entry_of(&kept.reader, kept.run).await.state,
        CLAIMED,
        "the give-back of the first claim failed"
    );
    assert_eq!(
        kept.worker.kept_claims.first_due(Instant::now()),
        Some(other),
        "the second claim was not tried"
    );
    holder
        .batch_execute("COMMIT")
        .await
        .expect("the holder commits");
    kept.worker.kept_claims.forget(other);
    let booted_at = kept.worker.booted_at_now().await;
    let at_the_stop = reconcile_claimed_wake_ups_at_the_stop(&kept.worker, booted_at);
    let _releases = tokio::time::timeout(STEP_WITHIN, at_the_stop)
        .await
        .expect("the reconcile ends within its bound");
    stop(kept.worker, kept.h).await;
}

/// The stop of the worker began before the next try of the give-back: the claim
/// step sends no try, and the stop releases the claim, due at once for any worker.
#[tokio::test]
async fn the_stop_of_a_worker_releases_a_claim_whose_give_back_failed() {
    let kept = kept_after_a_failed_give_back().await;
    // The delay started before the turn of the failure ended.
    tokio::time::sleep(FIRST_DELAY).await;
    let stop_began = CancellationToken::new();
    stop_began.cancel();
    give_back_the_due(&kept.worker, &stop_began).await;
    assert_eq!(entry_of(&kept.reader, kept.run).await.state, CLAIMED);
    assert!(kept.worker.keeps_a_wake_up_claim());

    let booted_at = kept.worker.booted_at_now().await;
    let at_the_stop = reconcile_claimed_wake_ups_at_the_stop(&kept.worker, booted_at);
    let _releases = tokio::time::timeout(STEP_WITHIN, at_the_stop)
        .await
        .expect("the reconcile ends within its bound");

    let released = Entry {
        due_later: false,
        ..GIVEN_BACK
    };
    assert_eq!(entry_of(&kept.reader, kept.run).await, released);
    stop(kept.worker, kept.h).await;
}
