//! Live PostgreSQL tests of the claim of a wake-up that its worker does not
//! give back.
//!
//! The worker gives a claimed wake-up back when the begin waited for the lock
//! of its run (`give_back_wake_ups_behind_a_lock` in `worker/worker.rs`). The
//! tests make that give-back fail in two ways, and then state what becomes of
//! the run.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::{Duration, Instant};

use serde_json::json;
use tokio_postgres::Client;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::{run_wake_up_claim_and_begin_pass, RegisteredWorkflowVersions, WakeUpClaimPassOutcome};
use crate::broker::claims::{
    claim_attempts, claim_wake_ups, ClaimAttemptsRequest, ClaimLimit, ClaimWakeUpsRequest,
    ClaimedAttempt, ClaimedWakeUp, SkippedTaskNameIds,
};
use crate::broker::core_rows::StatementLog;
use crate::broker::registries::WorkflowForm;
use crate::core::defaults::LOCK_NS_WORKFLOW_RUN;
use crate::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphEdge, GraphEndRule, GraphNodeSpec, GraphTaskNodeSpec,
};
use crate::workflow_engine::port_tests::support::{
    GraphTestHarness, HarnessConfig, TaskHandlerOutcome, WorkflowSpecConfig,
};
use crate::workflow_engine::wake_up::give_back_unbegun_wake_up;

const DURABLE: &str = "dur.kept";
const GRAPH: &str = "wf.main";

/// The bound of each wait of a test for a state of another session.
const SEEN_WITHIN: Duration = Duration::from_secs(10);

/// The delay that the worker gives a wake-up that it gives back the first time
/// (`FIRST_DELAY` in `worker/locked_runs.rs`).
const GIVEN_BACK_FOR: Duration = Duration::from_secs(1);

async fn wake_up_pass(h: &GraphTestHarness) -> WakeUpClaimPassOutcome {
    let request = ClaimWakeUpsRequest {
        worker_id: h.ids.worker_id,
        routes: h.all_wake_up_routes(),
        limit: ClaimLimit::from_constant(16),
        runs_held_by_worker: Vec::new(),
    };
    run_wake_up_claim_and_begin_pass(
        &h.pool,
        StatementLog::Off,
        &request,
        &RegisteredWorkflowVersions::default(),
        None,
        &CancellationToken::new(),
    )
    .await
    .expect("the wake-up claim pass")
}

/// The state, the worker and the claim generation of the queue entry of `run`.
async fn entry_of(client: &Client, run: Uuid) -> (i16, Option<i32>, Option<i64>) {
    let row = client
        .query_one(
            "SELECT state, worker_id, claim_generation \
             FROM horsies.horsies_wake_up_queue WHERE workflow_run_id = $1",
            &[&run],
        )
        .await
        .expect("the entry of the run");
    (row.get(0), row.get(1), row.get(2))
}

/// Waits until a session waits for a lock in a statement that names `needle`.
async fn wait_for_a_lock_wait_in(client: &Client, needle: &str) {
    let started = Instant::now();
    loop {
        let waits: i64 = client
            .query_one(
                "SELECT count(*) FROM pg_stat_activity \
                 WHERE datname = current_database() AND wait_event_type = 'Lock' \
                   AND position($1 IN query) > 0 AND pid <> pg_backend_pid()",
                &[&needle],
            )
            .await
            .expect("read the sessions")
            .get(0);
        if waits > 0 {
            return;
        }
        assert!(
            started.elapsed() < SEEN_WITHIN,
            "no session waited for a lock in a statement with {needle:?}"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// Arms the wake-up of `run` on `holder` when the entry of the run is claimed:
/// what the send of a signal or of a command does after it took the run.
async fn arm_once_claimed(h: &GraphTestHarness, holder: &Client, run: Uuid) -> String {
    let reader = h.db.connect().await;
    let started = Instant::now();
    while entry_of(&reader, run).await.0 != 2 {
        assert!(started.elapsed() < SEEN_WITHIN, "no pass claimed the entry");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    holder
        .query_one(
            "SELECT horsies.horsies_arm_wake_up( \
                 q.workflow_run_id, q.retention_class_id, q.route_id, q.priority, \
                 horsies.horsies_now()) \
             FROM horsies.horsies_wake_up_queue q WHERE q.workflow_run_id = $1",
            &[&run],
        )
        .await
        .expect("the holder arms the wake-up")
        .get(0)
}

/// What a second worker's expiry pass gives back after the worker of the claim
/// gave a beat, `seconds` later on the clock of the database.
async fn expired_after_a_beat(h: &GraphTestHarness, client: &Client, seconds: i64) -> i32 {
    h.advance_clock(seconds).await;
    let beats = client
        .execute(
            "UPDATE horsies.horsies_workers \
             SET beat_count = beat_count + 1, alive_at = horsies.horsies_now() \
             WHERE worker_id = $1 AND dead_at IS NULL AND stopped_at IS NULL",
            &[&h.ids.worker_id],
        )
        .await
        .expect("the beat of the worker");
    assert_eq!(beats, 1, "the worker is live");
    client
        .query_one("SELECT horsies.horsies_wake_up_claim_expiry_pass(100)", &[])
        .await
        .expect("the expiry pass")
        .get(0)
}

/// A session takes a run and, after a worker claimed the wake-up of the run,
/// arms that wake-up: the send of a signal in an open transaction does both.
/// The begin of the worker waits for the run and ends at its bound. The
/// give-back then waits for the entry, which the session holds too, and fails.
/// After the session commits, the run must get its wake-up.
#[tokio::test]
async fn a_claim_that_is_not_given_back_does_not_leave_its_run_without_a_wake_up() {
    let spec = WorkflowSpecConfig {
        form: WorkflowForm::DurableFunction,
        ..WorkflowSpecConfig::graph(DURABLE)
    };
    let h = GraphTestHarness::new(HarnessConfig::default().with_workflow(spec)).await;
    h.install_test_clock().await;
    let run = h.start_graph(DURABLE, 1, b"{}").await;
    let holder = h.db.connect().await;
    holder.batch_execute("BEGIN").await.expect("begin");
    let _held = holder
        .execute(
            "SELECT pg_advisory_xact_lock($1, horsies.horsies_workflow_run_lock_key($2))",
            &[&LOCK_NS_WORKFLOW_RUN, &run],
        )
        .await
        .expect("the holder takes the run");

    let (pass, armed) = tokio::join!(wake_up_pass(&h), arm_once_claimed(&h, &holder, run));
    assert_eq!(armed, "ALREADY_CLAIMED");
    let [claimed] = pass.behind_a_lock.as_slice() else {
        panic!("the begin waited for the run: {:?}", pass.behind_a_lock);
    };
    let given_back = give_back_unbegun_wake_up(
        &h.pool,
        StatementLog::Off,
        run,
        h.ids.worker_id,
        claimed.claim_generation,
        GIVEN_BACK_FOR,
    )
    .await;
    holder
        .batch_execute("COMMIT")
        .await
        .expect("the holder commits");

    let entry_after_commit = entry_of(&holder, run).await;
    let expired_45 = expired_after_a_beat(&h, &holder, 45).await;
    let expired_90 = expired_after_a_beat(&h, &holder, 45).await;
    let later: Vec<Uuid> = wake_up_pass(&h)
        .await
        .ready_to_dispatch
        .iter()
        .map(|wake_up| wake_up.workflow_run_id)
        .collect();
    let entry_at_the_end = entry_of(&holder, run).await;
    let report = format!(
        "give-back: {given_back:?}; entry (state, worker, generation) after the commit of the \
         holder: {entry_after_commit:?}; claims that the expiry pass gave back 45 s and 90 s \
         after the claim, each after a beat of the worker: {expired_45} and {expired_90}; runs \
         that the next pass began: {later:?}; entry at the end: {entry_at_the_end:?}"
    );
    h.teardown().await;
    assert!(later.contains(&run), "{report}");
}

/// A graph of two task steps with no edge between them.
fn two_steps_side_by_side() -> GraphBlueprint {
    GraphBlueprint {
        nodes: vec![
            GraphNodeSpec::task(1, "first", GraphTaskNodeSpec::new("t.a"), vec![]),
            GraphNodeSpec::task(2, "second", GraphTaskNodeSpec::new("t.b"), vec![]),
        ],
        end: GraphEndRule::all_of(None, vec![GraphEdge::succeeded(1), GraphEdge::succeeded(2)]),
    }
}

/// Claims the one due wake-up as the claim pass does, and does not begin it.
async fn claim_one_wake_up(h: &GraphTestHarness) -> ClaimedWakeUp {
    let request = ClaimWakeUpsRequest {
        worker_id: h.ids.worker_id,
        routes: h.all_wake_up_routes(),
        limit: ClaimLimit::from_constant(1),
        runs_held_by_worker: Vec::new(),
    };
    claim_wake_ups(&h.pool, StatementLog::Off, &request)
        .await
        .expect("the claim of the wake-up")
        .claimed
        .into_iter()
        .next()
        .expect("one wake-up is due")
}

/// Holds, in an open transaction of `blocker`, the outcome row that the end of
/// the step task `task_run_id` of `run` writes. The end waits for this
/// transaction between its permit return and its arm of the run.
async fn hold_the_outcome_row_of(h: &GraphTestHarness, blocker: &Client, run: Uuid, task: Uuid) {
    blocker.batch_execute("BEGIN").await.expect("begin");
    let held = blocker
        .execute(
            "INSERT INTO horsies.horsies_workflow_run_step_outcomes ( \
                 workflow_run_id, recorded_at, signal_seq, step_seq, error_code_id, \
                 outcome_kind, retention_class_id, envelope) \
             SELECT s.workflow_run_id, horsies.horsies_now(), NULL, s.step_seq, NULL, \
                    1::smallint, s.retention_class_id, '\\x006e756c6c'::bytea \
             FROM horsies.horsies_workflow_run_steps s \
             WHERE s.workflow_run_id = $1 AND s.task_run_id = $2 AND s.retention_class_id = $3",
            &[&run, &task, &h.workflow_class_id],
        )
        .await
        .expect("the blocker holds the outcome row");
    assert_eq!(held, 1, "the step of the task run");
}

/// One stripe of the cluster cap holds the permit of a begun step task and the
/// permit of the claimed wake-up of the same run. The end of the step returns
/// its permit and then arms the run. The give-back of the wake-up locks the
/// entry of the run and then returns its permit. Each must end with no help.
#[tokio::test]
async fn the_end_of_a_step_and_the_give_back_of_its_runs_wake_up_do_not_wait_for_each_other() {
    let mut h = GraphTestHarness::new(HarnessConfig::default().with_cluster_cap(8, 1)).await;
    h.register_builder(GRAPH, 1, |_| Ok(two_steps_side_by_side()));
    let run = h.start_graph(GRAPH, 1, b"{}").await;
    let _built = h.pump_one_wake_up(None).await.expect("the build wake-up");
    let first = h.claim_and_begin_one_task().await.expect("the first step");
    let second = h.claim_and_begin_one_task().await.expect("the second step");
    let done = TaskHandlerOutcome::ok_json(&json!({}));
    h.finish_running_attempt(&first, done.clone(), None).await;
    let claimed = claim_one_wake_up(&h).await;
    assert_eq!(claimed.workflow_run_id, run);

    let watcher = h.db.connect().await;
    let blocker = h.db.connect().await;
    hold_the_outcome_row_of(&h, &blocker, run, second.claimed.task_run_id).await;
    let step_end = h.finish_running_attempt(&second, done, None);
    let give_back = async {
        wait_for_a_lock_wait_in(&watcher, "horsies_end_task_run_batch").await;
        let give = give_back_unbegun_wake_up(
            &h.pool,
            StatementLog::Off,
            run,
            h.ids.worker_id,
            claimed.claim_generation,
            GIVEN_BACK_FOR,
        );
        let release = async {
            wait_for_a_lock_wait_in(&watcher, "horsies_give_back_unbegun_wake_up").await;
            blocker
                .batch_execute("ROLLBACK")
                .await
                .expect("the blocker lets go");
        };
        tokio::join!(give, release).0
    };
    let ((), given_back) = tokio::join!(step_end, give_back);

    let entry = entry_of(&watcher, run).await;
    let report = format!(
        "give-back: {given_back:?}; entry (state, worker, generation) of the run: {entry:?}"
    );
    h.teardown().await;
    assert!(given_back.is_ok(), "{report}");
}

/// The SQLSTATE and the message of a server error, or the text of another error.
fn database_error_text(error: &tokio_postgres::Error) -> String {
    match error.as_db_error() {
        Some(server) => format!("{} {}", server.code().code(), server.message()),
        None => error.to_string(),
    }
}

/// The cluster stripe that the claimed entry of `run` holds.
async fn cluster_stripe_of(client: &Client, run: Uuid) -> Option<i16> {
    client
        .query_one(
            "SELECT cluster_stripe FROM horsies.horsies_wake_up_queue WHERE workflow_run_id = $1",
            &[&run],
        )
        .await
        .expect("the entry of the run")
        .get(0)
}

/// Three runs wait for a wake-up under a cluster cap of two permits in two
/// stripes. After the claims of this function the second run holds stripe 2 and
/// the third run holds stripe 1: the first claim took stripe 1 and went back.
async fn claims_on_stripes_in_falling_order(h: &GraphTestHarness) -> (Uuid, Uuid) {
    let _first = h.start_graph(DURABLE, 1, b"{}").await;
    let _second = h.start_graph(DURABLE, 1, b"{}").await;
    let _third = h.start_graph(DURABLE, 1, b"{}").await;
    let first = claim_one_wake_up(h).await;
    let second = claim_one_wake_up(h).await;
    let _released = give_back_unbegun_wake_up(
        &h.pool,
        StatementLog::Off,
        first.workflow_run_id,
        h.ids.worker_id,
        first.claim_generation,
        Duration::from_secs(3_600),
    )
    .await
    .expect("the first claim goes back");
    let third = claim_one_wake_up(h).await;
    (second.workflow_run_id, third.workflow_run_id)
}

/// The expiry pass gives two expired wake-up claims back. The older claim
/// holds stripe 2 of the cluster pool and the newer one stripe 1. Another
/// transaction returns permits to stripe 1 and then to stripe 2: the ascending
/// order of every permit return. The pass and that transaction must both end.
#[tokio::test]
async fn the_expiry_pass_of_wake_up_claims_locks_its_permit_stripes_in_ascending_order() {
    let spec = WorkflowSpecConfig {
        form: WorkflowForm::DurableFunction,
        ..WorkflowSpecConfig::graph(DURABLE)
    };
    let config = HarnessConfig::default()
        .with_workflow(spec)
        .with_cluster_cap(2, 2);
    let h = GraphTestHarness::new(config).await;
    h.install_test_clock().await;
    let (older, newer) = claims_on_stripes_in_falling_order(&h).await;
    let watcher = h.db.connect().await;
    let stripes = (
        cluster_stripe_of(&watcher, older).await,
        cluster_stripe_of(&watcher, newer).await,
    );
    assert_eq!(stripes, (Some(2), Some(1)), "the stripes of the two claims");
    // Past the claim lease of the tests (60 s), with no beat of the worker.
    h.advance_clock(61).await;
    let pool: i16 = watcher
        .query_one(
            "SELECT pool_id FROM horsies.horsies_queue_permit_pools WHERE kind = 2",
            &[],
        )
        .await
        .expect("the cluster pool")
        .get(0);

    let (other, passer) = (h.db.connect().await, h.db.connect().await);
    let return_none = "SELECT horsies.horsies_return_permits( \
                       ARRAY[$1::smallint], ARRAY[$2::smallint], ARRAY[0])";
    other.batch_execute("BEGIN").await.expect("begin");
    let _stripe_1 = other
        .execute(return_none, &[&pool, &1_i16])
        .await
        .expect("the return to stripe 1");
    let pass = passer.query_one("SELECT horsies.horsies_wake_up_claim_expiry_pass(10)", &[]);
    let return_to_stripe_2 = async {
        wait_for_a_lock_wait_in(&watcher, "horsies_wake_up_claim_expiry_pass").await;
        other.execute(return_none, &[&pool, &2_i16]).await
    };
    let (passed, returned) = tokio::join!(pass, return_to_stripe_2);
    let _ended = other.batch_execute("ROLLBACK").await;

    let report = format!(
        "the expiry pass: {:?}; the return to stripe 2 after stripe 1: {:?}",
        passed
            .as_ref()
            .map(|row| row.get::<_, i32>(0))
            .map_err(database_error_text),
        returned.as_ref().map_err(database_error_text),
    );
    h.teardown().await;
    assert!(passed.is_ok() && returned.is_ok(), "{report}");
}

/// As the test of the give-back, with the lease expiry statement of a second
/// worker in its place: the claim lease of the worker ended with no beat. The
/// end of the step and the expiry statement are two writers of the engine. The
/// expiry statement has no lock bound of its own, so only PostgreSQL can break
/// a wait between them. Each must end with no help.
#[tokio::test]
async fn the_end_of_a_step_and_the_expiry_of_its_runs_wake_up_claim_do_not_wait_for_each_other() {
    use crate::broker::expiry_and_orphans::{run_lease_expiry_pass, PassBatchSize};

    let mut h = GraphTestHarness::new(HarnessConfig::default().with_cluster_cap(8, 1)).await;
    h.install_test_clock().await;
    h.register_builder(GRAPH, 1, |_| Ok(two_steps_side_by_side()));
    let run = h.start_graph(GRAPH, 1, b"{}").await;
    let _built = h.pump_one_wake_up(None).await.expect("the build wake-up");
    let first = h.claim_and_begin_one_task().await.expect("the first step");
    let second = h.claim_and_begin_one_task().await.expect("the second step");
    let done = TaskHandlerOutcome::ok_json(&json!({}));
    h.finish_running_attempt(&first, done.clone(), None).await;
    let claimed = claim_one_wake_up(&h).await;
    assert_eq!(claimed.workflow_run_id, run);
    // Past the claim lease of the tests (60 s), with no beat of the worker.
    h.advance_clock(61).await;

    let watcher = h.db.connect().await;
    let blocker = h.db.connect().await;
    hold_the_outcome_row_of(&h, &blocker, run, second.claimed.task_run_id).await;
    let step_end = h.finish_running_attempt(&second, done, None);
    let expiry = async {
        wait_for_a_lock_wait_in(&watcher, "horsies_end_task_run_batch").await;
        let batch = PassBatchSize::from_constant(64);
        let pass = run_lease_expiry_pass(&h.pool, StatementLog::Off, batch);
        let release = async {
            wait_for_a_lock_wait_in(&watcher, "horsies_wake_up_claim_expiry_pass").await;
            blocker
                .batch_execute("ROLLBACK")
                .await
                .expect("the blocker lets go");
        };
        tokio::join!(pass, release).0
    };
    let ((), expired) = tokio::join!(step_end, expiry);

    let entry = entry_of(&watcher, run).await;
    let report = format!(
        "the lease expiry statement: {expired:?}; entry (state, worker, generation) of the run: \
         {entry:?}"
    );
    h.teardown().await;
    assert!(expired.is_ok(), "{report}");
}

/// Claims waiting attempts up to `limit` as one claim pass does, with a lease
/// of 60 s, and does not begin them.
async fn claim_waiting_attempts(h: &GraphTestHarness, limit: ClaimLimit) -> Vec<ClaimedAttempt> {
    let request = ClaimAttemptsRequest {
        worker_id: h.ids.worker_id,
        routes: h.all_attempt_routes(),
        limit,
        lease: Duration::from_secs(60),
        skipped_task_name_ids: SkippedTaskNameIds::none(),
        runs_held_by_worker: Vec::new(),
    };
    claim_attempts(&h.pool, StatementLog::Off, &request)
        .await
        .expect("the claim of the attempts")
        .claimed
}

/// A stalled worker begins two claims after their lease ended. Its begin gives
/// each claim back in turn, in one transaction: one `horsies_release_attempt`
/// for each item (`classify_unbegun` in `broker/claims.rs`). The test makes
/// those two statements by hand. The lease expiry statement of a second worker
/// runs between them. Each must end with no help.
#[tokio::test]
async fn a_late_begin_and_the_lease_expiry_statement_do_not_wait_for_each_other() {
    use crate::broker::expiry_and_orphans::{run_lease_expiry_pass, PassBatchSize};

    let mut h = GraphTestHarness::new(HarnessConfig::default().with_cluster_cap(8, 1)).await;
    h.install_test_clock().await;
    h.register_builder(GRAPH, 1, |_| Ok(two_steps_side_by_side()));
    let _run = h.start_graph(GRAPH, 1, b"{}").await;
    let _built = h.pump_one_wake_up(None).await.expect("the build wake-up");
    let claimed = claim_waiting_attempts(&h, ClaimLimit::from_constant(2)).await;
    let [first, second] = claimed.as_slice() else {
        panic!("two claims: {claimed:?}");
    };
    // Past the lease of the claims (60 s).
    h.advance_clock(61).await;

    let watcher = h.db.connect().await;
    let late = h.db.connect().await;
    let release = "SELECT horsies.horsies_release_attempt($1, $2, $3)";
    late.batch_execute("BEGIN").await.expect("begin");
    let first_status: String = late
        .query_one(
            release,
            &[
                &first.task_run_id,
                &h.ids.worker_id,
                &first.claim_generation,
            ],
        )
        .await
        .expect("the release of the first claim")
        .get(0);
    assert_eq!(first_status, "RELEASED");
    let batch = PassBatchSize::from_constant(64);
    let pass = run_lease_expiry_pass(&h.pool, StatementLog::Off, batch);
    let second_release = async {
        wait_for_a_lock_wait_in(&watcher, "horsies_lease_expiry_pass").await;
        late.query_one(
            release,
            &[
                &second.task_run_id,
                &h.ids.worker_id,
                &second.claim_generation,
            ],
        )
        .await
    };
    let (expired, released) = tokio::join!(pass, second_release);
    let _ended = late.batch_execute("ROLLBACK").await;

    let report = format!(
        "the lease expiry statement: {expired:?}; the release of the second claim: {:?}",
        released
            .as_ref()
            .map(|row| row.get::<_, String>(0))
            .map_err(database_error_text),
    );
    h.teardown().await;
    assert!(expired.is_ok() && released.is_ok(), "{report}");
}

/// A turn of a run stops its steps (`stop_in` in
/// `workflow_engine/durable/frontier/task_stops.rs`): it ends the step that has
/// not begun, which returns the permit of its claim, and then asks the begun
/// step to stop. The test makes those two statements by hand, under the lock of
/// the run. A worker releases the begun attempt at its drain between them
/// (`horsies_release_begun_attempt`). Each must end with no help.
#[tokio::test]
async fn the_stop_of_the_steps_of_a_run_and_the_release_of_a_begun_step_do_not_wait_for_each_other()
{
    let mut h = GraphTestHarness::new(HarnessConfig::default().with_cluster_cap(8, 1)).await;
    h.register_builder(GRAPH, 1, |_| Ok(two_steps_side_by_side()));
    let run = h.start_graph(GRAPH, 1, b"{}").await;
    let _built = h.pump_one_wake_up(None).await.expect("the build wake-up");
    let claimed = claim_waiting_attempts(&h, ClaimLimit::from_constant(1)).await;
    let [not_begun] = claimed.as_slice() else {
        panic!("one claim: {claimed:?}");
    };
    let begun = h.claim_and_begin_one_task().await.expect("the begun step");

    let watcher = h.db.connect().await;
    let (stopper, releaser) = (h.db.connect().await, h.db.connect().await);
    watcher
        .batch_execute(
            "INSERT INTO horsies.horsies_error_codes (error_code_id, code) \
             VALUES (8900, 'CANCELLED_BY_WORKFLOW_ENDING') ON CONFLICT (code) DO NOTHING",
        )
        .await
        .expect("the code of the stop");
    stopper.batch_execute("BEGIN").await.expect("begin");
    let _run_lock = stopper
        .execute(
            "SELECT pg_advisory_xact_lock($1, horsies.horsies_workflow_run_lock_key($2))",
            &[&LOCK_NS_WORKFLOW_RUN, &run],
        )
        .await
        .expect("the turn holds the run");
    let ended: String = stopper
        .query_one(
            "SELECT write_status FROM horsies.horsies_end_task_run( \
                 p_task_run_id => $1, p_retention_class_id => $2, p_ended_by => 4::smallint, \
                 p_outcome => 3::smallint, p_error_code => 'CANCELLED_BY_WORKFLOW_ENDING')",
            &[&not_begun.task_run_id, &not_begun.retention_class_id],
        )
        .await
        .expect("the end of the step that has not begun")
        .get(0);
    assert_eq!(ended, "APPLIED");
    let release = async {
        releaser
            .query_one(
                "SELECT horsies.horsies_release_begun_attempt($1, $2, $3)",
                &[
                    &begun.claimed.task_run_id,
                    &h.ids.worker_id,
                    &begun.claimed.claim_generation,
                ],
            )
            .await
    };
    let stop_request = async {
        wait_for_a_lock_wait_in(&watcher, "horsies_release_begun_attempt").await;
        stopper
            .execute(
                "UPDATE horsies.horsies_attempt_queue \
                 SET state = 5::smallint, stop_cause = 4::smallint, \
                     stop_requested_at = greatest(horsies.horsies_clock_timestamp(), begun_at) \
                 WHERE task_run_id = $1 AND state = 3",
                &[&begun.claimed.task_run_id],
            )
            .await
    };
    let (released, stop_requested) = tokio::join!(release, stop_request);
    let _ended = stopper.batch_execute("ROLLBACK").await;

    let report = format!(
        "the release of the begun step: {:?}; the stop request of the turn: {:?}",
        released
            .as_ref()
            .map(|row| row.get::<_, String>(0))
            .map_err(database_error_text),
        stop_requested.as_ref().map_err(database_error_text),
    );
    h.teardown().await;
    assert!(released.is_ok() && stop_requested.is_ok(), "{report}");
}
