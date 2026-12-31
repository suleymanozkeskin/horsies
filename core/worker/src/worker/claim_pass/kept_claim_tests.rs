//! Live PostgreSQL tests of the return of a wake-up claim beside another
//! writer that returns permits, under a cluster cap.
//!
//! A claim holds one permit of a stripe. The give-back of the claim and the
//! lease expiry pass lock the entry of the wake-up and then the stripe. The
//! end of a step locks the same entry when it arms its run, and returns a
//! permit to the same stripe. The tests show:
//!
//! - the end of a step does not wait for the give-back of the claimed wake-up
//!   of its run, and the give-back does not wait for it;
//! - the same with the lease expiry pass of a second worker in the place of the
//!   give-back;
//! - the lease expiry pass locks the stripes of the claims that it gives back
//!   in ascending order, whatever the order of the claims;
//! - a transaction of several statements that owes its permits does not wait for
//!   the lease expiry pass or for the release of a begun step, and they do not
//!   wait for it: a late begin that releases two claims, and a turn that stops
//!   the steps of its run. A test session sends the statements of these two, in
//!   the begin and the commit command of the core.
//!
//! What the worker does with a claim whose give-back failed is in
//! `worker/worker/wake_up_ends/kept_claim_tests.rs`.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::future::Future;
use std::time::{Duration, Instant};

use serde_json::json;
use tokio_postgres::Client;
use uuid::Uuid;

use super::permit_return_tests::{
    claim_one_attempt, each_of, locked_stripes, use_of_each_pool, with_two_due_steps,
};
use perennial_core_db::db::{IsolationLevel, PermitReturns, TransactionCommand};
use perennial_core_durable::durable_test_support::graph_harness::{
    GraphTestHarness, HarnessConfig, TaskHandlerOutcome, WorkflowSpecConfig,
};
use perennial_core_model::core::config::bounded::ClaimLimit;
use perennial_core_model::core::config::bounded::PassBatchSize;
use perennial_core_model::core::declarations::WorkflowForm;
use perennial_core_model::core::defaults::LOCK_NS_WORKFLOW_RUN;
use perennial_core_store::broker::claims::{
    claim_attempts, claim_wake_ups, ClaimAttemptsRequest, ClaimWakeUpsRequest, ClaimedAttempt,
    ClaimedWakeUp, SkippedTaskNameIds,
};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::expiry_and_orphans::run_lease_expiry_pass;
use perennial_core_store::test_support::partitions::covered_workflow_range;
use perennial_core_store::test_support::registries::registration_of;
use perennial_core_store::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphEdge, GraphEndRule, GraphNodeSpec, GraphTaskNodeSpec,
};
use perennial_core_store::workflow_engine::unbegun_wake_up::give_back_unbegun_wake_up;

pub(super) const DURABLE: &str = "dur.kept";
pub(super) const GRAPH: &str = "wf.main";

/// The bound of each wait of a test for a state of another session.
const SEEN_WITHIN: Duration = Duration::from_secs(10);

/// The bound of two sessions that must both end. It is above [`SEEN_WITHIN`]
/// and the time after which PostgreSQL breaks a wait cycle, so a cycle ends as
/// the error of a session and not as this bound.
const BOTH_END_WITHIN: Duration = Duration::from_secs(30);

/// The delay that the worker gives a wake-up that it gives back the first time
/// (`FIRST_DELAY` in `worker/locked_runs.rs`).
const GIVEN_BACK_FOR: Duration = Duration::from_secs(1);

/// Past the claim lease of the tests (60 s), in seconds.
pub(super) const PAST_THE_LEASE: i64 = 61;

/// The most claims that one lease expiry pass of these tests gives back.
pub(super) const PASS_BATCH: PassBatchSize = PassBatchSize::from_constant(64);

/// A durable function whose wake-ups these tests claim and do not begin.
pub(super) fn durable_workflow() -> WorkflowSpecConfig {
    WorkflowSpecConfig {
        form: WorkflowForm::DurableFunction,
        ..WorkflowSpecConfig::graph(DURABLE)
    }
}

/// What `sessions` give, within [`BOTH_END_WITHIN`].
pub(super) async fn both_end<T>(sessions: impl Future<Output = T>) -> T {
    tokio::time::timeout(BOTH_END_WITHIN, sessions)
        .await
        .expect("the two sessions end")
}

/// What the server told of `error`: its SQLSTATE and its message. An error that
/// is not of the server has the text of the driver.
pub(super) fn told(error: &tokio_postgres::Error) -> String {
    match error.as_db_error() {
        Some(server) => format!("{}: {}", server.code().code(), server.message()),
        None => error.to_string(),
    }
}

/// The state, the worker and the claim generation of the queue entry of `run`.
async fn entry_of(client: &Client, run: Uuid) -> (i16, Option<i32>, Option<i64>) {
    let row = client
        .query_one(
            "SELECT state, worker_id, claim_generation \
             FROM perennial.perennial_wake_up_queue WHERE workflow_run_id = $1",
            &[&run],
        )
        .await
        .expect("the entry of the run");
    (row.get(0), row.get(1), row.get(2))
}

/// Waits until a session waits for a lock in a statement that names `needle`.
pub(super) async fn wait_for_a_lock_wait_in(client: &Client, needle: &str) {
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

/// Runs `work` beside the open transaction of `blocker` and rolls that
/// transaction back when `work` ended, or when it waits for a lock in a
/// statement that names `needle`. Gives the answer of `work`.
///
/// Work that waits for no lock of the end of a step ends before the rollback.
/// Work that waits for one starts to wait before it, so the end meets it.
async fn ends_or_waits_before_the_rollback<T>(
    watcher: &Client,
    blocker: &Client,
    needle: &str,
    work: impl Future<Output = T>,
) -> T {
    tokio::pin!(work);
    let ended = tokio::select! {
        answer = &mut work => Some(answer),
        () = wait_for_a_lock_wait_in(watcher, needle) => None,
    };
    blocker
        .batch_execute("ROLLBACK")
        .await
        .expect("the blocker lets go");
    match ended {
        Some(answer) => answer,
        None => work.await,
    }
}

/// A graph of two task steps with no edge between them.
pub(super) fn two_steps_side_by_side() -> GraphBlueprint {
    GraphBlueprint {
        nodes: vec![
            GraphNodeSpec::task(1, "first", GraphTaskNodeSpec::new("t.a"), vec![]),
            GraphNodeSpec::task(2, "second", GraphTaskNodeSpec::new("t.b"), vec![]),
        ],
        end: GraphEndRule::all_of(None, vec![GraphEdge::succeeded(1), GraphEdge::succeeded(2)]),
    }
}

/// Claims the one due wake-up as the claim pass does, and does not begin it.
pub(super) async fn claim_one_wake_up(h: &GraphTestHarness) -> ClaimedWakeUp {
    let request = ClaimWakeUpsRequest {
        registration: registration_of(&h.pool, h.ids.worker_id).await,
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

/// Claims waiting attempts up to `limit` as one claim pass does, with a lease
/// of 60 s, and does not begin them.
pub(super) async fn claim_waiting_attempts(
    h: &GraphTestHarness,
    limit: ClaimLimit,
) -> Vec<ClaimedAttempt> {
    let request = ClaimAttemptsRequest {
        registration: registration_of(&h.pool, h.ids.worker_id).await,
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

/// Holds, in an open transaction of `blocker`, the end row that the end of
/// the step task `task` of `run` writes. The end waits for this transaction
/// after it deleted the entry of the attempt and before it arms the run.
async fn hold_the_end_row_of(h: &GraphTestHarness, blocker: &Client, run: Uuid, task: Uuid) {
    // The row has the id of a run that the harness started now: its leaf is the one of this day.
    let _covered = covered_workflow_range(&h.pool, h.workflow_class_id, chrono::Utc::now()).await;
    blocker.batch_execute("BEGIN").await.expect("begin");
    let held = blocker
        .execute(
            "INSERT INTO perennial.perennial_task_run_ends ( \
                 task_run_id, xact_id, ended_at, claimed_at, began_at, claim_generation, \
                 worker_id, task_name_id, final_attempt, claims, ended_how, outcome, ended_by, \
                 retention_class_id, origin, result) \
             SELECT t.id, pg_current_xact_id()::text::bigint, t.sent_at, t.sent_at, t.sent_at, 1, \
                    $4, t.task_name_id, 1, 1, 19, 1, 1, t.retention_class_id, 4, \
                    '\\x006e756c6c'::bytea \
             FROM perennial.perennial_task_runs t \
             WHERE t.workflow_run_id = $1 AND t.id = $2 AND t.retention_class_id = $3",
            &[&run, &task, &h.workflow_class_id, &h.ids.worker_id],
        )
        .await
        .expect("the blocker holds the end row");
    assert_eq!(held, 1, "the step of the task run");
}

/// One stripe of the cluster cap holds the permit of a begun step task and the
/// permit of the claimed wake-up of the same run. The end of the step arms the
/// run and returns its permit. The give-back of the wake-up locks the entry of
/// the run and then returns its permit. Each must end with no help.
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
    hold_the_end_row_of(&h, &blocker, run, second.claimed.task_run_id).await;
    let step_end = h.finish_running_attempt(&second, done, None);
    let give_back = async {
        wait_for_a_lock_wait_in(&watcher, "perennial_end_task_run_batch").await;
        let give = give_back_unbegun_wake_up(
            &h.pool,
            StatementLog::Off,
            run,
            h.ids.worker_id,
            claimed.claim_generation,
            GIVEN_BACK_FOR,
        );
        let needle = "perennial_give_back_unbegun_wake_up";
        ends_or_waits_before_the_rollback(&watcher, &blocker, needle, give).await
    };
    let ((), given_back) = both_end(async { tokio::join!(step_end, give_back) }).await;

    let entry = entry_of(&watcher, run).await;
    let report = format!(
        "give-back: {given_back:?}; entry (state, worker, generation) of the run: {entry:?}"
    );
    h.teardown().await;
    assert!(given_back.is_ok(), "{report}");
    assert_eq!(entry, (1, None, None), "{report}");
}

/// The cluster stripe that the claimed entry of `run` holds.
async fn cluster_stripe_of(client: &Client, run: Uuid) -> Option<i16> {
    client
        .query_one(
            "SELECT cluster_stripe FROM perennial.perennial_wake_up_queue WHERE workflow_run_id = $1",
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

/// A session that returns permits to stripes of the cluster pool in one
/// transaction, as every permit return does. It returns zero permits: it takes
/// the lock of the stripe and changes no count.
pub(super) struct StripeHolder {
    client: Client,
    pool_id: i16,
}

impl StripeHolder {
    /// Opens the transaction of the session.
    pub(super) async fn begin(h: &GraphTestHarness) -> Self {
        let client = h.db.connect().await;
        let pool_id = client
            .query_one(
                "SELECT pool_id FROM perennial.perennial_queue_permit_pools WHERE kind = 2",
                &[],
            )
            .await
            .expect("the cluster pool")
            .get(0);
        client.batch_execute("BEGIN").await.expect("begin");
        Self { client, pool_id }
    }

    /// The session, for a statement of its open transaction.
    pub(super) const fn client(&self) -> &Client {
        &self.client
    }

    /// Takes the lock of `stripe` and holds it until the transaction ends.
    pub(super) async fn hold(&self, stripe: i16) -> Result<(), tokio_postgres::Error> {
        let _row = self
            .client
            .query_one(
                "SELECT perennial.perennial_return_permits( \
                     ARRAY[$1::smallint], ARRAY[$2::smallint], ARRAY[0])",
                &[&self.pool_id, &stripe],
            )
            .await?;
        Ok(())
    }

    /// Takes the lock of `stripe` when another session waits for a lock in a
    /// statement that names `needle`, and then ends the transaction. The other
    /// session goes on after that.
    pub(super) async fn hold_beside_a_wait_and_end(
        &self,
        watcher: &Client,
        needle: &str,
        stripe: i16,
    ) -> Result<(), tokio_postgres::Error> {
        wait_for_a_lock_wait_in(watcher, needle).await;
        let held = self.hold(stripe).await;
        self.client
            .batch_execute("ROLLBACK")
            .await
            .expect("the holder of the stripes lets go");
        held
    }
}

/// The expiry pass gives two expired wake-up claims back. The older claim
/// holds stripe 2 of the cluster pool and the newer one stripe 1. Another
/// transaction returns permits to stripe 1 and then to stripe 2: the ascending
/// order of every permit return. The pass and that transaction must both end.
#[tokio::test]
async fn the_expiry_pass_of_wake_up_claims_locks_its_permit_stripes_in_ascending_order() {
    let config = HarnessConfig::default()
        .with_workflow(durable_workflow())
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
    h.advance_clock(PAST_THE_LEASE).await;

    let other = StripeHolder::begin(&h).await;
    other.hold(1).await.expect("the return to stripe 1");
    let passer = h.db.connect().await;
    let pass = passer.query_one(
        "SELECT perennial.perennial_wake_up_claim_expiry_pass(10)",
        &[],
    );
    let return_to_stripe_2 =
        other.hold_beside_a_wait_and_end(&watcher, "perennial_wake_up_claim_expiry_pass", 2);
    let (passed, returned) = both_end(async { tokio::join!(pass, return_to_stripe_2) }).await;

    let given_back = passed.map(|row| row.get::<_, i32>(0));
    let report = format!(
        "the expiry pass: {:?}; the return to stripe 2 after stripe 1: {:?}",
        given_back.as_ref().map_err(told),
        returned.as_ref().map_err(told),
    );
    h.teardown().await;
    assert!(matches!(given_back, Ok(2)) && returned.is_ok(), "{report}");
}

/// As the test of the give-back, with the lease expiry pass of a second worker
/// in its place: the claim lease of the worker ended with no beat. The end of
/// the step and the expiry pass are two writers of the engine. The expiry pass
/// has no lock bound of its own, so only PostgreSQL can break a wait between
/// them. Each must end with no help.
#[tokio::test]
async fn the_end_of_a_step_and_the_expiry_of_its_runs_wake_up_claim_do_not_wait_for_each_other() {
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
    h.advance_clock(PAST_THE_LEASE).await;

    let watcher = h.db.connect().await;
    let blocker = h.db.connect().await;
    hold_the_end_row_of(&h, &blocker, run, second.claimed.task_run_id).await;
    let step_end = h.finish_running_attempt(&second, done, None);
    let expiry = async {
        wait_for_a_lock_wait_in(&watcher, "perennial_end_task_run_batch").await;
        let pass = run_lease_expiry_pass(&h.pool, StatementLog::Off, PASS_BATCH);
        let needle = "perennial_wake_up_claim_expiry_pass";
        ends_or_waits_before_the_rollback(&watcher, &blocker, needle, pass).await
    };
    let ((), expired) = both_end(async { tokio::join!(step_end, expiry) }).await;

    let entry = entry_of(&watcher, run).await;
    let report = format!(
        "the lease expiry pass: {expired:?}; entry (state, worker, generation) of the run: \
         {entry:?}"
    );
    h.teardown().await;
    assert!(matches!(expired, Ok(1)), "{report}");
    assert_eq!(entry, (1, None, None), "{report}");
}

/// Begins a transaction on `session` that owes its permits, with the text that
/// the core sends.
async fn begin_owing(session: &Client) {
    let begin = TransactionCommand::Begin(
        IsolationLevel::ReadCommitted,
        PermitReturns::OwedUntilCommit,
    );
    session.batch_execute(begin.sql()).await.expect("begin");
}

/// Commits the transaction of [`begin_owing`] on `session`, with the text that
/// the core sends: it returns the permits and commits.
async fn commit_owing(session: &Client) -> Result<(), tokio_postgres::Error> {
    let commit = TransactionCommand::Commit(PermitReturns::OwedUntilCommit);
    session.batch_execute(commit.sql()).await
}

/// Releases the claim `claimed` of the worker of `h` on `session`. Gives the
/// status that the release answered.
async fn release_on(
    session: &Client,
    h: &GraphTestHarness,
    claimed: &ClaimedAttempt,
) -> Result<String, tokio_postgres::Error> {
    let row = session
        .query_one(
            "SELECT perennial.perennial_release_attempt($1, $2, $3)",
            &[
                &claimed.task_run_id,
                &h.ids.worker_id,
                &claimed.claim_generation,
            ],
        )
        .await?;
    Ok(row.get(0))
}

/// Runs `work`, and runs `next` when `work` ended, or beside it when it waits
/// for a lock in a statement that names `needle`. Gives both answers.
async fn beside_or_after<A, B>(
    watcher: &Client,
    needle: &str,
    work: impl Future<Output = A>,
    next: impl Future<Output = B>,
) -> (A, B) {
    tokio::pin!(work);
    let ended = tokio::select! {
        answer = &mut work => Some(answer),
        () = wait_for_a_lock_wait_in(watcher, needle) => None,
    };
    match ended {
        Some(answer) => (answer, next.await),
        None => tokio::join!(work, next),
    }
}

/// A stalled worker begins two claims after their lease ended. Its begin gives
/// each claim back in turn, in one transaction: one `perennial_release_attempt`
/// for each item (`classify_unbegun` in `broker/claims.rs`). The lease expiry
/// pass of a second worker runs between the two. A release that returned its
/// permit at once would hold the stripe that the pass waits for, while the pass
/// holds the entry that the second release waits for. Each must end with no
/// help.
#[tokio::test]
async fn a_late_begin_and_the_lease_expiry_statement_do_not_wait_for_each_other() {
    let h = with_two_due_steps(HarnessConfig::default().with_cluster_cap(8, 1)).await;
    let claimed = claim_waiting_attempts(&h, ClaimLimit::from_constant(2)).await;
    let [first, second] = claimed.as_slice() else {
        panic!("two claims: {claimed:?}");
    };
    h.advance_clock(PAST_THE_LEASE).await;

    let (watcher, late) = (h.db.connect().await, h.db.connect().await);
    begin_owing(&late).await;
    let first_status = release_on(&late, &h, first)
        .await
        .expect("the release of the first claim");
    assert_eq!(first_status, "RELEASED");
    let pass = run_lease_expiry_pass(&h.pool, StatementLog::Off, PASS_BATCH);
    let rest_of_the_begin = async {
        let released = release_on(&late, &h, second).await;
        (released, commit_owing(&late).await)
    };
    let needle = "perennial_lease_expiry_pass";
    let sessions = beside_or_after(&watcher, needle, pass, rest_of_the_begin);
    let (expired, (released, committed)) = both_end(sessions).await;

    let report = format!(
        "the lease expiry pass: {expired:?}; the release of the second claim: {:?}; the commit of \
         the begin: {:?}",
        released.as_ref().map_err(told),
        committed.as_ref().map_err(told),
    );
    assert!(
        matches!(expired, Ok(1)) && released.is_ok() && committed.is_ok(),
        "{report}"
    );
    assert_eq!(use_of_each_pool(&h).await, each_of(1, 0), "{report}");
    h.teardown().await;
}

/// Opens on `session` the turn of `run` that stops its steps, up to its first
/// write: it takes the run and ends the step task `not_begun`, whose claim holds
/// a permit.
async fn begin_the_stop_of_steps(
    session: &Client,
    run: Uuid,
    not_begun: &ClaimedAttempt,
) -> String {
    session
        .batch_execute(
            "INSERT INTO perennial.perennial_error_codes (error_code_id, code) \
             VALUES (8900, 'CANCELLED_BY_WORKFLOW_ENDING') ON CONFLICT (code) DO NOTHING",
        )
        .await
        .expect("the code of the stop");
    begin_owing(session).await;
    let _run_lock = session
        .execute(
            "SELECT pg_advisory_xact_lock($1, perennial.perennial_workflow_run_lock_key($2))",
            &[&LOCK_NS_WORKFLOW_RUN, &run],
        )
        .await
        .expect("the turn holds the run");
    session
        .query_one(
            "SELECT write_status FROM perennial.perennial_end_task_run( \
                 p_task_run_id => $1, p_retention_class_id => $2, p_ended_by => 4::smallint, \
                 p_outcome => 3::smallint, p_error_code => 'CANCELLED_BY_WORKFLOW_ENDING')",
            &[&not_begun.task_run_id, &not_begun.retention_class_id],
        )
        .await
        .expect("the end of the step that has not begun")
        .get(0)
}

/// A turn of a run stops its steps (`stop_in` in
/// `durable/frontier/task_stops.rs`): it ends the step that has
/// not begun, whose claim holds a permit, and then asks the begun step to stop.
/// A worker releases the begun attempt at its drain between the two
/// (`perennial_release_begun_attempt`): it locks the entry of the begun step and
/// then the stripe. Each must end with no help.
#[tokio::test]
async fn the_stop_of_the_steps_of_a_run_and_the_release_of_a_begun_step_do_not_wait_for_each_other()
{
    let mut h = GraphTestHarness::new(HarnessConfig::default().with_cluster_cap(8, 1)).await;
    h.register_builder(GRAPH, 1, |_| Ok(two_steps_side_by_side()));
    let run = h.start_graph(GRAPH, 1, b"{}").await;
    let _built = h.pump_one_wake_up(None).await.expect("the build wake-up");
    let not_begun = claim_one_attempt(&h).await;
    let begun = h.claim_and_begin_one_task().await.expect("the begun step");
    let (watcher, stopper, releaser) = (
        h.db.connect().await,
        h.db.connect().await,
        h.db.connect().await,
    );
    let ended = begin_the_stop_of_steps(&stopper, run, &not_begun).await;
    assert_eq!(ended, "APPLIED");

    let release = async {
        releaser
            .query_one(
                "SELECT perennial.perennial_release_begun_attempt($1, $2, $3)",
                &[
                    &begun.claimed.task_run_id,
                    &h.ids.worker_id,
                    &begun.claimed.claim_generation,
                ],
            )
            .await
    };
    let rest_of_the_turn = async {
        let asked = stopper
            .execute(
                "UPDATE perennial.perennial_attempt_queue \
                 SET state = 5::smallint, stop_cause = 4::smallint, \
                     stop_requested_at = greatest(perennial.perennial_clock_timestamp(), begun_at) \
                 WHERE task_run_id = $1 AND state = 3",
                &[&begun.claimed.task_run_id],
            )
            .await;
        (asked, commit_owing(&stopper).await)
    };
    let needle = "perennial_release_begun_attempt";
    let sessions = beside_or_after(&watcher, needle, release, rest_of_the_turn);
    let (released, (asked, committed)) = both_end(sessions).await;

    let released = released.map(|row| row.get::<_, String>(0));
    let report = format!(
        "the release of the begun step: {:?}; the stop request of the turn: {:?}; the commit of \
         the turn: {:?}",
        released.as_ref().map_err(told),
        asked.as_ref().map_err(told),
        committed.as_ref().map_err(told),
    );
    assert!(
        matches!(released.as_deref(), Ok("RELEASED")) && asked.is_ok() && committed.is_ok(),
        "{report}"
    );
    assert_eq!(use_of_each_pool(&h).await, each_of(1, 0), "{report}");
    h.teardown().await;
}

/// The default of the database: a transaction with no setting, as a statement in
/// autocommit has none, returns a permit in the statement that releases the
/// claim. It can never lose one.
#[tokio::test]
async fn a_bare_transaction_returns_a_permit_at_once_and_an_owing_one_at_its_commit() {
    let h = with_two_due_steps(HarnessConfig::default().with_cluster_cap(8, 1)).await;
    let claimed = claim_one_attempt(&h).await;
    let (watcher, session) = (h.db.connect().await, h.db.connect().await);

    session.batch_execute("BEGIN").await.expect("a bare begin");
    let _released = release_on(&session, &h, &claimed)
        .await
        .expect("the release in a bare transaction");
    assert_eq!(locked_stripes(&watcher).await, 1, "the return was made");
    session.batch_execute("ROLLBACK").await.expect("rollback");

    begin_owing(&session).await;
    let _released = release_on(&session, &h, &claimed)
        .await
        .expect("the release in an owing transaction");
    assert_eq!(locked_stripes(&watcher).await, 0, "the return is owed");
    commit_owing(&session).await.expect("commit");
    assert_eq!(use_of_each_pool(&h).await, each_of(1, 0));
    h.teardown().await;
}
