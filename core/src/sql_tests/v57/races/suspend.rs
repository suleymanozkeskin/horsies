//! Two-session races at the suspend of a durable wake-up, at the re-arm of a
//! graph wake-up and at the timeout of a graph signal wait: a signal or a step
//! end that meets a held suspend re-arms the wake-up and is taken once, in both
//! orders, and a step end that waits for the slice of a graph is handled at
//! once.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::{DateTime, Utc};
use tokio::sync::oneshot;
use tokio_postgres::Client;
use uuid::Uuid;

use super::harness::{count, wait_until_blocked_by, wait_until_lock_waiters, Holder, LockWait};
use super::support::{
    caller_signal, checkout_statement, declared, durable_run_waiting_on, pid_in, signals_fixture,
    until_hour, APPROVAL, DURABLE, GO, GRAPH,
};
use perennial_core_db::db::IsolationLevel;
use perennial_core_durable::durable::graph_steps::{execute_graph_wake_up, GraphWakeUpOutcome};
use perennial_core_durable::durable::waits::{WaitFirstAnswer, WaitMember};
use perennial_core_durable::durable::wake_up::{suspend_wake_up, SuspendWakeUpRequest};
use perennial_core_durable::durable::{
    DurableBodyResult, DurableContext, DurableTaskRequest, DurableTurnOutcome,
};
use perennial_core_durable::durable_test_support::graph_harness::{
    DurableBodyFuture, GraphTestHarness, HarnessConfig, RunningTestAttempt, TaskHandlerOutcome,
    WorkflowSpecConfig,
};
use perennial_core_model::catalog::{AttemptEndedBy, SeatEndCode};
use perennial_core_model::core::lifecycle::AttemptFence;
use perennial_core_store::broker::core_rows::{checkout_batch, StatementLog};
use perennial_core_store::broker::terminalization::{
    end_task_run_batch_in_tx, EndBatchOptions, EndTaskRunItem, EndTaskRunKind,
};
use perennial_core_store::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphEdge, GraphEndRule, GraphNodeSpec, GraphSignalWaitNodeSpec,
    GraphTaskNodeSpec, GraphTimerTarget,
};
use perennial_core_store::workflow_engine::signals::{
    apply_signal_locked_in_tx, commit_signal_tx, lock_run_exclusive_in, send_signal,
    SignalApplyOutcome, SignalDedup, SignalDelivery, SignalSendAnswer,
};
use perennial_core_store::workflow_engine::unbegun_wake_up::{BegunWakeUp, WakeUpReleaseOutcome};

/// A graph whose one node waits one second for the signal [`APPROVAL`]: the
/// loop of rounds moves the test clock one second a round, and the start of
/// a run refuses a clock more than five minutes from its id.
const FAST_GRAPH: &str = "wf.sig_fast";
const FAST_WAIT_SECONDS: i64 = 1;

/// A graph with two tasks beside a sleep of one hour, and a third task that
/// needs the second one.
const SLEEP_GRAPH: &str = "wf.sleep_beside";

/// The rounds of the loops that race a sender against a suspend or a timer.
const STRESS_ROUNDS: usize = 200;
/// The seconds that pass a wait of one hour.
const PAST_THE_HOUR_SECONDS: i64 = 3_601;

async fn fixture() -> GraphTestHarness {
    let h = signals_fixture().await;
    h.install_test_clock().await;
    h
}

/// The suspend of `begun` with nothing left to wait for: the entry goes.
fn suspend_request(begun: &BegunWakeUp) -> SuspendWakeUpRequest {
    SuspendWakeUpRequest {
        workflow_run_id: begun.workflow_run_id,
        retention_class_id: begun.retention_class_id,
        worker_id: begun.worker_id,
        claim_generation: begun.claim_generation,
        steps_recorded: 0,
        next_due_at: None,
        next_route_id: None,
    }
}

/// A run of [`DURABLE`] with an open wait for [`GO`], and its next wake-up
/// begun for a reason other than the wait's timer: the code of that wake-up
/// has run and reaches its suspend.
async fn durable_at_its_suspend(h: &GraphTestHarness) -> (Uuid, BegunWakeUp) {
    let run = durable_run_waiting_on(h, vec![declared(GO)]).await;
    let observer = h.db.connect().await;
    observer
        .execute(
            "UPDATE perennial.perennial_wake_up_queue SET due_at = perennial.perennial_now() \
             WHERE workflow_run_id = $1",
            &[&run],
        )
        .await
        .expect("make the wake-up due, as another wake reason does");
    let begun = h.begin_next_wake_up_of(DURABLE).await;
    (run, begun)
}

/// Runs the suspend of `begun` in the open transaction of `holder`, as the
/// release function of a wake-up runs it; the transaction is not committed.
async fn suspend_in_holder(holder: &Holder, begun: &BegunWakeUp) -> String {
    holder.begin().await;
    holder
        .query(
            "SELECT perennial.perennial_release_wake_up($1, $2, $3, $4, $5::smallint, NULL, NULL, 0, NULL)",
            &[
                &begun.workflow_run_id,
                &begun.retention_class_id,
                &begun.worker_id,
                &begun.claim_generation,
                &SeatEndCode::Suspended.to_db_code(),
            ],
        )
        .await
        .first()
        .map(|row| row.get(0))
        .expect("one status row")
}

/// The wake-up entry of `run`: its state and its due time; none when absent.
async fn wake_up_entry(observer: &Client, run: Uuid) -> Option<(i16, DateTime<Utc>)> {
    observer
        .query_opt(
            "SELECT state, due_at FROM perennial.perennial_wake_up_queue WHERE workflow_run_id = $1",
            &[&run],
        )
        .await
        .expect("read the wake-up entry")
        .map(|row| (row.get(0), row.get(1)))
}

async fn database_now(observer: &Client) -> DateTime<Utc> {
    observer
        .query_one("SELECT perennial.perennial_now()", &[])
        .await
        .expect("the database time")
        .get(0)
}

/// The member that the next wake-up's wait for first takes.
async fn next_wait_takes(h: &GraphTestHarness, members: Vec<WaitMember>) -> WaitFirstAnswer {
    let taken: Arc<Mutex<Option<WaitFirstAnswer>>> = Arc::new(Mutex::new(None));
    let seen = Arc::clone(&taken);
    let report = h
        .durable_turn_of(DURABLE, move |ctx| {
            Box::pin(async move {
                let answer = ctx.wait_first(&members, until_hour()).await?;
                *seen.lock().expect("seen") = Some(answer);
                Ok(DurableBodyResult::Completed(b"null".to_vec()))
            })
        })
        .await;
    assert!(
        matches!(report.outcome, DurableTurnOutcome::Completed { .. }),
        "got {:?}",
        report.outcome
    );
    let answer = taken.lock().expect("taken").take();
    answer.expect("the wait answered")
}

/// The signals of `run` that were delivered and are still not consumed.
async fn unconsumed_signals(observer: &Client, run: Uuid) -> i64 {
    count(
        observer,
        "SELECT count(*) FROM perennial.perennial_workflow_run_signals \
         WHERE workflow_run_id = $1 AND accept_answer = 1 AND consumed_by_step_seq IS NULL",
        &[&run],
    )
    .await
}

/// After a race at the suspend of `run`: the wake-up entry waits, due now,
/// and the next wake-up takes the signal once and leaves none behind.
async fn assert_the_signal_is_taken_once(h: &GraphTestHarness, run: Uuid) {
    let observer = h.db.connect().await;
    let (state, due_at) = wake_up_entry(&observer, run)
        .await
        .expect("a wake-up entry: no wake was lost");
    assert_eq!(state, 1, "the entry waits for a claim");
    assert!(due_at <= database_now(&observer).await, "and is due");
    let taken = next_wait_takes(h, vec![declared(GO)]).await;
    assert!(
        matches!(taken, WaitFirstAnswer::SignalReceived { member: 0, .. }),
        "got {taken:?}"
    );
    assert_eq!(unconsumed_signals(&observer, run).await, 0);
    let consumed = count(
        &observer,
        "SELECT count(*) FROM perennial.perennial_workflow_run_signals \
         WHERE workflow_run_id = $1 AND consumed_by_step_seq IS NOT NULL",
        &[&run],
    )
    .await;
    assert_eq!(consumed, 1, "the signal is consumed once");
}

#[tokio::test]
async fn a_signal_that_waits_for_a_held_durable_suspend_re_arms_the_wake_up_and_is_taken_once() {
    let h = fixture().await;
    let (run, begun) = durable_at_its_suspend(&h).await;
    let observer = h.db.connect().await;
    let suspend = Holder::connect(h.db.url()).await;
    assert_eq!(suspend_in_holder(&suspend, &begun).await, "SUSPENDED");
    let signal = caller_signal(&h, run, DURABLE, GO, SignalDedup::ByRequestId);
    let (answer, ()) = tokio::join!(
        send_signal(&h.pool, StatementLog::Off, None, None, &signal),
        async {
            let _sender_waits =
                wait_until_blocked_by(&observer, suspend.pid(), LockWait::AnyLock).await;
            suspend.commit().await;
        }
    );
    let answer = answer.expect("the signal");
    assert!(
        matches!(
            answer,
            SignalSendAnswer::Accepted {
                delivery: SignalDelivery::Delivered,
                ..
            }
        ),
        "the open wait takes the signal: {answer:?}"
    );
    assert_the_signal_is_taken_once(&h, run).await;
    h.teardown().await;
}

#[tokio::test]
async fn a_durable_suspend_that_waits_for_a_held_signal_is_released_and_the_signal_is_taken_once() {
    let h = fixture().await;
    let (run, begun) = durable_at_its_suspend(&h).await;
    let observer = h.db.connect().await;
    let signal = caller_signal(&h, run, DURABLE, GO, SignalDedup::ByRequestId);
    let deadline = h.pool.caller_work_deadline();
    let mut conn = checkout_batch(&h.pool, checkout_statement(), deadline)
        .await
        .expect("a connection");
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin");
    let sender = pid_in(&mut tx, deadline).await;
    lock_run_exclusive_in(&mut tx, StatementLog::Off, run, deadline)
        .await
        .expect("lock X");
    let written = apply_signal_locked_in_tx(&mut tx, StatementLog::Off, None, &signal, deadline)
        .await
        .expect("the signal");
    assert!(matches!(written, SignalApplyOutcome::Written(_)));
    let request = suspend_request(&begun);
    let (released, ()) = tokio::join!(
        suspend_wake_up(&h.pool, StatementLog::Off, &request),
        async {
            let _suspend_waits = wait_until_blocked_by(&observer, sender, LockWait::AnyLock).await;
            commit_signal_tx(tx, deadline)
                .await
                .expect("commit the signal");
        }
    );
    assert_eq!(
        released.expect("the suspend"),
        WakeUpReleaseOutcome::Released,
        "a signal that arrived before the suspend commits keeps the wake-up"
    );
    assert_the_signal_is_taken_once(&h, run).await;
    h.teardown().await;
}

#[tokio::test]
async fn a_signal_and_a_durable_suspend_that_run_at_once_lose_no_signal_in_two_hundred_rounds() {
    let h = fixture().await;
    for round in 0..STRESS_ROUNDS {
        let (run, begun) = durable_at_its_suspend(&h).await;
        let signal = caller_signal(&h, run, DURABLE, GO, SignalDedup::ByRequestId);
        let request = suspend_request(&begun);
        let (suspended, sent) = tokio::join!(
            suspend_wake_up(&h.pool, StatementLog::Off, &request),
            send_signal(&h.pool, StatementLog::Off, None, None, &signal),
        );
        suspended.unwrap_or_else(|error| panic!("round {round}: the suspend: {error}"));
        sent.unwrap_or_else(|error| panic!("round {round}: the signal: {error}"));
        assert_the_signal_is_taken_once(&h, run).await;
    }
    h.teardown().await;
}

/// A durable function that starts one queued step and waits for it.
fn waits_for_its_step(ctx: &mut DurableContext) -> DurableBodyFuture<'_> {
    Box::pin(async move {
        let handle = ctx
            .start_task(DurableTaskRequest::new("t.a", b"1".to_vec()))
            .await?;
        ctx.wait_first(&[WaitMember::Step(handle)], until_hour())
            .await?;
        Ok(DurableBodyResult::Completed(b"null".to_vec()))
    })
}

/// A run of [`DURABLE`] with its queued step running, and its next wake-up
/// begun after the wait's hour: the wake-up reaches its suspend.
async fn durable_with_a_running_step(
    h: &GraphTestHarness,
) -> (Uuid, BegunWakeUp, RunningTestAttempt) {
    let run = h.start_graph(DURABLE, 1, b"{}").await;
    let first = h.durable_turn_of(DURABLE, waits_for_its_step).await;
    assert!(matches!(first.outcome, DurableTurnOutcome::Suspend { .. }));
    let step = h.claim_and_begin_one_task().await.expect("the step runs");
    h.advance_clock(PAST_THE_HOUR_SECONDS).await;
    let begun = h.begin_next_wake_up_of(DURABLE).await;
    (run, begun, step)
}

/// The worker's end of a running step attempt, completed.
fn step_end(h: &GraphTestHarness, running: &RunningTestAttempt) -> EndTaskRunItem {
    EndTaskRunItem {
        task_run_id: running.claimed.task_run_id,
        retention_class_id: running.claimed.retention_class_id,
        ended_by: AttemptEndedBy::Worker,
        fence: Some(AttemptFence {
            task_run_id: running.claimed.task_run_id,
            claim_generation: running.claimed.claim_generation,
            worker_id: h.ids.worker_id,
            attempt: running.claimed.attempt,
        }),
        seat_end: Some(SeatEndCode::BodyEnded),
        exit_facts: None,
        key: perennial_core_store::broker::terminalization::RunKey::NoKey,
        codec_root: Some(running.ctx.tree_root),
        kind: EndTaskRunKind::Completed {
            result: Some(perennial_core_model::core::value_codec::PlainStoredValue::of_plain(b"1")),
        },
    }
}

/// After a race at the suspend: the entry waits, due now, and the next
/// wake-up reads the ended step once.
async fn assert_the_step_end_is_taken_once(h: &GraphTestHarness, run: Uuid) {
    let observer = h.db.connect().await;
    let (state, due_at) = wake_up_entry(&observer, run)
        .await
        .expect("a wake-up entry: no wake was lost");
    assert_eq!(state, 1, "the entry waits for a claim");
    assert!(due_at <= database_now(&observer).await, "and is due");
    let report = h.durable_turn_of(DURABLE, waits_for_its_step).await;
    assert!(
        matches!(report.outcome, DurableTurnOutcome::Completed { .. }),
        "the wait answers the ended step: {:?}",
        report.outcome
    );
    let ends = count(
        &observer,
        "SELECT count(*) FROM perennial.perennial_task_run_ends e \
         JOIN perennial.perennial_task_runs t ON t.id = e.task_run_id WHERE t.workflow_run_id = $1",
        &[&run],
    )
    .await;
    assert_eq!(ends, 1, "the step ended once");
}

#[tokio::test]
async fn a_step_end_that_waits_for_a_held_durable_suspend_re_arms_the_wake_up() {
    let h = fixture().await;
    let (run, begun, step) = durable_with_a_running_step(&h).await;
    let observer = h.db.connect().await;
    let suspend = Holder::connect(h.db.url()).await;
    assert_eq!(suspend_in_holder(&suspend, &begun).await, "SUSPENDED");
    let (finished, ()) = tokio::join!(
        h.finish_running_attempt(&step, TaskHandlerOutcome::Completed(b"1".to_vec()), None),
        async {
            let _end_waits =
                wait_until_blocked_by(&observer, suspend.pid(), LockWait::AnyLock).await;
            suspend.commit().await;
        }
    );
    let () = finished;
    assert_the_step_end_is_taken_once(&h, run).await;
    h.teardown().await;
}

#[tokio::test]
async fn a_durable_suspend_that_waits_for_a_held_step_end_is_released_and_the_end_is_taken_once() {
    let h = fixture().await;
    let (run, begun, step) = durable_with_a_running_step(&h).await;
    let observer = h.db.connect().await;
    let deadline = h.pool.caller_work_deadline();
    let mut conn = checkout_batch(&h.pool, checkout_statement(), deadline)
        .await
        .expect("a connection");
    let mut tx = conn
        .begin_owing_permit_returns(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin");
    let ender = pid_in(&mut tx, deadline).await;
    let ended = end_task_run_batch_in_tx(
        &mut tx,
        StatementLog::Off,
        None,
        &[step_end(&h, &step)],
        EndBatchOptions::default(),
        deadline,
    )
    .await
    .expect("the end of the step");
    assert!(ended
        .results
        .iter()
        .all(|(_, outcome)| outcome.is_applied_or_already()));
    let request = suspend_request(&begun);
    let (released, ()) = tokio::join!(
        suspend_wake_up(&h.pool, StatementLog::Off, &request),
        async {
            let _suspend_waits = wait_until_blocked_by(&observer, ender, LockWait::AnyLock).await;
            tx.commit(deadline).await.expect("commit the end");
        }
    );
    assert_eq!(
        released.expect("the suspend"),
        WakeUpReleaseOutcome::Released,
        "a step end that commits before the suspend keeps the wake-up"
    );
    assert_the_step_end_is_taken_once(&h, run).await;
    h.teardown().await;
}

async fn sleep_graph_fixture() -> GraphTestHarness {
    let cfg = HarnessConfig::default().with_workflow(WorkflowSpecConfig::graph(SLEEP_GRAPH));
    let mut h = GraphTestHarness::new(cfg).await;
    h.register_builder(SLEEP_GRAPH, 1, |_| {
        let hour = GraphTimerTarget::after_duration(Duration::from_secs(3_600));
        let task = |step_seq, node_id: &str, name: &str, needs| {
            GraphNodeSpec::task(step_seq, node_id, GraphTaskNodeSpec::new(name), needs)
        };
        Ok(GraphBlueprint {
            nodes: vec![
                GraphNodeSpec::sleep(1, "sleep", hour, vec![]),
                task(2, "first", "t.a", vec![]),
                task(3, "second", "t.b", vec![]),
                task(4, "third", "t.c", vec![GraphEdge::succeeded(3)]),
            ],
            end: GraphEndRule::all_of(
                Some(4),
                vec![
                    GraphEdge::succeeded(1),
                    GraphEdge::succeeded(2),
                    GraphEdge::succeeded(4),
                ],
            ),
        })
    });
    h
}

/// A run of [`SLEEP_GRAPH`] with its first task ended and its second task
/// running, and the wake-up of that end begun.
async fn sleep_graph_at_its_first_end(
    h: &GraphTestHarness,
) -> (Uuid, BegunWakeUp, RunningTestAttempt) {
    let run = h.start_graph(SLEEP_GRAPH, 1, b"{}").await;
    let (_, built) = h.pump_one_wake_up(None).await.expect("the build wake-up");
    assert!(
        matches!(built, GraphWakeUpOutcome::ReArmed { .. }),
        "the graph is built and its sleep is open: {built:?}"
    );
    let one = h.claim_and_begin_one_task().await.expect("one task runs");
    let other = h.claim_and_begin_one_task().await.expect("both tasks run");
    let (first, second) = match one.ctx.task_name == "t.a" {
        true => (one, other),
        false => (other, one),
    };
    let done = TaskHandlerOutcome::Completed(b"1".to_vec());
    h.finish_running_attempt(&first, done, None).await;
    let begun = h.begin_next_wake_up_of(SLEEP_GRAPH).await;
    (run, begun, second)
}

/// The slice of a graph wake-up and its re-arm are two transactions. The end
/// of a step that waits for the slice commits between them: the re-arm finds
/// it in the inbox and names no later time.
#[tokio::test]
async fn a_step_end_that_waits_for_a_graph_slice_is_handled_at_once_and_not_at_the_next_timer() {
    let h = sleep_graph_fixture().await;
    let (run, begun, second) = sleep_graph_at_its_first_end(&h).await;
    let observer = h.db.connect().await;
    let gate = Holder::connect(h.db.url()).await;
    gate.lock_run_session(run).await;
    let (slice_waits, end_the_second) = oneshot::channel::<()>();
    let (wake_up, (), ()) = tokio::join!(
        execute_graph_wake_up(
            &h.pool,
            StatementLog::Off,
            None,
            &begun,
            &h.builders,
            h.wake_up_options.clone(),
            None,
        ),
        async {
            end_the_second.await.expect("the slice waits for the gate");
            let done = TaskHandlerOutcome::Completed(b"1".to_vec());
            h.finish_running_attempt(&second, done, None).await;
        },
        async {
            let _slice = wait_until_blocked_by(&observer, gate.pid(), LockWait::Advisory).await;
            slice_waits.send(()).expect("end the second task");
            wait_until_lock_waiters(&observer, LockWait::Advisory, 2).await;
            gate.unlock_run_session(run).await;
        }
    );
    let outcome = wake_up.expect("the wake-up");
    assert!(
        matches!(outcome, GraphWakeUpOutcome::ReArmed { .. }),
        "the slice saw the end of the first task and the open sleep: {outcome:?}"
    );
    let (state, due_at) = wake_up_entry(&observer, run)
        .await
        .expect("a wake-up entry: the sleep is open");
    assert_eq!(state, 1, "the entry waits for a claim");
    assert!(
        due_at <= database_now(&observer).await,
        "the end of the second task waits in the inbox, and the entry is due at {due_at}"
    );
    let _applied = h.pump_one_wake_up(None).await.expect("the wake-up is due");
    let third = h.claim_and_begin_one_task().await.expect("the third task");
    assert_eq!(third.ctx.task_name, "t.c");
    h.teardown().await;
}

/// A run of `workflow` with its signal wait open, and its next wake-up begun
/// after `pass_seconds`: the wake-up resolves the wait by its timer.
async fn graph_at_its_timeout(
    h: &GraphTestHarness,
    workflow: &str,
    pass_seconds: i64,
) -> (Uuid, BegunWakeUp) {
    let run = h.start_graph(workflow, 1, b"{}").await;
    let _built = h.pump_one_wake_up(None).await.expect("the build wake-up");
    h.advance_clock(pass_seconds).await;
    let begun = h.begin_next_wake_up_of(workflow).await;
    (run, begun)
}

/// The `outcome_kind` of a wait that its timer ended.
const TIMER_OUTCOME_KIND: i16 = 2;

/// The wait of `run` has one outcome: a signal took it, or its timer ended
/// it, and the signal is consumed exactly when the signal took it.
async fn assert_one_outcome_of_the_wait(h: &GraphTestHarness, run: Uuid) -> i16 {
    let observer = h.db.connect().await;
    let kinds: Vec<i16> = observer
        .query(
            "SELECT CASE WHEN outcome_signal_seq IS NULL THEN 2 ELSE 1 END::smallint \
             FROM perennial.perennial_workflow_run_steps \
             WHERE workflow_run_id = $1 AND step_seq = 1 \
               AND num_nonnulls(envelope, outcome_signal_seq) = 1",
            &[&run],
        )
        .await
        .expect("read the outcomes of the wait")
        .iter()
        .map(|row| row.get(0))
        .collect();
    assert_eq!(kinds.len(), 1, "one outcome of the wait: {kinds:?}");
    let consumed = count(
        &observer,
        "SELECT count(*) FROM perennial.perennial_workflow_run_signals \
         WHERE workflow_run_id = $1 AND consumed_by_step_seq IS NOT NULL",
        &[&run],
    )
    .await;
    let signal_took_it = kinds[0] == 1;
    assert_eq!(
        consumed,
        i64::from(signal_took_it),
        "the signal is consumed exactly when it resolved the wait"
    );
    kinds[0]
}

#[tokio::test]
async fn a_signal_that_races_the_timeout_of_a_graph_signal_wait_gives_one_outcome() {
    let h = fixture().await;
    let (run, begun) = graph_at_its_timeout(&h, GRAPH, PAST_THE_HOUR_SECONDS).await;
    let observer = h.db.connect().await;
    let signal = caller_signal(&h, run, GRAPH, APPROVAL, SignalDedup::ByRequestId);
    let deadline = h.pool.caller_work_deadline();
    let mut conn = checkout_batch(&h.pool, checkout_statement(), deadline)
        .await
        .expect("a connection");
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin");
    let sender = pid_in(&mut tx, deadline).await;
    lock_run_exclusive_in(&mut tx, StatementLog::Off, run, deadline)
        .await
        .expect("lock X");
    let written = apply_signal_locked_in_tx(&mut tx, StatementLog::Off, None, &signal, deadline)
        .await
        .expect("the signal");
    assert!(matches!(written, SignalApplyOutcome::Written(_)));
    let (wake_up, ()) = tokio::join!(
        execute_graph_wake_up(
            &h.pool,
            StatementLog::Off,
            None,
            &begun,
            &h.builders,
            h.wake_up_options.clone(),
            None,
        ),
        async {
            let _wake_up_waits = wait_until_blocked_by(&observer, sender, LockWait::AnyLock).await;
            commit_signal_tx(tx, deadline)
                .await
                .expect("commit the signal");
        }
    );
    wake_up.expect("the wake-up");
    let kind = assert_one_outcome_of_the_wait(&h, run).await;
    // The signal arrived at or after the due time of the wait (the clock passed
    // the due time before the signal was written), so the timer answers the
    // wait although the signal committed first, and the signal stays buffered.
    let times = observer
        .query_one(
            "SELECT s.arrived_at >= st.due_at AS arrived_after_due \
             FROM perennial.perennial_workflow_run_signals s \
             JOIN perennial.perennial_workflow_run_steps st \
               ON st.workflow_run_id = s.workflow_run_id AND st.step_seq = 1 \
             WHERE s.workflow_run_id = $1",
            &[&run],
        )
        .await
        .expect("read the arrival time and the due time");
    assert!(
        times.get::<_, bool>(0),
        "the signal of this order arrived at or after the due time"
    );
    assert_eq!(kind, TIMER_OUTCOME_KIND, "the timer answers the wait");
    h.teardown().await;
}

#[tokio::test]
async fn a_signal_and_the_timer_of_a_graph_signal_wait_that_run_at_once_give_one_outcome_in_two_hundred_rounds(
) {
    let h = fast_graph_fixture().await;
    for round in 0..STRESS_ROUNDS {
        let (run, begun) = graph_at_its_timeout(&h, FAST_GRAPH, FAST_WAIT_SECONDS).await;
        let signal = caller_signal(&h, run, FAST_GRAPH, APPROVAL, SignalDedup::ByRequestId);
        let (wake_up, sent) = tokio::join!(
            execute_graph_wake_up(
                &h.pool,
                StatementLog::Off,
                None,
                &begun,
                &h.builders,
                h.wake_up_options.clone(),
                None,
            ),
            send_signal(&h.pool, StatementLog::Off, None, None, &signal),
        );
        wake_up.unwrap_or_else(|error| panic!("round {round}: the wake-up: {error}"));
        // A signal that the ended run refuses is a valid answer of the race.
        let _answer = sent;
        let _kind = assert_one_outcome_of_the_wait(&h, run).await;
    }
    h.teardown().await;
}

async fn fast_graph_fixture() -> GraphTestHarness {
    let cfg = HarnessConfig::default()
        .with_workflow(WorkflowSpecConfig::graph(FAST_GRAPH).with_signal(APPROVAL, 8));
    let mut h = GraphTestHarness::new(cfg).await;
    h.install_test_clock().await;
    h.register_builder(FAST_GRAPH, 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![GraphNodeSpec::signal_wait(
                1,
                "wait_approval",
                GraphSignalWaitNodeSpec {
                    signal_name: APPROVAL.to_owned(),
                    match_key_rule: perennial_core_model::core::keys::MatchKeyRule::NotTaken,
                    match_key:
                        perennial_core_store::workflow_engine::signals::WaitMatchKey::NotGiven,
                    until: GraphTimerTarget::after_duration(Duration::from_secs(1)),
                    publish_as: None,
                },
                vec![],
            )],
            end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
        })
    });
    h
}
