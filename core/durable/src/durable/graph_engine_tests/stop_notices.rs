//! Live PostgreSQL tests of the stop notice: when an ending run or a `stop_steps` requests the stop of a begun step attempt, the transaction owes the worker of the attempt one notice that names the attempt and the cause, as the cancel of one task run does.

use crate::durable::frontier::{
    run_durable_wake_up, DurableContext, DurableRunOptions, DurableTaskRequest,
};
use crate::durable::{DurableBodyResult, DurableTurnOutcome};
use crate::durable_test_support::graph_harness::{
    DurableBodyFuture, GraphTestHarness, HarnessConfig, RunningTestAttempt,
};
use crate::durable_test_support::run_end::durable_spec;
use perennial_core_model::catalog::{AttemptEndedBy, EndingTaskPolicy};
use perennial_core_model::core::declarations::WaitTarget;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::process_listener::CANCEL_CHANNEL;
use perennial_core_store::test_support::isolation::until_a_session_waits_for_a_lock;
use perennial_core_store::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphEdge, GraphEndRule, GraphNodeSpec, GraphTaskNodeSpec,
};
use perennial_core_store::workflow_engine::lifecycle::WorkflowRunCommandAction;
use std::future::Future;
use std::sync::Arc;

const GRAPH: &str = "wf.main";

const DURABLE: &str = "dur.main";

const STEP: &str = "t.slow";

const CANCEL: WorkflowRunCommandAction = WorkflowRunCommandAction::Cancel {
    running_steps: EndingTaskPolicy::IncludeRunning,
};

/// A graph and a durable function of one task step, on a database that keeps a
/// copy of each stop notice: the notice pump deletes the notices that it sends.
async fn harness() -> GraphTestHarness {
    let cfg = HarnessConfig::default().with_workflow(
        durable_spec(DURABLE).with_step_definitions(vec![WaitTarget::Task(STEP.to_owned())]),
    );
    let mut h = GraphTestHarness::new(cfg).await;
    h.register_builder(GRAPH, 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![GraphNodeSpec::task(
                1,
                "step",
                GraphTaskNodeSpec::new(STEP),
                vec![],
            )],
            end: GraphEndRule::all_of(None, vec![GraphEdge::succeeded(1)]),
        })
    });
    h.db.client()
        .batch_execute(&format!(
            "CREATE TABLE public.owed_stop_notices ( \
                 seq bigint GENERATED ALWAYS AS IDENTITY, payload text NOT NULL); \
             CREATE FUNCTION public.keep_the_stop_notice() RETURNS trigger \
                 LANGUAGE plpgsql AS $$ \
             BEGIN \
                 INSERT INTO public.owed_stop_notices (payload) VALUES (NEW.payload); \
                 RETURN NEW; \
             END $$; \
             CREATE TRIGGER keep_the_stop_notice AFTER INSERT \
                 ON perennial.perennial_notice_outbox \
                 FOR EACH ROW WHEN (NEW.channel = '{CANCEL_CHANNEL}') \
                 EXECUTE FUNCTION public.keep_the_stop_notice();"
        ))
        .await
        .expect("keep a copy of the stop notices");
    h
}

/// The payloads of the stop notices that were owed, in their order.
async fn stop_notices(h: &GraphTestHarness) -> Vec<String> {
    h.db.client()
        .query(
            "SELECT payload FROM public.owed_stop_notices ORDER BY seq",
            &[],
        )
        .await
        .expect("read the stop notices")
        .iter()
        .map(|row| row.get(0))
        .collect()
}

/// The stop notice of the attempt `step`, stopped by `cause`.
fn notice_of(step: &RunningTestAttempt, cause: AttemptEndedBy) -> String {
    format!(
        "{} {} {}",
        step.claimed.task_run_id,
        step.claimed.claim_generation,
        cause.to_db_code()
    )
}

async fn begin_the_step(h: &GraphTestHarness) -> RunningTestAttempt {
    h.claim_and_begin_one_task()
        .await
        .expect("the step waits to be claimed")
}

fn awaits_its_step(ctx: &mut DurableContext) -> DurableBodyFuture<'_> {
    Box::pin(async move {
        let step = ctx
            .start_task(DurableTaskRequest::new(STEP, b"1".to_vec()))
            .await?;
        ctx.await_step(step)?;
        Ok(DurableBodyResult::Completed(b"null".to_vec()))
    })
}

#[tokio::test]
async fn an_ending_graph_owes_one_stop_notice_for_its_running_step() {
    let h = harness().await;
    let run = h.start_graph(GRAPH, 1, b"{}").await;
    let _built = h.pump_one_wake_up(None).await.expect("the build");
    let step = begin_the_step(&h).await;
    h.command_applies(run, CANCEL).await;
    let _drained = h.pump_one_wake_up(None).await.expect("the ending");

    let expected = vec![notice_of(&step, AttemptEndedBy::WorkflowRunEnding)];
    assert_eq!(stop_notices(&h).await, expected);
    h.teardown().await;
}

#[tokio::test]
async fn an_ending_durable_run_owes_one_stop_notice_for_its_running_step() {
    let h = harness().await;
    let run = h.start_graph(DURABLE, 1, b"{}").await;
    let _started = h.durable_turn_of(DURABLE, awaits_its_step).await;
    let step = begin_the_step(&h).await;
    h.command_applies(run, CANCEL).await;
    let drained = h.durable_turn_of(DURABLE, awaits_its_step).await;
    assert!(
        matches!(drained.outcome, DurableTurnOutcome::Ending { .. }),
        "{:?}",
        drained.outcome
    );

    let expected = vec![notice_of(&step, AttemptEndedBy::WorkflowRunEnding)];
    assert_eq!(stop_notices(&h).await, expected);
    h.teardown().await;
}

#[tokio::test]
async fn a_stop_steps_owes_one_stop_notice_for_the_running_step_that_it_stops() {
    let h = harness().await;
    let _run = h.start_graph(DURABLE, 1, b"{}").await;
    let begun = h.begin_next_wake_up_of(DURABLE).await;
    let (started_tx, started_rx) = tokio::sync::oneshot::channel::<()>();
    let (release_tx, release_rx) = tokio::sync::oneshot::channel::<()>();
    let options = DurableRunOptions::for_test_url(h.db.url());
    let turn = Box::pin(run_durable_wake_up(
        Arc::clone(&h.pool),
        StatementLog::Off,
        &begun,
        &options,
        move |ctx| {
            Box::pin(async move {
                let step = ctx
                    .start_task(DurableTaskRequest::new(STEP, b"1".to_vec()))
                    .await?;
                let _ = started_tx.send(());
                let _ = release_rx.await;
                ctx.stop_steps(&[step]).await?;
                Ok(DurableBodyResult::Completed(b"null".to_vec()))
            })
        },
    ));
    let (report, step) = tokio::join!(turn, async {
        started_rx.await.expect("the step is started");
        let step = begin_the_step(&h).await;
        release_tx.send(()).expect("release the body");
        step
    });
    let report = report.expect("the wake-up");
    assert!(
        matches!(report.outcome, DurableTurnOutcome::Suspend { .. }),
        "the stop waits for the end of the attempt: {:?}",
        report.outcome
    );

    let expected = vec![notice_of(&step, AttemptEndedBy::StoppedByWorkflowCode)];
    assert_eq!(stop_notices(&h).await, expected);
    h.teardown().await;
}

/// Makes the step that waits an attempt that was sent alone, so its end locks the name of its
/// task.
async fn mark_the_waiting_step_as_sent_alone(client: &tokio_postgres::Client) {
    let marked = client
        .execute(
            "UPDATE perennial.perennial_attempt_queue SET sent_alone = 1 WHERE state = 1",
            &[],
        )
        .await
        .expect("mark the step that waits");
    assert_eq!(marked, 1);
    let on_test = client
        .execute(
            "UPDATE perennial.perennial_task_names \
             SET placement = 2, incident_streak = 1, tests_open = 1, \
                 placed_at = perennial.perennial_now() \
             WHERE name = $1",
            &[&STEP],
        )
        .await
        .expect("put the task on test");
    assert_eq!(on_test, 1);
}

/// Runs `stop` while another writer holds the name of the task, so the stop has its entries and
/// waits. The body of `running` makes a call meanwhile: the call holds its claim as its last
/// statement, with the function that every call of an attempt uses, and it is not refused.
async fn a_call_of_the_body_goes_on_beside<T>(
    h: &GraphTestHarness,
    running: &RunningTestAttempt,
    stop: impl Future<Output = T>,
) -> T {
    let mut holder = h.db.connect().await;
    mark_the_waiting_step_as_sent_alone(&holder).await;
    let holder = holder.transaction().await.expect("a transaction");
    let _held = holder
        .execute(
            "SELECT 1 FROM perennial.perennial_task_names WHERE name = $1 FOR NO KEY UPDATE",
            &[&STEP],
        )
        .await
        .expect("the name of the task");
    let observer = h.db.connect().await;
    let (stopped, ()) = tokio::join!(stop, async {
        until_a_session_waits_for_a_lock(&observer).await;
        let call = observer
            .query_one(
                "SELECT perennial.perennial_hold_claim_of_attempt( \
                     q.task_run_id, q.worker_id, q.claim_generation, q.attempt, false)::text \
                 FROM perennial.perennial_attempt_queue q WHERE q.task_run_id = $1",
                &[&running.claimed.task_run_id],
            )
            .await;
        holder.commit().await.expect("the release of the name");
        let _claim_is_held = call.expect("the stop refuses no call of the body");
    });
    stopped
}

/// Runs `stop` while another writer holds the entry of `running`, and checks that the stop
/// waits for this entry before it holds the name of the task of the step that waits: a
/// registration that adds a cap locks the entries that run, and then the names.
async fn the_stop_waits_for_the_entry_before_the_name<T>(
    h: &GraphTestHarness,
    running: &RunningTestAttempt,
    stop: impl Future<Output = T>,
) -> T {
    let mut holder = h.db.connect().await;
    mark_the_waiting_step_as_sent_alone(&holder).await;
    let holder = holder.transaction().await.expect("a transaction");
    let _held = holder
        .execute(
            "SELECT 1 FROM perennial.perennial_attempt_queue WHERE task_run_id = $1 FOR UPDATE",
            &[&running.claimed.task_run_id],
        )
        .await
        .expect("the entry that runs");
    let observer = h.db.connect().await;
    let (stopped, ()) = tokio::join!(stop, async {
        until_a_session_waits_for_a_lock(&observer).await;
        let free: i64 = observer
            .query_one(
                "SELECT count(*) FROM ( \
                     SELECT 1 FROM perennial.perennial_task_names WHERE name = $1 \
                     FOR NO KEY UPDATE SKIP LOCKED) free",
                &[&STEP],
            )
            .await
            .expect("a probe of the name")
            .get(0);
        holder.commit().await.expect("the release of the entry");
        assert_eq!(free, 1, "the stop holds the name and waits for an entry");
    });
    stopped
}

fn awaits_its_two_steps(ctx: &mut DurableContext) -> DurableBodyFuture<'_> {
    Box::pin(async move {
        let first = ctx
            .start_task(DurableTaskRequest::new(STEP, b"1".to_vec()))
            .await?;
        let second = ctx
            .start_task(DurableTaskRequest::new(STEP, b"2".to_vec()))
            .await?;
        ctx.await_step(first)?;
        ctx.await_step(second)?;
        Ok(DurableBodyResult::Completed(b"null".to_vec()))
    })
}

#[tokio::test]
async fn an_ending_durable_run_locks_the_entries_of_its_steps_before_a_task_name() {
    let h = harness().await;
    let run = h.start_graph(DURABLE, 1, b"{}").await;
    let _started = h.durable_turn_of(DURABLE, awaits_its_two_steps).await;
    let step = begin_the_step(&h).await;
    h.command_applies(run, CANCEL).await;
    let ending = h.durable_turn_of(DURABLE, awaits_its_two_steps);
    let _drained = the_stop_waits_for_the_entry_before_the_name(&h, &step, Box::pin(ending)).await;

    let expected = vec![notice_of(&step, AttemptEndedBy::WorkflowRunEnding)];
    assert_eq!(stop_notices(&h).await, expected);
    h.teardown().await;
}

/// The harness with a graph of two task steps in place of the one of a single step.
async fn harness_of_two_nodes() -> GraphTestHarness {
    let mut h = harness().await;
    h.register_builder(GRAPH, 1, |_| {
        let step =
            |seq, name: &str| GraphNodeSpec::task(seq, name, GraphTaskNodeSpec::new(STEP), vec![]);
        Ok(GraphBlueprint {
            nodes: vec![step(1, "first"), step(2, "second")],
            end: GraphEndRule::all_of(None, vec![GraphEdge::succeeded(1), GraphEdge::succeeded(2)]),
        })
    });
    h
}

#[tokio::test]
async fn an_ending_graph_locks_the_entries_of_its_steps_before_a_task_name() {
    let h = harness_of_two_nodes().await;
    let run = h.start_graph(GRAPH, 1, b"{}").await;
    let _built = h.pump_one_wake_up(None).await.expect("the build");
    let step = begin_the_step(&h).await;
    h.command_applies(run, CANCEL).await;
    let ending = h.pump_one_wake_up(None);
    let _drained = the_stop_waits_for_the_entry_before_the_name(&h, &step, Box::pin(ending))
        .await
        .expect("the ending");

    let expected = vec![notice_of(&step, AttemptEndedBy::WorkflowRunEnding)];
    assert_eq!(stop_notices(&h).await, expected);
    h.teardown().await;
}

#[tokio::test]
async fn an_ending_durable_run_lets_a_call_of_a_running_step_go_on() {
    let h = harness().await;
    let run = h.start_graph(DURABLE, 1, b"{}").await;
    let _started = h.durable_turn_of(DURABLE, awaits_its_two_steps).await;
    let step = begin_the_step(&h).await;
    h.command_applies(run, CANCEL).await;
    let ending = h.durable_turn_of(DURABLE, awaits_its_two_steps);
    let _drained = a_call_of_the_body_goes_on_beside(&h, &step, Box::pin(ending)).await;

    let expected = vec![notice_of(&step, AttemptEndedBy::WorkflowRunEnding)];
    assert_eq!(stop_notices(&h).await, expected);
    h.teardown().await;
}

#[tokio::test]
async fn an_ending_graph_lets_a_call_of_a_running_step_go_on() {
    let h = harness_of_two_nodes().await;
    let run = h.start_graph(GRAPH, 1, b"{}").await;
    let _built = h.pump_one_wake_up(None).await.expect("the build");
    let step = begin_the_step(&h).await;
    h.command_applies(run, CANCEL).await;
    let ending = h.pump_one_wake_up(None);
    let _drained = a_call_of_the_body_goes_on_beside(&h, &step, Box::pin(ending))
        .await
        .expect("the ending");

    let expected = vec![notice_of(&step, AttemptEndedBy::WorkflowRunEnding)];
    assert_eq!(stop_notices(&h).await, expected);
    h.teardown().await;
}
