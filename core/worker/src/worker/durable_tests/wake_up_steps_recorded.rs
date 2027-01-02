//! Live PostgreSQL tests of the step count in the record of a wake-up that
//! ended before its engine reported one: the reaper, the reconcile of a live
//! worker, the begin that finds an older wake-up with no record, and the end
//! that the wake-up host writes at a time limit. Each record counts the steps
//! that the wake-up started or ended.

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

use tokio::sync::mpsc;
use uuid::Uuid;

use crate::worker::recovery::owner_gone::{reap_unreaped_workers, ReapWorkersOptions};
use perennial_core_durable::durable::graph_steps::execute_graph_wake_up;
use perennial_core_durable::durable::wake_up::{release_unheld_wake_ups, WakeUpPolicy};
use perennial_core_durable::durable_test_support::graph_harness::{
    GraphTestHarness, HarnessConfig, TaskHandlerOutcome, WorkflowSpecConfig,
};
use perennial_core_durable::durable_test_support::run_end::durable_spec;
use perennial_core_durable::host::running_body::wake_up_host::{
    BodyHosting, HostedWakeUp, PostgresWakeUpCommitter, WakeUpBodyDecision, WakeUpBodyPlace,
    WakeUpCommitOutcome, WakeUpCommitRequest, WakeUpCommitter, WakeUpControlSignal, WakeUpHost,
    WakeUpSeatKind,
};
use perennial_core_durable::host::running_body::wake_up_report::WakeUpCancelCause;
use perennial_core_model::catalog::SeatEndCode;
use perennial_core_model::caught_future::caught;
use perennial_core_model::core::config::bounded::ClaimLimit;
use perennial_core_model::core::crash_points::{with_crash_plan, CrashPlan, CrashPoint};
use perennial_core_store::broker::claims::{claim_wake_ups, ClaimWakeUpsRequest};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::terminalization::LostWorkCause;
use perennial_core_store::feed::event::{FeedEvent, WorkflowRunEvent};
use perennial_core_store::test_support::registries::registration_of;
use perennial_core_store::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphEdge, GraphEndRule, GraphNodeSpec, GraphTaskNodeSpec,
};
use perennial_core_store::workflow_engine::unbegun_wake_up::{BegunWakeUp, WakeUpReleaseOutcome};

/// The durable function of these tests.
const FLOW: &str = "dur.lost";
/// A graph of three tasks, each of which needs the one before it.
const GRAPH: &str = "wf.lost";

async fn fixture() -> GraphTestHarness {
    let cfg = HarnessConfig::default()
        .with_workflow(durable_spec(FLOW))
        .with_workflow(WorkflowSpecConfig::graph(GRAPH));
    let mut h = GraphTestHarness::new(cfg).await;
    h.register_builder(GRAPH, 1, |_| {
        let task = |step_seq, node_id: &str, name: &str, needs| {
            GraphNodeSpec::task(step_seq, node_id, GraphTaskNodeSpec::new(name), needs)
        };
        Ok(GraphBlueprint {
            nodes: vec![
                task(1, "first", "t.a", vec![]),
                task(2, "second", "t.b", vec![GraphEdge::succeeded(1)]),
                task(3, "third", "t.c", vec![GraphEdge::succeeded(2)]),
            ],
            end: GraphEndRule::all_of(Some(3), vec![GraphEdge::succeeded(3)]),
        })
    });
    h
}

/// A run of [`FLOW`] whose first wake-up recorded two steps and died with its
/// process.
async fn run_with_a_dead_wake_up(h: &GraphTestHarness) -> (Uuid, BegunWakeUp) {
    let run = h.start_graph(FLOW, 1, b"{}").await;
    let begun = h.begin_next_wake_up_of(FLOW).await;
    h.record_two_values_and_die(&begun).await;
    (run, begun)
}

/// The seat end and the step count of each wake-up record of `run`, in the
/// order of its wake-ups.
async fn records_of(h: &GraphTestHarness, run: Uuid) -> Vec<(i16, i32)> {
    h.db.client()
        .query(
            "SELECT ended_how, steps_recorded FROM perennial.perennial_workflow_run_wake_ups \
             WHERE workflow_run_id = $1 ORDER BY wake_up_generation",
            &[&run],
        )
        .await
        .expect("read the wake-up records")
        .iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect()
}

/// The record of a wake-up that ended with `seat_end` after two steps.
fn two_steps(seat_end: SeatEndCode) -> (i16, i32) {
    (seat_end.to_db_code(), 2)
}

/// Releases every wake-up that the worker of `h` claimed, as the worker does
/// after it lost a reply: it holds none of them.
async fn reconcile(h: &GraphTestHarness) -> usize {
    let held = HashSet::new();
    let cause = LostWorkCause::NotHeldByWorker;
    let own = registration_of(&h.pool, h.ids.worker_id).await;
    release_unheld_wake_ups(&h.pool, StatementLog::Off, own, &held, cause)
        .await
        .expect("the reconcile")
        .reconciled
        .released_unhosted
}

#[tokio::test]
async fn the_reaper_records_the_steps_of_a_wake_up_whose_worker_is_lost_and_so_does_its_feed_event()
{
    let h = fixture().await;
    let (run, begun) = run_with_a_dead_wake_up(&h).await;
    let dead =
        h.db.client()
            .execute(
                "UPDATE perennial.perennial_workers \
                 SET dead_at = greatest(perennial.perennial_now(), alive_at) WHERE worker_id = $1",
                &[&begun.worker_id],
            )
            .await
            .expect("declare the worker dead");
    assert_eq!(dead, 1);
    let options = ReapWorkersOptions::default();
    let _report = reap_unreaped_workers(&h.pool, StatementLog::Off, options, None)
        .await
        .expect("the reaper");
    assert_eq!(
        records_of(&h, run).await,
        vec![two_steps(SeatEndCode::WorkerLost)]
    );
    let events = perennial_core_store::feed::support::assert_pending_events_known(h.db.url()).await;
    let counts: Vec<i32> = events
        .iter()
        .filter_map(|event| match event {
            FeedEvent::WorkflowRun(WorkflowRunEvent::WakeUpEnded { run: ended, facts })
                if *ended == run =>
            {
                Some(facts.steps_recorded)
            }
            FeedEvent::WorkflowRun(_)
            | FeedEvent::TaskRun(_)
            | FeedEvent::ChildProcessIncident(_)
            | FeedEvent::ScheduleFireRefused(_)
            | FeedEvent::TaskPlacementChanged(_)
            | FeedEvent::HeldCallRefused(_) => None,
        })
        .collect();
    assert_eq!(counts, vec![2]);
    h.teardown().await;
}

#[tokio::test]
async fn the_reconcile_records_the_steps_of_a_lost_wake_up_and_writes_no_record_of_a_mere_claim() {
    let h = fixture().await;
    let (lost, _begun) = run_with_a_dead_wake_up(&h).await;
    let claimed = h.start_graph(FLOW, 1, b"{}").await;
    let claim = ClaimWakeUpsRequest {
        registration: registration_of(&h.pool, h.ids.worker_id).await,
        routes: h.all_wake_up_routes(),
        limit: ClaimLimit::from_constant(1),
        runs_held_by_worker: Vec::new(),
    };
    let taken = claim_wake_ups(&h.pool, StatementLog::Off, &claim)
        .await
        .expect("the claim")
        .claimed;
    assert_eq!(taken.len(), 1);
    assert_eq!(taken[0].workflow_run_id, claimed);
    assert_eq!(reconcile(&h).await, 2);
    assert_eq!(
        records_of(&h, lost).await,
        vec![two_steps(SeatEndCode::NotHeldByWorker)]
    );
    assert!(records_of(&h, claimed).await.is_empty());
    h.teardown().await;
}

/// A step of a test runtime plays a worker that died, so the turn that it left
/// ends as lost with its worker.
#[tokio::test]
async fn a_wake_up_released_for_a_dead_worker_ends_as_lost_with_it() {
    let h = fixture().await;
    let (lost, _begun) = run_with_a_dead_wake_up(&h).await;
    let (held, died) = (HashSet::new(), LostWorkCause::WorkerDied);
    let own = registration_of(&h.pool, h.ids.worker_id).await;
    let released = release_unheld_wake_ups(&h.pool, StatementLog::Off, own, &held, died)
        .await
        .expect("the release");
    assert_eq!(released.reconciled.released_unhosted, 1);
    assert_eq!(
        records_of(&h, lost).await,
        vec![two_steps(SeatEndCode::WorkerLost)]
    );
    h.teardown().await;
}

/// The slice of the second wake-up ends the first step and starts the second.
/// The build of the graph wrote the rows of all three steps before.
#[tokio::test]
async fn the_record_of_a_lost_graph_wake_up_counts_the_step_that_it_ended_and_the_one_it_started() {
    let h = fixture().await;
    let run = h.start_graph(GRAPH, 1, b"{}").await;
    let _built = h.pump_one_wake_up(None).await.expect("the build wake-up");
    let first = h.claim_and_begin_one_task().await.expect("the first task");
    let done = TaskHandlerOutcome::Completed(b"1".to_vec());
    h.finish_running_attempt(&first, done, None).await;
    let begun = h.begin_next_wake_up_of(GRAPH).await;
    let plan = CrashPlan::new();
    plan.arm(CrashPoint::AfterFrontierCommit);
    let slice = execute_graph_wake_up(
        &h.pool,
        StatementLog::Off,
        None,
        &begun,
        &h.builders,
        h.wake_up_options.clone(),
        None,
    );
    let died = caught(with_crash_plan(Some(plan.clone()), slice)).await;
    assert!(died.is_err(), "the process dies after the slice: {died:?}");
    assert_eq!(plan.armed(), None, "the slice was committed");
    assert_eq!(reconcile(&h).await, 1);
    assert_eq!(
        records_of(&h, run).await,
        vec![
            (SeatEndCode::Suspended.to_db_code(), 1),
            two_steps(SeatEndCode::NotHeldByWorker)
        ]
    );
    h.teardown().await;
}

/// The entry of a wake-up that nothing ended waits again. The next begin
/// writes the missing record.
#[tokio::test]
async fn a_begin_that_writes_the_record_of_an_older_wake_up_counts_the_steps_of_that_wake_up() {
    let h = fixture().await;
    let (run, _begun) = run_with_a_dead_wake_up(&h).await;
    let waits =
        h.db.client()
            .execute(
                "UPDATE perennial.perennial_wake_up_queue \
                 SET state = 1, worker_id = NULL, claim_generation = NULL, claimed_at = NULL \
                 WHERE workflow_run_id = $1",
                &[&run],
            )
            .await
            .expect("the entry waits again");
    assert_eq!(waits, 1);
    let next = h.begin_next_wake_up_of(FLOW).await;
    assert!(next.had_older_running_defect);
    assert_eq!(
        records_of(&h, run).await,
        vec![two_steps(SeatEndCode::EndNotRecorded)]
    );
    h.teardown().await;
}

/// The worker stops a wake-up. Its engine ends at the stop and reports the two
/// steps that it recorded.
#[tokio::test]
async fn the_yield_of_a_wake_up_that_its_worker_stops_records_the_steps_that_the_engine_reports() {
    let h = fixture().await;
    let (run, begun) = run_with_a_dead_wake_up(&h).await;
    let committer = PostgresWakeUpCommitter::new(Arc::clone(&h.pool), StatementLog::Off);
    let hosted = HostedWakeUp {
        dispatch: None,
        workflow_run_id: run,
        retention_class_id: begun.retention_class_id,
        worker_id: begun.worker_id,
        claim_generation: begun.claim_generation,
        seat_kind: WakeUpSeatKind::Alone,
        body_place: WakeUpBodyPlace::RuntimeTask,
        body_hosting: BodyHosting::RuntimeTasks,
        policy: WakeUpPolicy::with_crash_limit(3).expect("a policy"),
    };
    let (worker, mut control) = mpsc::channel(1);
    worker
        .send(WakeUpControlSignal::Cancel(WakeUpCancelCause::WorkerStop))
        .await
        .expect("the stop of the worker");
    let _ended = WakeUpHost::run_turn(&hosted, &committer, &mut control, |turn| async move {
        turn.cancel.cancelled().await;
        WakeUpBodyDecision::Yield { steps_recorded: 2 }
    })
    .await
    .expect("the turn");
    assert_eq!(
        records_of(&h, run).await,
        vec![two_steps(SeatEndCode::Yielded)]
    );
    h.teardown().await;
}

/// The host stops a wake-up at its time limit. The engine ends with no count,
/// so the count that the host holds (0) is not the count of the wake-up.
#[tokio::test]
async fn the_end_that_the_host_writes_at_a_time_limit_counts_the_steps_of_the_wake_up() {
    let h = fixture().await;
    let (run, begun) = run_with_a_dead_wake_up(&h).await;
    let committer = PostgresWakeUpCommitter::new(Arc::clone(&h.pool), StatementLog::Off);
    let request = WakeUpCommitRequest {
        workflow_run_id: run,
        retention_class_id: begun.retention_class_id,
        worker_id: begun.worker_id,
        claim_generation: begun.claim_generation,
        ended_how: SeatEndCode::TimeLimitOnSharedSeat,
        steps_recorded: 0,
        next_due_at: None,
        next_route_id: None,
        crash_limit: 3,
    };
    let committed = committer.commit(&request).await.expect("the end commits");
    assert_eq!(
        committed,
        WakeUpCommitOutcome::Committed(WakeUpReleaseOutcome::Released)
    );
    assert_eq!(
        records_of(&h, run).await,
        vec![two_steps(SeatEndCode::TimeLimitOnSharedSeat)]
    );
    h.teardown().await;
}
