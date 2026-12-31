//! Live PostgreSQL tests of the route, the priority and the due time that the
//! wake-up entry of a run takes: at a re-arm to a timer, at a new segment, at
//! a command while the next wake-up must run alone, at the release of a
//! wake-up that reached no child, and at the keep of a confirmation whose run
//! moves to a version on another queue.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use chrono::{TimeDelta, Utc};
use uuid::Uuid;

use super::{
    begin_wake_up, keep_wake_up_for_fresh_confirmation, rearm_wake_up,
    record_wake_up_crash_or_quarantine, release_unreached_confirmation, release_unreached_wake_up,
    BeginWakeUpOutcome, BeginWakeUpRequest, FreshConfirmationOutcome, FreshConfirmationRequest,
    RearmWakeUpRequest, WakeUpCrashRecordRequest, WakeUpFailureKind,
};
use crate::durable::DurableTurnOutcome;
use crate::durable_test_support::graph_harness::{
    GraphTestHarness, HarnessConfig, WorkflowSpecConfig,
};
use perennial_core_model::catalog::{ChildProcessExitKind, EndingTaskPolicy, SeatEndCode};
use perennial_core_model::core::config::bounded::ClaimLimit;
use perennial_core_model::core::declarations::WorkflowForm;
use perennial_core_model::core::task::execution::ExecutionMode;
use perennial_core_store::broker::claims::{claim_wake_ups, ClaimWakeUpsRequest, ClaimedWakeUp};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::enqueue_task::NoticeDrain;
use perennial_core_store::test_support::registries::registration_of;
use perennial_core_store::workflow_engine::lifecycle::{CommandAnswer, WorkflowRunCommandAction};
use perennial_core_store::workflow_engine::start::{
    prepare_workflow_start, PrepareWorkflowStartConfig, WorkflowStartItem,
};
use perennial_core_store::workflow_engine::start_statement::{start_workflow, StartMode};
use perennial_core_store::workflow_engine::unbegun_wake_up::{
    BegunWakeUp, StepsRecorded, WakeUpExitFacts, WakeUpReleaseOutcome,
};

/// The durable function of these tests, with two versions on shared async
/// wake-ups.
const FLOW: &str = "dur.moved";
/// The queue of the wake-ups of version 1, and their priority.
const FIRST_QUEUE: &str = "first";
const FIRST_PRIORITY: i16 = 50;
/// The queue of the wake-ups of version 2, and their priority.
const SECOND_QUEUE: &str = "second";
const SECOND_PRIORITY: i16 = 20;
/// The permits of each of the two queues.
const PERMITS: i32 = 2;
/// The crash limit of the losses in these tests: no loss reaches it.
const CRASH_LIMIT: i16 = 3;

fn version(number: i16) -> WorkflowSpecConfig {
    WorkflowSpecConfig {
        form: WorkflowForm::DurableFunction,
        version: number,
        ..WorkflowSpecConfig::graph(FLOW)
    }
}

async fn fixture() -> GraphTestHarness {
    let cfg = HarnessConfig::default()
        .with_capped_queue(FIRST_QUEUE, PERMITS)
        .with_capped_queue(SECOND_QUEUE, PERMITS)
        .with_workflow(version(1).with_wake_ups_on(FIRST_QUEUE, FIRST_PRIORITY))
        .with_workflow(version(2).with_wake_ups_on(SECOND_QUEUE, SECOND_PRIORITY));
    GraphTestHarness::new(cfg).await
}

/// The place of a wake-up entry among the claim routes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Place {
    /// The version and the execution mode of the entry's route.
    version: i16,
    mode: ExecutionMode,
    priority: i16,
}

/// The place of a wake-up of version 1 that runs alone.
const ALONE_ON_1: Place = Place {
    version: 1,
    mode: ExecutionMode::Isolated,
    priority: FIRST_PRIORITY,
};
/// The place of a wake-up of version 2 that runs alone.
const ALONE_ON_2: Place = Place {
    version: 2,
    mode: ExecutionMode::Isolated,
    priority: SECOND_PRIORITY,
};
/// The place of a wake-up of version 1 in its declared mode.
const DECLARED_ON_1: Place = Place {
    version: 1,
    mode: ExecutionMode::SharedAsync,
    priority: FIRST_PRIORITY,
};

async fn place_of(h: &GraphTestHarness, run: Uuid) -> Place {
    let row =
        h.db.client()
            .query_one(
                "SELECT v.version, r.execution_mode, q.priority \
                 FROM perennial.perennial_wake_up_queue q \
                 JOIN perennial.perennial_claim_routes r ON r.route_id = q.route_id \
                 JOIN perennial.perennial_workflow_versions v \
                   ON v.workflow_version_id = r.workflow_version_id \
                 WHERE q.workflow_run_id = $1",
                &[&run],
            )
            .await
            .expect("the wake-up entry of the run");
    Place {
        version: row.get(0),
        mode: ExecutionMode::from_db_code(row.get(1)).expect("a known execution mode"),
        priority: row.get(2),
    }
}

/// Claims the next due wake-up as a worker that serves both versions on
/// every route; `None` when no claim finds one.
async fn claim_next(h: &GraphTestHarness) -> Option<ClaimedWakeUp> {
    let request = ClaimWakeUpsRequest {
        registration: registration_of(&h.pool, h.ids.worker_id).await,
        routes: h.all_wake_up_routes(),
        limit: ClaimLimit::from_constant(1),
        runs_held_by_worker: Vec::new(),
    };
    claim_wake_ups(&h.pool, StatementLog::Off, &request)
        .await
        .expect("the claim")
        .claimed
        .into_iter()
        .next()
}

/// The exit of a child process that a signal ended.
fn killed() -> WakeUpExitFacts {
    WakeUpExitFacts::new(ChildProcessExitKind::OsSignal, Some(11)).expect("valid exit facts")
}

/// Ends `begun` as one of the suspects of a dead shared child: its next
/// wake-up runs alone, once.
async fn lose_beside_other_suspects(h: &GraphTestHarness, begun: &BegunWakeUp) {
    let loss = WakeUpCrashRecordRequest {
        workflow_run_id: begun.workflow_run_id,
        retention_class_id: begun.retention_class_id,
        worker_id: begun.worker_id,
        claim_generation: begun.claim_generation,
        crash_limit: CRASH_LIMIT,
        failure: WakeUpFailureKind::UnblamedSeatEnd {
            ended_how: SeatEndCode::LostWithSharedChildProcess,
            exit: Some(killed()),
            steps_recorded: StepsRecorded::CountFromJournal,
            next_due_at: None,
            next_route_id: None,
        },
    };
    let released = record_wake_up_crash_or_quarantine(&h.pool, StatementLog::Off, &loss)
        .await
        .expect("the loss is recorded");
    assert_eq!(released, WakeUpReleaseOutcome::Released);
}

/// Keeps `begun`, lost in a reused child that held only it, for its fresh
/// confirmation; returns the claim generation of the confirmation.
async fn keep_for_confirmation(h: &GraphTestHarness, begun: &BegunWakeUp) -> i64 {
    let request = FreshConfirmationRequest {
        workflow_run_id: begun.workflow_run_id,
        retention_class_id: begun.retention_class_id,
        worker_id: begun.worker_id,
        claim_generation: begun.claim_generation,
        exit: killed(),
        steps_recorded: StepsRecorded::CountFromJournal,
    };
    match keep_wake_up_for_fresh_confirmation(&h.pool, StatementLog::Off, &request)
        .await
        .expect("the keep")
    {
        FreshConfirmationOutcome::Kept {
            new_claim_generation,
        } => new_claim_generation,
        other @ (FreshConfirmationOutcome::AlreadyEnded
        | FreshConfirmationOutcome::LostClaim
        | FreshConfirmationOutcome::RunAbsent) => panic!("expected a kept entry, got {other:?}"),
    }
}

/// Releases `begun` with the record of a loss in a reused child that held only
/// it: the entry stays on its route, and its next wake-up is a confirmation.
async fn release_with_the_record_of_a_reused_child(h: &GraphTestHarness, begun: &BegunWakeUp) {
    let ended_how = SeatEndCode::LostInReusedChildProcess.to_db_code();
    let released: String =
        h.db.client()
            .query_one(
                "SELECT perennial.perennial_release_wake_up($1, $2, $3, $4, p_ended_how => $5, \
                         p_exit_kind => 1::smallint, p_exit_value => 9)",
                &[
                    &begun.workflow_run_id,
                    &begun.retention_class_id,
                    &begun.worker_id,
                    &begun.claim_generation,
                    &ended_how,
                ],
            )
            .await
            .expect("the release")
            .get(0);
    assert_eq!(released, "RELEASED");
}

/// Releases the confirmation that holds `claim_generation` of `run` and that
/// reached no child.
async fn release_unreached(h: &GraphTestHarness, run: Uuid, claim_generation: i64) {
    let released = release_unreached_confirmation(
        &h.pool,
        StatementLog::Off,
        run,
        h.workflow_class_id,
        h.ids.worker_id,
        claim_generation,
    )
    .await
    .expect("the release");
    assert_eq!(released, WakeUpReleaseOutcome::Released);
}

/// Releases `begun`, a wake-up that is no confirmation and that no child took.
async fn release_begun_unreached(h: &GraphTestHarness, begun: &BegunWakeUp) {
    let released = release_unreached_wake_up(
        &h.pool,
        StatementLog::Off,
        begun.workflow_run_id,
        begun.retention_class_id,
        begun.worker_id,
        begun.claim_generation,
    )
    .await
    .expect("the release");
    assert_eq!(released, WakeUpReleaseOutcome::Released);
}

async fn move_to_version_2(h: &GraphTestHarness, run: Uuid) {
    let moved = h
        .command(run, WorkflowRunCommandAction::MoveToVersion { version: 2 })
        .await;
    assert!(
        matches!(
            moved,
            Ok(CommandAnswer::VersionMoveRecorded { version: 2, .. })
        ),
        "{moved:?}"
    );
}

/// The free permits of each queue with a permit limit, by queue name.
async fn free_permits(h: &GraphTestHarness) -> Vec<(String, i64)> {
    h.db.client()
        .query(
            "SELECT q.name, sum(s.free) FROM perennial.perennial_queue_permit_stripes s \
             JOIN perennial.perennial_queue_permit_pools p ON p.pool_id = s.pool_id \
             JOIN perennial.perennial_queues q ON q.queue_id = p.queue_id \
             GROUP BY q.name ORDER BY q.name",
            &[],
        )
        .await
        .expect("read the free permits")
        .iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect()
}

#[tokio::test]
async fn a_re_arm_to_a_timer_is_due_at_once_when_work_arrived_while_the_wake_up_ran() {
    let h = fixture().await;
    let run = h.start_graph(FLOW, 1, b"{}").await;
    let begun = h.begin_next_wake_up_of(FLOW).await;
    h.command_applies(run, WorkflowRunCommandAction::Pause)
        .await;
    let request = RearmWakeUpRequest {
        workflow_run_id: run,
        retention_class_id: begun.retention_class_id,
        worker_id: begun.worker_id,
        claim_generation: begun.claim_generation,
        steps_recorded: 0,
        next_due_at: Utc::now() + TimeDelta::hours(1),
        owed_work:
            perennial_core_store::workflow_engine::unbegun_wake_up::OwedWork::MakesTheRunDueNow,
        next_route_id: None,
    };
    let released = rearm_wake_up(&h.pool, StatementLog::Off, &request)
        .await
        .expect("the re-arm");
    assert_eq!(released, WakeUpReleaseOutcome::Released);
    let due: bool = h
        .db
        .client()
        .query_one(
            "SELECT due_at <= perennial.perennial_now() FROM perennial.perennial_wake_up_queue \
                 WHERE workflow_run_id = $1",
            &[&run],
        )
        .await
        .expect("the wake-up entry of the run")
        .get(0);
    assert!(due, "the command waits in the inbox, and no timer is due");
    h.teardown().await;
}

#[tokio::test]
async fn a_new_segment_on_a_version_of_another_priority_is_found_by_the_next_claim() {
    let h = fixture().await;
    let run = h.start_graph(FLOW, 1, b"{}").await;
    let seam = h
        .durable_turn_of(FLOW, |ctx| {
            Box::pin(async move { ctx.new_segment(b"{}".to_vec(), Some(2)) })
        })
        .await;
    assert!(
        matches!(seam.outcome, DurableTurnOutcome::NewSegment { .. }),
        "{:?}",
        seam.outcome
    );
    let claimed = claim_next(&h).await;
    assert_eq!(
        claimed.map(|entry| (
            entry.workflow_run_id,
            entry.workflow_version,
            entry.priority
        )),
        Some((run, 2, SECOND_PRIORITY)),
        "a claim reads the entry of the new segment"
    );
    h.teardown().await;
}

/// Starts a run of version 1 with the priority `priority`.
async fn start_with_priority(h: &GraphTestHarness, priority: i16) -> Uuid {
    let mut item = WorkflowStartItem::new(FLOW, Some(1), h.workflow_class_id, b"{}".to_vec());
    item.priority_override = Some(priority);
    let prepared = prepare_workflow_start(&item, &PrepareWorkflowStartConfig::default())
        .expect("a valid start");
    let _started = start_workflow(
        &h.pool,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &prepared,
        StartMode::Fresh,
    )
    .await
    .expect("start the run");
    prepared.workflow_run_id
}

/// The priority that a start gives holds for each wake-up of its run: the first
/// one, one after a release, one that a command makes due, and one of another
/// version.
#[tokio::test]
async fn the_priority_of_a_start_holds_for_every_wake_up_of_its_run() {
    const OWN_PRIORITY: i16 = 7;
    let h = fixture().await;
    let run = start_with_priority(&h, OWN_PRIORITY).await;
    let at_its_own_priority = |place: Place| Place {
        priority: OWN_PRIORITY,
        ..place
    };
    let first = h.begin_next_wake_up_of(FLOW).await;
    lose_beside_other_suspects(&h, &first).await;
    assert_eq!(place_of(&h, run).await, at_its_own_priority(ALONE_ON_1));

    h.command_applies(run, WorkflowRunCommandAction::Pause)
        .await;
    assert_eq!(place_of(&h, run).await, at_its_own_priority(ALONE_ON_1));

    move_to_version_2(&h, run).await;
    assert_eq!(place_of(&h, run).await, at_its_own_priority(ALONE_ON_2));
    h.teardown().await;
}

/// The next wake-up after a loss beside other suspects runs alone. A command
/// before that wake-up does not put it back beside other wake-ups. An ending
/// run runs none of its code, so its wake-up takes the declared route.
#[tokio::test]
async fn a_wake_up_that_runs_alone_once_keeps_the_isolated_route_until_the_run_ends() {
    let h = fixture().await;
    let run = h.start_graph(FLOW, 1, b"{}").await;
    let lost = h.begin_next_wake_up_of(FLOW).await;
    lose_beside_other_suspects(&h, &lost).await;
    assert_eq!(place_of(&h, run).await, ALONE_ON_1);

    h.command_applies(run, WorkflowRunCommandAction::Pause)
        .await;
    h.command_applies(run, WorkflowRunCommandAction::Resume)
        .await;
    assert_eq!(
        place_of(&h, run).await,
        ALONE_ON_1,
        "the commands are not the wake-up that runs alone"
    );

    move_to_version_2(&h, run).await;
    assert_eq!(place_of(&h, run).await, ALONE_ON_2);
    h.command_applies(run, WorkflowRunCommandAction::MoveToVersion { version: 1 })
        .await;
    assert_eq!(place_of(&h, run).await, ALONE_ON_1);

    let cancel = WorkflowRunCommandAction::Cancel {
        running_steps: EndingTaskPolicy::IncludeRunning,
    };
    h.command_applies(run, cancel).await;
    assert_eq!(place_of(&h, run).await, DECLARED_ON_1);
    h.teardown().await;
}

/// Records the crash of `begun`, alone in its fresh child: every later wake-up
/// that runs code of its run runs alone.
async fn blame_the_crash_of(h: &GraphTestHarness, begun: &BegunWakeUp) {
    let crash = WakeUpCrashRecordRequest {
        workflow_run_id: begun.workflow_run_id,
        retention_class_id: begun.retention_class_id,
        worker_id: begun.worker_id,
        claim_generation: begun.claim_generation,
        crash_limit: CRASH_LIMIT,
        failure: WakeUpFailureKind::BlamedCrash {
            ended_how: SeatEndCode::CrashedAloneInFreshChildProcess,
            exit: Some(killed()),
            steps_recorded: StepsRecorded::CountFromJournal,
            next_due_at: None,
            next_route_id: None,
        },
    };
    let released = record_wake_up_crash_or_quarantine(&h.pool, StatementLog::Off, &crash)
        .await
        .expect("the crash is recorded");
    assert_eq!(released, WakeUpReleaseOutcome::Released);
}

/// A run that crashed once runs alone for the rest of its life. Its ending runs
/// none of its code, so it takes the declared route: at the cancel, and after a
/// crash of the ending itself.
#[tokio::test]
async fn a_run_that_crashed_ends_on_the_declared_route() {
    let h = fixture().await;
    let run = h.start_graph(FLOW, 1, b"{}").await;
    let crashed = h.begin_next_wake_up_of(FLOW).await;
    blame_the_crash_of(&h, &crashed).await;
    assert_eq!(place_of(&h, run).await, ALONE_ON_1);

    let cancel = WorkflowRunCommandAction::Cancel {
        running_steps: EndingTaskPolicy::IncludeRunning,
    };
    h.command_applies(run, cancel).await;
    assert_eq!(place_of(&h, run).await, DECLARED_ON_1, "at the cancel");

    let ending = h.begin_next_wake_up_of(FLOW).await;
    blame_the_crash_of(&h, &ending).await;
    assert_eq!(
        place_of(&h, run).await,
        DECLARED_ON_1,
        "after a crash of the ending"
    );
    h.teardown().await;
}

/// A worker with no isolated child claims a confirmation on the declared
/// route, and its release does not offer it to that worker again.
#[tokio::test]
async fn a_confirmation_that_reached_no_child_waits_on_the_isolated_route_after_a_claim_on_the_declared_one(
) {
    let h = fixture().await;
    let run = h.start_graph(FLOW, 1, b"{}").await;
    let lost = h.begin_next_wake_up_of(FLOW).await;
    release_with_the_record_of_a_reused_child(&h, &lost).await;
    let claimed = claim_next(&h).await.expect("the confirmation");
    assert_eq!(claimed.execution_mode, ExecutionMode::SharedAsync);

    release_unreached(&h, run, claimed.claim_generation).await;

    assert_eq!(place_of(&h, run).await, ALONE_ON_1);
    h.teardown().await;
}

/// A cancel that applies while the confirmation of the run is claimed: the
/// ending needs no isolated child, so the release offers it to every worker of
/// the version.
#[tokio::test]
async fn a_confirmation_that_reached_no_child_takes_the_declared_route_when_its_run_is_cancelled() {
    let h = fixture().await;
    let run = h.start_graph(FLOW, 1, b"{}").await;
    let lost = h.begin_next_wake_up_of(FLOW).await;
    let kept = keep_for_confirmation(&h, &lost).await;
    let cancel = WorkflowRunCommandAction::Cancel {
        running_steps: EndingTaskPolicy::IncludeRunning,
    };
    h.command_applies(run, cancel).await;
    assert_eq!(place_of(&h, run).await, ALONE_ON_1, "the entry is claimed");

    release_unreached(&h, run, kept).await;

    assert_eq!(place_of(&h, run).await, DECLARED_ON_1);
    let claimed = claim_next(&h).await.expect("the wake-up of the ending");
    assert_eq!(claimed.execution_mode, ExecutionMode::SharedAsync);
    h.teardown().await;
}

/// A begun wake-up of version 1 that no child took waits on a route of
/// version 2 when its run moved to version 2 meanwhile: the last worker of
/// version 1 can release it at its stop. It keeps the seat that it had: alone
/// after a loss beside other suspects.
#[tokio::test]
async fn a_wake_up_that_no_child_took_waits_on_the_route_of_the_version_that_a_move_named() {
    let h = fixture().await;
    let run = h.start_graph(FLOW, 1, b"{}").await;
    let lost = h.begin_next_wake_up_of(FLOW).await;
    lose_beside_other_suspects(&h, &lost).await;
    let alone = h.begin_next_wake_up_of(FLOW).await;
    move_to_version_2(&h, run).await;

    release_begun_unreached(&h, &alone).await;

    assert_eq!(place_of(&h, run).await, ALONE_ON_2);
    assert_eq!(
        free_permits(&h).await,
        vec![(FIRST_QUEUE.to_owned(), 2), (SECOND_QUEUE.to_owned(), 2)]
    );
    h.teardown().await;
}

/// A cancel that applies while a wake-up that runs alone is begun and reached
/// no child: the ending needs no isolated child, so the release offers it to
/// every worker of the version.
#[tokio::test]
async fn a_wake_up_that_no_child_took_takes_the_declared_route_when_its_run_is_cancelled() {
    let h = fixture().await;
    let run = h.start_graph(FLOW, 1, b"{}").await;
    let lost = h.begin_next_wake_up_of(FLOW).await;
    lose_beside_other_suspects(&h, &lost).await;
    let alone = h.begin_next_wake_up_of(FLOW).await;
    let cancel = WorkflowRunCommandAction::Cancel {
        running_steps: EndingTaskPolicy::IncludeRunning,
    };
    h.command_applies(run, cancel).await;
    assert_eq!(place_of(&h, run).await, ALONE_ON_1, "the entry is claimed");

    release_begun_unreached(&h, &alone).await;

    assert_eq!(place_of(&h, run).await, DECLARED_ON_1);
    h.teardown().await;
}

/// The confirmation of a wake-up of version 1 holds a permit of the queue of
/// version 1, also when its run moved to version 2 while that wake-up ran:
/// the begin takes it to the route of version 2 and gives the permit back.
#[tokio::test]
async fn a_confirmation_kept_during_a_move_to_another_queue_gives_its_permit_back_to_its_own_queue()
{
    let h = fixture().await;
    let run = h.start_graph(FLOW, 1, b"{}").await;
    let lost = h.begin_next_wake_up_of(FLOW).await;
    move_to_version_2(&h, run).await;
    let kept = keep_for_confirmation(&h, &lost).await;
    assert_eq!(
        place_of(&h, run).await,
        ALONE_ON_1,
        "the entry holds a permit of the queue of version 1"
    );

    let begin = BeginWakeUpRequest {
        workflow_run_id: run,
        retention_class_id: h.workflow_class_id,
        worker_id: h.ids.worker_id,
        claim_generation: kept,
        served_version_ids: None,
        crash_limit: Some(CRASH_LIMIT),
    };
    let begun = begin_wake_up(&h.pool, StatementLog::Off, &begin)
        .await
        .expect("the begin");
    let version_2 = h.ids.workflow_versions[&(FLOW.to_owned(), 2)];
    assert_eq!(
        begun,
        BeginWakeUpOutcome::ReleasedToVersionRoute {
            target_version_id: version_2
        }
    );
    assert_eq!(place_of(&h, run).await, ALONE_ON_2);
    assert_eq!(
        free_permits(&h).await,
        vec![(FIRST_QUEUE.to_owned(), 2), (SECOND_QUEUE.to_owned(), 2)]
    );
    h.teardown().await;
}
