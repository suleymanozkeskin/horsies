//! Feature-surface tests: quarantines, refusal reasons, outcomes, records and the definition options of the durable
//! and operator surfaces, on real workers and a real PostgreSQL server.

use std::collections::HashSet;
use std::convert::Infallible;
use std::fmt::Debug;
use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use chrono::{DateTime, Utc};
use chrono_tz::UTC;
use opentelemetry::propagation::text_map_propagator::FieldIter;
use opentelemetry::propagation::{Extractor, Injector, TextMapPropagator};
use opentelemetry::trace::{SpanContext, SpanId, TraceContextExt, TraceFlags, TraceId, TraceState};
use opentelemetry::{Context as OtelContext, global};
use perennial::sets::HeldNewRunReason;
use perennial::{
    AnyHeldCall, AnyRunRef, ApplyRefusedCause, AttemptEnd, AttemptFacts, BatchSendOutcome,
    BatchStartOutcome, BlockingTask, BuiltInCode, CallName, CancelScope, ChildProcessState, Client,
    CommandOutcome, Config, Database, Definitions, DrainClock, DurableFunction, DurableRunRef,
    ExecutionKind, FeedPosition, FeedReadOutcome, FeedRegisterOutcome, FeedStart,
    FeedUnregisterOutcome, Graph, HeldAnswer, KeyedRun, KeyedSendOutcome, LimitKey, LimitPlace,
    LiveCheckAnswer, NameKind, NamedTarget, NotCompleted, Once, Origin, OutboxInstallOutcome,
    PageRequest, PauseReason, PublishedValue, QuarantineReason, Reason, ReasonCode, ReplayAnswer,
    RequestEndOutcome, RerunOutcome, ReturnedOutcome, RunEndKind, RunFilter, RunForKeyAnswer,
    RunId, RunKey, RunRef, RunStateCode, RunSummary, RunningSteps, Schedule, ScheduleCreateOutcome,
    ScheduleFireOutcome, SchedulePattern, SendHeld, SendOutcome, SignalDelivery,
    SignalOrStartOutcome, SignalOutcome, StartBy, StartOutcome, StepKind, Task, TaskRunOpenCode,
    TaskRunQueue, TaskRunState, VersionMoveOutcome, WaitError, WorkerEntry, WorkerFacts, WorkerId,
    WorkerStateCode, WorkflowCommand, WorkflowForm, WorkflowRunFacts, WorkflowRunOpenCode,
    WorkflowRunQuarantinedCode, WorkflowRunState, WorkflowRunStateCode,
    sets::{
        DurableStepReadReason, FeedReadReason, GraphStepReadReason, OpsReadReason,
        SignalOrStartReason, SignalReason, UnblockReason, VersionMoveReason, WorkerDrainReason,
        WorkflowCommandReason, WorkflowRerunReason,
    },
};
use perennial_core::text_forms::{FeedPositionText, WorkerIdText};
use perennial_e2e::flt_helpers::start_run;
use perennial_e2e::harness::{
    Scenario, WorkerExit, WorkerRef, live_worker_id, producer, wait_until, when_range_open,
};
use perennial_e2e::helpers::wait_for_end;
use perennial_e2e::invariants::{self, StepAddress};
use perennial_e2e::ledger;
use perennial_e2e::liveness::STEP_BOUND;
use perennial_e2e::mod_helpers::{send_task, wait_completed};
use perennial_e2e::obs_ver_helpers::{
    quarantine_of, unknown_task_run_ref, unknown_workflow_run_ref, wait_quarantined,
    wait_suspended_in,
};
use perennial_e2e::programs::surface_reasons::{self as program, EXTRA, GO, Go, label_of};
use perennial_e2e::selection::{Mode, Program, Selection};
use perennial_e2e::wrk_txn_helpers::{answer_of, assert_call_not_yet_applied, assert_no_run};
use perennial_program_test_support::database::ScratchDatabase;

const WORKER: &str = env!("CARGO_BIN_EXE_e2e-worker");
/// The bound of one run or one answer of the Python tests of this file.
const BOUND: Duration = Duration::from_secs(90);
const READER_LAG: Duration = Duration::from_secs(10 * 60);
const FEED_WAIT: Duration = Duration::from_millis(500);
const UNREACHABLE_URL: &str = "postgresql://postgres@127.0.0.1:1/surface_unreachable";

/// A scenario with one worker of `program` and a producer of the program definitions.
async fn begin(label: &str, program_kind: Program) -> (Scenario, WorkerRef, Client) {
    let mut scenario = Scenario::start(WORKER, label)
        .await
        .expect("the scenario starts");
    let selection = Selection::standard(program_kind, Mode::SharedAsync);
    let worker = scenario
        .workers
        .start(selection, "w1", &[])
        .expect("the worker starts");
    let app = producer(program::definitions(), &scenario.url).expect("the app");
    (scenario, worker, app)
}

/// Stop `worker`, close the app and finish the scenario clean.
async fn finish(mut scenario: Scenario, worker: WorkerRef, app: Client) {
    let _exit = scenario
        .workers
        .get(worker)
        .terminate()
        .expect("the worker stops");
    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}

/// Terminate `worker` as a drain: exit code 0 and no child process left.
fn drain_clean(scenario: &mut Scenario, worker: WorkerRef) {
    let process = scenario.workers.get(worker);
    let exit = process.terminate().expect("the worker stops");
    assert_eq!(exit, WorkerExit::Code(0), "{}", process.log_tail());
    let leaked = process.leaked_children().expect("read the children");
    assert!(leaked.is_empty(), "{leaked:?}");
}

/// The reason of a run that must end with no output within `bound`.
async fn not_completed<R>(app: &Client, run: &R, bound: Duration) -> R::EndReason
where
    R: RunRef,
    R::Output: Debug,
    R::Error: Debug,
    R::EndReason: Debug,
    R::StateCode: Debug,
{
    match app.wait(run, bound).await {
        Err(WaitError::NotCompleted(NotCompleted { reason, .. })) => reason,
        other => panic!("the run did not end with no output: {other:?}"),
    }
}

async fn body_started(url: &str, body: &str, key: &str, what: &str) -> ledger::BodyStart {
    wait_until(
        async || {
            ledger::body_starts(url, Some(body))
                .await
                .expect("the body starts")
                .into_iter()
                .find(|start| start.key == key)
        },
        STEP_BOUND,
        what,
    )
    .await
}

fn command_set(commands: &[WorkflowCommand]) -> HashSet<WorkflowCommand> {
    commands.iter().copied().collect()
}

async fn workflow_state<W>(app: &Client, run: &W) -> WorkflowRunFacts
where
    W: perennial::WorkflowRef + RunRef<Facts = WorkflowRunFacts>,
{
    app.state(run).await.expect("the workflow run state")
}

/// `sr_go` with `note` and the match key `key`.
fn go_signal(note: &str, key: &str) -> perennial::SignalCall<Go, Infallible> {
    GO.with_match_key(
        Go {
            note: note.to_owned(),
        },
        key,
    )
}

/// A connection of the application to `url`, with the task that drives it.
async fn application_connection(
    url: &str,
) -> (tokio_postgres::Client, tokio::task::JoinHandle<()>) {
    let (client, connection) = tokio_postgres::connect(url, tokio_postgres::NoTls)
        .await
        .expect("connect of the application");
    let driver = tokio::spawn(async move {
        let _ended = connection.await;
    });
    (client, driver)
}

/// Start `call`, wait for the quarantine, check its reason and detail, then cancel the run.
async fn quarantined_by<F: DurableFunction<Input = program::Label>>(
    app: &Client,
    label: &str,
    reason: QuarantineReason,
    detail_part: &str,
) where
    F::Output: Debug,
    F::Error: Debug,
{
    let run = start_run(app, || F::call(label_of(label))).await;
    let held = wait_quarantined(app, &run, &format!("{label} quarantined with {reason:?}")).await;
    // guarantee: D65p
    assert_eq!(
        held.reason, reason,
        "quarantine reason of {label}: {held:?}"
    );
    assert!(
        held.detail.contains(detail_part),
        "{label}: {}",
        held.detail
    );
    let steps = invariants::steps(app, &run).await;
    assert!(steps.is_empty(), "{label}: {steps:?}");
    let cancelled = app
        .cancel(&run, RunningSteps::StopRunningSteps, "surface: end")
        .await;
    assert!(
        matches!(cancelled, CommandOutcome::Applied { .. }),
        "{label}: {cancelled:?}"
    );
    let end = not_completed(app, &run, STEP_BOUND).await;
    // guarantee: R33p
    assert_eq!(
        end.code(),
        ReasonCode::CancelledByOperator,
        "cancel cause of the quarantined run: {label}: {end:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn surface_02_durable_body_quarantine_reasons() {
    let (mut scenario, worker, app) = begin("surface02_quarantine", Program::SurfaceReasons).await;
    let _id = live_worker_id(&app, scenario.workers.pid(worker)).await;

    quarantined_by::<program::SrEndHookMissing>(
        &app,
        "hook-missing",
        QuarantineReason::EndHookTargetNotInDefinitions,
        "sr_ghost_hook",
    )
    .await;
    quarantined_by::<program::SrStepDeploy>(
        &app,
        "step-deploy",
        QuarantineReason::StepStartDeploymentProblem,
        "RETENTION_CLASS_NOT_REGISTERED",
    )
    .await;
    quarantined_by::<program::SrSegmenter>(
        &app,
        "segment-version",
        QuarantineReason::NewSegmentVersionNotRegistered,
        "version 2",
    )
    .await;
    invariants::check_no_stuck_run(&app).await;
    finish(scenario, worker, app).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn surface_02_ending_run_refuses_signal_fail_and_keyed_calls() {
    let mut scenario = Scenario::start(WORKER, "surface02_ending")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let selection = Selection::standard(Program::SurfaceReasons, Mode::SharedAsync);
    let worker = scenario
        .workers
        .start(selection, "w1", &[])
        .expect("the worker starts");
    let pid = scenario.workers.pid(worker);
    let app = producer(program::definitions(), &url).expect("the app");
    let _id = live_worker_id(&app, pid).await;

    let key = Once::forever("sr-keyed-key");
    let keyed = async |note: &str| {
        app.signal_or_start(
            program::keyed_call("keyed"),
            key.clone(),
            GO.with_match_key(
                Go {
                    note: note.to_owned(),
                },
                "keyed",
            )
            .dedup_key(format!("keyed-{note}")),
        )
        .await
    };
    let first = when_range_open(async || keyed("start").await).await;
    let run = match first {
        SignalOrStartOutcome::StartedWithSignal(started) => started.run,
        other => panic!("first keyed signal: {other:?}"),
    };
    wait_until(
        async || {
            let starts = ledger::body_starts(&url, Some("sr_gated"))
                .await
                .expect("the gated body starts");
            starts
                .iter()
                .any(|start| start.key == "keyed:step")
                .then_some(())
        },
        STEP_BOUND,
        "the keyed run step at its gate",
    )
    .await;
    let cancelled = app
        .cancel(&run, RunningSteps::LetRunningStepsFinish, "surface: end")
        .await;
    assert!(
        matches!(cancelled, CommandOutcome::Applied { .. }),
        "{cancelled:?}"
    );
    wait_until(
        async || match app.state(&run).await {
            Ok(state) => matches!(
                &state.state,
                WorkflowRunState::Open(open) if open.code == WorkflowRunOpenCode::Ending
            )
            .then_some(()),
            Err(_) => None,
        },
        STEP_BOUND,
        "the keyed run ENDING",
    )
    .await;

    let late_signal = app
        .signal(
            &run,
            GO.with_match_key(
                Go {
                    note: "late".to_owned(),
                },
                "keyed",
            ),
        )
        .await;
    // guarantee: R14p
    assert!(
        matches!(
            late_signal,
            SignalOutcome::NotSignaled(SignalReason::SignalRefusedWorkflowRunEnding(_))
        ),
        "reason of the signal to an ending run: {late_signal:?}"
    );

    let late_fail = app
        .fail(&run, RunningSteps::LetRunningStepsFinish, "surface: fail")
        .await;
    assert!(
        matches!(
            &late_fail,
            CommandOutcome::NotApplied(WorkflowCommandReason::CommandNotAllowedInState(reason))
                if reason.state == RunStateCode::Workflow(WorkflowRunStateCode::Ending)
        ),
        "{late_fail:?}"
    );

    let late_keyed = keyed("again").await;
    assert!(
        matches!(
            &late_keyed,
            SignalOrStartOutcome::NotSignaledOrStarted(SignalOrStartReason::KeyRunEnding(reason))
                if reason.run_id == *run.id()
        ),
        "{late_keyed:?}"
    );

    ledger::open_gate(&url, &program::gate_name("keyed:step"))
        .await
        .expect("the step gate opens");
    let end = wait_for_end(&app, &run, STEP_BOUND).await;
    match &end {
        Err(WaitError::NotCompleted(not_completed)) => assert_eq!(
            not_completed.reason.code(),
            ReasonCode::CancelledByOperator,
            "{end:?}"
        ),
        other => panic!("keyed end: {other:?}"),
    }

    let after_end = keyed("after end").await;
    assert!(
        matches!(
            &after_end,
            SignalOrStartOutcome::NotSignaledOrStarted(
                SignalOrStartReason::KeyRunEndedKeyKeptForever(reason)
            ) if reason.ended_run == *run.id()
        ),
        "{after_end:?}"
    );
    invariants::check_no_stuck_run(&app).await;

    let _exit = scenario
        .workers
        .get(worker)
        .terminate()
        .expect("worker stops");
    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn surface_02_a_paused_run_quarantines_on_a_wake_up_crash_and_unblock_returns_it_to_paused() {
    let (mut scenario, worker, app) =
        begin("surface02_paused", Program::SurfaceReasonsCrashOne).await;
    let url = scenario.url.clone();
    let _id = live_worker_id(&app, scenario.workers.pid(worker)).await;

    let run = start_run(&app, || program::SrPausePoison::call(label_of("paused"))).await;
    let wake_up = body_started(
        &url,
        "sr_pause_kill",
        "paused",
        "the inline step of the wake-up at its gate",
    )
    .await;
    let paused = app.pause(&run, "surface: pause the running wake-up").await;
    assert!(
        matches!(paused, CommandOutcome::Applied { .. }),
        "{paused:?}"
    );
    let before_kill = workflow_state(&app, &run).await;
    assert!(
        matches!(
            &before_kill.state,
            WorkflowRunState::Paused(state) if state.pause_reason == PauseReason::Operator
        ),
        "state after the unblock of a paused run: {before_kill:?}"
    );
    let child = i32::try_from(wake_up.pid).expect("a process id");
    // SAFETY: `kill` takes a process id and a signal number and touches no memory of this process.
    let killed = unsafe { libc::kill(child, libc::SIGKILL) };
    assert_eq!(killed, 0, "kill of the wake-up child {child}");

    let held = wait_until(
        async || match workflow_state(&app, &run).await.state {
            WorkflowRunState::QuarantinedWhilePaused(held) => Some(held),
            _ => None,
        },
        STEP_BOUND,
        "the paused run quarantined at the wake-up crash limit",
    )
    .await;
    // guarantee: G19
    assert_eq!(
        held.quarantine.reason,
        QuarantineReason::WakeUpCrashLimitReached,
        "quarantine reason of the paused run: {held:?}"
    );
    assert_eq!(held.pause_reason, PauseReason::Operator, "{held:?}");
    let state = workflow_state(&app, &run).await;
    assert_eq!(
        state.state,
        WorkflowRunState::QuarantinedWhilePaused(held.clone()),
        "{state:?}"
    );
    assert_eq!(
        command_set(&state.allowed_commands),
        command_set(&[
            WorkflowCommand::Unblock,
            WorkflowCommand::Resume,
            WorkflowCommand::Fail,
            WorkflowCommand::Cancel,
            WorkflowCommand::MoveToVersion,
        ]),
        "{state:?}"
    );

    let unblocked = app
        .unblock(&run, &held.quarantine.id, "surface: unblock the paused run")
        .await;
    assert!(
        matches!(unblocked, CommandOutcome::Applied { .. }),
        "{unblocked:?}"
    );
    let paused_state = workflow_state(&app, &run).await;
    // guarantee: R41p
    assert!(
        matches!(&paused_state.state, WorkflowRunState::Paused(state) if state.pause_reason == PauseReason::Operator),
        "{paused_state:?}"
    );
    assert_eq!(
        command_set(&paused_state.allowed_commands),
        command_set(&[
            WorkflowCommand::Resume,
            WorkflowCommand::Fail,
            WorkflowCommand::Cancel,
            WorkflowCommand::MoveToVersion,
        ]),
        "{paused_state:?}"
    );
    let cancelled = app
        .cancel(
            &run,
            RunningSteps::StopRunningSteps,
            "surface: cancel the paused run",
        )
        .await;
    assert!(
        matches!(cancelled, CommandOutcome::Applied { .. }),
        "{cancelled:?}"
    );
    let end = not_completed(&app, &run, STEP_BOUND).await;
    assert_eq!(end.code(), ReasonCode::CancelledByOperator, "{end:?}");
    invariants::check_no_stuck_run(&app).await;
    finish(scenario, worker, app).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn surface_02_single_run_reason_refusals() {
    let (mut scenario, worker, app) = begin("surface02_single_run", Program::SurfaceReasons).await;
    let _id = live_worker_id(&app, scenario.workers.pid(worker)).await;

    // CommandOnOwnRun: a task body cancels its own run.
    let own = send_task(&app, || program::SrOwnCommand::call(label_of("own"))).await;
    let report = wait_completed(&app, &own, BOUND).await;
    assert_eq!(report.outcome_kind, "NotApplied", "{report:?}");
    assert_eq!(
        report.reason_code, "COMMAND_ON_OWN_RUN",
        "reason of the cancel of the own run: {report:?}"
    );
    assert_eq!(report.subject_call, "CancelRun", "{report:?}");

    // RunOfAnotherDefinition: a task ref names a run of another task.
    let _echo = send_task(&app, || program::echo_call("echo")).await;
    let decline = send_task(&app, || program::SrDecline::call(label_of("decline"))).await;
    let declined = app.wait(&decline, BOUND).await;
    assert!(
        matches!(
            declined,
            Err(WaitError::Failed(program::SrDeclined::Declined { .. }))
        ),
        "{declined:?}"
    );
    let wrong = app
        .state(&program::SrEcho::ref_of(decline.id().clone()))
        .await;
    let Err(reason) = wrong else {
        panic!("the state of a run of another task: {wrong:?}");
    };
    assert_eq!(
        reason.code(),
        ReasonCode::RunOfAnotherDefinition,
        "{reason}"
    );
    assert!(
        matches!(
            &reason,
            perennial::sets::ReadReason::RunOfAnotherDefinition(other)
                if other.found == NamedTarget { kind: NameKind::Task, name: "sr_decline".to_owned() }
        ),
        "{reason:?}"
    );

    // RerunSourceIsChild: a child workflow run is rerun through its root.
    let parent = start_run(&app, || program::SrParent::call(label_of("parent"))).await;
    assert_eq!(
        wait_completed(&app, &parent, BOUND).await,
        program::Done {
            label: "parent:child".to_owned()
        }
    );
    let made = invariants::step_run_id(&app, &parent, StepAddress::Number(1))
        .await
        .expect("the child step made a run");
    let child_id = invariants::workflow_id(made, "the child step");
    let rerun = app
        .rerun(&program::SrChild::ref_of(child_id), "surface: rerun child")
        .await;
    assert!(
        matches!(
            &rerun,
            RerunOutcome::NotRerun(WorkflowRerunReason::RerunSourceIsChild(reason))
                if reason.root == *parent.id()
        ),
        "{rerun:?}"
    );

    // QuarantineNotCurrent: unblock with a stale quarantine id.
    let run = start_run(&app, || program::SrAlwaysRaise::call(label_of("raise"))).await;
    let first = wait_quarantined(&app, &run, "the first quarantine of the raising run").await;
    assert_eq!(
        first.reason,
        QuarantineReason::WorkflowCodeRaised,
        "{first:?}"
    );
    let unblocked = app.unblock(&run, &first.id, "surface: first unblock").await;
    assert!(
        matches!(unblocked, CommandOutcome::Applied { .. }),
        "{unblocked:?}"
    );
    let second = wait_until(
        async || {
            quarantine_of(&app, &run)
                .await
                .filter(|held| held.id != first.id)
        },
        STEP_BOUND,
        "a second quarantine of the raising run",
    )
    .await;
    let stale = app.unblock(&run, &first.id, "surface: stale unblock").await;
    assert!(
        matches!(
            &stale,
            CommandOutcome::NotApplied(UnblockReason::QuarantineNotCurrent(reason))
                if reason.current.as_ref() == Some(&second.id)
                    && reason.subject.call == CallName::UnblockWorkflowRun
        ),
        "{stale:?}"
    );
    let cancelled = app
        .cancel(&run, RunningSteps::StopRunningSteps, "surface: end")
        .await;
    assert!(
        matches!(cancelled, CommandOutcome::Applied { .. }),
        "{cancelled:?}"
    );
    let _end = not_completed(&app, &run, STEP_BOUND).await;
    invariants::check_no_stuck_run(&app).await;
    finish(scenario, worker, app).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn surface_02_feed_and_step_reason_refusals() {
    let (mut scenario, worker, app) = begin("surface02_feed_step", Program::SurfaceReasons).await;
    let _id = live_worker_id(&app, scenario.workers.pid(worker)).await;

    // FeedPositionAheadOfReader: read after a position above the feed.
    let registered = app
        .feed()
        .register("ahead", FeedStart::Now, READER_LAG)
        .await;
    assert!(
        matches!(registered, FeedRegisterOutcome::ReaderRegistered { .. }),
        "{registered:?}"
    );
    let ahead_position: FeedPosition = FeedPositionText::end_of_group(10_000_000)
        .to_text()
        .expect("a feed position has a text form")
        .parse()
        .expect("the text parses as a feed position");
    let ahead = app
        .feed()
        .acknowledge_and_read("ahead", &ahead_position, FEED_WAIT)
        .await;
    assert!(
        matches!(
            &ahead,
            FeedReadOutcome::NotRead(FeedReadReason::FeedPositionAheadOfReader(reason))
                if reason.subject.call == CallName::ReadFeed
        ),
        "reason of the read ahead of the feed: {ahead:?}"
    );

    // WorkerNotFound: a drain of a worker id that no worker has.
    let unknown_worker: WorkerId = WorkerIdText(2_000_000_000)
        .to_text()
        .expect("a worker id has a text form")
        .parse()
        .expect("the text parses as a worker id");
    let not_found = app
        .ops()
        .drain_worker(&unknown_worker, "surface: unknown worker")
        .await;
    assert!(
        matches!(
            &not_found,
            CommandOutcome::NotApplied(WorkerDrainReason::WorkerNotFound(reason))
                if reason.subject.call == CallName::DrainWorker
        ),
        "{not_found:?}"
    );

    // StepNotInGraph: a node id that the built graph has not.
    let graph = start_run(&app, || program::SrGraph::call(label_of("graph-step"))).await;
    assert_eq!(
        wait_completed(&app, &graph, BOUND).await,
        program::Done {
            label: "graph-step".to_owned()
        }
    );
    let absent = app
        .step(&graph, "no-such-node", program::SrEcho::definition())
        .await;
    assert!(
        matches!(
            &absent,
            Err(GraphStepReadReason::StepNotInGraph(reason)) if reason.subject.call == CallName::Step
        ),
        "{absent:?}"
    );
    let present = app
        .step(&graph, "echo", program::SrEcho::definition())
        .await
        .expect("the step of the echo node");
    assert!(
        matches!(&present.outcome, Some(Ok(done)) if done.label == "graph-step"),
        "{:?}",
        present.outcome
    );

    // StepNotRecordedYet: a durable step number that the journal has not.
    let flow = start_run(&app, || program::SrWaitGo::call(label_of("step-not-yet"))).await;
    wait_suspended_in(
        &app,
        &flow,
        StepKind::WaitForFirst,
        "the wait step of sr_wait_go",
    )
    .await;
    let early = app.step(&flow, 99_u32, program::SrEcho::definition()).await;
    assert!(
        matches!(
            &early,
            Err(DurableStepReadReason::StepNotRecordedYet(reason)) if reason.subject.call == CallName::Step
        ),
        "{early:?}"
    );
    let sent = app
        .signal(&flow, go_signal("step-recorded", "step-not-yet"))
        .await;
    assert!(matches!(sent, SignalOutcome::Signaled(_)), "{sent:?}");
    assert_eq!(
        wait_completed(&app, &flow, BOUND).await,
        program::Done {
            label: "step-not-yet".to_owned()
        }
    );

    // GraphNotBuiltYet: a graph run started while no worker runs, then built by the next worker.
    drain_clean(&mut scenario, worker);
    let unbuilt = start_run(&app, || program::SrGraph::call(label_of("unbuilt"))).await;
    let unbuilt_step = app
        .step(&unbuilt, "echo", program::SrEcho::definition())
        .await;
    assert!(
        matches!(
            &unbuilt_step,
            Err(GraphStepReadReason::GraphNotBuiltYet(reason)) if reason.subject.call == CallName::Step
        ),
        "{unbuilt_step:?}"
    );
    let worker2 = scenario
        .workers
        .start(
            Selection::standard(Program::SurfaceReasons, Mode::SharedAsync),
            "w2",
            &[],
        )
        .expect("the next worker starts");
    let _second = live_worker_id(&app, scenario.workers.pid(worker2)).await;
    assert_eq!(
        wait_completed(&app, &unbuilt, BOUND).await,
        program::Done {
            label: "unbuilt".to_owned()
        }
    );
    let built = app
        .step(&unbuilt, "echo", program::SrEcho::definition())
        .await;
    assert!(built.is_ok(), "{built:?}");
    invariants::check_no_stuck_run(&app).await;
    finish(scenario, worker2, app).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn surface_02_a_drain_of_a_declared_dead_worker_is_refused() {
    let mut scenario = Scenario::start(WORKER, "surface02_dead_drain")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let selection = Selection::standard(Program::SurfaceReasons, Mode::SharedAsync);
    let first = scenario
        .workers
        .start(selection, "w1", &[])
        .expect("the first worker starts");
    let second = scenario
        .workers
        .start(selection, "w2", &[])
        .expect("the second worker starts");
    let first_pid = scenario.workers.pid(first);
    let second_pid = scenario.workers.pid(second);
    let app = producer(program::definitions(), &url).expect("the app");
    let first_id = live_worker_id(&app, first_pid).await;
    let _second_id = live_worker_id(&app, second_pid).await;

    scenario
        .workers
        .get(first)
        .kill_tree()
        .expect("the first worker is killed");
    wait_until(
        async || {
            let health = app.ops().health().await.expect("health");
            health
                .workers
                .iter()
                .any(|entry| match entry {
                    WorkerEntry::Reported(facts) => {
                        facts.id == first_id && facts.state == WorkerStateCode::DeclaredDead
                    }
                    WorkerEntry::WithoutSnapshot { id, state, .. } => {
                        *id == first_id && *state == WorkerStateCode::DeclaredDead
                    }
                })
                .then_some(())
        },
        Duration::from_secs(90),
        "the killed worker declared dead",
    )
    .await;
    let refused = app
        .ops()
        .drain_worker(&first_id, "surface: drain a declared-dead worker")
        .await;
    assert!(
        matches!(
            &refused,
            CommandOutcome::NotApplied(WorkerDrainReason::WorkerAlreadyDeclaredDead(reason))
                if reason.subject.call == CallName::DrainWorker
        ),
        "reason of the drain of a dead worker: {refused:?}"
    );
    assert!(
        scenario
            .workers
            .get(second)
            .alive()
            .expect("read the second worker"),
        "the serving worker stopped"
    );

    let _exit = scenario
        .workers
        .get(second)
        .terminate()
        .expect("the second worker stops");
    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn surface_02_schedule_ownership_and_fire_time_reasons() {
    let (mut scenario, worker, app) = begin("surface02_schedule", Program::SurfaceReasons).await;
    let _id = live_worker_id(&app, scenario.workers.pid(worker)).await;
    let schedule = |name: &str, label: &str| {
        Schedule::new(
            name,
            program::echo_call(label),
            SchedulePattern::interval(Duration::from_secs(60 * 60)),
            UTC,
            1,
        )
    };

    // ScheduleOwnedByCode: change and remove a schedule declared in Definitions.
    let changed = app
        .schedules()
        .change(
            schedule("sr_code_sched", "changed"),
            "surface: change code schedule",
        )
        .await;
    assert!(
        matches!(
            &changed,
            perennial::ScheduleChangeOutcome::NotApplied(perennial::sets::ScheduleChangeReason::ScheduleOwnedByCode(reason))
                if reason.subject.call == CallName::ChangeSchedule
        ),
        "reason of the change of a code schedule: {changed:?}"
    );
    let removed = app
        .schedules()
        .remove("sr_code_sched", "surface: remove code schedule")
        .await;
    assert!(
        matches!(
            &removed,
            perennial::ScheduleChangeOutcome::NotApplied(perennial::sets::ScheduleRemoveReason::ScheduleOwnedByCode(reason))
                if reason.subject.call == CallName::RemoveSchedule
        ),
        "{removed:?}"
    );
    let paused = app
        .schedules()
        .pause("sr_code_sched", "surface: pause code schedule")
        .await;
    assert!(
        matches!(paused, CommandOutcome::Applied { .. }),
        "{paused:?}"
    );
    let resumed = app
        .schedules()
        .resume("sr_code_sched", "surface: resume code schedule")
        .await;
    assert!(
        matches!(resumed, CommandOutcome::Applied { .. }),
        "{resumed:?}"
    );

    // FireTimeTakenByAnotherRun: a manual fire of a fire time that another run holds.
    let created = app
        .schedules()
        .create(
            schedule("sr_data_sched", "sched-a"),
            "surface: create data schedule",
        )
        .await;
    assert!(
        matches!(created, ScheduleCreateOutcome::ScheduleCreated { .. }),
        "{created:?}"
    );
    let state = app
        .schedules()
        .state("sr_data_sched")
        .await
        .expect("the schedule state");
    let fire_at = state.next_fire_at.expect("a next fire time");
    let fired = app
        .schedules()
        .fire("sr_data_sched", fire_at, "surface: fire the slot")
        .await;
    let ScheduleFireOutcome::Fired { fire_time, run, .. } = fired else {
        panic!("the fire of the slot: {fired:?}");
    };
    assert_eq!(fire_time, fire_at);
    let AnyRunRef::Task(fired_run) = run else {
        panic!("the fire made no task run: {run:?}");
    };
    let changed_data = app
        .schedules()
        .change(
            schedule("sr_data_sched", "sched-b"),
            "surface: change the input",
        )
        .await;
    assert!(
        matches!(
            changed_data,
            perennial::ScheduleChangeOutcome::Applied { .. }
        ),
        "{changed_data:?}"
    );
    let again = app
        .schedules()
        .fire("sr_data_sched", fire_at, "surface: fire the held slot")
        .await;
    assert!(
        matches!(
            &again,
            ScheduleFireOutcome::NotFired(perennial::sets::ScheduleFireReason::FireTimeTakenByAnotherRun(reason))
                if reason.run_id == RunId::Task(fired_run.id().clone())
                    && reason.subject.call == CallName::FireSchedule
        ),
        "{again:?}"
    );
    let fired_ref = program::SrEcho::ref_of(fired_run.id().clone());
    assert_eq!(
        wait_completed(&app, &fired_ref, BOUND).await,
        program::Done {
            label: "sched-a".to_owned()
        }
    );
    let removed_data = app
        .schedules()
        .remove("sr_data_sched", "surface: remove the data schedule")
        .await;
    assert!(
        matches!(
            removed_data,
            perennial::ScheduleChangeOutcome::Applied { .. }
        ),
        "{removed_data:?}"
    );
    invariants::check_no_stuck_run(&app).await;
    finish(scenario, worker, app).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn surface_02_an_attempt_released_at_drain_is_read_and_the_retry_completes() {
    let (mut scenario, worker, app) = begin("surface02_release", Program::SurfaceReasons).await;
    let url = scenario.url.clone();
    let first_id = live_worker_id(&app, scenario.workers.pid(worker)).await;
    let run = send_task(&app, || program::SrCooperate::call(label_of("cooperate"))).await;
    let _start = body_started(
        &url,
        "sr_cooperate",
        "cooperate",
        "the cooperative task body started",
    )
    .await;
    drain_clean(&mut scenario, worker);

    let found = app.attempts(&run).await.expect("the attempts");
    let released: Vec<_> = found
        .iter()
        .filter_map(|attempt| match attempt {
            AttemptFacts::ReleasedAtDrain(released) => Some(released),
            _ => None,
        })
        .collect();
    assert_eq!(
        released.len(),
        1,
        "expected one released attempt, got {found:?}"
    );
    let attempt = released[0];
    // guarantee: E16p
    assert_eq!(
        attempt.worker, first_id,
        "worker of the released attempt: {attempt:?}"
    );
    assert!(
        attempt.claimed_at <= attempt.began_at && attempt.began_at <= attempt.released_at,
        "{attempt:?}"
    );
    assert!(attempt.claims >= 1, "{attempt:?}");

    let worker2 = scenario
        .workers
        .start(
            Selection::standard(Program::SurfaceReasons, Mode::SharedAsync),
            "w2",
            &[],
        )
        .expect("the next worker starts");
    let second_id = live_worker_id(&app, scenario.workers.pid(worker2)).await;
    assert_eq!(
        wait_completed(&app, &run, BOUND).await,
        program::Done {
            label: "cooperate".to_owned()
        }
    );
    let after = app.attempts(&run).await.expect("the attempts");
    let ended: Vec<_> = after
        .iter()
        .filter_map(|attempt| match attempt {
            AttemptFacts::Ended(ended) => Some(ended),
            _ => None,
        })
        .collect();
    // guarantee: R3
    assert_eq!(ended.len(), 1, "ended attempts after the drain: {after:?}");
    assert_eq!(ended[0].worker, second_id, "{:?}", ended[0]);
    assert!(
        matches!(ended[0].end, AttemptEnd::Completed { .. }),
        "{:?}",
        ended[0]
    );
    invariants::check_no_stuck_run(&app).await;
    finish(scenario, worker2, app).await;
}

/// The snapshot of the worker process `pid`, once it lists its child processes.
async fn worker_facts(app: &Client, pid: u32) -> Option<WorkerFacts> {
    let health = app.ops().health().await.expect("health");
    health.workers.into_iter().find_map(|entry| match entry {
        WorkerEntry::Reported(facts) if facts.pid == pid && !facts.child_processes.is_empty() => {
            Some(facts)
        }
        _ => None,
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn surface_02_child_drain_clock_reads_running_while_a_thread_occupant_is_stuck() {
    let (mut scenario, worker, app) =
        begin("surface02_clock", Program::SurfaceReasonsDrainClock).await;
    let url = scenario.url.clone();
    let pid = scenario.workers.pid(worker);
    let _id = live_worker_id(&app, pid).await;

    let before = wait_until(
        async || worker_facts(&app, pid).await,
        STEP_BOUND,
        "the worker snapshot with its children",
    )
    .await;
    let serving: Vec<_> = before
        .child_processes
        .iter()
        .filter(|child| child.state == ChildProcessState::Serving)
        .collect();
    assert!(!serving.is_empty(), "{:?}", before.child_processes);
    for child in serving {
        assert_eq!(child.drain, DrainClock::NoDrainClock, "{child:?}");
    }

    let neighbour = send_task(&app, || {
        program::SrThreadNeighbour::call(label_of("healthy"))
    })
    .await;
    let _neighbour_start = body_started(
        &url,
        "sr_thread_neighbour",
        "healthy",
        "the healthy thread neighbour started",
    )
    .await;
    let run = send_task(&app, || {
        program::SrThreadStuck::call(label_of("stuck-thread"))
    })
    .await;
    let _stuck_start = body_started(
        &url,
        "sr_thread_stuck",
        "stuck-thread",
        "the stuck thread body started",
    )
    .await;

    let (child, clock) = wait_until(
        async || {
            let facts = worker_facts(&app, pid).await?;
            facts.child_processes.into_iter().find_map(|child| {
                if child.state != ChildProcessState::Draining {
                    return None;
                }
                match child.drain.clone() {
                    DrainClock::DrainClockRunning(clock) => Some((child, clock)),
                    DrainClock::NoDrainClock => None,
                }
            })
        },
        STEP_BOUND,
        "a draining child with a running drain clock in ops().health()",
    )
    .await;
    // guarantee: O6
    assert!(
        child.occupants >= 1 && child.stuck >= 1,
        "occupants of the draining child: {child:?}"
    );
    assert!(
        matches!(
            child.execution,
            ExecutionKind::Isolated | ExecutionKind::SharedAsync | ExecutionKind::SharedThread
        ),
        "{child:?}"
    );
    assert!(clock.started_at <= clock.deadline, "{clock:?}");
    assert_eq!(
        (clock.deadline - clock.started_at).to_std(),
        Ok(program::DRAIN_DEADLINE),
        "{clock:?}"
    );
    assert!(child.pid > 0, "{child:?}");
    let child_pid = i32::try_from(child.pid).expect("a process id");
    // SAFETY: `kill` takes a process id and a signal number and touches no memory of this process.
    let killed = unsafe { libc::kill(child_pid, libc::SIGKILL) };
    assert_eq!(killed, 0, "kill of the draining child {child_pid}");
    let _stuck_cancel = app
        .cancel(
            &run,
            CancelScope::StopIfRunning,
            "surface: end the stuck task",
        )
        .await;
    let _neighbour_cancel = app
        .cancel(
            &neighbour,
            CancelScope::StopIfRunning,
            "surface: end the neighbour",
        )
        .await;
    let _end = not_completed(&app, &run, BOUND).await;
    let _neighbour_end = not_completed(&app, &neighbour, BOUND).await;
    finish(scenario, worker, app).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn surface_02_durable_wait_and_returned_outcomes() {
    let (mut scenario, worker, app) = begin("surface02_waits", Program::SurfaceReasons).await;
    let _id = live_worker_id(&app, scenario.workers.pid(worker)).await;

    // First to Eighth: each member of an eight-member wait_first comes first once.
    for (position, name) in (1_u32..).zip(program::POSITION_NAMES) {
        let label = format!("rank-{position}");
        let run = start_run(&app, || program::SrWaitRank::call(label_of(&label))).await;
        wait_suspended_in(
            &app,
            &run,
            StepKind::WaitForFirst,
            &format!("{label} waiting"),
        )
        .await;
        let match_key = format!("{label}:{}", position - 1);
        let note = format!("note-{position}");
        let signaled = app.signal(&run, go_signal(&note, &match_key)).await;
        assert!(
            matches!(signaled, SignalOutcome::Signaled(_)),
            "{signaled:?}"
        );
        let seen = wait_completed(&app, &run, BOUND).await;
        let expected = program::WaitSeen {
            position,
            outcome: name.to_owned(),
            note,
            match_key,
            window_ok: false,
        };
        // guarantee: D25p
        assert_eq!(seen, expected, "end of the ranked wait: ");
    }

    // TimeReached: the until bound comes before the signal.
    let timed = start_run(&app, || program::SrWaitTimeout::call(label_of("timeout"))).await;
    assert_eq!(
        wait_completed(&app, &timed, BOUND).await,
        program::WaitSeen {
            position: 0,
            outcome: "TimeReached".to_owned(),
            note: String::new(),
            match_key: String::new(),
            window_ok: false,
        }
    );

    // EndRequested: the end request arrives inside the wait; its window is the requested window.
    let ending = start_run(&app, || program::SrWaitEnd::call(label_of("end-request"))).await;
    wait_suspended_in(&app, &ending, StepKind::WaitForFirst, "end request wait").await;
    let requested = app
        .request_end(&ending, program::END_WINDOW, "surface: graceful end")
        .await;
    assert!(
        matches!(requested, RequestEndOutcome::EndRequestRecorded { .. }),
        "{requested:?}"
    );
    assert_eq!(
        wait_completed(&app, &ending, BOUND).await,
        program::WaitSeen {
            position: 1,
            outcome: "EndRequested".to_owned(),
            note: "surface: graceful end".to_owned(),
            match_key: String::new(),
            window_ok: true,
        }
    );

    // ReturnedOutcome: a declared error, a failed call outcome, and a nested returned failed outcome.
    let declared = start_run(&app, || {
        program::SrReturnDeclared::call(label_of("returned-declared"))
    })
    .await;
    let declared_end = not_completed(&app, &declared, BOUND).await;
    assert_eq!(
        declared_end.code(),
        ReasonCode::FailedOutcomeReturned,
        "{declared_end:?}"
    );
    let Some(ReturnedOutcome::ReturnedDeclaredError(cause)) = declared_end.returned_outcome()
    else {
        panic!("the cause of the declared end: {declared_end:?}");
    };
    assert_eq!(cause.code, "SR_DECLINED", "{cause:?}");
    assert!(cause.data.text.contains("returned-declared"), "{cause:?}");

    let failed = start_run(&app, || {
        program::SrReturnFailed::call(label_of("returned-failed"))
    })
    .await;
    let failed_end = not_completed(&app, &failed, BOUND).await;
    assert_eq!(
        failed_end.code(),
        ReasonCode::FailedOutcomeReturned,
        "{failed_end:?}"
    );
    assert!(
        matches!(
            failed_end.returned_outcome(),
            Some(ReturnedOutcome::FailedOutcome(cause)) if cause.code == ReasonCode::UnhandledException
        ),
        "{failed_end:?}"
    );

    let nested = start_run(&app, || {
        program::SrReturnNested::call(label_of("returned-nested"))
    })
    .await;
    let nested_end = not_completed(&app, &nested, BOUND).await;
    assert_eq!(
        nested_end.code(),
        ReasonCode::FailedOutcomeReturned,
        "{nested_end:?}"
    );
    let Some(ReturnedOutcome::FailedOutcomeWithCause(outer)) = nested_end.returned_outcome() else {
        panic!("the cause of the nested end: {nested_end:?}");
    };
    assert!(
        matches!(
            outer.cause.as_ref(),
            ReturnedOutcome::FailedOutcome(cause) if cause.code == ReasonCode::UnhandledException
        ),
        "{outer:?}"
    );
    invariants::check_no_stuck_run(&app).await;
    finish(scenario, worker, app).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn surface_02_version_move_refusals_for_changed_limit_and_buffered_signal() {
    let (mut scenario, worker, app) = begin("surface02_move", Program::SurfaceReasons).await;
    let _id = live_worker_id(&app, scenario.workers.pid(worker)).await;

    // VersionMoveChangesRunLimit: the target version declares another run limit.
    let limited = start_run(&app, || program::SrLimited::call(label_of("changed-limit"))).await;
    wait_suspended_in(
        &app,
        &limited,
        StepKind::WaitForFirst,
        "the limited run waiting for Go",
    )
    .await;
    let moved_limit = app
        .move_to_version(&limited, 2, "surface: move to changed limit")
        .await;
    // guarantee: P8-10
    assert!(
        matches!(&moved_limit, VersionMoveOutcome::NotApplied(VersionMoveReason::VersionMoveChangesRunLimit(reason)) if reason.subject.call == CallName::MoveWorkflowToVersion),
        "reason of the move that changes the run limit: {moved_limit:?}"
    );
    let sent_go = app
        .signal(&limited, go_signal("after refusal", "changed-limit"))
        .await;
    assert!(matches!(sent_go, SignalOutcome::Signaled(_)), "{sent_go:?}");
    assert_eq!(
        wait_completed(&app, &limited, BOUND).await,
        program::Versioned {
            label: "changed-limit".to_owned(),
            version: 1
        }
    );

    // VersionMoveDropsBufferedSignal: the target version drops a signal that the run buffers.
    let moved = start_run(&app, || {
        program::SrMoveSignal::call(label_of("buffered-signal"))
    })
    .await;
    wait_suspended_in(
        &app,
        &moved,
        StepKind::WaitForFirst,
        "the signal run waiting for Go",
    )
    .await;
    let extra = app
        .signal(
            &moved,
            EXTRA.with_match_key(
                Go {
                    note: "stays buffered".to_owned(),
                },
                "buffered-extra",
            ),
        )
        .await;
    assert!(
        matches!(&extra, SignalOutcome::Signaled(signaled) if signaled.delivery == SignalDelivery::Buffered),
        "{extra:?}"
    );
    let dropped = app
        .move_to_version(&moved, 2, "surface: move drops the signal")
        .await;
    // guarantee: P8-10
    assert!(
        matches!(&dropped, VersionMoveOutcome::NotApplied(VersionMoveReason::VersionMoveDropsBufferedSignal(reason)) if reason.signal == "sr_extra" && reason.subject.call == CallName::MoveWorkflowToVersion),
        "reason of the move that drops a signal: {dropped:?}"
    );
    let sent = app
        .signal(&moved, go_signal("version one", "buffered-signal"))
        .await;
    assert!(matches!(sent, SignalOutcome::Signaled(_)), "{sent:?}");
    assert_eq!(
        wait_completed(&app, &moved, BOUND).await,
        program::Versioned {
            label: "buffered-signal".to_owned(),
            version: 1
        }
    );
    invariants::check_no_stuck_run(&app).await;
    finish(scenario, worker, app).await;
}

/// Send `sr_echo` with a key in a transaction of the application on the Perennial database, and commit it.
async fn committed_keyed_send(
    app: &Client,
    url: &str,
    label: &str,
    key: &str,
) -> SendHeld<
    perennial::TaskRunRef<program::Label, program::Done, perennial::NoError>,
    perennial::HeldKeyedSend<
        perennial::TaskRunRef<program::Label, program::Done, perennial::NoError>,
    >,
> {
    let (mut pg_client, driver) = application_connection(url).await;
    let mut pg_tx = pg_client.transaction().await.expect("begin");
    let held = {
        let mut tx = app.transaction(&mut pg_tx);
        tx.after_commit()
            .send_keyed(program::echo_call(label), Once::forever(key))
            .await
            .expect("the held keyed send")
    };
    pg_tx.commit().await.expect("commit");
    drop(pg_client);
    driver.abort();
    held
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn surface_02_held_answer_reports_pending_rollback_apply_and_refusal() {
    let (mut scenario, worker, app) = begin("surface02_answer", Program::SurfaceReasons).await;
    let url = scenario.url.clone();
    let _id = live_worker_id(&app, scenario.workers.pid(worker)).await;
    let warm = send_task(&app, || program::echo_call("call-answer-warm")).await;
    assert_eq!(
        wait_completed(&app, &warm, BOUND).await,
        program::Done {
            label: "call-answer-warm".to_owned()
        }
    );

    // CallNotCommittedYet: the caller transaction is still open; then CallNotCommitted after rollback.
    let (mut pg_client, driver) = application_connection(&url).await;
    let mut pg_tx = pg_client.transaction().await.expect("begin");
    let held = {
        let mut tx = app.transaction(&mut pg_tx);
        tx.after_commit()
            .send_keyed(
                program::echo_call("call-answer-rolled"),
                Once::forever("call-answer-rolled-key"),
            )
            .await
            .expect("the held keyed send")
    };
    let answer = app.held_answer(&held.call).await;
    // guarantee: O16p
    assert!(
        matches!(answer, Ok(HeldAnswer::CallNotCommittedYet)),
        "answer of the open transaction: {answer:?}"
    );
    pg_tx.rollback().await.expect("rollback");
    drop(pg_client);
    driver.abort();
    let rolled = app.held_answer(&held.call).await;
    // guarantee: O16p
    assert!(
        matches!(rolled, Ok(HeldAnswer::CallNotCommitted)),
        "answer of the rolled back call: {rolled:?}"
    );
    assert_no_run(&app, &held.run, "a rolled back send made a run").await;

    // CallNotYetApplied: the transaction commits while no worker runs; then a worker applies it to Sent.
    drain_clean(&mut scenario, worker);
    let held = committed_keyed_send(
        &app,
        &url,
        "call-answer-committed",
        "call-answer-committed-key",
    )
    .await;
    assert_call_not_yet_applied(&app, &held.call, "the committed send").await;
    let worker2 = scenario
        .workers
        .start(
            Selection::standard(Program::SurfaceReasons, Mode::SharedAsync),
            "w2",
            &[],
        )
        .expect("the next worker starts");
    let _second = live_worker_id(&app, scenario.workers.pid(worker2)).await;
    let applied = answer_of(
        &app,
        &held.call,
        |answer| matches!(answer, HeldAnswer::Resolved(_)),
        "the answer of the committed send",
    )
    .await;
    assert!(
        matches!(
            &applied,
            HeldAnswer::Resolved(KeyedSendOutcome::Sent(sent))
                if sent.run.id() == held.run.id()
        ),
        "{applied:?}"
    );
    assert_eq!(
        wait_completed(&app, &held.run, BOUND).await,
        program::Done {
            label: "call-answer-committed".to_owned()
        }
    );
    invariants::check_no_stuck_run(&app).await;
    finish(scenario, worker2, app).await;
}

/// The producer of the program with the outbox app database at `app_url`.
fn outbox_producer(url: &str, app_url: &str) -> Client {
    Client::create(
        program::definitions(),
        Config::new(Database::new(url)).app_database(program::outbox_database(app_url)),
    )
    .expect("the producer with the app database")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn surface_02_apply_refused_for_a_task_the_worker_does_not_register() {
    let app_database = ScratchDatabase::create("surface02refused")
        .await
        .expect("the app database");
    let app_url = app_database.url().to_owned();
    let mut scenario = Scenario::start(WORKER, "surface02_apply")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();

    let schema_worker = scenario
        .workers
        .start(
            Selection::standard(Program::SurfaceReasonsSubset, Mode::SharedAsync),
            "schema",
            &[],
        )
        .expect("the schema worker starts");
    let schema_app = producer(program::subset_definitions(), &url).expect("the schema app");
    let _schema_id = live_worker_id(&schema_app, scenario.workers.pid(schema_worker)).await;
    schema_app.close().await;
    drain_clean(&mut scenario, schema_worker);
    let setup_app = outbox_producer(&url, &app_url);
    let installed = setup_app.ops().install_outbox(program::OUTBOX_NAME).await;
    assert!(
        matches!(installed, OutboxInstallOutcome::OutboxInstalled),
        "{installed:?}"
    );
    setup_app.close().await;

    let worker = scenario
        .workers
        .start(
            Selection::standard(Program::SurfaceReasonsOutbox, Mode::SharedAsync),
            "w1",
            &[(program::OUTBOX_URL_VARIABLE, app_url.as_str())],
        )
        .expect("the outbox worker starts");
    let app = outbox_producer(&url, &app_url);
    let _id = live_worker_id(&app, scenario.workers.pid(worker)).await;
    let warm = send_task(&app, || program::echo_call("apply-refused-warm")).await;
    assert_eq!(
        wait_completed(&app, &warm, BOUND).await,
        program::Done {
            label: "apply-refused-warm".to_owned()
        }
    );
    let (mut pg_client, driver) = application_connection(&app_url).await;
    let mut pg_tx = pg_client.transaction().await.expect("begin");
    let held = {
        let mut tx = app.transaction_in(&mut pg_tx, program::OUTBOX_NAME);
        tx.after_commit()
            .send_keyed(
                program::SrGated::call(label_of("apply-refused")),
                Once::forever("apply-refused-key"),
            )
            .await
            .expect("the held keyed send")
    };
    pg_tx.commit().await.expect("commit");
    drop(pg_client);
    driver.abort();
    let answer = answer_of(
        &app,
        &held.call,
        |answer| matches!(answer, HeldAnswer::Resolved(_)),
        "the answer of the refused send",
    )
    .await;
    let HeldAnswer::Resolved(KeyedSendOutcome::NotSent(HeldNewRunReason::ApplyRefused(refused))) =
        answer
    else {
        panic!("reason of the refused apply: the answer of the refused send: {answer:?}");
    };
    // guarantee: O16p
    assert_eq!(
        refused.code(),
        ReasonCode::ApplyRefused,
        "reason of the refused apply: {refused:?}"
    );
    assert_eq!(
        refused.retry(),
        perennial::RetryCondition::AfterDeploymentChange,
        "{refused:?}"
    );
    assert_eq!(refused.subject().call, CallName::HeldAnswer, "{refused:?}");
    let ApplyRefusedCause::DeployError(cause) = &*refused.cause else {
        panic!("the cause of the refused apply: {refused:?}");
    };
    assert_eq!(cause.code().text(), "TASK_NOT_REGISTERED", "{cause:?}");
    assert_no_run(&app, &held.run, "the refused send made a run").await;
    invariants::check_no_stuck_run(&app).await;
    finish(scenario, worker, app).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn surface_02_feed_outcomes_replay_test_and_live_check() {
    let (mut scenario, worker, app) = begin("surface02_feed_ops", Program::SurfaceReasons).await;
    let _id = live_worker_id(&app, scenario.workers.pid(worker)).await;

    // Feed: register, the same name again, read empty then a window, remove and remove again.
    let registered = app
        .feed()
        .register("feed-outcomes", FeedStart::Now, READER_LAG)
        .await;
    let FeedRegisterOutcome::ReaderRegistered { position: start } = registered else {
        panic!("the register of the reader: {registered:?}");
    };
    let again = app
        .feed()
        .register("feed-outcomes", FeedStart::Oldest, READER_LAG)
        .await;
    assert!(
        matches!(&again, FeedRegisterOutcome::ReaderAlreadyRegistered { position } if *position == start),
        "{again:?}"
    );
    let empty = app
        .feed()
        .acknowledge_and_read("feed-outcomes", &start, FEED_WAIT)
        .await;
    assert!(
        matches!(&empty, FeedReadOutcome::FeedEmpty { position } if *position == start),
        "{empty:?}"
    );

    let sent = send_task(&app, || program::echo_call("feed-event")).await;
    assert_eq!(
        wait_completed(&app, &sent, BOUND).await,
        program::Done {
            label: "feed-event".to_owned()
        }
    );
    let window = app
        .feed()
        .acknowledge_and_read("feed-outcomes", &start, BOUND)
        .await;
    let FeedReadOutcome::FeedWindow {
        events,
        last_position,
    } = window
    else {
        panic!("the read after the event: {window:?}");
    };
    assert!(!events.is_empty(), "the window has no event");
    assert_eq!(
        events.last().map(|item| &item.position),
        Some(&last_position),
        "{events:?}"
    );
    let mut position = last_position;
    let mut reached_end = false;
    for _page in 0..invariants::PAGE_BOUND {
        match app
            .feed()
            .acknowledge_and_read("feed-outcomes", &position, FEED_WAIT)
            .await
        {
            FeedReadOutcome::FeedEmpty { position: at } => {
                assert_eq!(at, position);
                reached_end = true;
                break;
            }
            FeedReadOutcome::FeedWindow {
                events,
                last_position,
            } => {
                assert!(!events.is_empty(), "a window with no event");
                position = last_position;
            }
            other => panic!("a feed read: {other:?}"),
        }
    }
    assert!(reached_end, "the feed did not end");

    // The Python test also reads the feed with a name that is not UTF-8; a Rust `&str` is always UTF-8.
    let removed = app.feed().unregister("feed-outcomes").await;
    assert!(
        matches!(removed, FeedUnregisterOutcome::ReaderRemoved),
        "{removed:?}"
    );
    let absent = app.feed().unregister("feed-outcomes").await;
    assert!(
        matches!(absent, FeedUnregisterOutcome::ReaderAlreadyAbsent),
        "{absent:?}"
    );
    let gone = app
        .feed()
        .acknowledge_and_read("feed-outcomes", &start, FEED_WAIT)
        .await;
    assert!(
        matches!(
            gone,
            FeedReadOutcome::NotRead(FeedReadReason::FeedReaderNotRegistered(_))
        ),
        "{gone:?}"
    );

    // replay_test: clean with no live durable runs; incomplete over max_runs; not tested for max_runs 0.
    let clean = app.ops().replay_test(10).await;
    assert!(
        matches!(
            &clean,
            Ok(ReplayAnswer::ReplayClean { report })
                if report.tested == 0 && report.not_tested == 0 && report.could_not_test.is_empty()
        ),
        "{clean:?}"
    );

    let first = start_run(&app, || program::SrWaitGo::call(label_of("replay-first"))).await;
    let second = start_run(&app, || program::SrWaitGo::call(label_of("replay-second"))).await;
    wait_suspended_in(&app, &first, StepKind::WaitForFirst, "first replay run").await;
    wait_suspended_in(&app, &second, StepKind::WaitForFirst, "second replay run").await;
    let incomplete = app.ops().replay_test(1).await;
    assert!(
        matches!(
            &incomplete,
            Ok(ReplayAnswer::ReplayIncomplete { report })
                if report.tested == 1 && report.not_tested == 1 && report.could_not_test.is_empty()
        ),
        "replay test over its maximum: {incomplete:?}"
    );
    let not_tested = app.ops().replay_test(0).await;
    assert!(
        matches!(
            &not_tested,
            Err(perennial::sets::ReplayTestReason::InvalidCall(reason))
                if reason.code().text() == "COUNT_OUT_OF_RANGE"
                    && reason.field == "max_runs"
                    && reason.subject.call == CallName::ReplayTest
        ),
        "{not_tested:?}"
    );

    // check_live: a known installation, with problems or none; refused on an unreachable database.
    let live = app.ops().check_live().await.expect("the live check");
    let installation = match &live {
        LiveCheckAnswer::LiveCheckPassed { installation, .. } => installation,
        LiveCheckAnswer::LiveCheckReport {
            problems,
            findings,
            installation,
            ..
        } => {
            assert!(!(problems.is_empty() && findings.is_empty()), "{live:?}");
            installation
        }
    };
    assert!(!installation.is_empty(), "{live:?}");
    for (label, run) in [("replay-first", &first), ("replay-second", &second)] {
        let signaled = app.signal(run, go_signal("replay-done", label)).await;
        assert!(
            matches!(signaled, SignalOutcome::Signaled(_)),
            "{signaled:?}"
        );
        let _done = wait_completed(&app, run, BOUND).await;
    }
    invariants::check_no_stuck_run(&app).await;
    finish(scenario, worker, app).await;

    let unreachable = producer(program::definitions(), UNREACHABLE_URL).expect("the app");
    let checked = unreachable.ops().check_live().await;
    unreachable.close().await;
    assert!(
        matches!(
            &checked,
            Err(OpsReadReason::TransientError(reason))
                if reason.code().text() == "DATABASE_UNREACHABLE"
                    && reason.subject.call == CallName::CheckLive
        ),
        "{checked:?}"
    );
}

/// The propagator of an instrumented caller: a W3C trace context from the current span.
#[derive(Debug)]
struct CallerPropagator;

static FIELDS: [String; 0] = [];

impl TextMapPropagator for CallerPropagator {
    fn inject_context(&self, cx: &OtelContext, injector: &mut dyn Injector) {
        let span = cx.span().span_context().clone();
        injector.set(
            "traceparent",
            format!("00-{}-{}-01", span.trace_id(), span.span_id()),
        );
    }

    fn extract_with_context(&self, cx: &OtelContext, _extractor: &dyn Extractor) -> OtelContext {
        cx.clone()
    }

    fn fields(&self) -> FieldIter<'_> {
        FieldIter::new(&FIELDS)
    }
}

/// A future that runs with the current span of `context` in each poll.
struct InSpan<F> {
    context: OtelContext,
    inner: Pin<Box<F>>,
}

impl<F: Future> Future for InSpan<F> {
    type Output = F::Output;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let _current = this.context.clone().attach();
        this.inner.as_mut().poll(cx)
    }
}

/// `call` under a caller span of the trace `trace_id`.
fn in_span<F: Future>(trace_id: u128, call: F) -> InSpan<F> {
    let span = SpanContext::new(
        TraceId::from(trace_id),
        SpanId::from(0xb7ad_6b71_6920_3331_u64),
        TraceFlags::SAMPLED,
        true,
        TraceState::default(),
    );
    InSpan {
        context: OtelContext::new().with_remote_span_context(span),
        inner: Box::pin(call),
    }
}

async fn list_run_rows(app: &Client, filter: impl Into<RunFilter>) -> Vec<RunSummary> {
    let filter = filter.into();
    let mut rows = Vec::new();
    let mut page = PageRequest::first(invariants::PAGE_SIZE);
    for _ in 0..invariants::PAGE_BOUND {
        let found = app
            .ops()
            .list_runs(filter.clone(), page)
            .await
            .expect("the run list");
        rows.extend(found.items);
        match found.next_page {
            Some(cursor) => page = PageRequest::after(cursor, invariants::PAGE_SIZE),
            None => return rows,
        }
    }
    panic!("more than {} pages of runs", invariants::PAGE_BOUND);
}

fn is_open(state: &WorkflowRunFacts, code: WorkflowRunOpenCode) -> bool {
    matches!(&state.state, WorkflowRunState::Open(open) if open.code == code)
}

fn is_paused_by_operator(status: &WorkflowRunState) -> bool {
    matches!(status, WorkflowRunState::Paused(paused) if paused.pause_reason == PauseReason::Operator)
}

fn is_completed_end(status: &WorkflowRunState) -> bool {
    matches!(status, WorkflowRunState::Ended(ended) if ended.end == RunEndKind::Completed)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn surface_02_run_states_summaries_and_keyed_open_ended() {
    let (mut scenario, worker, app) = begin("surface02_states", Program::SurfaceReasons).await;
    let _id = live_worker_id(&app, scenario.workers.pid(worker)).await;
    global::set_text_map_propagator(CallerPropagator);
    let task_trace: u128 = 0x0af7_6519_16cd_43dd_8448_eb21_1c80_319c;
    let workflow_trace: u128 = 0x4bf9_2f35_77b3_4da6_a3ce_929d_0e0e_4736;

    // TaskRunFacts of a waiting task: priority set by the call, deadline set, queue, origin, and trace id.
    let paused_queue = app
        .queues()
        .pause("default", "surface: read a waiting task state")
        .await;
    assert!(
        matches!(paused_queue, CommandOutcome::Applied { .. }),
        "{paused_queue:?}"
    );
    let sent = in_span(
        task_trace,
        send_task(&app, || {
            program::echo_call("state-task")
                .priority(37)
                .start_by(StartBy::EveryAttempt(Duration::from_secs(30)))
        }),
    )
    .await;
    let waiting = app.state(&sent).await.expect("the task run state");
    assert!(
        matches!(&waiting.state, TaskRunState::Open(open) if open.code == TaskRunOpenCode::Waiting),
        "{waiting:?}"
    );
    assert_eq!(waiting.task_name, "sr_echo", "{waiting:?}");
    assert!(
        matches!(&waiting.queue, TaskRunQueue::OnQueue(queue) if queue.name == "default"),
        "{waiting:?}"
    );
    assert_eq!(waiting.origin, Origin::SentByCaller, "{waiting:?}");
    let start_by = waiting.start_by.expect("a start bound");
    assert!(start_by > waiting.due_at, "{waiting:?}");
    assert_eq!(waiting.idempotency_key, RunKey::NotKeyed, "{waiting:?}");
    assert!(!waiting.operation_key.is_empty(), "{waiting:?}");
    assert_eq!(waiting.priority, 37, "{waiting:?}");
    assert_eq!(waiting.limit_place, LimitPlace::NoRunLimit, "{waiting:?}");
    assert_eq!(
        waiting.trace_id,
        Some(format!("{task_trace:032x}")),
        "{waiting:?}"
    );
    let sent_at: DateTime<Utc> = waiting.sent_at;
    let resumed_queue = app
        .queues()
        .resume("default", "surface: release the waiting task")
        .await;
    assert!(
        matches!(resumed_queue, CommandOutcome::Applied { .. }),
        "{resumed_queue:?}"
    );
    assert_eq!(
        wait_completed(&app, &sent, BOUND).await,
        program::Done {
            label: "state-task".to_owned()
        }
    );
    let ended = app.state(&sent).await.expect("the ended task run state");
    assert!(
        matches!(&ended.state, TaskRunState::Ended(end) if end.end == RunEndKind::Completed),
        "{ended:?}"
    );

    // A keyed task keeps its idempotency key in TaskRunFacts.
    let paused_again = app
        .queues()
        .pause("default", "surface: read a keyed waiting task")
        .await;
    assert!(
        matches!(paused_again, CommandOutcome::Applied { .. }),
        "{paused_again:?}"
    );
    let keyed_send = app
        .send_keyed(
            program::echo_call("state-keyed-task"),
            Once::forever("state-task-key"),
        )
        .await;
    let KeyedSendOutcome::Sent(keyed_task) = keyed_send else {
        panic!("the keyed send: {keyed_send:?}");
    };
    let keyed_task_state = app
        .state(&keyed_task.run)
        .await
        .expect("the keyed task run state");
    assert_eq!(
        keyed_task_state.idempotency_key,
        RunKey::Value("state-task-key".to_owned()),
        "{keyed_task_state:?}"
    );
    let resumed_again = app
        .queues()
        .resume("default", "surface: release the keyed task")
        .await;
    assert!(
        matches!(resumed_again, CommandOutcome::Applied { .. }),
        "{resumed_again:?}"
    );
    assert_eq!(
        wait_completed(&app, &keyed_task.run, BOUND).await,
        program::Done {
            label: "state-keyed-task".to_owned()
        }
    );

    // WorkflowRunFacts of an active durable run, then its end request fields.
    let active_run = in_span(
        workflow_trace,
        start_run(&app, || program::SrWaitGo::call(label_of("state-active"))),
    )
    .await;
    wait_suspended_in(
        &app,
        &active_run,
        StepKind::WaitForFirst,
        "the active state run",
    )
    .await;
    let active = workflow_state(&app, &active_run).await;
    assert!(is_open(&active, WorkflowRunOpenCode::Active), "{active:?}");
    assert_eq!(
        command_set(&active.allowed_commands),
        command_set(&[
            WorkflowCommand::Pause,
            WorkflowCommand::Fail,
            WorkflowCommand::Cancel,
            WorkflowCommand::RequestEnd,
            WorkflowCommand::MoveToVersion,
        ]),
        "{active:?}"
    );
    assert_eq!(active.workflow_name, "sr_wait_go", "{active:?}");
    assert_eq!(active.workflow_version, 1, "{active:?}");
    assert_eq!(active.form, WorkflowForm::DurableFunction, "{active:?}");
    assert_eq!(active.origin, Origin::SentByCaller, "{active:?}");
    assert!(active.deadline.is_some(), "{active:?}");
    assert_eq!(active.idempotency_key, RunKey::NotKeyed, "{active:?}");
    assert_eq!(active.limit_place, LimitPlace::NoRunLimit, "{active:?}");
    assert!(
        active.end_requested_at.is_none() && active.end_window_ends_at.is_none(),
        "{active:?}"
    );
    assert_eq!(active.pending_version_move, None, "{active:?}");
    assert_eq!(
        active.trace_id,
        Some(format!("{workflow_trace:032x}")),
        "{active:?}"
    );

    let end_window = Duration::from_secs(30);
    let requested = app
        .request_end(&active_run, end_window, "surface: read end fields")
        .await;
    assert!(
        matches!(requested, RequestEndOutcome::EndRequestRecorded { .. }),
        "{requested:?}"
    );
    let end_fields = workflow_state(&app, &active_run).await;
    let requested_at = end_fields.end_requested_at.expect("end_requested_at");
    let window_ends_at = end_fields.end_window_ends_at.expect("end_window_ends_at");
    let window = (window_ends_at - requested_at)
        .to_std()
        .expect("the window is not negative");
    assert!(
        end_window - Duration::from_secs(1) <= window && window <= end_window,
        "{end_fields:?}"
    );
    assert!(requested_at >= active.started_at, "{end_fields:?}");
    let signaled = app
        .signal(&active_run, go_signal("state-active-done", "state-active"))
        .await;
    assert!(
        matches!(signaled, SignalOutcome::Signaled(_)),
        "{signaled:?}"
    );
    assert_eq!(
        wait_completed(&app, &active_run, BOUND).await,
        program::Done {
            label: "state-active".to_owned()
        }
    );

    // WorkflowRunFacts of a paused run and its listed summary row; then resume and complete it.
    let paused_run = start_run(&app, || program::SrWaitGo::call(label_of("state-paused"))).await;
    wait_suspended_in(
        &app,
        &paused_run,
        StepKind::WaitForFirst,
        "the paused state run",
    )
    .await;
    let paused_command = app.pause(&paused_run, "surface: paused state read").await;
    assert!(
        matches!(paused_command, CommandOutcome::Applied { .. }),
        "{paused_command:?}"
    );
    let paused = workflow_state(&app, &paused_run).await;
    assert!(is_paused_by_operator(&paused.state), "{paused:?}");
    assert_eq!(
        command_set(&paused.allowed_commands),
        command_set(&[
            WorkflowCommand::Resume,
            WorkflowCommand::Fail,
            WorkflowCommand::Cancel,
            WorkflowCommand::MoveToVersion,
        ]),
        "{paused:?}"
    );
    let rows = list_run_rows(
        &app,
        RunFilter::open_workflow_runs().definition(program::SrWaitGo::definition()),
    )
    .await;
    let paused_rows: Vec<_> = rows
        .iter()
        .filter(|row| row.run_id() == RunId::Workflow(paused_run.id().clone()))
        .collect();
    assert_eq!(paused_rows.len(), 1, "{paused_rows:?}");
    let RunSummary::Workflow(paused_row) = paused_rows[0] else {
        panic!("the paused row is not a workflow row: {paused_rows:?}");
    };
    assert_eq!(
        paused_row.form,
        WorkflowForm::DurableFunction,
        "{paused_row:?}"
    );
    assert_eq!(paused_row.name, "sr_wait_go", "{paused_row:?}");
    assert_eq!(paused_row.workflow_version, 1, "{paused_row:?}");
    assert!(is_paused_by_operator(&paused_row.state), "{paused_row:?}");
    let resumed_command = app.resume(&paused_run, "surface: resumed state read").await;
    assert!(
        matches!(resumed_command, CommandOutcome::Applied { .. }),
        "{resumed_command:?}"
    );
    let resumed = workflow_state(&app, &paused_run).await;
    assert!(
        is_open(&resumed, WorkflowRunOpenCode::Active),
        "{resumed:?}"
    );
    let signaled_paused = app
        .signal(&paused_run, go_signal("state-paused-done", "state-paused"))
        .await;
    assert!(
        matches!(signaled_paused, SignalOutcome::Signaled(_)),
        "{signaled_paused:?}"
    );
    assert_eq!(
        wait_completed(&app, &paused_run, BOUND).await,
        program::Done {
            label: "state-paused".to_owned()
        }
    );

    // Quarantined status and its allowed commands; a failed task summary row.
    let quarantined_run = start_run(&app, || {
        program::SrAlwaysRaise::call(label_of("state-quarantine"))
    })
    .await;
    let held = wait_quarantined(&app, &quarantined_run, "the state quarantine").await;
    let quarantined = workflow_state(&app, &quarantined_run).await;
    assert!(
        matches!(
            &quarantined.state,
            WorkflowRunState::Quarantined(state)
                if state.code == WorkflowRunQuarantinedCode::Quarantined && state.quarantine == held
        ),
        "{quarantined:?}"
    );
    assert_eq!(
        command_set(&quarantined.allowed_commands),
        command_set(&[
            WorkflowCommand::Unblock,
            WorkflowCommand::Fail,
            WorkflowCommand::Cancel,
            WorkflowCommand::MoveToVersion,
        ]),
        "{quarantined:?}"
    );
    let cancelled = app
        .cancel(
            &quarantined_run,
            RunningSteps::StopRunningSteps,
            "surface: end quarantine",
        )
        .await;
    assert!(
        matches!(cancelled, CommandOutcome::Applied { .. }),
        "{cancelled:?}"
    );
    let _quarantine_end = not_completed(&app, &quarantined_run, BOUND).await;

    let failed_task = send_task(&app, || {
        program::SrRaiseTask::call(label_of("state-failed-task"))
    })
    .await;
    let _failed_end = not_completed(&app, &failed_task, BOUND).await;
    let task_rows = list_run_rows(
        &app,
        RunFilter::ended_task_runs().definition(program::SrRaiseTask::definition()),
    )
    .await;
    let failed_rows: Vec<_> = task_rows
        .iter()
        .filter(|row| row.run_id() == RunId::Task(failed_task.id().clone()))
        .collect();
    assert_eq!(failed_rows.len(), 1, "{failed_rows:?}");
    let RunSummary::Task(failed_row) = failed_rows[0] else {
        panic!("the failed row is not a task row: {failed_rows:?}");
    };
    assert_eq!(failed_row.name, "sr_raise_task", "{failed_row:?}");
    assert!(
        matches!(&failed_row.state, TaskRunState::Ended(end) if end.end == RunEndKind::Failed),
        "{failed_row:?}"
    );

    // A pending version move and a held run-limit place.
    let moving = start_run(&app, || program::SrMoveSignal::call(label_of("state-move"))).await;
    wait_suspended_in(
        &app,
        &moving,
        StepKind::WaitForFirst,
        "the moving state run",
    )
    .await;
    let moved_command = app
        .move_to_version(&moving, 2, "surface: pending version move")
        .await;
    assert!(
        matches!(&moved_command, VersionMoveOutcome::VersionMoveRecorded(recorded) if recorded.version == 2),
        "{moved_command:?}"
    );
    let moving_state = workflow_state(&app, &moving).await;
    assert_eq!(moving_state.workflow_version, 1, "{moving_state:?}");
    assert_eq!(
        moving_state.pending_version_move,
        Some(2),
        "{moving_state:?}"
    );
    let moved_signal = app.signal(&moving, go_signal("moved", "state-move")).await;
    assert!(
        matches!(moved_signal, SignalOutcome::Signaled(_)),
        "{moved_signal:?}"
    );
    assert_eq!(
        wait_completed(&app, &moving, BOUND).await,
        program::Versioned {
            label: "state-move".to_owned(),
            version: 2
        }
    );
    let moving_end = workflow_state(&app, &moving).await;
    assert_eq!(moving_end.workflow_version, 2, "{moving_end:?}");
    assert_eq!(moving_end.pending_version_move, None, "{moving_end:?}");
    assert!(is_completed_end(&moving_end.state), "{moving_end:?}");

    let limited = start_run(&app, || program::SrLimited::call(label_of("state-limit"))).await;
    wait_suspended_in(
        &app,
        &limited,
        StepKind::WaitForFirst,
        "the limited state run",
    )
    .await;
    let limited_state = workflow_state(&app, &limited).await;
    assert_eq!(
        limited_state.limit_place,
        LimitPlace::HoldsPlace,
        "{limited_state:?}"
    );
    let limited_signal = app
        .signal(&limited, go_signal("limited", "state-limit"))
        .await;
    assert!(
        matches!(limited_signal, SignalOutcome::Signaled(_)),
        "{limited_signal:?}"
    );
    assert_eq!(
        wait_completed(&app, &limited, BOUND).await,
        program::Versioned {
            label: "state-limit".to_owned(),
            version: 1
        }
    );

    // Keyed workflow: idempotency key on state, open while open, ended after it ends.
    let keyed_start = app
        .start_keyed(
            program::SrWaitGo::call(label_of("state-keyed")),
            Once::forever("surface-state-key"),
        )
        .await;
    let perennial::KeyedStartOutcome::Started(keyed) = keyed_start else {
        panic!("the keyed start: {keyed_start:?}");
    };
    let keyed_run = keyed.run;
    wait_suspended_in(
        &app,
        &keyed_run,
        StepKind::WaitForFirst,
        "the keyed state run",
    )
    .await;
    let keyed_state = workflow_state(&app, &keyed_run).await;
    assert_eq!(
        keyed_state.idempotency_key,
        RunKey::Value("surface-state-key".to_owned()),
        "{keyed_state:?}"
    );
    let open_key = app
        .run_for_key(program::SrWaitGo::definition(), "surface-state-key")
        .await;
    // guarantee: R05p
    assert!(
        matches!(&open_key, Ok(RunForKeyAnswer::Found(KeyedRun::Open(found))) if found.run.id() == keyed_run.id()),
        "keyed read of the open run: {open_key:?}"
    );
    let missing_key = app
        .run_for_key(program::SrWaitGo::definition(), "surface-key-not-used")
        .await;
    assert!(
        matches!(missing_key, Ok(RunForKeyAnswer::NoRunForKey)),
        "{missing_key:?}"
    );
    let keyed_signal = app
        .signal(&keyed_run, go_signal("keyed-done", "state-keyed"))
        .await;
    assert!(
        matches!(keyed_signal, SignalOutcome::Signaled(_)),
        "{keyed_signal:?}"
    );
    assert_eq!(
        wait_completed(&app, &keyed_run, BOUND).await,
        program::Done {
            label: "state-keyed".to_owned()
        }
    );
    let ended_key = app
        .run_for_key(program::SrWaitGo::definition(), "surface-state-key")
        .await;
    assert!(
        matches!(
            &ended_key,
            Ok(RunForKeyAnswer::Found(KeyedRun::Ended(found)))
                if found.run.id() == keyed_run.id() && found.end == RunEndKind::Completed
        ),
        "{ended_key:?}"
    );

    // Graph form and its workflow summary row.
    let graph_run = start_run(&app, || program::SrGraph::call(label_of("graph-state"))).await;
    assert_eq!(
        wait_completed(&app, &graph_run, BOUND).await,
        program::Done {
            label: "graph-state".to_owned()
        }
    );
    let graph_state = workflow_state(&app, &graph_run).await;
    assert_eq!(graph_state.form, WorkflowForm::Graph, "{graph_state:?}");
    let graph_rows = list_run_rows(
        &app,
        RunFilter::ended_workflow_runs(perennial::ChildRuns::Included)
            .definition(program::SrGraph::definition()),
    )
    .await;
    let graph_summary: Vec<_> = graph_rows
        .iter()
        .filter(|row| row.run_id() == RunId::Workflow(graph_run.id().clone()))
        .collect();
    assert_eq!(graph_summary.len(), 1, "{graph_summary:?}");
    let RunSummary::Workflow(row) = graph_summary[0] else {
        panic!("the graph row is not a workflow row: {graph_summary:?}");
    };
    assert_eq!(row.form, WorkflowForm::Graph, "{row:?}");
    assert_eq!(row.name, "sr_graph", "{row:?}");
    assert_eq!(row.workflow_version, 1, "{row:?}");
    assert!(is_completed_end(&row.state), "{row:?}");

    // The completed task's sent_at came from the state read.
    assert!(sent_at <= Utc::now(), "{sent_at}");
    invariants::check_no_stuck_run(&app).await;
    finish(scenario, worker, app).await;
}

/// The held variant of a parsed stored call and its text.
fn held_variant(call: &AnyHeldCall) -> (&'static str, String) {
    match call {
        AnyHeldCall::Send(held) => ("send", held.to_string()),
        AnyHeldCall::SendKeyed(held) => ("send_keyed", held.to_string()),
        AnyHeldCall::SendBatch(held) => ("send_batch", held.to_string()),
        AnyHeldCall::SendBatchKeyed(held) => ("send_batch_keyed", held.to_string()),
        AnyHeldCall::Start(held) => ("start", held.to_string()),
        AnyHeldCall::StartKeyed(held) => ("start_keyed", held.to_string()),
        AnyHeldCall::StartBatch(held) => ("start_batch", held.to_string()),
        AnyHeldCall::StartBatchKeyed(held) => ("start_batch_keyed", held.to_string()),
        AnyHeldCall::Signal(held) => ("signal", held.to_string()),
        AnyHeldCall::SignalOrStart(held) => ("signal_or_start", held.to_string()),
        AnyHeldCall::RerunTask(held) => ("rerun", held.to_string()),
        AnyHeldCall::RerunKeyedTask(held) => ("rerun_keyed", held.to_string()),
        AnyHeldCall::RerunWorkflow(held) => ("rerun_workflow", held.to_string()),
        AnyHeldCall::RerunKeyedWorkflow(held) => ("rerun_keyed_workflow", held.to_string()),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn surface_02_every_held_call_text_parses_to_its_held_variant() {
    let app_database = ScratchDatabase::create("surface02texts")
        .await
        .expect("the app database");
    let app_url = app_database.url().to_owned();
    let mut scenario = Scenario::start(WORKER, "surface02_call_texts")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let worker = scenario
        .workers
        .start(
            Selection::standard(Program::SurfaceReasons, Mode::SharedAsync),
            "w1",
            &[],
        )
        .expect("the worker starts");
    let app = outbox_producer(&url, &app_url);
    let _id = live_worker_id(&app, scenario.workers.pid(worker)).await;
    let installed = app.ops().install_outbox(program::OUTBOX_NAME).await;
    assert!(
        matches!(installed, OutboxInstallOutcome::OutboxInstalled),
        "{installed:?}"
    );
    let source = send_task(&app, || program::echo_call("dc-source")).await;
    assert_eq!(
        wait_completed(&app, &source, BOUND).await,
        program::Done {
            label: "dc-source".to_owned()
        }
    );
    let open_run = start_run(&app, || program::SrWaitGo::call(label_of("dc-open"))).await;
    wait_suspended_in(&app, &open_run, StepKind::WaitForFirst, "the dc-open wait").await;

    let (mut pg_client, driver) = application_connection(&app_url).await;
    let mut pg_tx = pg_client.transaction().await.expect("begin");
    let cases: Vec<(&'static str, String)> = {
        let mut tx = app.transaction_in(&mut pg_tx, program::OUTBOX_NAME);
        let send = tx
            .after_commit()
            .send(program::echo_call("dc-send"))
            .await
            .expect("the held send");
        let send_keyed = tx
            .after_commit()
            .send_keyed(
                program::echo_call("dc-send-keyed"),
                Once::forever("dc-send-key"),
            )
            .await
            .expect("the held keyed send");
        let send_batch = tx
            .after_commit()
            .send_batch(vec![program::echo_call("dc-batch")])
            .await
            .expect("the held send batch");
        let send_batch_keyed = tx
            .after_commit()
            .send_batch_keyed(vec![(
                program::echo_call("dc-batch-keyed"),
                Once::forever("dc-batch-key"),
            )])
            .await
            .expect("the held keyed send batch");
        let start = tx
            .after_commit()
            .start(program::SrWaitGo::call(label_of("dc-start")))
            .await
            .expect("the held start");
        let start_keyed = tx
            .after_commit()
            .start_keyed(
                program::SrWaitGo::call(label_of("dc-start-keyed")),
                Once::forever("dc-start-key"),
            )
            .await
            .expect("the held keyed start");
        let start_batch = tx
            .after_commit()
            .start_batch(vec![program::SrWaitGo::call(label_of("dc-start-batch"))])
            .await
            .expect("the held start batch");
        let start_batch_keyed = tx
            .after_commit()
            .start_batch_keyed(vec![(
                program::SrWaitGo::call(label_of("dc-start-batch-keyed")),
                Once::forever("dc-start-batch-key"),
            )])
            .await
            .expect("the held keyed start batch");
        let signal = tx
            .after_commit()
            .signal(&open_run, go_signal("dc-signal", "dc-open"))
            .await
            .expect("the held signal");
        let signal_or_start = tx
            .after_commit()
            .signal_or_start(
                program::SrWaitGo::call(label_of("dc-sos")),
                Once::forever("dc-sos-key"),
                go_signal("dc-sos", "dc-sos"),
            )
            .await
            .expect("the held signal_or_start");
        let rerun = tx
            .after_commit()
            .rerun(&source, "dc-rerun")
            .await
            .expect("the held rerun");
        let rerun_keyed = tx
            .after_commit()
            .rerun_keyed(&source, Once::forever("dc-rerun-key"), "dc-rerun-keyed")
            .await
            .expect("the held keyed rerun");
        vec![
            ("send", send.call.to_string()),
            ("send_keyed", send_keyed.call.to_string()),
            ("send_batch", send_batch.call.to_string()),
            ("send_batch_keyed", send_batch_keyed.call.to_string()),
            ("start", start.call.to_string()),
            ("start_keyed", start_keyed.call.to_string()),
            ("start_batch", start_batch.call.to_string()),
            ("start_batch_keyed", start_batch_keyed.call.to_string()),
            ("signal", signal.call.to_string()),
            ("signal_or_start", signal_or_start.call.to_string()),
            ("rerun", rerun.call.to_string()),
            ("rerun_keyed", rerun_keyed.call.to_string()),
        ]
    };
    for (label, text) in &cases {
        assert!(!text.is_empty(), "{label}");
        let parsed = text
            .parse::<AnyHeldCall>()
            .unwrap_or_else(|refused| panic!("{label}: the text did not parse: {refused}"));
        // guarantee: P8-8
        assert_eq!(
            held_variant(&parsed),
            (*label, text.clone()),
            "parsed form of a held call: "
        );
    }
    assert_eq!(cases.len(), 12);
    pg_tx.rollback().await.expect("rollback");
    drop(pg_client);
    driver.abort();
    let cancelled = app
        .cancel(
            &open_run,
            RunningSteps::StopRunningSteps,
            "surface: end dc-open",
        )
        .await;
    assert!(
        matches!(cancelled, CommandOutcome::Applied { .. }),
        "{cancelled:?}"
    );
    let _end = not_completed(&app, &open_run, BOUND).await;
    finish(scenario, worker, app).await;
}

/// Every call name. The match of [`listed`] fails the build when `CallName` gets a name that this list has not.
const CALL_NAMES: [CallName; 68] = [
    CallName::Send,
    CallName::SendBatch,
    CallName::Start,
    CallName::StartBatch,
    CallName::Signal,
    CallName::SignalOrStart,
    CallName::Rerun,
    CallName::Repeat,
    CallName::RunForKey,
    CallName::HeldAnswer,
    CallName::Wait,
    CallName::WaitChange,
    CallName::WaitPublished,
    CallName::WaitReply,
    CallName::WaitOutput,
    CallName::State,
    CallName::Input,
    CallName::Published,
    CallName::Attempts,
    CallName::Steps,
    CallName::Step,
    CallName::EndHooks,
    CallName::History,
    CallName::CancelRun,
    CallName::PauseWorkflowRun,
    CallName::ResumeWorkflowRun,
    CallName::UnblockWorkflowRun,
    CallName::FailWorkflowRun,
    CallName::RequestWorkflowEnd,
    CallName::MoveWorkflowToVersion,
    CallName::Publish,
    CallName::ReadPublished,
    CallName::WriteOutput,
    CallName::Reply,
    CallName::CreateSchedule,
    CallName::ChangeSchedule,
    CallName::RemoveSchedule,
    CallName::PauseSchedule,
    CallName::ResumeSchedule,
    CallName::FireSchedule,
    CallName::ScheduleState,
    CallName::ScheduleFires,
    CallName::QueueState,
    CallName::PauseQueue,
    CallName::ResumeQueue,
    CallName::TaskState,
    CallName::RunTaskAlone,
    CallName::ShareTaskAgain,
    CallName::SetMaxOpen,
    CallName::LimitState,
    CallName::LimitRuns,
    CallName::RegisterFeedReader,
    CallName::UnregisterFeedReader,
    CallName::ReadFeed,
    CallName::FeedPosition,
    CallName::ListRuns,
    CallName::Health,
    CallName::DrainWorker,
    CallName::RegisteredWorkflow,
    CallName::DatabaseTime,
    CallName::CheckLive,
    CallName::ReplayTest,
    CallName::InstallOutbox,
    CallName::Serve,
    CallName::Create,
    CallName::Check,
    CallName::Parse,
    CallName::TestRuntime,
];

fn listed(name: CallName) -> bool {
    match name {
        CallName::Send
        | CallName::SendBatch
        | CallName::Start
        | CallName::StartBatch
        | CallName::Signal
        | CallName::SignalOrStart
        | CallName::Rerun
        | CallName::Repeat
        | CallName::RunForKey
        | CallName::HeldAnswer
        | CallName::Wait
        | CallName::WaitChange
        | CallName::WaitPublished
        | CallName::WaitReply
        | CallName::WaitOutput
        | CallName::State
        | CallName::Input
        | CallName::Published
        | CallName::Attempts
        | CallName::Steps
        | CallName::Step
        | CallName::EndHooks
        | CallName::History
        | CallName::CancelRun
        | CallName::PauseWorkflowRun
        | CallName::ResumeWorkflowRun
        | CallName::UnblockWorkflowRun
        | CallName::FailWorkflowRun
        | CallName::RequestWorkflowEnd
        | CallName::MoveWorkflowToVersion
        | CallName::Publish
        | CallName::ReadPublished
        | CallName::WriteOutput
        | CallName::Reply
        | CallName::CreateSchedule
        | CallName::ChangeSchedule
        | CallName::RemoveSchedule
        | CallName::PauseSchedule
        | CallName::ResumeSchedule
        | CallName::FireSchedule
        | CallName::ScheduleState
        | CallName::ScheduleFires
        | CallName::QueueState
        | CallName::PauseQueue
        | CallName::ResumeQueue
        | CallName::TaskState
        | CallName::RunTaskAlone
        | CallName::ShareTaskAgain
        | CallName::SetMaxOpen
        | CallName::LimitState
        | CallName::LimitRuns
        | CallName::RegisterFeedReader
        | CallName::UnregisterFeedReader
        | CallName::ReadFeed
        | CallName::FeedPosition
        | CallName::ListRuns
        | CallName::Health
        | CallName::DrainWorker
        | CallName::RegisteredWorkflow
        | CallName::DatabaseTime
        | CallName::CheckLive
        | CallName::ReplayTest
        | CallName::InstallOutbox
        | CallName::Serve
        | CallName::Create
        | CallName::Check
        | CallName::Parse
        | CallName::TestRuntime => CALL_NAMES.contains(&name),
    }
}

/// The `subject.call` of `reason` is `expected`.
fn named(reason: &impl Reason, expected: CallName) {
    assert_eq!(
        reason.subject().call,
        expected,
        "subject call of {expected:?}: {}",
        reason.code().text()
    );
}

/// A read that must be refused with a reason of the call `expected`.
fn refused_read<T, E: Reason>(read: Result<T, E>, expected: CallName) {
    match read {
        Err(reason) => named(&reason, expected),
        Ok(_) => panic!("{expected:?}: the call was answered"),
    }
}

/// A command that must not be applied, with a reason of the call `expected`.
fn refused_command<N: Reason>(outcome: CommandOutcome<N>, expected: CallName) {
    match outcome {
        CommandOutcome::NotApplied(reason) => named(&reason, expected),
        CommandOutcome::Applied { .. }
        | CommandOutcome::AlreadyInTargetState
        | CommandOutcome::MaybeApplied(_) => panic!("{expected:?}: the command was not refused"),
    }
}

/// A task whose retry policy `check` refuses.
pub struct RefusedRetry;

#[perennial::task]
impl Task for RefusedRetry {
    const NAME: &'static str = "surface_call_name_bad_task";
    type Input = program::Label;
    type Output = program::Done;
    type Error = perennial::NoError;

    fn spec() -> perennial::TaskSpec<Self> {
        perennial::TaskSpec::new(perennial::Execution::Shared, Duration::from_secs(1)).retry(
            perennial::Retry::fixed(1, Duration::from_secs(1))
                .on_built_in(&[BuiltInCode::TaskTimeout]),
        )
    }

    async fn run(
        _attempt: perennial::Attempt,
        value: program::Label,
    ) -> Result<program::Done, perennial::AttemptStop<perennial::NoError>> {
        Ok(program::Done { label: value.label })
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn surface_02_call_name_enum_and_live_subject_calls() {
    assert_eq!(CALL_NAMES.iter().copied().collect::<HashSet<_>>().len(), 68);
    assert!(CALL_NAMES.iter().copied().all(listed));

    let (mut scenario, worker, app) = begin("surface02_call_names", Program::SurfaceReasons).await;
    let url = scenario.url.clone();
    let _id = live_worker_id(&app, scenario.workers.pid(worker)).await;
    let old = Utc::now() - chrono::Duration::days(2);
    let unknown_task = unknown_task_run_ref(old);
    let unknown_graph = unknown_workflow_run_ref();
    let unknown_durable = DurableRunRef::of_id(unknown_graph.id().clone());
    let published: PublishedValue<program::Done> =
        PublishedValue::new("surface_call_name_published");
    // The Python test uses a name that is not UTF-8. A Rust `&str` is always UTF-8, so a name above every name
    // maximum stands for it.
    let bad_name = "x".repeat(10_000);
    let long_key = "k".repeat(300);
    let zero = Duration::ZERO;
    let pattern = || SchedulePattern::interval(Duration::from_secs(60 * 60));

    // Send and start verbs refuse an invalid priority or an empty batch.
    let sent = app.send(program::echo_call("cn-send").priority(0)).await;
    let SendOutcome::NotSent(reason) = sent else {
        panic!("send: {sent:?}");
    };
    named(&reason, CallName::Send);
    let batch = app
        .send_batch(Vec::<
            perennial::TaskCall<program::Label, program::Done, perennial::NoError>,
        >::new())
        .await;
    let BatchSendOutcome::NotSent(reason) = batch else {
        panic!("send_batch: {batch:?}");
    };
    named(&reason, CallName::SendBatch);
    let started = app
        .start(program::SrWaitGo::call(label_of("cn-start")).priority(0))
        .await;
    let StartOutcome::NotStarted(reason) = started else {
        panic!("start: {started:?}");
    };
    named(&reason, CallName::Start);
    let started_batch = app
        .start_batch(Vec::<
            perennial::DurableFunctionCall<program::Label, program::Done, perennial::NoError>,
        >::new())
        .await;
    let BatchStartOutcome::NotStarted(reason) = started_batch else {
        panic!("start_batch: {started_batch:?}");
    };
    named(&reason, CallName::StartBatch);
    let signaled = app.signal(&unknown_graph, go_signal("cn", "cn")).await;
    let SignalOutcome::NotSignaled(reason) = signaled else {
        panic!("signal: {signaled:?}");
    };
    named(&reason, CallName::Signal);
    let either = app
        .signal_or_start(
            program::SrWaitGo::call(label_of("cn-sos")),
            Once::forever(long_key.clone()),
            go_signal("cn", "cn").dedup_key("cn"),
        )
        .await;
    let SignalOrStartOutcome::NotSignaledOrStarted(reason) = either else {
        panic!("signal_or_start: {either:?}");
    };
    named(&reason, CallName::SignalOrStart);
    let rerun = app.rerun(&unknown_task, "cn-rerun").await;
    let RerunOutcome::NotRerun(reason) = rerun else {
        panic!("rerun: {rerun:?}");
    };
    named(&reason, CallName::Rerun);
    refused_read(
        app.run_for_key(program::SrWaitGo::definition(), &long_key)
            .await,
        CallName::RunForKey,
    );

    // Labeled reads and waits of an absent run.
    let waited = app.wait(&unknown_graph, zero).await;
    let Err(WaitError::NotRead(reason)) = waited else {
        panic!("wait of an absent run was answered");
    };
    named(&reason, CallName::Wait);
    refused_read(
        app.wait_change(&unknown_graph, zero).await,
        CallName::WaitChange,
    );
    refused_read(
        app.wait_published(&unknown_graph, published, zero).await,
        CallName::WaitPublished,
    );
    refused_read(
        app.wait_output(&unknown_task, None, zero).await,
        CallName::WaitOutput,
    );
    refused_read(app.state(&unknown_graph).await, CallName::State);
    refused_read(app.input(&unknown_graph).await, CallName::Input);
    refused_read(
        app.published(&unknown_graph, published).await,
        CallName::Published,
    );
    refused_read(app.attempts(&unknown_task).await, CallName::Attempts);
    refused_read(
        app.steps(&unknown_graph, PageRequest::first(10)).await,
        CallName::Steps,
    );
    refused_read(
        app.step(&unknown_graph, "missing", program::SrEcho::definition())
            .await,
        CallName::Step,
    );
    refused_read(app.end_hooks(&unknown_graph).await, CallName::EndHooks);
    refused_read(
        app.history(&unknown_graph, PageRequest::first(10)).await,
        CallName::History,
    );

    // Operator commands on absent targets.
    refused_command(
        app.cancel(&unknown_task, CancelScope::StopIfRunning, "cn")
            .await,
        CallName::CancelRun,
    );
    refused_command(
        app.pause(&unknown_graph, "cn").await,
        CallName::PauseWorkflowRun,
    );
    refused_command(
        app.resume(&unknown_graph, "cn").await,
        CallName::ResumeWorkflowRun,
    );
    refused_command(
        app.fail(&unknown_graph, RunningSteps::LetRunningStepsFinish, "cn")
            .await,
        CallName::FailWorkflowRun,
    );
    let requested = app
        .request_end(&unknown_durable, Duration::from_secs(10), "cn")
        .await;
    let RequestEndOutcome::NotApplied(reason) = requested else {
        panic!("request_end: {requested:?}");
    };
    named(&reason, CallName::RequestWorkflowEnd);
    let moved = app.move_to_version(&unknown_durable, 2, "cn").await;
    let VersionMoveOutcome::NotApplied(reason) = moved else {
        panic!("move_to_version: {moved:?}");
    };
    named(&reason, CallName::MoveWorkflowToVersion);

    // Schedules, queues and limits with an invalid name.
    let created = app
        .schedules()
        .create(
            Schedule::new(
                bad_name.clone(),
                program::echo_call("cn"),
                pattern(),
                UTC,
                1,
            ),
            "cn",
        )
        .await;
    let ScheduleCreateOutcome::ScheduleNotCreated(reason) = created else {
        panic!("schedules.create: {created:?}");
    };
    named(&reason, CallName::CreateSchedule);
    refused_command(
        app.schedules().pause(&bad_name, "cn").await,
        CallName::PauseSchedule,
    );
    refused_command(
        app.schedules().resume(&bad_name, "cn").await,
        CallName::ResumeSchedule,
    );
    let fired = app.schedules().fire(&bad_name, Utc::now(), "cn").await;
    let ScheduleFireOutcome::NotFired(reason) = fired else {
        panic!("schedules.fire: {fired:?}");
    };
    named(&reason, CallName::FireSchedule);
    refused_read(
        app.schedules().state(&bad_name).await,
        CallName::ScheduleState,
    );
    refused_read(
        app.schedules()
            .fires(&bad_name, None, None, PageRequest::first(10))
            .await,
        CallName::ScheduleFires,
    );
    refused_read(app.queues().state(&bad_name).await, CallName::QueueState);
    refused_command(
        app.queues().pause(&bad_name, "cn").await,
        CallName::PauseQueue,
    );
    refused_command(
        app.queues().resume(&bad_name, "cn").await,
        CallName::ResumeQueue,
    );
    let set = app.limits().set_max_open(&bad_name, 1, "cn").await;
    let perennial::LimitSetMaxOpenOutcome::NotApplied(reason) = set else {
        panic!("limits.set_max_open: {set:?}");
    };
    named(&reason, CallName::SetMaxOpen);
    refused_read(app.limits().state(&bad_name).await, CallName::LimitState);
    refused_read(
        app.limits()
            .list_runs(&bad_name, LimitKey::All, None, PageRequest::first(10))
            .await,
        CallName::LimitRuns,
    );
    refused_read(
        app.ops().registered_workflow(&bad_name, None).await,
        CallName::RegisteredWorkflow,
    );
    let installed = app.ops().install_outbox("not_declared").await;
    let OutboxInstallOutcome::OutboxNotInstalled(reason) = installed else {
        panic!("install_outbox: {installed:?}");
    };
    named(&reason, CallName::InstallOutbox);

    // Client and local parse checks. The Python test refuses a negative give_up_after; a Rust `Duration` is never
    // negative, so an app database name that is used twice refuses the create here.
    let twice = || program::outbox_database(&url);
    let refused_client = Client::create(
        program::definitions(),
        Config::new(Database::new(url.as_str()))
            .app_database(twice())
            .app_database(twice()),
    );
    let Err(invalid) = refused_client else {
        panic!("a client with one app database name twice was made");
    };
    named(&invalid, CallName::Create);
    let checked = perennial::check(&Definitions::new().task::<RefusedRetry>());
    let Err(invalid) = checked else {
        panic!("check accepted the retry policy");
    };
    named(&invalid, CallName::Check);
    let parsed = "not-a-workflow-run-id".parse::<perennial::WorkflowRunId>();
    let Err(invalid) = parsed else {
        panic!("the text parsed as a workflow run id");
    };
    named(&invalid, CallName::Parse);
    let served = tokio::time::timeout(Duration::from_secs(5), app.serve())
        .await
        .expect("serve() of an app with no worker returns at once");
    let Err(reason) = served else {
        panic!("serve() of an app with no worker served");
    };
    assert_eq!(reason.code().text(), "WORKER_CONFIG_MISSING", "{reason}");
    named(&reason, CallName::Serve);
    finish(scenario, worker, app).await;

    let unreachable = producer(program::definitions(), UNREACHABLE_URL).expect("the app");
    refused_read(
        unreachable.feed().current_position().await,
        CallName::FeedPosition,
    );
    refused_read(
        unreachable
            .ops()
            .list_runs(RunFilter::open_task_runs(), PageRequest::first(10))
            .await,
        CallName::ListRuns,
    );
    refused_read(unreachable.ops().health().await, CallName::Health);
    refused_read(
        unreachable.ops().database_time().await,
        CallName::DatabaseTime,
    );
    unreachable.close().await;
}
