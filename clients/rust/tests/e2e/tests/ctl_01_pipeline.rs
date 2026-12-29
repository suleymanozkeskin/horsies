//! Scenario CTL-01: the data pipeline under every run command.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use perennial::{
    Client, CommandOutcome, Origin, PauseReason, RunEndKind, RunId, RunningSteps, StateChangeCause,
    StepFacts, StepStateCode, WaitAnswer, WaitError, WorkflowRef, WorkflowRunEvent,
    WorkflowRunOpenCode, WorkflowRunState,
    sets::{
        DurableRunEndReason, GraphRunEndReason, WorkflowCommandReason, WorkflowRunEndCancel,
        WorkflowRunEndDeadline, WorkflowRunEndFailure,
    },
};
use perennial_e2e::harness::{Scenario, producer, wait_for_workers, wait_until, when_range_open};
use perennial_e2e::helpers::wait_for_end;
use perennial_e2e::invariants::{
    self, StepAddress, body_key, completed_text, effect_set, workflow_id,
};
use perennial_e2e::ledger;
use perennial_e2e::liveness::STEP_BOUND;
use perennial_e2e::programs::pipeline::{
    self as program, Done, Label, LoadRef, NormalizeRef, PipelineRef, Published, STAGES,
    TransformRef,
};
use perennial_e2e::scenario_per_mode;
use perennial_e2e::selection::{Mode, Program, Selection};

const WORKER: &str = env!("CARGO_BIN_EXE_e2e-worker");
const P5_DEADLINE: Duration = Duration::from_secs(15);
const P1: &str = "P1";
const P2: &str = "P2";
const P3: &str = "P3";
const P4: &str = "P4";
const P5: &str = "P5";
const P6: &str = "P6";
const P7: &str = "P7";
const LABELS: [&str; 7] = [P1, P2, P3, P4, P5, P6, P7];

struct Tree {
    label: &'static str,
    root: PipelineRef,
    transform: TransformRef,
    normalize: NormalizeRef,
    load: LoadRef,
}

async fn start_pipeline(
    app: &Client,
    mode: Mode,
    url: &str,
    label: &'static str,
    deadline: Option<Duration>,
) -> Tree {
    let started = when_range_open(async || {
        app.start(program::pipeline_call(
            mode,
            Label {
                label: label.to_owned(),
            },
            deadline,
        ))
        .await
    })
    .await;
    let root = match started {
        perennial::StartOutcome::Started(started) => started.run,
        other => panic!("start pipeline {label}: {other:?}"),
    };

    wait_until(
        async || {
            let starts = invariants::ledger_starts(url, None).await;
            let standing: BTreeSet<String> = starts
                .iter()
                .filter(|start| start.key == label)
                .map(|start| start.body.clone())
                .collect();
            STAGES
                .iter()
                .all(|stage| standing.contains(*stage))
                .then_some(())
        },
        STEP_BOUND,
        &format!("{label}: the four gated bodies standing at their gates"),
    )
    .await;

    let transform_id = wait_until(
        async || invariants::step_run_id(app, &root, StepAddress::Node("transform")).await,
        STEP_BOUND,
        &format!("{label}: the run of node transform"),
    )
    .await;
    let transform = program::transform_ref(workflow_id(transform_id, "transform"));
    let normalize_id = wait_until(
        async || invariants::step_run_id(app, &transform, StepAddress::Node("normalize")).await,
        STEP_BOUND,
        &format!("{label}: the run of node normalize"),
    )
    .await;
    let normalize = program::normalize_ref(workflow_id(normalize_id, "normalize"));
    let load_id = wait_until(
        async || invariants::step_run_id(app, &root, StepAddress::Node("load")).await,
        STEP_BOUND,
        &format!("{label}: the run of node load"),
    )
    .await;
    let load = program::load_ref(workflow_id(load_id, "load"));
    Tree {
        label,
        root,
        transform,
        normalize,
        load,
    }
}

async fn open_stage_gates(url: &str, label: &str) {
    for stage in STAGES {
        ledger::open_gate(url, &program::gate_name(stage, label))
            .await
            .unwrap_or_else(|error| panic!("open the gate {stage}:{label}: {error}"));
    }
}

async fn wait_state<W: WorkflowRef>(
    app: &Client,
    run: &W,
    wanted: impl Fn(&WorkflowRunState) -> bool,
    what: &str,
) {
    wait_until(
        async || match app.state(run).await {
            Ok(state) => wanted(&state.state).then_some(()),
            Err(reason) => panic!("state of {}: {reason}", run.id()),
        },
        STEP_BOUND,
        what,
    )
    .await;
}

async fn check_children_cancelled(app: &Client, tree: &Tree) {
    for (label, run) in [
        ("transform", tree.transform.clone()),
        ("normalize", tree.normalize.clone()),
    ] {
        let _ = invariants::check_end_reads(
            app,
            &run,
            RunEndKind::Cancelled,
            |waited| {
                matches!(
                    waited,
                    Err(WaitError::NotCompleted(not_completed))
                        if matches!(&not_completed.reason,
                            GraphRunEndReason::Cancelled(cancelled)
                                if cancelled.code == WorkflowRunEndCancel::CancelledByParent)
                )
            },
            &format!("{} child {label}", tree.label),
        )
        .await;
    }
    let _ = invariants::check_end_reads(
        app,
        &tree.load,
        RunEndKind::Cancelled,
        |waited| {
            matches!(
                waited,
                Err(WaitError::NotCompleted(not_completed))
                    if matches!(&not_completed.reason,
                        DurableRunEndReason::Cancelled(cancelled)
                            if cancelled.code == WorkflowRunEndCancel::CancelledByParent)
            )
        },
        &format!("{} child load", tree.label),
    )
    .await;
}

async fn check_publish_never_ran(app: &Client, tree: &Tree) {
    let found: Vec<StepFacts> = invariants::steps(app, &tree.root)
        .await
        .into_iter()
        .filter(|step| step.node() == Some("publish"))
        .collect();
    // guarantee: W3
    assert_eq!(found.len(), 1, "{}: publish node {found:?}", tree.label);
    // guarantee: W4
    assert!(
        matches!(found[0], StepFacts::Skipped(_)),
        "{}: publish node {found:?}",
        tree.label
    );
}

async fn check_lineage(app: &Client, tree: &Tree) {
    let state = app
        .step(
            &tree.root,
            "transform".to_owned(),
            program::transform_definition(),
        )
        .await
        .unwrap_or_else(|reason| panic!("{}: step transform: {reason}", tree.label));
    invariants::check_origin(
        app,
        &tree.transform,
        &Origin::SentByRun {
            run_id: RunId::Workflow(tree.root.id().clone()),
            step: Some(state.facts.number()),
        },
    )
    .await;
    let state = app
        .step(&tree.root, "load".to_owned(), program::load_definition())
        .await
        .unwrap_or_else(|reason| panic!("{}: step load: {reason}", tree.label));
    invariants::check_origin(
        app,
        &tree.load,
        &Origin::SentByRun {
            run_id: RunId::Workflow(tree.root.id().clone()),
            step: Some(state.facts.number()),
        },
    )
    .await;
    let state = app
        .step(
            &tree.transform,
            "normalize".to_owned(),
            program::normalize_definition(),
        )
        .await
        .unwrap_or_else(|reason| panic!("{}: step normalize: {reason}", tree.label));
    invariants::check_origin(
        app,
        &tree.normalize,
        &Origin::SentByRun {
            run_id: RunId::Workflow(tree.transform.id().clone()),
            step: Some(state.facts.number()),
        },
    )
    .await;
}

async fn check_steps_match_effects(app: &Client, url: &str, tree: &Tree) {
    let label = tree.label;
    invariants::check_completed_iff_effect(
        app,
        url,
        &tree.root,
        "extract".to_owned(),
        program::extract_definition(),
        "extract",
        label,
    )
    .await;
    invariants::check_completed_iff_effect(
        app,
        url,
        &tree.transform,
        "clean".to_owned(),
        program::clean_definition(),
        "clean",
        label,
    )
    .await;
    invariants::check_completed_iff_effect(
        app,
        url,
        &tree.normalize,
        "normalize_task".to_owned(),
        program::normalize_task_definition(),
        "normalize",
        label,
    )
    .await;
    invariants::check_completed_iff_effect(
        app,
        url,
        &tree.load,
        1u32,
        program::load_step_definition(),
        "load",
        label,
    )
    .await;
}

#[derive(Debug, Clone, Copy)]
enum StopCommand {
    CancelStop,
    Fail,
    Deadline,
}

async fn stopped_run(
    app: &Client,
    mode: Mode,
    url: &str,
    label: &'static str,
    command: StopCommand,
) -> Tree {
    let deadline = match command {
        StopCommand::Deadline => Some(P5_DEADLINE),
        StopCommand::CancelStop | StopCommand::Fail => None,
    };
    let tree = start_pipeline(app, mode, url, label, deadline).await;
    match command {
        StopCommand::CancelStop => match app
            .cancel(&tree.root, RunningSteps::StopRunningSteps, "stop")
            .await
        {
            CommandOutcome::Applied { .. } => {}
            other => panic!("{label}: cancel {other:?}"),
        },
        StopCommand::Fail => match app
            .fail(&tree.root, RunningSteps::StopRunningSteps, "fail")
            .await
        {
            CommandOutcome::Applied { .. } => {}
            other => panic!("{label}: fail {other:?}"),
        },
        StopCommand::Deadline => {}
    }
    let _ = wait_for_end(app, &tree.root, STEP_BOUND).await;
    open_stage_gates(url, label).await;
    tree
}

/// Waits until each child of `tree` reads ENDING. The end reaches a child after the
/// root: a child whose gate opens before that completes.
async fn wait_children_ending(app: &Client, tree: &Tree) {
    let ending = |state: &WorkflowRunState| {
        matches!(
            state,
            WorkflowRunState::Open(open) if open.code == WorkflowRunOpenCode::Ending
        )
    };
    let what = format!("{}: ENDING by parent before its gate opens", tree.label);
    wait_state(app, &tree.transform, ending, &what).await;
    wait_state(app, &tree.normalize, ending, &what).await;
    wait_state(app, &tree.load, ending, &what).await;
}

async fn let_finish_run(app: &Client, mode: Mode, url: &str, label: &'static str) -> Tree {
    let tree = start_pipeline(app, mode, url, label, None).await;
    match app
        .cancel(
            &tree.root,
            RunningSteps::LetRunningStepsFinish,
            "let finish",
        )
        .await
    {
        CommandOutcome::Applied { .. } => {}
        other => panic!("{label}: cancel {other:?}"),
    }
    wait_state(
        app,
        &tree.root,
        |state| {
            matches!(
                state,
                WorkflowRunState::Open(open) if open.code == WorkflowRunOpenCode::Ending
            )
        },
        &format!("{label}: ENDING while steps run"),
    )
    .await;
    match app.pause(&tree.root, "pause of an ending run").await {
        CommandOutcome::NotApplied(reason) => {
            // guarantee: G7
            assert!(
                matches!(reason, WorkflowCommandReason::CommandNotAllowedInState(_)),
                "{label}: pause ending {reason:?}"
            );
        }
        other => panic!("{label}: pause ending {other:?}"),
    }
    match app.resume(&tree.root, "resume of an ending run").await {
        CommandOutcome::NotApplied(reason) => {
            // guarantee: G7
            assert!(
                matches!(reason, WorkflowCommandReason::CommandNotAllowedInState(_)),
                "{label}: resume ending {reason:?}"
            );
        }
        other => panic!("{label}: resume ending {other:?}"),
    }
    match app
        .fail(
            &tree.root,
            RunningSteps::StopRunningSteps,
            "fail of an ending run",
        )
        .await
    {
        CommandOutcome::NotApplied(reason) => {
            // guarantee: R42p
            assert!(
                matches!(reason, WorkflowCommandReason::CommandNotAllowedInState(_)),
                "{label}: fail ending {reason:?}"
            );
        }
        other => panic!("{label}: fail ending {other:?}"),
    }
    wait_children_ending(app, &tree).await;
    open_stage_gates(url, label).await;
    let _ = wait_for_end(app, &tree.root, STEP_BOUND).await;
    tree
}

async fn let_finish_fail_run(app: &Client, mode: Mode, url: &str, label: &'static str) -> Tree {
    let tree = start_pipeline(app, mode, url, label, None).await;
    let failed = app
        .fail(
            &tree.root,
            RunningSteps::LetRunningStepsFinish,
            "let finish fail",
        )
        .await;
    // guarantee: R42p
    assert!(
        matches!(failed, CommandOutcome::Applied { .. }),
        "{label}: fail {failed:?}"
    );
    let seen = app
        .state(&tree.root)
        .await
        .unwrap_or_else(|reason| panic!("{label}: state: {reason}"));
    // guarantee: R42p
    assert!(
        matches!(
            &seen.state,
            WorkflowRunState::Open(open) if open.code == WorkflowRunOpenCode::Ending
        ),
        "{label}: not ENDING while steps run: {}",
        seen.state
    );
    let causes = invariants::state_causes(app, &tree.root).await;
    // guarantee: R42p
    assert!(
        causes.contains(&StateChangeCause::EndingByOperatorFail),
        "{label}: {causes:?}"
    );
    wait_children_ending(app, &tree).await;
    open_stage_gates(url, label).await;
    let _ = wait_for_end(app, &tree.root, STEP_BOUND).await;
    tree
}

async fn fail_paused_run(app: &Client, mode: Mode, url: &str, label: &'static str) -> Tree {
    let tree = start_pipeline(app, mode, url, label, None).await;
    match app.pause(&tree.root, "pause before fail").await {
        CommandOutcome::Applied { .. } => {}
        other => panic!("{label}: pause {other:?}"),
    }
    wait_state(
        app,
        &tree.root,
        |state| {
            matches!(
                state,
                WorkflowRunState::Paused(paused) if paused.pause_reason == PauseReason::Operator
            )
        },
        &format!("{label}: paused"),
    )
    .await;
    let failed = app
        .fail(
            &tree.root,
            RunningSteps::StopRunningSteps,
            "fail paused run",
        )
        .await;
    // guarantee: R42p
    assert!(
        matches!(failed, CommandOutcome::Applied { .. }),
        "{label}: fail {failed:?}"
    );
    let _ = wait_for_end(app, &tree.root, STEP_BOUND).await;
    open_stage_gates(url, label).await;
    tree
}

async fn paused_run(app: &Client, mode: Mode, url: &str, label: &'static str) -> Tree {
    let tree = start_pipeline(app, mode, url, label, None).await;
    match app.resume(&tree.root, "resume of an active run").await {
        CommandOutcome::AlreadyInTargetState => {}
        other => panic!("{label}: resume of an active run: {other:?}"),
    }
    match app.pause(&tree.root, "pause").await {
        CommandOutcome::Applied { .. } => {}
        other => panic!("{label}: pause {other:?}"),
    }
    wait_state(
        app,
        &tree.root,
        |state| {
            matches!(
                state,
                WorkflowRunState::Paused(paused) if paused.pause_reason == PauseReason::Operator
            )
        },
        &format!("{label}: paused"),
    )
    .await;
    match app.pause(&tree.root, "pause again").await {
        CommandOutcome::AlreadyInTargetState => {}
        other => panic!("{label}: second pause {other:?}"),
    }
    wait_state(
        app,
        &tree.transform,
        |state| {
            matches!(
                state,
                WorkflowRunState::Paused(paused) if paused.pause_reason == PauseReason::Parent
            )
        },
        &format!("{label}: child transform paused by parent"),
    )
    .await;
    wait_state(
        app,
        &tree.load,
        |state| {
            matches!(
                state,
                WorkflowRunState::Paused(paused) if paused.pause_reason == PauseReason::Parent
            )
        },
        &format!("{label}: child load paused by parent"),
    )
    .await;
    open_stage_gates(url, label).await;

    wait_until(
        async || match app
            .step(
                &tree.root,
                "extract".to_owned(),
                program::extract_definition(),
            )
            .await
        {
            Ok(found) if matches!(found.facts, StepFacts::Ended(_)) => Some(()),
            Ok(_) => None,
            Err(reason) => panic!("{label}: step extract: {reason}"),
        },
        STEP_BOUND,
        &format!("{label}: the running step finished while paused"),
    )
    .await;
    let state = app
        .state(&tree.root)
        .await
        .unwrap_or_else(|reason| panic!("{label}: state: {reason}"));
    // guarantee: G6
    assert!(
        matches!(
            &state.state,
            WorkflowRunState::Paused(paused) if paused.pause_reason == PauseReason::Operator
        ),
        "{label}: state while paused: {state:?}"
    );
    let publish: Vec<StepFacts> = invariants::steps(app, &tree.root)
        .await
        .into_iter()
        .filter(|step| step.node() == Some("publish"))
        .collect();
    // guarantee: G7
    assert_eq!(
        publish.len(),
        1,
        "{label}: publish while paused: {publish:?}"
    );
    // guarantee: G9
    assert!(
        !matches!(publish[0], StepFacts::Ended(_)),
        "{label}: publish while paused: {publish:?}"
    );
    // guarantee: G20
    assert!(
        !invariants::ledger_starts(url, None)
            .await
            .iter()
            .any(|start| start.body == "publish"),
        "{label}: publish started while paused"
    );
    match app.resume(&tree.root, "resume").await {
        CommandOutcome::Applied { .. } => {}
        other => panic!("{label}: resume {other:?}"),
    }
    tree
}

async fn scenario(mode: Mode) {
    let mut scenario = Scenario::start(WORKER, "ctl01")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let selection = Selection::standard(Program::Pipeline, mode);
    let _worker = scenario
        .workers
        .start(selection, "w1", &[])
        .expect("the worker starts");
    let app = producer(program::definitions(mode), &url).expect("the app");
    wait_for_workers(&app, 1).await;

    let p2 = stopped_run(&app, mode, &url, P2, StopCommand::CancelStop).await;
    let p3 = let_finish_run(&app, mode, &url, P3).await;
    let p4 = stopped_run(&app, mode, &url, P4, StopCommand::Fail).await;
    let p5 = stopped_run(&app, mode, &url, P5, StopCommand::Deadline).await;
    let p6 = let_finish_fail_run(&app, mode, &url, P6).await;
    let p7 = fail_paused_run(&app, mode, &url, P7).await;
    let p1 = paused_run(&app, mode, &url, P1).await;
    let end = wait_for_end(&app, &p1.root, STEP_BOUND).await;
    let expected_end = Published {
        label: P1.to_owned(),
    };
    match end {
        Ok(actual) => {
            // guarantee: G21
            assert_eq!(actual, expected_end, "the P1 end")
        }
        Err(failure) => panic!("the P1 end: {failure}"),
    }

    // outcome_everywhere: the five ends.
    invariants::check_workflow_end(
        &app,
        &p1.root,
        RunEndKind::Completed,
        &completed_text(&expected_end),
    )
    .await;
    match app.wait(&p1.transform, Duration::ZERO).await {
        Ok(WaitAnswer::Completed(Done { stage, label })) => {
            // guarantee: R31p
            assert_eq!(stage, "clean");
            // guarantee: R42p
            assert_eq!(label, P1);
        }
        other => panic!("P1 transform end: {other:?}"),
    }
    match app.wait(&p1.load, Duration::ZERO).await {
        Ok(WaitAnswer::Completed(Done { stage, label })) => {
            // guarantee: R36p
            assert_eq!(stage, "load");
            // guarantee: G4
            assert_eq!(label, P1);
        }
        other => panic!("P1 load end: {other:?}"),
    }
    for tree in [&p2, &p3] {
        let _ = invariants::check_end_reads(
            &app,
            &tree.root,
            RunEndKind::Cancelled,
            |waited| {
                matches!(
                    waited,
                    Err(WaitError::NotCompleted(not_completed))
                        if matches!(&not_completed.reason,
                            GraphRunEndReason::Cancelled(cancelled)
                                if cancelled.code == WorkflowRunEndCancel::CancelledByOperator)
                )
            },
            &format!("{} root", tree.label),
        )
        .await;
    }
    let _ = invariants::check_end_reads(
        &app,
        &p4.root,
        RunEndKind::Failed,
        |waited| {
            matches!(
                waited,
                Err(WaitError::NotCompleted(not_completed))
                    if matches!(&not_completed.reason,
                        GraphRunEndReason::BuiltInFailure(failure)
                            if failure.code == WorkflowRunEndFailure::FailedByOperator)
            )
        },
        "P4 root",
    )
    .await;
    for tree in [&p6, &p7] {
        let _ = invariants::check_end_reads(
            &app,
            &tree.root,
            RunEndKind::Failed,
            |waited| {
                matches!(
                    waited,
                    Err(WaitError::NotCompleted(not_completed))
                        if matches!(&not_completed.reason,
                            GraphRunEndReason::BuiltInFailure(failure)
                                if failure.code == WorkflowRunEndFailure::FailedByOperator)
                )
            },
            &format!("{} root", tree.label),
        )
        .await;
    }
    let _ = invariants::check_end_reads(
        &app,
        &p5.root,
        RunEndKind::DeadlinePassed,
        |waited| {
            matches!(
                waited,
                Err(WaitError::NotCompleted(not_completed))
                    if matches!(&not_completed.reason,
                        GraphRunEndReason::DeadlinePassed(passed)
                            if passed.code == WorkflowRunEndDeadline::WorkflowRunDeadlinePassed)
            )
        },
        "P5 root",
    )
    .await;
    for tree in [&p2, &p3, &p4, &p5, &p6, &p7] {
        check_children_cancelled(&app, tree).await;
        check_publish_never_ran(&app, tree).await;
    }

    // P1: the pause and the resume, once each, on the root and on every child.
    let pause_cycle = [
        StateChangeCause::PausedByOperator,
        StateChangeCause::ResumedByOperator,
    ];
    let causes = invariants::state_causes(&app, &p1.root).await;
    let kept: Vec<StateChangeCause> = causes
        .iter()
        .copied()
        .filter(|cause| pause_cycle.contains(cause))
        .collect();
    // guarantee: G8
    assert_eq!(kept, pause_cycle, "P1 root state changes: {causes:?}");
    let wanted = [
        StateChangeCause::PausedByParent,
        StateChangeCause::ResumedByParent,
    ];
    let transform_causes = invariants::state_causes(&app, &p1.transform).await;
    let kept: Vec<StateChangeCause> = transform_causes
        .iter()
        .copied()
        .filter(|cause| wanted.contains(cause) || pause_cycle.contains(cause))
        .collect();
    // guarantee: R38p
    assert_eq!(
        kept, wanted,
        "P1 child transform state changes: {transform_causes:?}"
    );
    let load_causes = invariants::state_causes(&app, &p1.load).await;
    let kept: Vec<StateChangeCause> = load_causes
        .iter()
        .copied()
        .filter(|cause| wanted.contains(cause) || pause_cycle.contains(cause))
        .collect();
    // guarantee: X01p
    assert_eq!(kept, wanted, "P1 child load state changes: {load_causes:?}");
    for tree in [&p2, &p3, &p4, &p5] {
        let causes = invariants::state_causes(&app, &tree.root).await;
        // guarantee: X06p
        assert!(
            !causes.iter().any(|cause| pause_cycle.contains(cause)),
            "{}: paused without a command: {causes:?}",
            tree.label
        );
    }

    // The publish node of P1 recorded no start before the resume.
    let publish_step = app
        .step(
            &p1.root,
            "publish".to_owned(),
            program::publish_definition(),
        )
        .await
        .expect("the publish node of P1");
    let number = publish_step.facts.number();
    let events = invariants::history(&app, &p1.root).await;
    let resumed_at = events
        .iter()
        .position(|row| {
            matches!(
                &row.event,
                WorkflowRunEvent::StateChanged {
                    cause: StateChangeCause::ResumedByOperator,
                    ..
                }
            )
        })
        .expect("a resumed event in the P1 history");
    for (index, row) in events.iter().enumerate() {
        if let WorkflowRunEvent::StepRecorded {
            step,
            state: StepStateCode::Started,
            ..
        } = &row.event
            && *step == number
        {
            assert!(
                index > resumed_at,
                "P1: publish started at event {index}, before the resume at {resumed_at}"
            );
        }
    }

    // cancel_after_end and pause/resume after end.
    let p1_ended_at = events
        .iter()
        .find_map(|row| match &row.event {
            WorkflowRunEvent::Ended { .. } => Some(row.at),
            _ => None,
        })
        .expect("a WorkflowRunEndedEvent in P1 history");
    match app
        .cancel(&p1.root, RunningSteps::StopRunningSteps, "after the end")
        .await
    {
        CommandOutcome::NotApplied(reason) => match reason {
            WorkflowCommandReason::RunAlreadyEnded(ended) => {
                // guarantee: W3
                assert_eq!(ended.end, RunEndKind::Completed, "{ended:?}");
                // guarantee: R31p
                // guarantee: W3
                assert_eq!(ended.ended_at, p1_ended_at, "{ended:?}");
            }
            other => panic!("cancel after end: {other:?}"),
        },
        other => panic!("cancel after end: {other:?}"),
    }
    match app.pause(&p1.root, "pause after end").await {
        CommandOutcome::NotApplied(WorkflowCommandReason::RunAlreadyEnded(ended)) => {
            // guarantee: G7
            assert_eq!(ended.end, RunEndKind::Completed, "{ended:?}");
        }
        other => panic!("pause after end: {other:?}"),
    }
    match app.resume(&p1.root, "resume after end").await {
        CommandOutcome::NotApplied(WorkflowCommandReason::RunAlreadyEnded(ended)) => {
            // guarantee: G7
            assert_eq!(ended.end, RunEndKind::Completed, "{ended:?}");
        }
        other => panic!("resume after end: {other:?}"),
    }
    match app
        .cancel(
            &p4.root,
            RunningSteps::StopRunningSteps,
            "cancel failed run",
        )
        .await
    {
        CommandOutcome::NotApplied(WorkflowCommandReason::RunAlreadyEnded(ended)) => {
            // guarantee: W3
            assert_eq!(ended.end, RunEndKind::Failed, "{ended:?}");
        }
        other => panic!("cancel failed run: {other:?}"),
    }
    match app
        .cancel(
            &p5.root,
            RunningSteps::StopRunningSteps,
            "cancel deadline run",
        )
        .await
    {
        CommandOutcome::NotApplied(WorkflowCommandReason::RunAlreadyEnded(ended)) => {
            // guarantee: W3
            assert_eq!(ended.end, RunEndKind::DeadlinePassed, "{ended:?}");
        }
        other => panic!("cancel deadline run: {other:?}"),
    }
    match app
        .cancel(
            &p2.root,
            RunningSteps::StopRunningSteps,
            "cancel cancelled run",
        )
        .await
    {
        CommandOutcome::NotApplied(WorkflowCommandReason::RunAlreadyEnded(ended)) => {
            // guarantee: W3
            assert_eq!(ended.end, RunEndKind::Cancelled, "{ended:?}");
        }
        other => panic!("cancel cancelled run: {other:?}"),
    }

    // The fail that lets running steps finish: each step of P6 ran to its end.
    let p6_steps = [
        app.step(
            &p6.root,
            "extract".to_owned(),
            program::extract_definition(),
        )
        .await
        .expect("the extract step of P6")
        .facts,
        app.step(
            &p6.transform,
            "clean".to_owned(),
            program::clean_definition(),
        )
        .await
        .expect("the clean step of P6")
        .facts,
        app.step(
            &p6.normalize,
            "normalize_task".to_owned(),
            program::normalize_task_definition(),
        )
        .await
        .expect("the normalize step of P6")
        .facts,
        app.step(&p6.load, 1u32, program::load_step_definition())
            .await
            .expect("the load step of P6")
            .facts,
    ];
    // guarantee: R42p
    assert!(
        p6_steps.iter().all(|facts| matches!(
            facts,
            StepFacts::Ended(ended) if ended.end == RunEndKind::Completed
        )),
        "P6 steps: {p6_steps:?}"
    );

    // effects_once, bodies_bounded, history_matches_effects.
    let done: [&str; 3] = [P1, P3, P6];
    let published: [&str; 1] = [P1];
    invariants::check_effects_once(
        &url,
        &effect_set(&[
            ("extract", &done),
            ("clean", &done),
            ("normalize", &done),
            ("load", &done),
            ("publish", &published),
        ]),
    )
    .await;
    let mut starts: BTreeMap<invariants::BodyKey, usize> = BTreeMap::new();
    for stage in STAGES {
        for label in LABELS {
            let _previous = starts.insert(body_key(stage, label), 1);
        }
    }
    let _previous = starts.insert(body_key("publish", P1), 1);
    invariants::check_body_starts(&url, &starts).await;
    for tree in [&p1, &p2, &p3, &p4, &p5, &p6, &p7] {
        check_steps_match_effects(&app, &url, tree).await;
        check_lineage(&app, tree).await;
    }
    invariants::check_no_stuck_run(&app).await;
    app.close().await;
    scenario.finish().expect("no child process leaked");
}

scenario_per_mode!(
    scenario,
    [
        Isolated => ctl_01_pipeline_graphs_with_child_graphs_and_a_child_durable_function_under_every_run_command_isolated,
        SharedAsync => ctl_01_pipeline_graphs_with_child_graphs_and_a_child_durable_function_under_every_run_command_shared_async,
    ]
);
