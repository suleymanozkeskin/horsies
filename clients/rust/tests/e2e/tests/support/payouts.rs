#![allow(dead_code)]
//! Shared steps of the CTL-02 and CTL-03 batch payout tests.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use perennial::{
    Client, CommandOutcome, HistoryRow, Origin, PauseReason, RunEndKind, RunId, RunningSteps,
    StateChangeCause, StepFacts, WaitAnswer, WaitError, WorkflowRef, WorkflowRunEvent,
    WorkflowRunOpenCode, WorkflowRunState,
    sets::{
        DurableRunEndReason, GraphRunEndReason, WorkflowRunEndCancel, WorkflowRunEndDeadline,
        WorkflowRunEndFailure,
    },
};
use perennial_e2e::harness::{wait_until, when_range_open};
use perennial_e2e::helpers::wait_for_end;
use perennial_e2e::invariants::{self, StepAddress, completed_text, workflow_id};
use perennial_e2e::ledger;
use perennial_e2e::liveness::STEP_BOUND;
use perennial_e2e::programs::payouts::{
    self as program, BatchRef, ChildDurableRef, ChildForm, ChildGraphRef, Done, Paid, PlanIn, ROLES,
};
use perennial_e2e::selection::Mode;

pub const DEADLINE_OF_THE_DEADLINE_PARENTS: Duration = Duration::from_secs(20);

pub enum Child {
    Durable(ChildDurableRef),
    Graph(ChildGraphRef),
}

pub struct Batch {
    pub label: &'static str,
    pub form: ChildForm,
    pub root: BatchRef,
    pub children: BTreeMap<&'static str, Child>,
}

impl Batch {
    pub fn child(&self, role: &str) -> &Child {
        self.children
            .get(role)
            .unwrap_or_else(|| panic!("{}: no child {role}", self.label))
    }
}

impl Child {
    pub fn id(&self) -> &perennial::WorkflowRunId {
        match self {
            Child::Durable(run) => run.id(),
            Child::Graph(run) => run.id(),
        }
    }

    pub async fn wait_ended(&self, app: &Client, bound: Duration) {
        let subject = self.id();
        match self {
            Child::Durable(run) => match app.wait(run, bound).await {
                Ok(WaitAnswer::Completed(_)) => {}
                Ok(WaitAnswer::StillOpen(open)) => {
                    panic!("run {subject} did not end: still open in {:?}", open.state)
                }
                Err(WaitError::Failed(_) | WaitError::NotCompleted(_)) => {}
                Err(WaitError::NotRead(reason)) => {
                    panic!("run {subject} wait not read: {reason:?}")
                }
            },
            Child::Graph(run) => match app.wait(run, bound).await {
                Ok(WaitAnswer::Completed(_)) => {}
                Ok(WaitAnswer::StillOpen(open)) => {
                    panic!("run {subject} did not end: still open in {:?}", open.state)
                }
                Err(WaitError::Failed(_) | WaitError::NotCompleted(_)) => {}
                Err(WaitError::NotRead(reason)) => {
                    panic!("run {subject} wait not read: {reason:?}")
                }
            },
        }
    }

    pub async fn wait_completed_done(&self, app: &Client, bound: Duration) -> Done {
        let subject = self.id();
        match self {
            Child::Durable(run) => match app.wait(run, bound).await {
                Ok(WaitAnswer::Completed(done)) => done,
                Ok(WaitAnswer::StillOpen(open)) => {
                    panic!("run {subject} did not end: still open in {:?}", open.state)
                }
                Err(failure) => panic!("run {subject} ended not completed: {failure:?}"),
            },
            Child::Graph(run) => match app.wait(run, bound).await {
                Ok(WaitAnswer::Completed(done)) => done,
                Ok(WaitAnswer::StillOpen(open)) => {
                    panic!("run {subject} did not end: still open in {:?}", open.state)
                }
                Err(failure) => panic!("run {subject} ended not completed: {failure:?}"),
            },
        }
    }

    pub async fn check_cancelled_by_parent(&self, app: &Client, subject: &str) {
        match self {
            Child::Durable(run) => {
                let _ = invariants::check_end_reads(
                    app,
                    run,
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
                    subject,
                )
                .await;
            }
            Child::Graph(run) => {
                let _ = invariants::check_end_reads(
                    app,
                    run,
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
                    subject,
                )
                .await;
            }
        }
    }

    pub async fn wait_paused_by(&self, app: &Client, reason: PauseReason, what: &str) {
        match self {
            Child::Durable(run) => wait_state(app, run, &reason, what).await,
            Child::Graph(run) => wait_state(app, run, &reason, what).await,
        }
    }

    pub async fn state_causes(&self, app: &Client) -> Vec<StateChangeCause> {
        match self {
            Child::Durable(run) => invariants::state_causes(app, run).await,
            Child::Graph(run) => invariants::state_causes(app, run).await,
        }
    }

    pub async fn history(&self, app: &Client) -> Vec<HistoryRow> {
        match self {
            Child::Durable(run) => invariants::history(app, run).await,
            Child::Graph(run) => invariants::history(app, run).await,
        }
    }

    pub async fn check_origin(&self, app: &Client, expected: &Origin) {
        match self {
            Child::Durable(run) => invariants::check_origin(app, run, expected).await,
            Child::Graph(run) => invariants::check_origin(app, run, expected).await,
        }
    }

    pub async fn check_completed(&self, app: &Client, text: &str) {
        match self {
            Child::Durable(run) => {
                invariants::check_workflow_end(app, run, RunEndKind::Completed, text).await
            }
            Child::Graph(run) => {
                invariants::check_workflow_end(app, run, RunEndKind::Completed, text).await
            }
        }
    }
}

async fn wait_state<W: WorkflowRef>(app: &Client, run: &W, reason: &PauseReason, what: &str) {
    wait_until(
        async || match app.state(run).await {
            Ok(state) => matches!(
                &state.state,
                WorkflowRunState::Paused(paused) if paused.pause_reason == *reason
            )
            .then_some(()),
            Err(error) => panic!("state of {}: {error}", run.id()),
        },
        STEP_BOUND,
        what,
    )
    .await;
}

pub async fn wait_state_of<W: WorkflowRef>(
    app: &Client,
    run: &W,
    wanted: impl Fn(&WorkflowRunState) -> bool,
    what: &str,
) {
    wait_until(
        async || match app.state(run).await {
            Ok(state) => wanted(&state.state).then_some(()),
            Err(error) => panic!("state of {}: {error}", run.id()),
        },
        STEP_BOUND,
        what,
    )
    .await;
}

pub fn pause_forbidden_causes() -> [StateChangeCause; 2] {
    [
        StateChangeCause::PausedByOperator,
        StateChangeCause::ResumedByOperator,
    ]
}

pub async fn start_batch(
    app: &Client,
    mode: Mode,
    url: &str,
    label: &'static str,
    form: ChildForm,
    deadline: Option<Duration>,
) -> Batch {
    let started = when_range_open(async || {
        app.start(program::batch_call(
            mode,
            PlanIn {
                label: label.to_owned(),
                child_form: form,
            },
            deadline,
        ))
        .await
    })
    .await;
    let root = match started {
        perennial::StartOutcome::Started(started) => started.run,
        other => panic!("start payout batch {label}: {other:?}"),
    };
    let keys: BTreeSet<String> = ROLES
        .iter()
        .map(|role| program::child_label(label, role))
        .collect();
    wait_until(
        async || {
            let starts = invariants::ledger_starts(url, Some("payout")).await;
            let standing: BTreeSet<String> = starts.into_iter().map(|start| start.key).collect();
            keys.is_subset(&standing).then_some(())
        },
        STEP_BOUND,
        &format!("{label}: the three payout bodies standing"),
    )
    .await;
    let mut children = BTreeMap::new();
    for role in ROLES {
        let number = program::child_step(role);
        let run = wait_until(
            async || invariants::step_run_id(app, &root, StepAddress::Number(number)).await,
            STEP_BOUND,
            &format!("the run of step {number} of {}", root.id()),
        )
        .await;
        let id = workflow_id(run, role);
        let child = match form {
            ChildForm::Durable => Child::Durable(program::child_durable_ref(id)),
            ChildForm::Graph => Child::Graph(program::child_graph_ref(id)),
        };
        let _previous = children.insert(role, child);
    }
    Batch {
        label,
        form,
        root,
        children,
    }
}

pub async fn open_payout_gates(url: &str, batch: &Batch, roles: &[&str]) {
    for role in roles {
        let key = program::child_label(batch.label, role);
        let gate = program::gate_name("payout", &key);
        ledger::open_gate(url, &gate)
            .await
            .unwrap_or_else(|error| panic!("open gate {gate}: {error}"));
    }
}

async fn payout_step_ended(app: &Client, batch: &Batch, role: &str) -> bool {
    let child = batch.child(role);
    let facts = match (batch.form, child) {
        (ChildForm::Durable, Child::Durable(run)) => {
            app.step(run, 1u32, program::payout_definition())
                .await
                .unwrap_or_else(|reason| panic!("{} {role}: {reason}", batch.label))
                .facts
        }
        (ChildForm::Graph, Child::Graph(run)) => {
            app.step(run, "payout".to_owned(), program::payout_definition())
                .await
                .unwrap_or_else(|reason| panic!("{} {role}: {reason}", batch.label))
                .facts
        }
        _ => panic!("{}: child form and ref disagree", batch.label),
    };
    matches!(facts, StepFacts::Ended(_))
}

pub async fn wait_payout_steps_ended(app: &Client, batch: &Batch) {
    wait_until(
        async || {
            let mut all = true;
            for role in ROLES {
                all &= payout_step_ended(app, batch, role).await;
            }
            all.then_some(())
        },
        STEP_BOUND,
        &format!("{}: the payout steps ended while paused", batch.label),
    )
    .await;
}

pub async fn wait_effects(url: &str, effect: &str, keys: &BTreeSet<String>, what: &str) {
    wait_until(
        async || {
            let applied: BTreeSet<String> = ledger::effects(url)
                .await
                .unwrap_or_else(|error| panic!("effects: {error}"))
                .into_iter()
                .filter(|found| found.effect == effect)
                .map(|found| found.key)
                .collect();
            keys.is_subset(&applied).then_some(())
        },
        STEP_BOUND,
        what,
    )
    .await;
}

pub async fn paused_batch(
    app: &Client,
    mode: Mode,
    url: &str,
    label: &'static str,
    form: ChildForm,
) -> Batch {
    let batch = start_batch(app, mode, url, label, form, None).await;
    match app.pause(&batch.root, &format!("{label}: pause")).await {
        CommandOutcome::Applied { .. } => {}
        other => panic!("{label}: pause {other:?}"),
    }
    wait_state_of(
        app,
        &batch.root,
        |state| {
            matches!(
                state,
                WorkflowRunState::Paused(paused) if paused.pause_reason == PauseReason::Operator
            )
        },
        &format!("{label}: paused"),
    )
    .await;
    for role in ROLES {
        batch
            .child(role)
            .wait_paused_by(
                app,
                PauseReason::Parent,
                &format!("{label}: the {role} child paused by its parent"),
            )
            .await;
    }
    open_payout_gates(url, &batch, &ROLES).await;
    let keys: BTreeSet<String> = ROLES
        .iter()
        .map(|role| program::child_label(label, role))
        .collect();
    wait_effects(
        url,
        "payout",
        &keys,
        &format!("{label}: payouts applied while paused"),
    )
    .await;
    wait_payout_steps_ended(app, &batch).await;
    let state = app
        .state(&batch.root)
        .await
        .unwrap_or_else(|error| panic!("{label}: state: {error}"));
    assert!(
        matches!(
            &state.state,
            WorkflowRunState::Paused(paused) if paused.pause_reason == PauseReason::Operator
        ),
        "{label}: state while paused: {state:?}"
    );
    let close_starts = invariants::ledger_starts(url, Some("close")).await;
    for role in ROLES {
        let key = program::child_label(label, role);
        assert!(
            !close_starts.iter().any(|start| start.key == key),
            "{label}: the close of the {role} child started while its parent was paused"
        );
    }
    match app.resume(&batch.root, &format!("{label}: resume")).await {
        CommandOutcome::Applied { .. } => {}
        other => panic!("{label}: resume {other:?}"),
    }
    batch
}

pub async fn cancelled_batch(
    app: &Client,
    mode: Mode,
    url: &str,
    label: &'static str,
    form: ChildForm,
    running_steps: RunningSteps,
) -> Batch {
    let batch = start_batch(app, mode, url, label, form, None).await;
    match app
        .cancel(&batch.root, running_steps, &format!("{label}: cancel"))
        .await
    {
        CommandOutcome::Applied { .. } => {}
        other => panic!("{label}: cancel {other:?}"),
    }
    match running_steps {
        RunningSteps::StopRunningSteps => {
            let _ = wait_for_end(app, &batch.root, STEP_BOUND).await;
            for role in ["cancel", "waited"] {
                batch.child(role).wait_ended(app, STEP_BOUND).await;
            }
            open_payout_gates(url, &batch, &ROLES).await;
        }
        RunningSteps::LetRunningStepsFinish => {
            wait_state_of(
                app,
                &batch.root,
                |state| {
                    matches!(
                        state,
                        WorkflowRunState::Open(open) if open.code == WorkflowRunOpenCode::Ending
                    )
                },
                &format!("{label}: ENDING while the steps run"),
            )
            .await;
            open_payout_gates(url, &batch, &ROLES).await;
            let _ = wait_for_end(app, &batch.root, STEP_BOUND).await;
        }
    }
    batch.child("keep").wait_ended(app, STEP_BOUND).await;
    batch
}

pub async fn failed_batch(
    app: &Client,
    mode: Mode,
    url: &str,
    label: &'static str,
    form: ChildForm,
) -> Batch {
    let batch = start_batch(app, mode, url, label, form, None).await;
    match app
        .fail(
            &batch.root,
            RunningSteps::StopRunningSteps,
            &format!("{label}: fail"),
        )
        .await
    {
        CommandOutcome::Applied { .. } => {}
        other => panic!("{label}: fail {other:?}"),
    }
    let _ = wait_for_end(app, &batch.root, STEP_BOUND).await;
    for role in ["cancel", "waited"] {
        batch.child(role).wait_ended(app, STEP_BOUND).await;
    }
    open_payout_gates(url, &batch, &ROLES).await;
    batch.child("keep").wait_ended(app, STEP_BOUND).await;
    batch
}

pub async fn deadline_batch(
    app: &Client,
    mode: Mode,
    url: &str,
    label: &'static str,
    form: ChildForm,
) -> Batch {
    let batch = start_batch(
        app,
        mode,
        url,
        label,
        form,
        Some(DEADLINE_OF_THE_DEADLINE_PARENTS),
    )
    .await;
    let _ = wait_for_end(app, &batch.root, STEP_BOUND).await;
    for role in ["cancel", "waited"] {
        batch.child(role).wait_ended(app, STEP_BOUND).await;
    }
    open_payout_gates(url, &batch, &ROLES).await;
    batch.child("keep").wait_ended(app, STEP_BOUND).await;
    batch
}

async fn parent_step_facts(app: &Client, batch: &Batch, role: &str) -> StepFacts {
    let number = program::child_step(role);
    match batch.form {
        ChildForm::Durable => {
            app.step(&batch.root, number, program::child_durable_definition())
                .await
                .unwrap_or_else(|reason| panic!("{} {role}: {reason}", batch.label))
                .facts
        }
        ChildForm::Graph => {
            app.step(&batch.root, number, program::child_graph_definition())
                .await
                .unwrap_or_else(|reason| panic!("{} {role}: {reason}", batch.label))
                .facts
        }
    }
}

pub async fn check_cancelled_children(app: &Client, batch: &Batch) {
    for role in ["cancel", "waited"] {
        let child = batch.child(role);
        child
            .check_cancelled_by_parent(app, &format!("{} {role}", batch.label))
            .await;
        let facts = parent_step_facts(app, batch, role).await;
        match &facts {
            StepFacts::Ended(ended) => assert_eq!(
                ended.end,
                RunEndKind::Cancelled,
                "{} {role}: {facts:?}",
                batch.label
            ),
            other => panic!("{} {role}: {other:?}", batch.label),
        }
    }
    let keep = batch.child("keep");
    let done = keep.wait_completed_done(app, Duration::ZERO).await;
    let expected = Done {
        stage: "close".to_owned(),
        label: program::child_label(batch.label, "keep"),
    };
    assert_eq!(done, expected, "{} keep end", batch.label);
    keep.check_completed(app, &completed_text(&done)).await;
    let released = parent_step_facts(app, batch, "keep").await;
    match &released {
        StepFacts::KeptRunning(found) => assert_eq!(
            found.child,
            *keep.id(),
            "{}: released {}, the keep child is {}",
            batch.label,
            found.child,
            keep.id()
        ),
        other => panic!("{} keep: {other:?}", batch.label),
    }
    let events = invariants::history(app, &batch.root).await;
    let release_events: Vec<(u32, perennial::WorkflowRunId)> = events
        .iter()
        .filter_map(|row| match &row.event {
            WorkflowRunEvent::ChildStepKeptRunning { step, child, .. } => {
                Some((*step, child.clone()))
            }
            _ => None,
        })
        .collect();
    assert_eq!(
        release_events,
        vec![(program::CHILD_KEEP_STEP, keep.id().clone())],
        "{}: release events",
        batch.label
    );
    for role in ["cancel", "waited"] {
        let causes = batch.child(role).state_causes(app).await;
        assert!(
            causes.contains(&StateChangeCause::EndingByParentCancel),
            "{} {role}: {causes:?}",
            batch.label
        );
    }
    let keep_causes = keep.state_causes(app).await;
    assert!(
        !keep_causes.contains(&StateChangeCause::EndingByParentCancel),
        "{} keep: {keep_causes:?}",
        batch.label
    );
}

pub async fn check_paused_batch(app: &Client, url: &str, batch: &Batch) {
    let end = wait_for_end(app, &batch.root, STEP_BOUND).await;
    let expected = Paid {
        label: batch.label.to_owned(),
    };
    match end {
        Ok(actual) => assert_eq!(actual, expected, "{} end", batch.label),
        Err(failure) => panic!("{} end: {failure}", batch.label),
    }
    invariants::check_workflow_end(
        app,
        &batch.root,
        RunEndKind::Completed,
        &completed_text(&expected),
    )
    .await;
    let pause_cycle = pause_forbidden_causes();
    let causes = invariants::state_causes(app, &batch.root).await;
    let kept: Vec<StateChangeCause> = causes
        .iter()
        .copied()
        .filter(|cause| pause_cycle.contains(cause))
        .collect();
    assert_eq!(
        kept,
        pause_cycle.to_vec(),
        "{} root state changes: {causes:?}",
        batch.label
    );
    assert!(
        !invariants::history(app, &batch.root)
            .await
            .iter()
            .any(|row| matches!(row.event, WorkflowRunEvent::ChildStepKeptRunning { .. })),
        "{}: a child release event",
        batch.label
    );
    let close_starts = ledger::start_times(url, "close")
        .await
        .unwrap_or_else(|error| panic!("close start times: {error}"));
    let wanted = [
        StateChangeCause::PausedByParent,
        StateChangeCause::ResumedByParent,
    ];
    for role in ROLES {
        let child = batch.child(role);
        let done = child.wait_completed_done(app, STEP_BOUND).await;
        let expected = Done {
            stage: "close".to_owned(),
            label: program::child_label(batch.label, role),
        };
        assert_eq!(done, expected, "{} {role} end", batch.label);
        child.check_completed(app, &completed_text(&done)).await;
        let child_causes = child.state_causes(app).await;
        let kept: Vec<StateChangeCause> = child_causes
            .iter()
            .copied()
            .filter(|cause| wanted.contains(cause))
            .collect();
        assert_eq!(
            kept, wanted,
            "{} {role} state changes: {child_causes:?}",
            batch.label
        );
        let resumed_at: Vec<chrono::DateTime<chrono::Utc>> = child
            .history(app)
            .await
            .into_iter()
            .filter_map(|row| match row.event {
                WorkflowRunEvent::StateChanged {
                    cause: StateChangeCause::ResumedByParent,
                    ..
                } => Some(row.at),
                _ => None,
            })
            .collect();
        let key = program::child_label(batch.label, role);
        let started = close_starts.get(&key).cloned().unwrap_or_default();
        assert_eq!(
            (resumed_at.len(), started.len()),
            (1, 1),
            "{key}: resumed at {resumed_at:?}, close started at {started:?}"
        );
        assert!(
            started[0] > resumed_at[0],
            "{key}: close started at {}, before the resume at {}",
            started[0],
            resumed_at[0]
        );
    }
}

pub async fn check_lineage(app: &Client, batch: &Batch) {
    invariants::check_origin(app, &batch.root, &Origin::SentByCaller).await;
    for role in ROLES {
        let found = parent_step_facts(app, batch, role).await;
        let child = batch.child(role);
        child
            .check_origin(
                app,
                &Origin::SentByRun {
                    run_id: RunId::Workflow(batch.root.id().clone()),
                    step: Some(found.number()),
                },
            )
            .await;
    }
}

pub async fn check_payout_steps_match_effects(app: &Client, url: &str, batch: &Batch) {
    for role in ROLES {
        let child = batch.child(role);
        let key = program::child_label(batch.label, role);
        match (batch.form, child) {
            (ChildForm::Durable, Child::Durable(run)) => {
                invariants::check_completed_iff_effect(
                    app,
                    url,
                    run,
                    1u32,
                    program::payout_definition(),
                    "payout",
                    &key,
                )
                .await;
            }
            (ChildForm::Graph, Child::Graph(run)) => {
                invariants::check_completed_iff_effect(
                    app,
                    url,
                    run,
                    "payout".to_owned(),
                    program::payout_definition(),
                    "payout",
                    &key,
                )
                .await;
            }
            _ => panic!("{}: child form and ref disagree", batch.label),
        }
    }
}

pub async fn check_root_cancelled_by_operator(app: &Client, batch: &Batch) {
    let _ = invariants::check_end_reads(
        app,
        &batch.root,
        RunEndKind::Cancelled,
        |waited| {
            matches!(
                waited,
                Err(WaitError::NotCompleted(not_completed))
                    if matches!(&not_completed.reason,
                        DurableRunEndReason::Cancelled(cancelled)
                            if cancelled.code == WorkflowRunEndCancel::CancelledByOperator)
            )
        },
        batch.label,
    )
    .await;
}

pub async fn check_root_failed_by_operator(app: &Client, batch: &Batch) {
    let _ = invariants::check_end_reads(
        app,
        &batch.root,
        RunEndKind::Failed,
        |waited| {
            matches!(
                waited,
                Err(WaitError::NotCompleted(not_completed))
                    if matches!(&not_completed.reason,
                        DurableRunEndReason::BuiltInFailure(failure)
                            if failure.code == WorkflowRunEndFailure::FailedByOperator)
            )
        },
        batch.label,
    )
    .await;
}

pub async fn check_root_deadline_passed(app: &Client, batch: &Batch) {
    let _ = invariants::check_end_reads(
        app,
        &batch.root,
        RunEndKind::DeadlinePassed,
        |waited| {
            matches!(
                waited,
                Err(WaitError::NotCompleted(not_completed))
                    if matches!(&not_completed.reason,
                        DurableRunEndReason::DeadlinePassed(passed)
                            if passed.code == WorkflowRunEndDeadline::WorkflowRunDeadlinePassed)
            )
        },
        batch.label,
    )
    .await;
}
