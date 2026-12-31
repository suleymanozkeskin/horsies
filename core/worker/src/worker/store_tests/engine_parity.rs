//! The graph engine and the durable engine leave the same rows for the same events.
//!
//! A case is one step and what happens to it. The test writes the step once as a graph
//! node and once as the call of a durable function ([`Step::nodes`], [`Step::call`]). It
//! sends the same events to a run of each, on a database of its own, and compares what
//! the two runs left ([`Facts`]). A fact holds no id and no time. The records of the
//! wake-ups are no facts: one form can need more wake-ups for the same rows.
//!
//! [`MEANT_TO_DIFFER`] is the one list of the differences that are meant, each with its
//! reason. Any other difference fails the case, and the failure shows both sides.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use perennial_core_store::test_support::step_values::step_values;
use std::collections::VecDeque;
use std::sync::Arc;
use std::time::Duration;

use serde_json::{json, Value};
use tokio_postgres::Client;
use uuid::Uuid;

use self::AttemptEnd::{Completes, Fails, FailsAndRetries};
use self::Event::{
    Begin, CancelOfTheTaskRun, ChildCommand, Claim, Command, DeadlinePass, End, Later,
    RefusedStart, RepairedStart, Signal, WakeUps, WorkerDies,
};
use crate::worker::recovery::{
    reap_unreaped_workers, ReapWorkersOptions, TaskEndDeadWorkerReleaser,
};
use perennial_core_durable::durable::engine_failure::{
    end_failed_wake_up, FailedWakeUp, FailedWakeUpEnd,
};
use perennial_core_durable::durable::graph_steps::execute_graph_wake_up;
use perennial_core_durable::durable::waits::{SignalArrival, WaitMember, WaitUntil};
use perennial_core_durable::durable::{
    run_durable_wake_up, DurableBodyError, DurableBodyResult, DurableChildRequest, DurableContext,
    DurableRunOptions, DurableSleepRequest, DurableStepOutcome, DurableTaskRequest,
};
use perennial_core_durable::durable_test_support::graph_harness::{
    retrying_task_options, DurableBodyFuture, GraphTestHarness, HarnessConfig, RunningTestAttempt,
    TaskHandlerOutcome, WorkflowSpecConfig,
};
use perennial_core_durable::durable_test_support::run_end::{
    claim_without_begin, durable_spec, send_test_signal, try_begin_wake_up_of,
};
use perennial_core_model::catalog::{
    EndingTaskPolicy, WorkflowEventKind, WorkflowRunState, WorkflowStateChangeCause,
};
use perennial_core_model::core::config::bounded::PassBatchSize;
use perennial_core_model::core::declarations::{
    EndHookDeadline, HookTargetSpec, RunLimitBinding, RunLimitDeclaration, RunLimitScope,
    RunLimitWhenFull, WorkflowRunDeadline,
};
use perennial_core_model::core::id_texts::QuarantineId;
use perennial_core_model::core::task::DeadlineScope;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::error::BrokerError;
use perennial_core_store::broker::expiry_and_orphans::run_deadline_pass;
use perennial_core_store::broker::pools::open_pools_with_held_pump_for_test_url;
use perennial_core_store::broker::task_run_cancel::{
    cancel_task_run, CancelScope, CancelTaskRunOutcome, TaskRunCancel,
};
use perennial_core_store::broker::workflow_reads::{WorkflowStepKind, WorkflowStepState};
use perennial_core_store::history::enqueue::TaskSendDeadline;
use perennial_core_store::history::identity::uuid7::mint_workflow_id;
use perennial_core_store::workflow_engine::graph_runtime::{
    ChildAtParentEnd, GraphBlueprint, GraphChildNodeSpec, GraphEdge, GraphEndRule, GraphNodeSpec,
    GraphSignalWaitNodeSpec, GraphTaskNodeSpec, GraphTimerTarget,
};
use perennial_core_store::workflow_engine::lifecycle::{CommandIssuer, WorkflowRunCommandAction};
use perennial_core_store::workflow_engine::quarantine::{CodePlace, QuarantineDetail};
use perennial_core_store::workflow_engine::signals::SignalMatchKey;
use perennial_core_store::workflow_engine::unbegun_wake_up::BegunWakeUp;

/// The workflow of a case, as a graph and as a durable function.
const GRAPH: &str = "wf.case";
const DURABLE_FUNCTION: &str = "dur.case";
/// The child workflow of both forms, with a run deadline of [`A_MINUTE`].
const CHILD: &str = "dur.case_child";
/// The signal that both forms declare.
const GO: &str = "go";

const TASK: &str = "t.a";
/// A task with two attempts that retries `TEMP_ERR`.
const RETRIED_TASK: &str = "t.retried";
/// The task of a run limit of one place whose runs wait in line for it.
const WAITING_TASK: &str = "t.waits_in_line";
/// The task of a run limit of one place that refuses a run when it is full.
const REFUSED_TASK: &str = "t.refused";
/// A database step task: no queued step can run it.
const DATABASE_TASK: &str = "t.database";
const STEP_HOOK: &str = "t.step_hook";
const RUN_HOOK: &str = "t.run_hook";

/// A registered queue of no task: no worker claims from it.
const UNSERVED_QUEUE: &str = "unserved";
/// A queue that is not registered.
const UNKNOWN_QUEUE: &str = "unknown";

const A_MINUTE: Duration = Duration::from_secs(60);
const PAST_A_MINUTE: i64 = 61;
/// The most wake-ups that one event runs: a run that stays due fails its case.
const TURN_BOUND: usize = 16;

// ---------------------------------------------------------------------------
// The step, in its two forms
// ---------------------------------------------------------------------------

/// The step of a case.
#[derive(Debug, Clone, Copy)]
enum Step {
    Task(TaskStep),
    /// The task step, and [`OTHER_STEP`] beside it, which is open when the step ends.
    TaskBesideAnother(TaskStep),
    Child(ChildStep),
    /// A sleep of [`A_MINUTE`].
    Sleep,
    /// A wait for the signal [`GO`], for [`A_MINUTE`].
    SignalWait,
}

/// A step that runs a task.
#[derive(Debug, Clone, Copy)]
struct TaskStep {
    task: &'static str,
    /// The queue that the step names; `None`: the queue of the task.
    queue: Option<&'static str>,
    /// The priority that the step names; `None`: the priority of the queue.
    priority: Option<i16>,
    /// How long after its start an attempt may begin; `None`: always.
    begins_within: Option<Duration>,
    /// The tasks that its end hooks run.
    hooks: &'static [&'static str],
}

/// A step that runs a child run of [`CHILD`].
#[derive(Debug, Clone, Copy)]
struct ChildStep {
    code: ChildCode,
    at_parent_end: ChildAtParentEnd,
    /// The tasks that its end hooks run.
    hooks: &'static [&'static str],
}

/// What the code of the child run does.
#[derive(Debug, Clone, Copy)]
enum ChildCode {
    Returns,
    FailsWithAnError,
    Raises,
    /// It sleeps past the run deadline of the child.
    Sleeps,
}

const PLAIN: Step = Step::Task(TaskStep::of(TASK));
const HOOKED: Step = Step::Task(TaskStep::of(TASK).with_a_hook());
/// The task step beside the step of a case. Its priority is the last one, so a worker
/// claims the step of the case first.
const OTHER_STEP: TaskStep = TaskStep {
    priority: Some(100),
    ..TaskStep::of("t.b")
};
const SLEEPING_CHILD: Step = Step::Child(ChildStep::of(ChildCode::Sleeps));

impl Step {
    /// The step as nodes of a graph. The step of the case is node 1.
    fn nodes(self) -> Vec<GraphNodeSpec> {
        match self {
            Self::Task(step) => vec![GraphNodeSpec::task(1, "step", step.node(), vec![])],
            Self::TaskBesideAnother(step) => vec![
                GraphNodeSpec::task(1, "step", step.node(), vec![]),
                GraphNodeSpec::task(2, "other", OTHER_STEP.node(), vec![]),
            ],
            Self::Child(step) => vec![GraphNodeSpec::child(1, "step", step.node(), vec![])],
            Self::Sleep => {
                let target = GraphTimerTarget::after_duration(A_MINUTE);
                vec![GraphNodeSpec::sleep(1, "step", target, vec![])]
            }
            Self::SignalWait => {
                let spec = GraphSignalWaitNodeSpec {
                    signal_name: GO.to_owned(),
                    match_key_rule: perennial_core_model::core::keys::MatchKeyRule::NotTaken,
                    match_key:
                        perennial_core_store::workflow_engine::signals::WaitMatchKey::NotGiven,
                    until: GraphTimerTarget::after_duration(A_MINUTE),
                    publish_as: None,
                };
                vec![GraphNodeSpec::signal_wait(1, "step", spec, vec![])]
            }
        }
    }

    /// The step as calls of a durable function. It answers the outcome of the step of the
    /// case; a sleep and a wait have none and give null.
    async fn call(self, ctx: &mut DurableContext) -> Result<DurableStepOutcome, DurableBodyError> {
        match self {
            Self::Task(step) => ctx.run_task(step.request()).await,
            Self::TaskBesideAnother(step) => {
                let step = ctx.start_task(step.request()).await?;
                let _other = ctx.start_task(OTHER_STEP.request()).await?;
                ctx.await_step(step)
            }
            Self::Child(step) => ctx.run_child(step.request()).await,
            Self::Sleep => {
                ctx.sleep(DurableSleepRequest::after(A_MINUTE)).await?;
                Ok(DurableStepOutcome::Succeeded(b"null".to_vec()))
            }
            Self::SignalWait => {
                let go = WaitMember::Signal(SignalArrival::Declared {
                    name: GO.to_owned(),
                    match_key: SignalMatchKey::NoKey,
                });
                let until = WaitUntil::Bound(GraphTimerTarget::after_duration(A_MINUTE));
                let _answer = ctx.wait_first(&[go], until).await?;
                Ok(DurableStepOutcome::Succeeded(b"null".to_vec()))
            }
        }
    }
}

impl TaskStep {
    const fn of(task: &'static str) -> Self {
        Self {
            task,
            queue: None,
            priority: None,
            begins_within: None,
            hooks: &[],
        }
    }

    const fn on(queue: &'static str) -> Self {
        Self {
            queue: Some(queue),
            ..Self::of(TASK)
        }
    }

    const fn that_begins_within_a_minute(self) -> Self {
        Self {
            begins_within: Some(A_MINUTE),
            ..self
        }
    }

    const fn with_a_hook(self) -> Self {
        Self {
            hooks: &[STEP_HOOK],
            ..self
        }
    }

    fn deadline(self) -> Option<TaskSendDeadline> {
        self.begins_within
            .map(|duration| TaskSendDeadline::AfterDue {
                duration,
                scope: DeadlineScope::BeforeEveryAttempt,
            })
    }

    fn node(self) -> GraphTaskNodeSpec {
        GraphTaskNodeSpec {
            queue_override: self.queue.map(str::to_owned),
            priority_override: self.priority,
            deadline: self.deadline(),
            end_hooks: hooks_on(self.hooks),
            ..GraphTaskNodeSpec::new(self.task)
        }
    }

    fn request(self) -> DurableTaskRequest {
        DurableTaskRequest {
            queue_override: self.queue.map(str::to_owned),
            priority_override: self.priority,
            deadline: self.deadline(),
            end_hooks: hooks_on(self.hooks),
            ..DurableTaskRequest::new(self.task, b"1".to_vec())
        }
    }
}

impl ChildStep {
    /// The child run ends with its parent.
    const fn of(code: ChildCode) -> Self {
        Self {
            code,
            at_parent_end: ChildAtParentEnd::Cancel,
            hooks: &[],
        }
    }

    const fn that_goes_on_after_its_parent(self) -> Self {
        Self {
            at_parent_end: ChildAtParentEnd::KeepRunning,
            ..self
        }
    }

    const fn with_a_hook(self) -> Self {
        Self {
            hooks: &[STEP_HOOK],
            ..self
        }
    }

    fn node(self) -> GraphChildNodeSpec {
        GraphChildNodeSpec {
            when_parent_ends: self.at_parent_end,
            end_hooks: hooks_on(self.hooks),
            ..GraphChildNodeSpec::new(CHILD)
        }
    }

    fn request(self) -> DurableChildRequest {
        DurableChildRequest {
            when_parent_ends: self.at_parent_end,
            end_hooks: hooks_on(self.hooks),
            ..DurableChildRequest::new(CHILD, b"1".to_vec())
        }
    }
}

/// An end hook on each task of `tasks`, with no deadline.
fn hooks_on(tasks: &[&str]) -> Vec<HookTargetSpec> {
    tasks
        .iter()
        .map(|task| HookTargetSpec::Task {
            task_name: (*task).to_owned(),
            deadline: EndHookDeadline::NoDeadline,
        })
        .collect()
}

impl ChildCode {
    fn body(self, ctx: &mut DurableContext) -> DurableBodyFuture<'_> {
        Box::pin(async move {
            match self {
                Self::Returns => Ok(DurableBodyResult::Completed(b"1".to_vec())),
                Self::FailsWithAnError => Ok(failed_with("CHILD_ERR")),
                Self::Raises => Err(DurableBodyError::Quarantine(QuarantineDetail::code_raised(
                    CodePlace::DurableFunctionBody,
                    "the code of the child raised",
                ))),
                Self::Sleeps => {
                    let an_hour = Duration::from_secs(3_600);
                    ctx.sleep(DurableSleepRequest::after(an_hour)).await?;
                    Ok(DurableBodyResult::Completed(b"null".to_vec()))
                }
            }
        })
    }
}

fn failed_with(code: &str) -> DurableBodyResult {
    DurableBodyResult::Failed {
        error_code: code.to_owned(),
        error_message: None,
        error_data: None,
    }
}

// ---------------------------------------------------------------------------
// The case
// ---------------------------------------------------------------------------

/// One thing that happens to the run of a case.
#[derive(Debug, Clone, Copy)]
enum Event {
    /// The due wake-ups of the run and of its child run, until none is due.
    WakeUps,
    /// A worker claims the next task run.
    Claim,
    /// A worker claims the next task run and begins its attempt.
    Begin,
    /// The attempt that began first ends.
    End(AttemptEnd),
    /// The worker of the begun attempts dies, and the reaper ends them.
    WorkerDies,
    /// An operator cancels the task run of the step. A step takes no such command.
    CancelOfTheTaskRun,
    /// An operator commands the run.
    Command(WorkflowRunCommandAction),
    /// An operator commands the child run.
    ChildCommand(WorkflowRunCommandAction),
    /// A caller sends the signal [`GO`].
    Signal,
    /// The clock moves forward by so many seconds.
    Later(i64),
    /// The pass that ends the task runs whose deadline passed.
    DeadlinePass,
    /// A wake-up whose start of the step the server refuses, at the crash limit.
    RefusedStart,
    /// The server refuses no start any more, and an operator unblocks the run.
    RepairedStart,
}

/// How the body of an attempt ends.
#[derive(Debug, Clone, Copy)]
enum AttemptEnd {
    Completes,
    Fails(&'static str),
    /// It fails with a code that its task retries after a second.
    FailsAndRetries(&'static str),
}

/// What the run needs of its step to complete.
#[derive(Debug, Clone, Copy)]
enum Needs {
    /// That it ended. The run returns no value.
    TheEnd,
    /// Its value, which the run returns.
    TheValue,
}

/// The runs that the case starts before its own.
#[derive(Debug, Clone, Copy)]
enum Before {
    Nothing,
    /// A run of the same workflow, whose step takes the one place of its limit.
    ASameRun,
}

/// One step, what the run does with it, and what happens to the run.
#[derive(Debug, Clone, Copy)]
struct Case {
    step: Step,
    needs: Needs,
    before: Before,
    /// The run deadline of the workflow, after its start; `None`: it declares none.
    run_deadline: Option<Duration>,
    /// The tasks that the end hooks of the run run.
    run_hooks: &'static [&'static str],
    events: &'static [Event],
}

const fn cancel(running_steps: EndingTaskPolicy) -> WorkflowRunCommandAction {
    WorkflowRunCommandAction::Cancel { running_steps }
}

const STOP: Event = Command(cancel(EndingTaskPolicy::IncludeRunning));
const LET_FINISH: Event = Command(cancel(EndingTaskPolicy::WaitingOrClaimedOnly));
const STOP_OF_THE_CHILD: Event = ChildCommand(cancel(EndingTaskPolicy::IncludeRunning));
const FAIL: Event = Command(WorkflowRunCommandAction::Fail {
    running_steps: EndingTaskPolicy::IncludeRunning,
});
const PAUSE: Event = Command(WorkflowRunCommandAction::Pause);
const RESUME: Event = Command(WorkflowRunCommandAction::Resume);
const COMPLETED: Event = End(Completes);
const FAILED: Event = End(Fails("USER_ERR"));

impl Case {
    const fn of(step: Step, events: &'static [Event]) -> Self {
        Self {
            step,
            needs: Needs::TheEnd,
            before: Before::Nothing,
            run_deadline: None,
            run_hooks: &[],
            events,
        }
    }

    const fn that_needs_the_value(self) -> Self {
        Self {
            needs: Needs::TheValue,
            ..self
        }
    }

    const fn after_a_same_run(self) -> Self {
        Self {
            before: Before::ASameRun,
            ..self
        }
    }

    const fn with_a_run_deadline(self) -> Self {
        Self {
            run_deadline: Some(A_MINUTE),
            ..self
        }
    }

    const fn with_a_run_hook(self) -> Self {
        Self {
            run_hooks: &[RUN_HOOK],
            ..self
        }
    }

    /// The graph. Its end rule names every node, as a graph must: any end of a node beside
    /// the step is enough.
    fn graph(self) -> GraphBlueprint {
        let nodes = self.step.nodes();
        let (output, of_the_step) = match self.needs {
            Needs::TheEnd => (None, GraphEdge::ended(1)),
            Needs::TheValue => (Some(1), GraphEdge::succeeded(1)),
        };
        let beside = nodes[1..]
            .iter()
            .map(|node| GraphEdge::ended(node.step_seq));
        let members = std::iter::once(of_the_step).chain(beside).collect();
        GraphBlueprint {
            nodes,
            end: GraphEndRule::all_of(output, members),
        }
    }

    /// The body of the durable function: the calls of the step, then the return.
    fn body(self, ctx: &mut DurableContext) -> DurableBodyFuture<'_> {
        Box::pin(async move {
            let outcome = self.step.call(ctx).await?;
            Ok(match (self.needs, outcome) {
                (Needs::TheEnd, _) => DurableBodyResult::Completed(b"null".to_vec()),
                (Needs::TheValue, DurableStepOutcome::Succeeded(value)) => {
                    DurableBodyResult::Completed(value)
                }
                (
                    Needs::TheValue,
                    DurableStepOutcome::Failed { .. }
                    | DurableStepOutcome::Cancelled { .. }
                    | DurableStepOutcome::KeptRunning { .. },
                ) => failed_with("USER_ERR"),
            })
        })
    }
}

// ---------------------------------------------------------------------------
// The run of a case
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy)]
enum Form {
    Graph,
    DurableFunction,
}

impl Form {
    const fn workflow(self) -> &'static str {
        match self {
            Self::Graph => GRAPH,
            Self::DurableFunction => DURABLE_FUNCTION,
        }
    }
}

fn one_place(name: &str, when_full: RunLimitWhenFull) -> RunLimitDeclaration {
    RunLimitDeclaration {
        name: name.to_owned(),
        initial_max_open: 1,
        place_reuse: None,
        when_full,
        key_field: None,
        scope: RunLimitScope::WholeLimit,
    }
}

/// Both workflows of `case`, the child workflow, and the tasks of every case. Each run
/// limit has the name of its one task.
async fn harness(case: Case) -> GraphTestHarness {
    let limited_by = |limit: &str| {
        Some(RunLimitBinding {
            limit_name: limit.to_owned(),
            scope: RunLimitScope::WholeLimit,
        })
    };
    let of_the_case = |mut spec: WorkflowSpecConfig| {
        spec.run_hooks = hooks_on(case.run_hooks);
        if let Some(length) = case.run_deadline {
            spec.run_deadline = WorkflowRunDeadline::AfterDue(length);
        }
        spec.with_signal(GO, 8)
    };
    let child = durable_spec(CHILD)
        .with_step_definitions(vec![])
        .with_run_deadline(WorkflowRunDeadline::AfterDue(A_MINUTE));
    let config = HarnessConfig::default()
        .with_task(STEP_HOOK, None)
        .with_task(RUN_HOOK, None)
        .with_task(RETRIED_TASK, None)
        .with_task_options(RETRIED_TASK, retrying_task_options(2, &["TEMP_ERR"]))
        .with_run_limit(one_place(WAITING_TASK, RunLimitWhenFull::Wait))
        .with_task(WAITING_TASK, limited_by(WAITING_TASK))
        .with_run_limit(one_place(REFUSED_TASK, RunLimitWhenFull::Refuse))
        .with_task(REFUSED_TASK, limited_by(REFUSED_TASK))
        .with_database_step_task(DATABASE_TASK)
        .with_capped_queue(UNSERVED_QUEUE, 1)
        .with_workflow(of_the_case(WorkflowSpecConfig::graph(GRAPH)))
        .with_workflow(of_the_case(durable_spec(DURABLE_FUNCTION)))
        .with_workflow(child);
    let mut h = GraphTestHarness::new(config).await;
    h.register_builder(GRAPH, 1, move |_| Ok(case.graph()));
    h.install_test_clock().await;
    h
}

/// Runs the begun wake-up `begun` of a durable function with `body`.
async fn run_body<F>(h: &GraphTestHarness, begun: &BegunWakeUp, body: F) -> Result<(), BrokerError>
where
    F: for<'a> FnOnce(&'a mut DurableContext) -> DurableBodyFuture<'a> + Send,
{
    let options = DurableRunOptions::for_test_url(h.db.url());
    let pool = Arc::clone(&h.pool);
    let turn = run_durable_wake_up(pool, StatementLog::Off, begun, &options, body);
    let _report = Box::pin(turn).await?;
    Ok(())
}

/// The run of a case in one form.
struct CaseRun<'h> {
    h: &'h GraphTestHarness,
    case: Case,
    form: Form,
    id: Uuid,
    /// The attempts that a worker began and did not end, in the order of their begins.
    attempts: VecDeque<RunningTestAttempt>,
}

impl<'h> CaseRun<'h> {
    async fn start(h: &'h GraphTestHarness, case: Case, form: Form) -> Self {
        let id = h.start_graph(form.workflow(), 1, b"{}").await;
        Self {
            h,
            case,
            form,
            id,
            attempts: VecDeque::new(),
        }
    }

    async fn wake_up(&self, begun: &BegunWakeUp) -> Result<(), BrokerError> {
        let (h, case) = (self.h, self.case);
        match self.form {
            Form::Graph => {
                let options = h.wake_up_options.clone();
                let off = StatementLog::Off;
                let turn =
                    execute_graph_wake_up(&h.pool, off, None, begun, &h.builders, options, None);
                let _outcome = Box::pin(turn).await?;
                Ok(())
            }
            Form::DurableFunction => run_body(h, begun, move |ctx| case.body(ctx)).await,
        }
    }

    async fn child_wake_up(&self, begun: &BegunWakeUp) -> Result<(), BrokerError> {
        let Step::Child(child) = self.case.step else {
            panic!("only a case with a child step has a wake-up of {CHILD}");
        };
        run_body(self.h, begun, move |ctx| child.code.body(ctx)).await
    }

    async fn run_the_due_wake_ups(&self) {
        for _turn in 0..TURN_BOUND {
            if let Some(begun) = try_begin_wake_up_of(self.h, self.form.workflow()).await {
                self.wake_up(&begun).await.expect("a wake-up of the run");
            } else if let Some(begun) = try_begin_wake_up_of(self.h, CHILD).await {
                let turn = self.child_wake_up(&begun).await;
                turn.expect("a wake-up of the child run");
            } else {
                return;
            }
        }
        panic!("more than {TURN_BOUND} wake-ups are due");
    }

    async fn happens(&mut self, event: Event) {
        let h = self.h;
        match event {
            WakeUps => self.run_the_due_wake_ups().await,
            Claim => {
                let _claimed = claim_without_begin(h).await;
            }
            Begin => {
                let attempt = h.claim_and_begin_one_task().await;
                self.attempts.push_back(attempt.expect("a task run is due"));
            }
            End(end) => self.end_the_first_attempt(end).await,
            WorkerDies => self.lose_the_worker().await,
            CancelOfTheTaskRun => self.cancel_the_task_run().await,
            Command(action) => h.command_applies(self.id, action).await,
            ChildCommand(action) => h.command_applies(self.child().await, action).await,
            Signal => {
                let sent = send_test_signal(h, self.id, self.form.workflow(), GO, b"1").await;
                let _answer = sent.expect("the run takes the signal");
            }
            Later(seconds) => h.advance_clock(seconds).await,
            DeadlinePass => {
                let one_task_run = PassBatchSize::from_constant(1);
                let pass = run_deadline_pass(&h.pool, StatementLog::Off, one_task_run).await;
                let _report = pass.expect("the deadline pass");
            }
            RefusedStart => self.wake_up_with_a_refused_start().await,
            RepairedStart => self.repair_the_start_and_unblock().await,
        }
    }

    async fn end_the_first_attempt(&mut self, end: AttemptEnd) {
        let attempt = self.attempts.pop_front().expect("an attempt began");
        let text = "the attempt failed";
        let outcome = match end {
            Completes => TaskHandlerOutcome::ok_bytes(b"1".to_vec()),
            Fails(code) => TaskHandlerOutcome::fail(code, text),
            FailsAndRetries(code) => {
                TaskHandlerOutcome::fail_retry(code, text, Duration::from_secs(1))
            }
        };
        self.h.finish_running_attempt(&attempt, outcome, None).await;
    }

    /// The worker dies and the reaper ends its attempts. Its row lives again: it stands for
    /// the worker that runs the next wake-ups.
    async fn lose_the_worker(&mut self) {
        assert!(!self.attempts.is_empty(), "the worker runs an attempt");
        self.attempts.clear();
        self.set_worker("dead_at = greatest(perennial.perennial_now(), alive_at)")
            .await;
        let pools = open_pools_with_held_pump_for_test_url(self.h.db.url());
        let releaser = TaskEndDeadWorkerReleaser::new(pools);
        let options = ReapWorkersOptions::default();
        let reaped =
            reap_unreaped_workers(&self.h.pool, StatementLog::Off, options, Some(&releaser)).await;
        let _report = reaped.expect("the reaper pass");
        self.set_worker("dead_at = NULL, reaped_at = NULL").await;
    }

    async fn set_worker(&self, columns: &str) {
        let update =
            format!("UPDATE perennial.perennial_workers SET {columns} WHERE worker_id = $1");
        let client = self.h.db.client();
        let set = client.execute(&update, &[&self.h.ids.worker_id]).await;
        assert_eq!(set.expect("set the row of the worker"), 1);
    }

    async fn cancel_the_task_run(&self) {
        let attempt = self.attempts.front().expect("an attempt began");
        let cancel = TaskRunCancel {
            task_run_id: attempt.claimed.task_run_id,
            retention_class_id: None,
            scope: CancelScope::StopIfRunning,
            command_id: mint_workflow_id().expect("a command id"),
            operator_reason: "a parity test".to_owned(),
            issuer: CommandIssuer::Operator,
        };
        let answer = cancel_task_run(&self.h.pool, StatementLog::Off, &cancel, None).await;
        assert!(
            matches!(
                answer,
                Ok(CancelTaskRunOutcome::TaskRunIsStepOfWorkflowRun { .. })
            ),
            "{answer:?}"
        );
    }

    async fn child(&self) -> Uuid {
        let children = "SELECT id FROM perennial.perennial_workflow_runs \
                        WHERE parent_workflow_run_id = $1";
        let client = self.h.db.client();
        let child = client.query_one(children, &[&self.id]).await;
        child.expect("the step has one child run").get(0)
    }

    /// From here the server refuses each new task run for a cause that stays. The next
    /// wake-up starts the step, and is the one at the crash limit.
    async fn wake_up_with_a_refused_start(&self) {
        let client = self.h.db.client();
        let refusal = "CREATE FUNCTION public.test_refuse_the_start() RETURNS trigger \
                       LANGUAGE plpgsql AS $$ BEGIN \
                           RAISE EXCEPTION 'a test refuses the start' USING ERRCODE = '23514'; \
                       END $$; \
                       CREATE TRIGGER test_refuse_the_start \
                           BEFORE INSERT ON perennial.perennial_task_runs \
                           FOR EACH ROW EXECUTE FUNCTION public.test_refuse_the_start()";
        client.batch_execute(refusal).await.expect("the refusal");
        let begun = self.h.begin_next_wake_up_of(self.form.workflow()).await;
        let error = self.wake_up(&begun).await.expect_err("the server refuses");
        let pools = open_pools_with_held_pump_for_test_url(self.h.db.url());
        let failed = FailedWakeUp {
            pool: &self.h.pool,
            log: StatementLog::Off,
            begun: &begun,
            crash_limit: 1,
            notice_pump: &pools,
        };
        let end = Box::pin(end_failed_wake_up(&failed, &error)).await;
        assert_eq!(end, FailedWakeUpEnd::Settled, "{error}");
    }

    async fn repair_the_start_and_unblock(&self) {
        let client = self.h.db.client();
        let repair = "DROP TRIGGER test_refuse_the_start ON perennial.perennial_task_runs";
        client.batch_execute(repair).await.expect("the repair");
        let current = "SELECT quarantine_event_seq FROM perennial.perennial_workflow_runs \
                       WHERE id = $1";
        let current = client.query_one(current, &[&self.id]).await;
        let event_seq: i64 = current.expect("the quarantine of the run").get(0);
        let quarantine = QuarantineId::from_event_seq(event_seq);
        let unblock = WorkflowRunCommandAction::Unblock { quarantine };
        self.h.command_applies(self.id, unblock).await;
    }
}

// ---------------------------------------------------------------------------
// What a run leaves
// ---------------------------------------------------------------------------

/// The rows that a run of a case left, each as an object of its columns. A code is the
/// stored code of its column.
#[derive(Debug)]
struct Facts {
    /// The one row of the run, with the code of its error.
    run: Vec<Value>,
    /// The state changes of the run in their order, and then its other events by kind,
    /// code and step: the events of one transaction have no order of their own.
    events: Vec<Value>,
    steps: Vec<Value>,
    signals: Vec<Value>,
    /// The task runs of the steps, and the hook runs of the steps and of the run.
    task_runs: Vec<Value>,
    child_runs: Vec<Value>,
    /// Each channel and subject once: the count of the wake-ups is no fact of the run.
    notices: Vec<Value>,
}

const RUN: &str = "\
    SELECT r.state, r.pause_reason, r.quarantine_reason, \
           jsonb_path_query_first( \
               convert_from(r.quarantine_detail, 'UTF8')::jsonb, '$.**.deploy_code' \
           ) AS deploy_code, \
           r.intended_end, r.ending_cause, r.ending_task_policy, r.open_steps, r.failed_steps, \
           r.next_ended_rank, r.state_change_seq, \
           CASE WHEN r.state = 7 THEN encode(r.result_or_error, 'escape') END AS result, \
           (SELECT count(*) FROM perennial.perennial_workflow_run_inbox i \
            WHERE i.workflow_run_id = r.id) AS inbox_items, \
           (SELECT count(*) FROM perennial.perennial_workflow_run_open_waits w \
            WHERE w.workflow_run_id = r.id) AS open_waits, \
           (SELECT count(*) FROM perennial.perennial_wake_up_queue q \
            WHERE q.workflow_run_id = r.id) AS wake_up_entries \
    FROM perennial.perennial_workflow_runs r \
    WHERE r.id = $1";

const EVENTS: &str = "\
    SELECT e.kind, e.code, e.step_seq AS step \
    FROM perennial.perennial_workflow_run_events e \
    WHERE e.workflow_run_id = $1 \
    ORDER BY e.kind <> 1, CASE WHEN e.kind = 1 THEN e.seq END, e.kind, e.code, e.step_seq";

const STEPS: &str = concat!(
    "SELECT s.step_seq AS step, s.kind, s.state, s.ended_rank, \
           s.task_run_id IS NOT NULL AS has_task_run, \
           s.child_workflow_run_id IS NOT NULL AS has_child_run, \
           s.started_at IS NOT NULL AS started, s.due_at IS NOT NULL AS has_due_time, \
           o.outcome_kind, c.code AS error_code, o.signal_seq IS NOT NULL AS took_a_signal \
    FROM perennial.perennial_workflow_run_steps s \
    LEFT JOIN ",
    step_values!(),
    " o ON o.workflow_run_id = s.workflow_run_id AND o.step_seq = s.step_seq \
     AND o.retention_class_id = s.retention_class_id \
    LEFT JOIN perennial.perennial_error_codes c ON c.error_code_id = o.error_code_id \
    WHERE s.workflow_run_id = $1 \
    ORDER BY s.step_seq"
);

const SIGNALS: &str = "\
    SELECT g.accept_answer, g.consumed_by_step_seq AS taken_by \
    FROM perennial.perennial_workflow_run_signals g \
    WHERE g.workflow_run_id = $1 \
    ORDER BY g.signal_seq";

const TASK_RUNS: &str = "\
    SELECT n.name AS task, t.origin, t.step_seq AS step, t.hook_index, t.priority, \
           t.max_attempts, t.deadline_scope, q.state AS entry_state, q.attempt, q.stop_cause, \
           e.outcome, e.ended_by, c.code AS error_code, e.final_attempt, \
           k.holders AS holders_of_its_limit, k.waiters AS waiters_of_its_limit \
    FROM perennial.perennial_task_runs t \
    JOIN perennial.perennial_task_names n ON n.task_name_id = t.task_name_id \
    LEFT JOIN perennial.perennial_attempt_queue q ON q.task_run_id = t.id \
    LEFT JOIN perennial.perennial_task_run_ends e \
      ON e.task_run_id = t.id AND e.retention_class_id = t.retention_class_id \
    LEFT JOIN perennial.perennial_error_codes c ON c.error_code_id = e.error_code_id \
    LEFT JOIN perennial.perennial_run_limit_keys k \
      ON k.run_limit_id = t.run_limit_id AND k.key_digest = t.limit_key_digest \
    WHERE t.workflow_run_id = $1 \
    ORDER BY t.origin, t.step_seq, t.hook_index";

const CHILD_RUNS: &str = "\
    SELECT w.name AS workflow, c.state, c.origin, c.parent_step_seq AS step, c.depth, \
           c.ending_cause, c.ending_task_policy, c.quarantine_reason, \
           c.deadline IS NOT NULL AS has_deadline, \
           c.root_workflow_run_id = c.parent_workflow_run_id AS parent_is_root \
    FROM perennial.perennial_workflow_runs c \
    JOIN perennial.perennial_workflow_versions v ON v.workflow_version_id = c.workflow_version_id \
    JOIN perennial.perennial_workflows w ON w.workflow_id = v.workflow_id \
    WHERE c.parent_workflow_run_id = $1 \
    ORDER BY c.parent_step_seq";

/// No reader uses the payload of a notice on a claim route, so the subject of such a
/// notice is not read.
const NOTICES: &str = "\
    SELECT DISTINCT \
           CASE WHEN route.kind = 1 THEN 'the route of a task run' \
                WHEN route.workflow_version_id = run.workflow_version_id \
                    THEN 'the route of the run' \
                WHEN route.kind = 2 THEN 'the route of another run' \
                ELSE n.channel END AS channel, \
           CASE WHEN route.kind IS NOT NULL THEN NULL \
                WHEN t.id IS NOT NULL \
                    THEN format('task run of step %s, origin %s, cause %s', \
                                t.step_seq, t.origin, split_part(n.payload, ' ', 3)) \
                WHEN w.id = run.id THEN 'the run' \
                WHEN w.id IS NOT NULL THEN format('child run of step %s', w.parent_step_seq) \
                ELSE n.payload END AS subject \
    FROM public.owed_notices n \
    JOIN perennial.perennial_workflow_runs run ON run.id = $1 \
    LEFT JOIN perennial.perennial_claim_routes route \
      ON n.channel = 'perennial_route_' || route.route_id \
    LEFT JOIN perennial.perennial_task_runs t ON t.id::text = split_part(n.payload, ' ', 1) \
    LEFT JOIN perennial.perennial_workflow_runs w ON w.id::text = n.payload \
    ORDER BY 1, 2";

/// Keeps a copy of each notice that is owed from now on: the notice pump deletes the ones
/// that it sends.
const KEEP_THE_NOTICES: &str = "\
    CREATE TABLE public.owed_notices (channel text NOT NULL, payload text NOT NULL); \
    CREATE FUNCTION public.keep_the_notice() RETURNS trigger LANGUAGE plpgsql AS $$ \
    BEGIN \
        INSERT INTO public.owed_notices VALUES (NEW.channel, NEW.payload); \
        RETURN NEW; \
    END $$; \
    CREATE TRIGGER keep_the_notice AFTER INSERT ON perennial.perennial_notice_outbox \
        FOR EACH ROW EXECUTE FUNCTION public.keep_the_notice()";

async fn rows(client: &Client, facts: &str, run: Uuid) -> Vec<Value> {
    let query = format!("SELECT row_to_json(fact) FROM ({facts}) fact");
    let rows = client.query(&query, &[&run]).await;
    let rows = rows.unwrap_or_else(|error| panic!("read the facts: {error}\n{query}"));
    rows.iter().map(|row| row.get(0)).collect()
}

/// Runs `case` in `form` on a database of its own, and reads what its run left.
async fn facts_of(case: Case, form: Form) -> Facts {
    let h = Box::pin(harness(case)).await;
    match case.before {
        Before::Nothing => {}
        Before::ASameRun => {
            let other = CaseRun::start(&h, case, form).await;
            Box::pin(other.run_the_due_wake_ups()).await;
        }
    }
    let client = h.db.connect().await;
    let kept = client.batch_execute(KEEP_THE_NOTICES).await;
    kept.expect("keep a copy of the notices");
    let mut run = CaseRun::start(&h, case, form).await;
    for event in case.events {
        Box::pin(run.happens(*event)).await;
    }
    let id = run.id;
    let detail = h.read_run(id, None).await;
    let mut facts = Facts {
        run: rows(&client, RUN, id).await,
        events: rows(&client, EVENTS, id).await,
        steps: rows(&client, STEPS, id).await,
        signals: rows(&client, SIGNALS, id).await,
        task_runs: rows(&client, TASK_RUNS, id).await,
        child_runs: rows(&client, CHILD_RUNS, id).await,
        notices: rows(&client, NOTICES, id).await,
    };
    facts.run[0]["error"] = json!(detail.failure.map(|failure| failure.code));
    h.teardown().await;
    facts
}

// ---------------------------------------------------------------------------
// The differences that are meant
// ---------------------------------------------------------------------------

/// A difference between the two forms that is meant.
#[derive(Debug, Clone, Copy)]
enum Difference {
    TimeOfASignalWait,
    KindOfASignalWait,
    OutcomeOfASleep,
    StartOfARefusedStep,
    CauseOfADirectEnd,
    ResultWithNoOutput,
    ErrorOfARunWhoseStepFailed,
    RunningStepsOfAFailure,
}

/// Every difference that is meant, with its reason.
const MEANT_TO_DIFFER: [(Difference, &str); 8] = [
    (
        Difference::TimeOfASignalWait,
        "The code of a durable function reads that the time of its wait passed; a node has no \
         code that reads it, so it fails with SIGNAL_WAIT_TIMED_OUT.",
    ),
    (
        Difference::KindOfASignalWait,
        "A graph waits for a signal with a node of its own kind, a durable function with its \
         wait for the first of its members.",
    ),
    (
        Difference::OutcomeOfASleep,
        "A sleep has no value that a node or a call can read: a graph stores null as its \
         outcome, and a durable function stores no outcome.",
    ),
    (
        Difference::StartOfARefusedStep,
        "A call of a durable function starts and is refused at once; a node that is refused \
         never started.",
    ),
    (
        Difference::CauseOfADirectEnd,
        "A graph whose steps have all ended writes that it ended, a durable function that it \
         returned; the feed event of the end names the return for both.",
    ),
    (
        Difference::ResultWithNoOutput,
        "A graph with no output node stores no result; a durable function always returns a \
         value, here null.",
    ),
    (
        Difference::ErrorOfARunWhoseStepFailed,
        "A graph fails by its end rule (END_JOIN_NOT_MET), a durable function with the error \
         that its code returns.",
    ),
    (
        Difference::RunningStepsOfAFailure,
        "Nobody asked for the stop of a graph that fails by its end rule, so its running \
         attempts finish; the code of a durable function returned, and nothing can read its \
         open steps any more, so they are stopped. The two forms then end a running step in \
         different ways, so no case here has one: `run_end_rules` has it for a graph, and \
         `durable::run_end_tests` for a durable function.",
    ),
];

// The stored codes that the differences name.
const QUEUED_TASK: i16 = WorkflowStepKind::QueuedTask as i16;
const CHILD_RUN: i16 = WorkflowStepKind::ChildWorkflow as i16;
const SLEEP: i16 = WorkflowStepKind::Sleep as i16;
const SIGNAL_WAIT: i16 = WorkflowStepKind::SignalWait as i16;
const WAIT_FOR_FIRST: i16 = WorkflowStepKind::WaitForFirst as i16;
const STEP_SUCCEEDED: i16 = WorkflowStepState::Succeeded as i16;
const STEP_FAILED: i16 = WorkflowStepState::Failed as i16;
const STATE_CHANGE: i16 = WorkflowEventKind::StateChange.to_db_code();
const STEP_CHANGE: i16 = WorkflowEventKind::NonTaskStepChange.to_db_code();
const RUN_ENDED: i16 = WorkflowStateChangeCause::Ended.to_db_code();
const RUN_RETURNED: i16 = WorkflowStateChangeCause::EndingByReturn.to_db_code();
const RUN_COMPLETED: i16 = WorkflowRunState::Completed.to_db_code();
const RUN_FAILED: i16 = WorkflowRunState::Failed.to_db_code();
const RUNNING_STEPS_FINISH: i16 = EndingTaskPolicy::WaitingOrClaimedOnly.to_db_code();
const RUNNING_STEPS_STOP: i16 = EndingTaskPolicy::IncludeRunning.to_db_code();
/// The outcome kind of a step that has a value.
const HAS_A_VALUE: i16 = 1;

impl Difference {
    /// The facts `graph` of a graph run as a durable function leaves them, where the two
    /// differ by this difference and by nothing else. Pure.
    fn removed_from(self, mut graph: Facts) -> Facts {
        match self {
            Self::TimeOfASignalWait => graph = with_waits_ended_by_their_time(graph),
            Self::KindOfASignalWait => {
                let waits = |step: &&mut Value| step["kind"] == SIGNAL_WAIT;
                for step in graph.steps.iter_mut().filter(waits) {
                    step["kind"] = json!(WAIT_FOR_FIRST);
                }
            }
            Self::OutcomeOfASleep => {
                for step in graph.steps.iter_mut().filter(|step| step["kind"] == SLEEP) {
                    step["outcome_kind"] = Value::Null;
                }
            }
            Self::StartOfARefusedStep => {
                for step in graph.steps.iter_mut().filter(|step| was_refused(step)) {
                    step["started"] = json!(true);
                }
            }
            Self::CauseOfADirectEnd => {
                let ended_directly = graph.run[0]["ending_cause"].is_null();
                let ends = graph.events.iter_mut().filter(|event| {
                    ended_directly && event["kind"] == STATE_CHANGE && event["code"] == RUN_ENDED
                });
                for end in ends {
                    end["code"] = json!(RUN_RETURNED);
                }
            }
            Self::ResultWithNoOutput => {
                let run = &mut graph.run[0];
                if run["state"] == RUN_COMPLETED && run["result"].is_null() {
                    // The header byte of a plain value, and null.
                    run["result"] = json!("\\000null");
                }
            }
            Self::ErrorOfARunWhoseStepFailed => {
                let run = &mut graph.run[0];
                if run["error"] == "END_JOIN_NOT_MET" {
                    run["error"] = json!("USER_ERR");
                }
            }
            Self::RunningStepsOfAFailure => {
                let run = &mut graph.run[0];
                if run["state"] == RUN_FAILED
                    && run["ending_cause"] == RUN_RETURNED
                    && run["ending_task_policy"] == RUNNING_STEPS_FINISH
                {
                    run["ending_task_policy"] = json!(RUNNING_STEPS_STOP);
                }
            }
        }
        graph
    }
}

/// Whether `step` failed before a run of it was made. Pure.
fn was_refused(step: &Value) -> bool {
    let has_no_run = step["has_task_run"] == false && step["has_child_run"] == false;
    let runs_one = step["kind"] == QUEUED_TASK || step["kind"] == CHILD_RUN;
    runs_one && has_no_run && step["state"] == STEP_FAILED
}

/// `graph` with each signal wait that timed out as a wait that ended by its time: the step,
/// its event and the count of the failed steps. Pure.
fn with_waits_ended_by_their_time(mut graph: Facts) -> Facts {
    let timed_out = |step: &&mut Value| step["error_code"] == "SIGNAL_WAIT_TIMED_OUT";
    for step in graph.steps.iter_mut().filter(timed_out) {
        step["state"] = json!(STEP_SUCCEEDED);
        step["outcome_kind"] = json!(HAS_A_VALUE);
        step["error_code"] = Value::Null;
        for event in &mut graph.events {
            if event["kind"] == STEP_CHANGE
                && event["code"] == STEP_FAILED
                && event["step"] == step["step"]
            {
                event["code"] = json!(STEP_SUCCEEDED);
            }
        }
        let failed_steps = graph.run[0]["failed_steps"].as_i64().expect("a count");
        graph.run[0]["failed_steps"] = json!(failed_steps - 1);
    }
    graph
}

/// One text for each kind of fact in which the two forms differ. Pure.
fn differences(graph: &Facts, durable: &Facts) -> Vec<String> {
    [
        ("the run", &graph.run, &durable.run),
        ("its events", &graph.events, &durable.events),
        ("its steps", &graph.steps, &durable.steps),
        ("its signals", &graph.signals, &durable.signals),
        ("its task runs", &graph.task_runs, &durable.task_runs),
        ("its child runs", &graph.child_runs, &durable.child_runs),
        ("the notices", &graph.notices, &durable.notices),
    ]
    .into_iter()
    .filter(|(_what, graph, durable)| graph != durable)
    .map(|(what, graph, durable)| {
        let (graph, durable) = (Value::from(graph.clone()), Value::from(durable.clone()));
        format!("{what}\n  graph:            {graph}\n  durable function: {durable}")
    })
    .collect()
}

async fn both_forms_leave_the_same(case: Case) {
    let graph = Box::pin(facts_of(case, Form::Graph)).await;
    let durable = Box::pin(facts_of(case, Form::DurableFunction)).await;
    let graph = MEANT_TO_DIFFER
        .iter()
        .fold(graph, |graph, (difference, _reason)| {
            difference.removed_from(graph)
        });
    let differences = differences(&graph, &durable);
    assert!(
        differences.is_empty(),
        "the two forms differ after {:?}:\n{}",
        case.events,
        differences.join("\n")
    );
}

// ---------------------------------------------------------------------------
// The cases
// ---------------------------------------------------------------------------

/// One test for each case.
macro_rules! cases {
    ($($name:ident => $case:expr;)+) => {
        $(
            #[tokio::test]
            async fn $name() {
                Box::pin(both_forms_leave_the_same($case)).await;
            }
        )+
    };
}

// The end of a task step, by each cause.
cases! {
    a_task_that_completes_gives_its_value =>
        Case::of(PLAIN, &[WakeUps, Begin, COMPLETED, WakeUps]).that_needs_the_value();
    a_task_that_fails_with_a_declared_error =>
        Case::of(PLAIN, &[WakeUps, Begin, FAILED, WakeUps]);
    a_task_that_fails_ends_a_run_that_needs_its_value =>
        Case::of(PLAIN, &[WakeUps, Begin, FAILED, WakeUps]).that_needs_the_value();
    a_task_that_waits_for_its_retry =>
        Case::of(
            Step::Task(TaskStep::of(RETRIED_TASK)),
            &[WakeUps, Begin, End(FailsAndRetries("TEMP_ERR")), WakeUps],
        );
    a_task_that_fails_after_its_retries =>
        Case::of(
            Step::Task(TaskStep::of(RETRIED_TASK)),
            &[
                WakeUps, Begin, End(FailsAndRetries("TEMP_ERR")), Later(2),
                Begin, End(Fails("TEMP_ERR")), WakeUps,
            ],
        );
    a_task_that_times_out =>
        Case::of(PLAIN, &[WakeUps, Begin, End(Fails("TASK_TIMEOUT")), WakeUps]);
    a_task_run_that_an_operator_cannot_cancel_alone =>
        Case::of(PLAIN, &[WakeUps, Begin, CancelOfTheTaskRun, COMPLETED, WakeUps]);
    a_task_that_is_lost_with_its_worker =>
        Case::of(PLAIN, &[WakeUps, Begin, WorkerDies, WakeUps]);
    a_task_whose_deadline_passes_before_it_begins =>
        Case::of(
            Step::Task(TaskStep::of(TASK).that_begins_within_a_minute()),
            &[WakeUps, Later(PAST_A_MINUTE), DeadlinePass, WakeUps],
        );
}

// The start of a step that the registry, its limit or the server keeps back.
cases! {
    a_task_on_a_queue_that_is_not_registered =>
        Case::of(Step::Task(TaskStep::on(UNKNOWN_QUEUE)), &[WakeUps]);
    a_task_on_a_queue_that_no_worker_serves =>
        Case::of(Step::Task(TaskStep::on(UNSERVED_QUEUE)), &[WakeUps]);
    a_database_step_task_in_a_queued_step =>
        Case::of(Step::Task(TaskStep::of(DATABASE_TASK)), &[WakeUps]);
    a_step_that_waits_for_its_limit_place =>
        Case::of(Step::Task(TaskStep::of(WAITING_TASK)), &[WakeUps]).after_a_same_run();
    a_stop_of_a_step_that_waits_for_its_limit_place =>
        Case::of(Step::Task(TaskStep::of(WAITING_TASK)), &[WakeUps, STOP, WakeUps])
            .after_a_same_run();
    a_step_that_a_full_limit_refuses =>
        Case::of(Step::Task(TaskStep::of(REFUSED_TASK)), &[WakeUps]).after_a_same_run();
    a_refused_statement_at_the_crash_limit =>
        Case::of(PLAIN, &[RefusedStart]);
    a_step_starts_after_the_repair_of_a_refused_statement =>
        Case::of(PLAIN, &[RefusedStart, RepairedStart, WakeUps]);
}

// The end of a child run.
cases! {
    a_child_that_completes_gives_its_value =>
        Case::of(Step::Child(ChildStep::of(ChildCode::Returns)), &[WakeUps])
            .that_needs_the_value();
    a_child_that_fails =>
        Case::of(Step::Child(ChildStep::of(ChildCode::FailsWithAnError)), &[WakeUps]);
    a_child_that_an_operator_cancels =>
        Case::of(SLEEPING_CHILD, &[WakeUps, STOP_OF_THE_CHILD, WakeUps]);
    a_child_whose_deadline_passes =>
        Case::of(SLEEPING_CHILD, &[WakeUps, Later(PAST_A_MINUTE), WakeUps]);
    a_child_that_is_quarantined =>
        Case::of(Step::Child(ChildStep::of(ChildCode::Raises)), &[WakeUps]);
    a_child_that_ends_with_its_parent =>
        Case::of(SLEEPING_CHILD, &[WakeUps, STOP, WakeUps]);
    a_child_that_goes_on_after_its_parent =>
        Case::of(
            Step::Child(ChildStep::of(ChildCode::Sleeps).that_goes_on_after_its_parent()),
            &[WakeUps, STOP, WakeUps, Later(PAST_A_MINUTE), WakeUps],
        );
    a_child_that_is_paused_with_its_parent =>
        Case::of(SLEEPING_CHILD, &[WakeUps, PAUSE, WakeUps]);
}

// The waits.
cases! {
    a_sleep_that_ends =>
        Case::of(Step::Sleep, &[WakeUps, Later(PAST_A_MINUTE), WakeUps]);
    a_sleep_that_is_due_while_the_run_is_paused =>
        Case::of(Step::Sleep, &[WakeUps, PAUSE, WakeUps, Later(PAST_A_MINUTE), WakeUps]);
    a_run_that_resumes_after_its_sleep_ended =>
        Case::of(
            Step::Sleep,
            &[WakeUps, PAUSE, WakeUps, Later(PAST_A_MINUTE), WakeUps, RESUME, WakeUps],
        );
    a_signal_that_comes_before_its_wait =>
        Case::of(Step::SignalWait, &[Signal, WakeUps]);
    a_signal_that_comes_after_its_wait =>
        Case::of(Step::SignalWait, &[WakeUps, Signal, WakeUps]);
    a_signal_that_comes_twice =>
        Case::of(Step::SignalWait, &[WakeUps, Signal, Signal, WakeUps]);
    a_signal_that_comes_while_the_run_is_paused =>
        Case::of(Step::SignalWait, &[WakeUps, PAUSE, WakeUps, Signal, WakeUps]);
    a_signal_wait_whose_time_passes =>
        Case::of(Step::SignalWait, &[WakeUps, Later(PAST_A_MINUTE), WakeUps]);
    a_signal_wait_whose_time_passes_while_the_run_is_paused =>
        Case::of(Step::SignalWait, &[WakeUps, PAUSE, WakeUps, Later(PAST_A_MINUTE), WakeUps]);
    a_stop_of_a_sleep =>
        Case::of(Step::Sleep, &[WakeUps, STOP, WakeUps]);
    a_stop_of_a_signal_wait =>
        Case::of(Step::SignalWait, &[WakeUps, STOP, WakeUps]);
}

// A command and a deadline of the run, while its task step waits, is claimed, and runs.
cases! {
    a_stop_before_the_first_wake_up =>
        Case::of(PLAIN, &[STOP, WakeUps]);
    a_stop_while_the_step_waits =>
        Case::of(PLAIN, &[WakeUps, STOP, WakeUps]);
    a_cancel_that_lets_steps_finish_while_the_step_waits =>
        Case::of(PLAIN, &[WakeUps, LET_FINISH, WakeUps]);
    a_stop_while_the_step_is_claimed =>
        Case::of(PLAIN, &[WakeUps, Claim, STOP, WakeUps]);
    a_cancel_that_lets_steps_finish_while_the_step_is_claimed =>
        Case::of(PLAIN, &[WakeUps, Claim, LET_FINISH, WakeUps]);
    a_stop_asks_the_running_step_to_stop =>
        Case::of(PLAIN, &[WakeUps, Begin, STOP, WakeUps]);
    a_stop_of_a_running_step_that_ends =>
        Case::of(PLAIN, &[WakeUps, Begin, STOP, WakeUps, COMPLETED, WakeUps]);
    a_cancel_that_lets_the_running_step_go_on =>
        Case::of(PLAIN, &[WakeUps, Begin, LET_FINISH, WakeUps]);
    a_cancel_that_lets_the_running_step_finish =>
        Case::of(PLAIN, &[WakeUps, Begin, LET_FINISH, WakeUps, COMPLETED, WakeUps]);
    a_stop_after_a_cancel_that_lets_the_running_step_finish =>
        Case::of(PLAIN, &[WakeUps, Begin, LET_FINISH, WakeUps, STOP, WakeUps]);
    a_stop_of_a_paused_run =>
        Case::of(PLAIN, &[WakeUps, PAUSE, WakeUps, STOP, WakeUps]);
    a_fail_while_the_step_waits =>
        Case::of(PLAIN, &[WakeUps, FAIL, WakeUps]);
    a_run_whose_deadline_passes_while_the_step_waits =>
        Case::of(PLAIN, &[WakeUps, Later(PAST_A_MINUTE), WakeUps]).with_a_run_deadline();
    a_run_that_fails_while_another_step_waits =>
        Case::of(
            Step::TaskBesideAnother(TaskStep::of(TASK)),
            &[WakeUps, Begin, FAILED, WakeUps],
        )
        .that_needs_the_value();
    a_run_that_is_paused_before_its_first_wake_up =>
        Case::of(PLAIN, &[PAUSE, WakeUps, RESUME, WakeUps]);
    a_pause_parks_the_waiting_step =>
        Case::of(PLAIN, &[WakeUps, PAUSE, WakeUps]);
    a_resume_gives_the_waiting_step_back =>
        Case::of(PLAIN, &[WakeUps, PAUSE, WakeUps, RESUME, WakeUps]);
    a_step_that_ends_while_the_run_is_paused =>
        Case::of(PLAIN, &[WakeUps, Begin, PAUSE, WakeUps, COMPLETED, WakeUps]);
}

// The end hooks of the step and of the run, for each end.
cases! {
    the_hook_of_a_step_that_completes =>
        Case::of(HOOKED, &[WakeUps, Begin, COMPLETED, WakeUps]);
    the_hook_of_a_step_that_fails =>
        Case::of(HOOKED, &[WakeUps, Begin, FAILED, WakeUps]);
    the_hook_of_a_step_that_ends_with_its_run =>
        Case::of(HOOKED, &[WakeUps, STOP, WakeUps]);
    the_hook_of_a_step_whose_deadline_passes =>
        Case::of(
            Step::Task(TaskStep::of(TASK).that_begins_within_a_minute().with_a_hook()),
            &[WakeUps, Later(PAST_A_MINUTE), DeadlinePass, WakeUps],
        );
    the_hook_of_a_step_that_a_full_limit_refuses =>
        Case::of(Step::Task(TaskStep::of(REFUSED_TASK).with_a_hook()), &[WakeUps])
            .after_a_same_run();
    the_hook_of_a_step_whose_child_fails =>
        Case::of(
            Step::Child(ChildStep::of(ChildCode::FailsWithAnError).with_a_hook()),
            &[WakeUps],
        );
    the_hook_of_a_step_whose_child_goes_on =>
        Case::of(
            Step::Child(
                ChildStep::of(ChildCode::Sleeps).that_goes_on_after_its_parent().with_a_hook(),
            ),
            &[WakeUps, STOP, WakeUps],
        );
    the_hook_of_a_run_that_completes =>
        Case::of(PLAIN, &[WakeUps, Begin, COMPLETED, WakeUps]).with_a_run_hook();
    the_hook_of_a_run_that_fails =>
        Case::of(PLAIN, &[WakeUps, Begin, FAILED, WakeUps])
            .that_needs_the_value()
            .with_a_run_hook();
    the_hook_of_a_run_that_is_cancelled =>
        Case::of(PLAIN, &[WakeUps, STOP, WakeUps]).with_a_run_hook();
    the_hook_of_a_run_whose_deadline_passes =>
        Case::of(PLAIN, &[WakeUps, Later(PAST_A_MINUTE), WakeUps])
            .with_a_run_deadline()
            .with_a_run_hook();
}
