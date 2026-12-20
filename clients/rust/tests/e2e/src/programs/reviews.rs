//! Scenario CTL-04: fraud review, task cancels on runs that a durable function made.

use std::time::Duration;

use horsies::blocking;
use horsies::{
    Attempt, AttemptStop, BlockingDurableFunction, BlockingDurableFunctionSpec, BlockingTask,
    BlockingTaskSpec, Definitions, DurableFunction, DurableFunctionCall, DurableFunctionSpec,
    DurableRunRef, EndHook, Execution, NoError, OnStopRequest, Queue, RunEndHookInput, RunStop,
    StopCause, StopRequestAnswer, Task, TaskRunRef, TaskSpec, Worker, WorkflowContext,
};
use serde::{Deserialize, Serialize};

use crate::ledger::{self, GateAnswer, StoppableGateAnswer};
use crate::programs::common::{
    BODY_TIMEOUT, GATED_BODY_TIMEOUT, WORKFLOW_DEADLINE, apply, apply_blocking, mixed_worker,
    start_only, start_only_blocking,
};
use crate::selection::Mode;

pub const KILL_GRACE: Duration = Duration::from_secs(2);
pub const LEFT_GRACE: Duration = Duration::from_secs(1);
pub const ARCHIVE_QUEUE_NAME: &str = "ctl04_archive";
pub const ARCHIVE_QUEUE: Queue = Queue::new(ARCHIVE_QUEUE_NAME, 50);
pub const ISOLATED_PROCESSES: u32 = 8;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Label {
    pub label: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Done {
    pub stage: String,
    pub label: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Reviewed {
    pub label: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Archived {
    pub label: String,
}

pub type ArchiveInput = RunEndHookInput<Label, Reviewed, NoError>;

pub fn gate_name(stage: &str, label: &str) -> String {
    format!("{stage}:{label}")
}

pub fn stop_cause_text(cause: StopCause) -> &'static str {
    match cause {
        StopCause::TaskRunCancel => "TASK_RUN_CANCEL",
        StopCause::TaskRunCancelByRun => "TASK_RUN_CANCEL_BY_RUN",
        StopCause::WorkflowRunEnding => "WORKFLOW_RUN_ENDING",
        StopCause::StoppedByWorkflowCode => "STOPPED_BY_WORKFLOW_CODE",
        StopCause::TimeoutPassed => "TIMEOUT_PASSED",
        StopCause::WakeUpTimeLimit => "WAKE_UP_TIME_LIMIT",
        StopCause::WorkerDraining => "WORKER_DRAINING",
        StopCause::ClaimLost => "CLAIM_LOST",
    }
}

fn stopped(attempt: &Attempt) -> bool {
    matches!(attempt.stop_request(), StopRequestAnswer::StopRequested(_))
}

fn stopped_blocking(attempt: &blocking::Attempt) -> bool {
    matches!(attempt.stop_request(), StopRequestAnswer::StopRequested(_))
}

macro_rules! include_holds_async {
    (yes) => {
        pub struct HoldKilled;

        impl Task for HoldKilled {
            const NAME: &'static str = "ctl04_hold_killed";
            type Input = Label;
            type Output = Done;
            type Error = NoError;

            fn spec() -> TaskSpec<Self> {
                TaskSpec::new(Execution::Isolated, GATED_BODY_TIMEOUT)
                    .cancel_grace(KILL_GRACE)
                    .on_stop_request(OnStopRequest::KillAfterGrace)
            }

            async fn run(
                attempt: Attempt,
                value: Label,
            ) -> Result<Done, AttemptStop<NoError>> {
                start_only("hold_killed", &value.label, &attempt).await;
                let gate = gate_name("hold_killed", &value.label);
                match ledger::wait_gate(&gate).await {
                    Ok(GateAnswer::Open) => {}
                    Ok(GateAnswer::TimedOut(closed)) => {
                        panic!(
                            "hold_killed {}: the gate {} was never opened",
                            value.label, closed.gate
                        )
                    }
                    Err(error) => panic!("hold_killed {}: the gate: {error}", value.label),
                }
                apply("hold_killed", &value.label, &attempt).await;
                Ok(Done {
                    stage: "hold_killed".to_owned(),
                    label: value.label,
                })
            }
        }

        pub struct HoldLeft;

        impl Task for HoldLeft {
            const NAME: &'static str = "ctl04_hold_left";
            type Input = Label;
            type Output = Done;
            type Error = NoError;

            fn spec() -> TaskSpec<Self> {
                TaskSpec::new(Execution::Isolated, GATED_BODY_TIMEOUT)
                    .cancel_grace(LEFT_GRACE)
                    .on_stop_request(OnStopRequest::LeaveToBody)
            }

            async fn run(
                attempt: Attempt,
                value: Label,
            ) -> Result<Done, AttemptStop<NoError>> {
                start_only("hold_left", &value.label, &attempt).await;
                let gate = gate_name("hold_left", &value.label);
                match ledger::wait_gate(&gate).await {
                    Ok(GateAnswer::Open) => {}
                    Ok(GateAnswer::TimedOut(closed)) => {
                        panic!(
                            "hold_left {}: the gate {} was never opened",
                            value.label, closed.gate
                        )
                    }
                    Err(error) => panic!("hold_left {}: the gate: {error}", value.label),
                }
                apply("hold_left", &value.label, &attempt).await;
                Ok(Done {
                    stage: "hold_left".to_owned(),
                    label: value.label,
                })
            }
        }
    };
    (no) => {};
}

macro_rules! defs_holds_async {
    (yes, $definitions:expr) => {
        $definitions.task::<HoldKilled>().task::<HoldLeft>()
    };
    (no, $definitions:expr) => {
        $definitions
    };
}

macro_rules! send_holds_async {
    (yes, $ctx:expr, $value:expr) => {{
        match $ctx
            .send(HoldKilled::call(Label {
                label: $value.label.clone(),
            }))
            .await
        {
            Ok(_) => {}
            Err(failure) => return Err(failure.into()),
        }
        match $ctx
            .send(HoldLeft::call(Label {
                label: $value.label.clone(),
            }))
            .await
        {
            Ok(_) => {}
            Err(failure) => return Err(failure.into()),
        }
    }};
    (no, $ctx:expr, $value:expr) => {{}};
}

macro_rules! async_program {
    ($module:ident, $execution:expr, $holds:ident, $notify_stop:expr) => {
        pub mod $module {
            use super::*;

            pub struct Score;

            impl Task for Score {
                const NAME: &'static str = "ctl04_score";
                type Input = Label;
                type Output = Done;
                type Error = NoError;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new($execution, GATED_BODY_TIMEOUT)
                }

                async fn run(
                    attempt: Attempt,
                    value: Label,
                ) -> Result<Done, AttemptStop<NoError>> {
                    start_only("score", &value.label, &attempt).await;
                    let gate = gate_name("score", &value.label);
                    match ledger::wait_gate_or_stop(&gate, || stopped(&attempt)).await {
                        Ok(StoppableGateAnswer::Open) => {}
                        Ok(StoppableGateAnswer::Stopped(_)) => {
                            return Ok(Done {
                                stage: "score".to_owned(),
                                label: value.label,
                            })
                        }
                        Ok(StoppableGateAnswer::TimedOut(closed)) => {
                            panic!(
                                "score {}: the gate {} was never opened",
                                value.label, closed.gate
                            )
                        }
                        Err(error) => panic!("score {}: the gate: {error}", value.label),
                    }
                    apply("score", &value.label, &attempt).await;
                    Ok(Done {
                        stage: "score".to_owned(),
                        label: value.label,
                    })
                }
            }

            pub struct NotifyAnalyst;

            impl Task for NotifyAnalyst {
                const NAME: &'static str = "ctl04_notify_analyst";
                type Input = Label;
                type Output = Done;
                type Error = NoError;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new($execution, GATED_BODY_TIMEOUT)
                        .on_stop_request($notify_stop)
                }

                async fn run(
                    attempt: Attempt,
                    value: Label,
                ) -> Result<Done, AttemptStop<NoError>> {
                    start_only("notify", &value.label, &attempt).await;
                    let gate = gate_name("notify", &value.label);
                    match ledger::wait_gate_or_stop(&gate, || stopped(&attempt)).await {
                        Ok(StoppableGateAnswer::Open) => {}
                        Ok(StoppableGateAnswer::Stopped(_)) => {
                            match attempt.stop_request() {
                                StopRequestAnswer::StopRequested(requested) => {
                                    let key = format!(
                                        "{}:{}",
                                        value.label,
                                        stop_cause_text(requested.cause)
                                    );
                                    apply("saw_stop", &key, &attempt).await;
                                    return Err(requested.into());
                                }
                                StopRequestAnswer::NoStopRequest => {
                                    panic!(
                                        "notify {}: stopped with no stop request",
                                        value.label
                                    )
                                }
                            }
                        }
                        Ok(StoppableGateAnswer::TimedOut(closed)) => {
                            panic!(
                                "notify {}: the gate {} was never opened",
                                value.label, closed.gate
                            )
                        }
                        Err(error) => panic!("notify {}: the gate: {error}", value.label),
                    }
                    apply("notify", &value.label, &attempt).await;
                    Ok(Done {
                        stage: "notify".to_owned(),
                        label: value.label,
                    })
                }
            }

            async_effect_task!(
                ArchiveCase,
                name = "ctl04_archive_case",
                input = ArchiveInput,
                output = Archived,
                body = "archive",
                key = |input: &ArchiveInput| input.input.label.clone(),
                result = |input: ArchiveInput| Archived {
                    label: input.input.label,
                },
                gate = None,
                spec = TaskSpec::new($execution, BODY_TIMEOUT).queue(ARCHIVE_QUEUE),
            );

            include_holds_async!($holds);

            pub struct ReviewCase;

            #[horsies::workflow]
            impl DurableFunction for ReviewCase {
                const NAME: &'static str = "ctl04_review_case";
                const VERSION: u16 = 1;
                type Input = Label;
                type Output = Reviewed;
                type Error = NoError;

                fn spec() -> DurableFunctionSpec<Self> {
                    DurableFunctionSpec::new($execution, WORKFLOW_DEADLINE)
                        .end_hook(EndHook::task::<Archived, NoError>(
                            ArchiveCase::definition(),
                            None,
                        ))
                }

                async fn run(
                    ctx: WorkflowContext,
                    value: Label,
                ) -> Result<Reviewed, RunStop<NoError>> {
                    match ctx.send(NotifyAnalyst::call(value.clone())).await {
                        Ok(_) => {}
                        Err(failure) => return Err(failure.into()),
                    }
                    send_holds_async!($holds, ctx, value);
                    match ctx.run_step(Score::call(value.clone())).await {
                        Ok(_) => Ok(Reviewed {
                            label: value.label,
                        }),
                        Err(failure) => Err(failure.into()),
                    }
                }
            }

            pub fn definitions() -> Definitions {
                let definitions = Definitions::new()
                    .task::<Score>()
                    .task::<NotifyAnalyst>()
                    .task::<ArchiveCase>()
                    .durable_function::<ReviewCase>();
                defs_holds_async!($holds, definitions)
            }

            pub fn review_call(input: Label) -> DurableFunctionCall<Label, Reviewed, NoError> {
                ReviewCase::call(input)
            }
        }
    };
}

async_program!(
    isolated,
    Execution::Isolated,
    yes,
    OnStopRequest::LeaveToBody
);
async_program!(
    shared_async,
    Execution::Shared,
    no,
    OnStopRequest::KillAfterGrace
);

pub mod shared_thread {
    use super::*;

    pub struct Score;

    impl BlockingTask for Score {
        const NAME: &'static str = "ctl04_score";
        type Input = Label;
        type Output = Done;
        type Error = NoError;

        fn spec() -> BlockingTaskSpec<Self> {
            BlockingTaskSpec::new(Execution::Shared, GATED_BODY_TIMEOUT)
        }

        fn run(
            attempt: blocking::Attempt,
            value: Label,
        ) -> Result<Done, AttemptStop<NoError>> {
            start_only_blocking("score", &value.label, &attempt);
            let gate = gate_name("score", &value.label);
            match ledger::wait_gate_or_stop_blocking(&gate, || stopped_blocking(&attempt)) {
                Ok(StoppableGateAnswer::Open) => {}
                Ok(StoppableGateAnswer::Stopped(_)) => {
                    return Ok(Done {
                        stage: "score".to_owned(),
                        label: value.label,
                    })
                }
                Ok(StoppableGateAnswer::TimedOut(closed)) => {
                    panic!(
                        "score {}: the gate {} was never opened",
                        value.label, closed.gate
                    )
                }
                Err(error) => panic!("score {}: the gate: {error}", value.label),
            }
            apply_blocking("score", &value.label, &attempt);
            Ok(Done {
                stage: "score".to_owned(),
                label: value.label,
            })
        }
    }

    pub struct NotifyAnalyst;

    impl BlockingTask for NotifyAnalyst {
        const NAME: &'static str = "ctl04_notify_analyst";
        type Input = Label;
        type Output = Done;
        type Error = NoError;

        fn spec() -> BlockingTaskSpec<Self> {
            BlockingTaskSpec::new(Execution::Shared, GATED_BODY_TIMEOUT)
        }

        fn run(
            attempt: blocking::Attempt,
            value: Label,
        ) -> Result<Done, AttemptStop<NoError>> {
            start_only_blocking("notify", &value.label, &attempt);
            let gate = gate_name("notify", &value.label);
            match ledger::wait_gate_or_stop_blocking(&gate, || stopped_blocking(&attempt)) {
                Ok(StoppableGateAnswer::Open) => {}
                Ok(StoppableGateAnswer::Stopped(_)) => match attempt.stop_request() {
                    StopRequestAnswer::StopRequested(requested) => {
                        let key = format!(
                            "{}:{}",
                            value.label,
                            stop_cause_text(requested.cause)
                        );
                        apply_blocking("saw_stop", &key, &attempt);
                        return Err(requested.into());
                    }
                    StopRequestAnswer::NoStopRequest => {
                        panic!("notify {}: stopped with no stop request", value.label)
                    }
                },
                Ok(StoppableGateAnswer::TimedOut(closed)) => {
                    panic!(
                        "notify {}: the gate {} was never opened",
                        value.label, closed.gate
                    )
                }
                Err(error) => panic!("notify {}: the gate: {error}", value.label),
            }
            apply_blocking("notify", &value.label, &attempt);
            Ok(Done {
                stage: "notify".to_owned(),
                label: value.label,
            })
        }
    }

    blocking_effect_task!(
        ArchiveCase,
        name = "ctl04_archive_case",
        input = ArchiveInput,
        output = Archived,
        body = "archive",
        key = |input: &ArchiveInput| input.input.label.clone(),
        result = |input: ArchiveInput| Archived {
            label: input.input.label,
        },
        gate = None,
        spec = BlockingTaskSpec::new(Execution::Shared, BODY_TIMEOUT).queue(ARCHIVE_QUEUE),
    );

    pub struct ReviewCase;

    #[horsies::workflow]
    impl BlockingDurableFunction for ReviewCase {
        const NAME: &'static str = "ctl04_review_case";
        const VERSION: u16 = 1;
        type Input = Label;
        type Output = Reviewed;
        type Error = NoError;

        fn spec() -> BlockingDurableFunctionSpec<Self> {
            BlockingDurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE)
                .end_hook(EndHook::task::<Archived, NoError>(
                    ArchiveCase::definition(),
                    None,
                ))
        }

        fn run(
            ctx: blocking::WorkflowContext,
            value: Label,
        ) -> Result<Reviewed, RunStop<NoError>> {
            match ctx.send(NotifyAnalyst::call(value.clone())) {
                Ok(_) => {}
                Err(failure) => return Err(failure.into()),
            }
            match ctx.run_step(Score::call(value.clone())) {
                Ok(_) => Ok(Reviewed {
                    label: value.label,
                }),
                Err(failure) => Err(failure.into()),
            }
        }
    }

    pub fn definitions() -> Definitions {
        Definitions::new()
            .blocking_task::<Score>()
            .blocking_task::<NotifyAnalyst>()
            .blocking_task::<ArchiveCase>()
            .blocking_durable_function::<ReviewCase>()
    }

    pub fn review_call(input: Label) -> DurableFunctionCall<Label, Reviewed, NoError> {
        ReviewCase::call(input)
    }
}

pub fn definitions(mode: Mode) -> Definitions {
    match mode {
        Mode::Isolated => isolated::definitions(),
        Mode::SharedAsync => shared_async::definitions(),
        Mode::SharedThread => shared_thread::definitions(),
    }
}

pub fn worker(mode: Mode) -> Worker {
    mixed_worker(&format!("ctl04-{}", mode.name()), ISOLATED_PROCESSES)
}

pub fn review_call(mode: Mode, input: Label) -> DurableFunctionCall<Label, Reviewed, NoError> {
    match mode {
        Mode::Isolated => isolated::review_call(input),
        Mode::SharedAsync => shared_async::review_call(input),
        Mode::SharedThread => shared_thread::review_call(input),
    }
}

pub fn score_step(mode: Mode) -> u32 {
    match mode {
        Mode::Isolated => 4,
        Mode::SharedAsync | Mode::SharedThread => 2,
    }
}

pub type ReviewRef = DurableRunRef<Label, Reviewed, NoError>;
pub type TaskRef = TaskRunRef<Label, Done, NoError>;
pub type ArchiveRef = TaskRunRef<ArchiveInput, Archived, NoError>;

pub fn review_ref(id: horsies::WorkflowRunId) -> ReviewRef {
    isolated::ReviewCase::ref_of(id)
}

pub fn score_ref(id: horsies::TaskRunId) -> TaskRef {
    isolated::Score::ref_of(id)
}

pub fn notify_ref(id: horsies::TaskRunId) -> TaskRef {
    isolated::NotifyAnalyst::ref_of(id)
}

pub fn hold_killed_ref(id: horsies::TaskRunId) -> TaskRef {
    isolated::HoldKilled::ref_of(id)
}

pub fn hold_left_ref(id: horsies::TaskRunId) -> TaskRef {
    isolated::HoldLeft::ref_of(id)
}

pub fn archive_ref(id: horsies::TaskRunId) -> ArchiveRef {
    isolated::ArchiveCase::ref_of(id)
}

pub fn score_definition() -> horsies::DefinitionRef<TaskRef> {
    isolated::Score::definition()
}
