//! Scenario CTL-06: a fleet supervisor that commands member runs through recorded calls.

use std::convert::Infallible;
use std::time::Duration;

use perennial::{
    Attempt, AttemptStop, BoundedWaitAnswer, CommandApplied, Definitions, DurableFunction,
    DurableFunctionCall, DurableFunctionSpec, DurableRunRef, EndRequestAnswer, Execution, NoError,
    PerennialError, PublishedReadAnswer, PublishedValue, Retry, RunStop, Signal, StopRequestAnswer,
    Task, TaskRunRef, TaskSpec, Worker, WorkflowContext,
};
use serde::{Deserialize, Serialize};

use crate::ledger::{self, StoppableGateAnswer};
use crate::programs::common::{
    BODY_TIMEOUT, GATED_BODY_TIMEOUT, LOSS_CODES, RETRY_DELAY, WORKFLOW_DEADLINE, apply,
    mixed_worker, start_only, wait_at_gate,
};
use crate::selection::Mode;

pub const SWEEPER_SLEEP: Duration = Duration::from_secs(1);
pub const END_WINDOW: Duration = Duration::from_secs(2);
pub const IDLER_SLEEP: Duration = Duration::from_secs(10 * 60);
pub const WAKE_WINDOW: Duration = Duration::from_secs(10 * 60);
pub const INLINE_GATED_TIMEOUT: Duration = Duration::from_secs(45);
pub const ISOLATED_PROCESSES: u32 = 6;

pub const SWEEPER_STEP: u32 = 1;
pub const LISTENER_STEP: u32 = 2;
pub const IDLER_STEP: u32 = 3;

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
pub struct Supervised {
    pub label: String,
    pub listener_status: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Wake {
    pub note: String,
}

#[derive(Debug, Clone, PartialEq, Eq, PerennialError, Serialize, Deserialize)]
pub enum StatusMissing {
    #[perennial(code = "LISTENER_STATUS_MISSING")]
    StatusMissing { label: String },
}

pub const WAKE: Signal<Wake, Infallible> = Signal::new("ctl06_wake", 2);
pub const STATUS: PublishedValue<String> = PublishedValue::new("ctl06_status");

pub fn gate_name(stage: &str, label: &str) -> String {
    format!("{stage}:{label}")
}

pub fn child_label(parent: &str, role: &str) -> String {
    format!("{parent}:{role}")
}

fn stopped(attempt: &Attempt) -> bool {
    matches!(attempt.stop_request(), StopRequestAnswer::StopRequested(_))
}

fn loss_retry() -> Retry<NoError> {
    Retry::fixed(2, RETRY_DELAY).on_built_in(&LOSS_CODES)
}

macro_rules! define_checkpoint {
    (true, $execution:expr) => {
        pub struct Checkpoint;

        #[perennial::task]
        impl Task for Checkpoint {
            const NAME: &'static str = "ctl06_checkpoint";
            type Input = Label;
            type Output = Done;
            type Error = NoError;

            fn spec() -> TaskSpec<Self> {
                TaskSpec::new(Execution::Shared, INLINE_GATED_TIMEOUT).retry(loss_retry())
            }

            async fn run(attempt: Attempt, value: Label) -> Result<Done, AttemptStop<NoError>> {
                start_only("checkpoint", &value.label, &attempt).await;
                let gate = gate_name("checkpoint", &value.label);
                wait_at_gate("checkpoint", &value.label, &gate).await;
                apply("checkpoint", &value.label, &attempt).await;
                Ok(Done {
                    stage: "checkpoint".to_owned(),
                    label: value.label,
                })
            }
        }
    };
    (false, $execution:expr) => {
        pub struct Checkpoint;

        #[perennial::task]
        impl Task for Checkpoint {
            const NAME: &'static str = "ctl06_checkpoint";
            type Input = Label;
            type Output = Done;
            type Error = NoError;

            fn spec() -> TaskSpec<Self> {
                TaskSpec::new($execution, INLINE_GATED_TIMEOUT).retry(loss_retry())
            }

            async fn run(attempt: Attempt, value: Label) -> Result<Done, AttemptStop<NoError>> {
                start_only("checkpoint", &value.label, &attempt).await;
                let gate = gate_name("checkpoint", &value.label);
                match ledger::wait_gate_or_stop(&gate, || stopped(&attempt)).await {
                    Ok(StoppableGateAnswer::Open) => {}
                    Ok(StoppableGateAnswer::Stopped(_)) => {
                        return Ok(Done {
                            stage: "checkpoint".to_owned(),
                            label: value.label,
                        });
                    }
                    Ok(StoppableGateAnswer::TimedOut(closed)) => {
                        panic!(
                            "checkpoint {}: the gate {} was never opened",
                            value.label, closed.gate
                        )
                    }
                    Err(error) => panic!("checkpoint {}: the gate: {error}", value.label),
                }
                apply("checkpoint", &value.label, &attempt).await;
                Ok(Done {
                    stage: "checkpoint".to_owned(),
                    label: value.label,
                })
            }
        }
    };
}

/// One program. The check of the definitions reads every step call that stands in a body, so a program holds only the
/// call of the checkpoint that it makes: an inline step or a queued step.
macro_rules! fleet_program {
    ($module:ident, $execution:expr, $supervisor_signals:tt, true) => {
        fleet_program!(@program $module, $execution, $supervisor_signals, true, run_inline_step, inline_call);
    };
    ($module:ident, $execution:expr, $supervisor_signals:tt, false) => {
        fleet_program!(@program $module, $execution, $supervisor_signals, false, run_step, step_call);
    };
    (
        @program $module:ident, $execution:expr, $supervisor_signals:tt, $inline_checkpoint:tt,
        $run_checkpoint:ident, $checkpoint_call:ident
    ) => {
        pub mod $module {
            use super::*;

            pub struct Tidy;

            #[perennial::task]
            impl Task for Tidy {
                const NAME: &'static str = "ctl06_tidy";
                type Input = Label;
                type Output = Done;
                type Error = NoError;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new($execution, BODY_TIMEOUT)
                }

                async fn run(attempt: Attempt, value: Label) -> Result<Done, AttemptStop<NoError>> {
                    start_only("tidy", &value.label, &attempt).await;
                    apply("tidy", &value.label, &attempt).await;
                    Ok(Done {
                        stage: "tidy".to_owned(),
                        label: value.label,
                    })
                }
            }

            pub struct Hold;

            #[perennial::task]
            impl Task for Hold {
                const NAME: &'static str = "ctl06_hold";
                type Input = Label;
                type Output = Done;
                type Error = NoError;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new($execution, GATED_BODY_TIMEOUT).retry(loss_retry())
                }

                async fn run(attempt: Attempt, value: Label) -> Result<Done, AttemptStop<NoError>> {
                    start_only("hold", &value.label, &attempt).await;
                    let gate = gate_name("hold", &value.label);
                    match ledger::wait_gate_or_stop(&gate, || stopped(&attempt)).await {
                        Ok(StoppableGateAnswer::Open) => {}
                        Ok(StoppableGateAnswer::Stopped(_)) => {
                            return Ok(Done {
                                stage: "hold".to_owned(),
                                label: value.label,
                            });
                        }
                        Ok(StoppableGateAnswer::TimedOut(closed)) => {
                            panic!(
                                "hold {}: the gate {} was never opened",
                                value.label, closed.gate
                            )
                        }
                        Err(error) => panic!("hold {}: the gate: {error}", value.label),
                    }
                    apply("hold", &value.label, &attempt).await;
                    Ok(Done {
                        stage: "hold".to_owned(),
                        label: value.label,
                    })
                }
            }

            define_checkpoint!($inline_checkpoint, $execution);

            pub struct Sweeper;

            #[perennial::workflow]
            impl DurableFunction for Sweeper {
                const NAME: &'static str = "ctl06_sweeper";
                const VERSION: u16 = 1;
                type Input = Label;
                type Output = Done;
                type Error = NoError;

                fn spec() -> DurableFunctionSpec<Self> {
                    DurableFunctionSpec::new($execution, WORKFLOW_DEADLINE)
                }

                async fn run(ctx: WorkflowContext, value: Label) -> Result<Done, RunStop<NoError>> {
                    ctx.sleep(SWEEPER_SLEEP).await;
                    match ctx.run_step(Tidy::step_call(value)).await {
                        Ok(done) => Ok(done),
                        Err(failure) => Err(failure.into()),
                    }
                }
            }

            pub struct Listener;

            #[perennial::workflow]
            impl DurableFunction for Listener {
                const NAME: &'static str = "ctl06_listener";
                const VERSION: u16 = 1;
                type Input = Label;
                type Output = Done;
                type Error = NoError;

                fn spec() -> DurableFunctionSpec<Self> {
                    DurableFunctionSpec::new($execution, WORKFLOW_DEADLINE)
                        .signal(WAKE)
                        .publish(STATUS)
                }

                async fn run(ctx: WorkflowContext, value: Label) -> Result<Done, RunStop<NoError>> {
                    ctx.publish(STATUS, "waiting".to_owned()).await;
                    match ctx.wait(WAKE.arrival(), WAKE_WINDOW).await {
                        BoundedWaitAnswer::Member(_) => {}
                        BoundedWaitAnswer::TimeReached(_) => {
                            panic!("{}: no Wake within the bound", value.label)
                        }
                    }
                    ctx.publish(STATUS, "woken".to_owned()).await;
                    match ctx.run_step(Hold::step_call(value)).await {
                        Ok(done) => Ok(done),
                        Err(failure) => Err(failure.into()),
                    }
                }
            }

            pub struct Idler;

            #[perennial::workflow]
            impl DurableFunction for Idler {
                const NAME: &'static str = "ctl06_idler";
                const VERSION: u16 = 1;
                type Input = Label;
                type Output = Done;
                type Error = NoError;

                fn spec() -> DurableFunctionSpec<Self> {
                    DurableFunctionSpec::new($execution, WORKFLOW_DEADLINE)
                }

                async fn run(ctx: WorkflowContext, value: Label) -> Result<Done, RunStop<NoError>> {
                    ctx.sleep(IDLER_SLEEP).await;
                    Ok(Done {
                        stage: "idler".to_owned(),
                        label: value.label,
                    })
                }
            }

            pub struct Supervisor;

            #[perennial::workflow]
            impl DurableFunction for Supervisor {
                const NAME: &'static str = "ctl06_supervisor";
                const VERSION: u16 = 1;
                type Input = Label;
                type Output = Supervised;
                type Error = StatusMissing;

                fn spec() -> DurableFunctionSpec<Self> {
                    DurableFunctionSpec::new($execution, WORKFLOW_DEADLINE)
                        .other_target(Sweeper::definition())
                        .other_target(Listener::definition())
                        .other_target(Idler::definition())
                }

                async fn run(
                    ctx: WorkflowContext,
                    value: Label,
                ) -> Result<Supervised, RunStop<StatusMissing>> {
                    let member = |role: &str| Label {
                        label: format!("{}:{role}", value.label),
                    };
                    let sweeper_run = match ctx.start(Sweeper::call(member("sweeper"))).await {
                        Ok(started) => started.run,
                        Err(failure) => return Err(failure.into()),
                    };
                    let listener_run = match ctx.start(Listener::call(member("listener"))).await {
                        Ok(started) => started.run,
                        Err(failure) => return Err(failure.into()),
                    };
                    let idler_run = match ctx.start(Idler::call(member("idler"))).await {
                        Ok(started) => started.run,
                        Err(failure) => return Err(failure.into()),
                    };
                    match ctx.pause(&sweeper_run, "fleet: pause the sweeper").await {
                        Ok(
                            CommandApplied::Applied { .. } | CommandApplied::AlreadyInTargetState,
                        ) => {}
                        Err(failure) => return Err(failure.into()),
                    }
                    if $supervisor_signals {
                        match ctx
                            .signal(
                                &listener_run,
                                WAKE.with(Wake {
                                    note: "fleet".to_owned(),
                                }),
                            )
                            .await
                        {
                            Ok(_) => {}
                            Err(failure) => return Err(failure.into()),
                        }
                    }
                    let step_result = ctx
                        .$run_checkpoint(Checkpoint::$checkpoint_call(value.clone()))
                        .await;
                    match step_result {
                        Ok(_) => {}
                        Err(failure) => return Err(failure.into()),
                    }
                    match ctx.resume(&sweeper_run, "fleet: resume the sweeper").await {
                        Ok(
                            CommandApplied::Applied { .. } | CommandApplied::AlreadyInTargetState,
                        ) => {}
                        Err(failure) => return Err(failure.into()),
                    }
                    match ctx
                        .request_end(&idler_run, END_WINDOW, "fleet: end the idler")
                        .await
                    {
                        Ok(
                            EndRequestAnswer::EndRequestRecorded { .. }
                            | EndRequestAnswer::EarlierEndRequestKept { .. },
                        ) => {}
                        Err(failure) => return Err(failure.into()),
                    }
                    match ctx.state(&sweeper_run).await {
                        Ok(_) => {}
                        Err(failure) => return Err(failure.into()),
                    }
                    let status = match ctx.published(&listener_run, STATUS).await {
                        Ok(PublishedReadAnswer::Published(status)) => status,
                        Ok(PublishedReadAnswer::NotPublishedYet) => {
                            return Err(StatusMissing::StatusMissing { label: value.label }.into());
                        }
                        Err(failure) => return Err(failure.into()),
                    };
                    match ctx
                        .cancel(
                            &listener_run,
                            perennial::RunningSteps::StopRunningSteps,
                            "fleet: cancel the listener",
                        )
                        .await
                    {
                        Ok(
                            CommandApplied::Applied { .. } | CommandApplied::AlreadyInTargetState,
                        ) => {}
                        Err(failure) => return Err(failure.into()),
                    }
                    Ok(Supervised {
                        label: value.label,
                        listener_status: status,
                    })
                }
            }

            pub fn definitions() -> Definitions {
                Definitions::new()
                    .task::<Tidy>()
                    .task::<Hold>()
                    .task::<Checkpoint>()
                    .durable_function::<Supervisor>()
                    .durable_function::<Sweeper>()
                    .durable_function::<Listener>()
                    .durable_function::<Idler>()
            }

            pub fn supervisor_call(
                input: Label,
            ) -> DurableFunctionCall<Label, Supervised, StatusMissing> {
                Supervisor::call(input)
            }
        }
    };
}

fleet_program!(isolated_caller_queued, Execution::Isolated, false, false);
fleet_program!(isolated_caller_inline, Execution::Isolated, false, true);
fleet_program!(isolated_supervisor_queued, Execution::Isolated, true, false);
fleet_program!(isolated_supervisor_inline, Execution::Isolated, true, true);
fleet_program!(shared_async_caller_queued, Execution::Shared, false, false);
fleet_program!(shared_async_caller_inline, Execution::Shared, false, true);
fleet_program!(
    shared_async_supervisor_queued,
    Execution::Shared,
    true,
    false
);
fleet_program!(
    shared_async_supervisor_inline,
    Execution::Shared,
    true,
    true
);

pub fn definitions(mode: Mode, supervisor_signals: bool, inline_checkpoint: bool) -> Definitions {
    match (mode, supervisor_signals, inline_checkpoint) {
        (Mode::Isolated, false, false) => isolated_caller_queued::definitions(),
        (Mode::Isolated, false, true) => isolated_caller_inline::definitions(),
        (Mode::Isolated, true, false) => isolated_supervisor_queued::definitions(),
        (Mode::Isolated, true, true) => isolated_supervisor_inline::definitions(),
        (Mode::SharedAsync, false, false) => shared_async_caller_queued::definitions(),
        (Mode::SharedAsync, false, true) => shared_async_caller_inline::definitions(),
        (Mode::SharedAsync, true, false) => shared_async_supervisor_queued::definitions(),
        (Mode::SharedAsync, true, true) => shared_async_supervisor_inline::definitions(),
        (Mode::SharedThread, _, _) => {
            panic!("CTL-06 runs on async bodies (isolated and shared_async)")
        }
    }
}

pub fn worker(mode: Mode, supervisor_signals: bool, inline_checkpoint: bool) -> Worker {
    let who = if supervisor_signals {
        "supervisor"
    } else {
        "caller"
    };
    let kind = if inline_checkpoint {
        "inline"
    } else {
        "queued"
    };
    mixed_worker(
        &format!("ctl06-{}-{who}-{kind}", mode.name()),
        ISOLATED_PROCESSES,
    )
}

pub fn supervisor_call(
    mode: Mode,
    supervisor_signals: bool,
    inline_checkpoint: bool,
    input: Label,
) -> DurableFunctionCall<Label, Supervised, StatusMissing> {
    match (mode, supervisor_signals, inline_checkpoint) {
        (Mode::Isolated, false, false) => isolated_caller_queued::supervisor_call(input),
        (Mode::Isolated, false, true) => isolated_caller_inline::supervisor_call(input),
        (Mode::Isolated, true, false) => isolated_supervisor_queued::supervisor_call(input),
        (Mode::Isolated, true, true) => isolated_supervisor_inline::supervisor_call(input),
        (Mode::SharedAsync, false, false) => shared_async_caller_queued::supervisor_call(input),
        (Mode::SharedAsync, false, true) => shared_async_caller_inline::supervisor_call(input),
        (Mode::SharedAsync, true, false) => shared_async_supervisor_queued::supervisor_call(input),
        (Mode::SharedAsync, true, true) => shared_async_supervisor_inline::supervisor_call(input),
        (Mode::SharedThread, _, _) => {
            panic!("CTL-06 runs on async bodies (isolated and shared_async)")
        }
    }
}

pub type SupervisorRef = DurableRunRef<Label, Supervised, StatusMissing>;
pub type MemberRef = DurableRunRef<Label, Done, NoError>;
pub type TaskRef = TaskRunRef<Label, Done, NoError>;

pub fn supervisor_ref(id: perennial::WorkflowRunId) -> SupervisorRef {
    isolated_caller_queued::Supervisor::ref_of(id)
}

pub fn sweeper_ref(id: perennial::WorkflowRunId) -> MemberRef {
    isolated_caller_queued::Sweeper::ref_of(id)
}

pub fn listener_ref(id: perennial::WorkflowRunId) -> MemberRef {
    isolated_caller_queued::Listener::ref_of(id)
}

pub fn idler_ref(id: perennial::WorkflowRunId) -> MemberRef {
    isolated_caller_queued::Idler::ref_of(id)
}

pub fn hold_ref(id: perennial::TaskRunId) -> TaskRef {
    isolated_caller_queued::Hold::ref_of(id)
}

pub fn checkpoint_ref(id: perennial::TaskRunId) -> TaskRef {
    isolated_caller_queued::Checkpoint::ref_of(id)
}
