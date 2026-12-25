//! Scenario LIM-02: warehouse dock slots.
//!
//! Three run limits, each `WhenFull::Wait`:
//! - `lim02_dock` (2 open runs; the live bound is changed to 3) names the task `unload` and the durable `dock_session`.
//! - `lim02_door` (1 open run per key, key = the field `door`) names the durable `door_session`.
//! - `lim02_cool` (1 open run, `place_reuse_delay` 2 s) names the task `cool_down`.
//!
//! `unload` stands at the gate `dock:<ref>` before its effect. `dock_session` runs the unlimited step `log_session`;
//! a session with `raises = true` panics at once and is quarantined while it holds its place. `door_session` runs the
//! unlimited step `door_hold`, which stands at the gate `door:<door>:<n>`. `dock_parent` (a durable) and `dock_graph`
//! (a graph) each run one `dock_session` as a child.

use std::time::Duration;

use horsies::{
    AllOf, Attempt, AttemptStop, Definitions, DurableFunction, DurableFunctionCall,
    DurableFunctionSpec, DurableRunRef, Execution, Graph, GraphBuilder, GraphEnd, GraphRunRef,
    GraphSpec, NoError, PlaceReuseDelay, RunLimit, RunStop, Task, TaskCall, TaskRunRef, TaskSpec,
    WhenFull, Worker, WorkflowContext,
};
use serde::{Deserialize, Serialize};

use crate::flt_helpers::mixed_worker_seats;
use crate::programs::common::{
    BODY_TIMEOUT, GATED_BODY_TIMEOUT, WORKFLOW_DEADLINE, apply, start_only, wait_at_gate,
};
use crate::selection::Mode;

pub const DOCK_NAME: &str = "lim02_dock";
pub const DOCK_INITIAL_MAX_OPEN: u32 = 2;
pub const DOCK_RAISED_MAX_OPEN: u32 = 3;
pub const DOOR_NAME: &str = "lim02_door";
pub const COOL_NAME: &str = "lim02_cool";
pub const COOL_REUSE_DELAY: Duration = Duration::from_secs(2);
pub const DOCK_GATE: &str = "dock";
pub const ISOLATED_PROCESSES: u32 = 8;
pub const SEATS_PER_SHARED_PROCESS: u32 = 12;

pub const DOCK: RunLimit = RunLimit::new(DOCK_NAME, DOCK_INITIAL_MAX_OPEN, WhenFull::Wait);
pub const DOOR: RunLimit = RunLimit::new(DOOR_NAME, 1, WhenFull::Wait);
pub const COOL: RunLimit = RunLimit::new(COOL_NAME, 1, WhenFull::Wait)
    .place_reuse_delay(PlaceReuseDelay::FromTake(COOL_REUSE_DELAY));

pub fn dock_gate(reference: &str) -> String {
    format!("{DOCK_GATE}:{reference}")
}

pub fn door_gate(door: &str, number: u32) -> String {
    format!("door:{door}:{number}")
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UnloadIn {
    pub r#ref: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Unloaded {
    pub r#ref: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionIn {
    pub r#ref: String,
    pub raises: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionOut {
    pub r#ref: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LogIn {
    pub r#ref: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Logged {
    pub r#ref: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DoorIn {
    pub door: String,
    pub number: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DoorOut {
    pub door: String,
    pub number: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HoldIn {
    pub door: String,
    pub number: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CoolIn {
    pub r#ref: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Cooled {
    pub r#ref: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ParentIn {
    pub r#ref: String,
}

macro_rules! async_program {
    ($module:ident, $execution:expr) => {
        pub mod $module {
            use super::*;

            pub struct Unload;
            #[horsies::task]
            impl Task for Unload {
                const NAME: &'static str = "lim02_unload";
                type Input = UnloadIn;
                type Output = Unloaded;
                type Error = NoError;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new($execution, GATED_BODY_TIMEOUT).run_limit(DOCK)
                }

                async fn run(
                    attempt: Attempt,
                    input: UnloadIn,
                ) -> Result<Unloaded, AttemptStop<NoError>> {
                    start_only("unload", &input.r#ref, &attempt).await;
                    wait_at_gate("unload", &input.r#ref, &dock_gate(&input.r#ref)).await;
                    apply("unload", &input.r#ref, &attempt).await;
                    Ok(Unloaded { r#ref: input.r#ref })
                }
            }

            async_effect_task!(
                LogSession,
                name = "lim02_log_session",
                input = LogIn,
                output = Logged,
                body = "session",
                key = |input: &LogIn| input.r#ref.clone(),
                result = |input: LogIn| Logged { r#ref: input.r#ref },
                gate = None,
                spec = TaskSpec::new($execution, BODY_TIMEOUT),
            );

            pub struct DoorHold;
            #[horsies::task]
            impl Task for DoorHold {
                const NAME: &'static str = "lim02_door_hold";
                type Input = HoldIn;
                type Output = DoorOut;
                type Error = NoError;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new($execution, GATED_BODY_TIMEOUT)
                }

                async fn run(
                    attempt: Attempt,
                    input: HoldIn,
                ) -> Result<DoorOut, AttemptStop<NoError>> {
                    let key = format!("{}:{}", input.door, input.number);
                    start_only("door", &key, &attempt).await;
                    wait_at_gate("door", &key, &door_gate(&input.door, input.number)).await;
                    apply("door", &key, &attempt).await;
                    Ok(DoorOut {
                        door: input.door,
                        number: input.number,
                    })
                }
            }

            async_effect_task!(
                CoolDown,
                name = "lim02_cool_down",
                input = CoolIn,
                output = Cooled,
                body = "cool",
                key = |input: &CoolIn| input.r#ref.clone(),
                result = |input: CoolIn| Cooled { r#ref: input.r#ref },
                gate = None,
                spec = TaskSpec::new($execution, BODY_TIMEOUT).run_limit(COOL),
            );

            pub struct DockSession;
            #[horsies::workflow]
            impl DurableFunction for DockSession {
                const NAME: &'static str = "lim02_dock_session";
                const VERSION: u16 = 1;
                type Input = SessionIn;
                type Output = SessionOut;
                type Error = NoError;

                fn spec() -> DurableFunctionSpec<Self> {
                    DurableFunctionSpec::new($execution, WORKFLOW_DEADLINE).run_limit(DOCK)
                }

                async fn run(
                    ctx: WorkflowContext,
                    input: SessionIn,
                ) -> Result<SessionOut, RunStop<NoError>> {
                    if input.raises {
                        panic!("session {} raised", input.r#ref);
                    }
                    match ctx
                        .run_step(LogSession::step_call(LogIn {
                            r#ref: input.r#ref.clone(),
                        }))
                        .await
                    {
                        Ok(_logged) => Ok(SessionOut { r#ref: input.r#ref }),
                        Err(failure) => Err(failure.into()),
                    }
                }
            }

            pub struct DoorSession;
            #[horsies::workflow]
            impl DurableFunction for DoorSession {
                const NAME: &'static str = "lim02_door_session";
                const VERSION: u16 = 1;
                type Input = DoorIn;
                type Output = DoorOut;
                type Error = NoError;

                fn spec() -> DurableFunctionSpec<Self> {
                    DurableFunctionSpec::new($execution, WORKFLOW_DEADLINE)
                        .run_limit(DOOR.per_key::<DoorIn>("door", |value| value.door.clone()))
                }

                async fn run(
                    ctx: WorkflowContext,
                    input: DoorIn,
                ) -> Result<DoorOut, RunStop<NoError>> {
                    match ctx
                        .run_step(DoorHold::step_call(HoldIn {
                            door: input.door.clone(),
                            number: input.number,
                        }))
                        .await
                    {
                        Ok(done) => Ok(done),
                        Err(failure) => Err(failure.into()),
                    }
                }
            }

            pub struct DockParent;
            #[horsies::workflow]
            impl DurableFunction for DockParent {
                const NAME: &'static str = "lim02_dock_parent";
                const VERSION: u16 = 1;
                type Input = ParentIn;
                type Output = SessionOut;
                type Error = NoError;

                fn spec() -> DurableFunctionSpec<Self> {
                    DurableFunctionSpec::new($execution, WORKFLOW_DEADLINE)
                        .other_target(DockSession::definition())
                }

                async fn run(
                    ctx: WorkflowContext,
                    input: ParentIn,
                ) -> Result<SessionOut, RunStop<NoError>> {
                    match ctx
                        .run_child(DockSession::child_call(SessionIn {
                            r#ref: input.r#ref,
                            raises: false,
                        }))
                        .await
                    {
                        Ok(done) => Ok(done),
                        Err(failure) => Err(failure.into()),
                    }
                }
            }

            pub struct DockGraph;
            #[horsies::workflow]
            impl Graph for DockGraph {
                const NAME: &'static str = "lim02_dock_graph";
                const VERSION: u16 = 1;
                type Input = ParentIn;
                type Output = SessionOut;

                fn spec() -> GraphSpec<Self> {
                    GraphSpec::new(
                        $execution,
                        WORKFLOW_DEADLINE,
                        ParentIn {
                            r#ref: "check".to_owned(),
                        },
                    )
                    .other_target(DockSession::definition())
                }

                fn build(g: &mut GraphBuilder, value: ParentIn) -> GraphEnd<SessionOut> {
                    let session = g.child(
                        "session",
                        DockSession::child_call(SessionIn {
                            r#ref: value.r#ref,
                            raises: false,
                        }),
                    );
                    g.end(&session, AllOf::new().completed(&session))
                }
            }

            pub fn definitions() -> Definitions {
                Definitions::new()
                    .task::<Unload>()
                    .task::<LogSession>()
                    .task::<DoorHold>()
                    .task::<CoolDown>()
                    .durable_function::<DockSession>()
                    .durable_function::<DoorSession>()
                    .durable_function::<DockParent>()
                    .graph::<DockGraph>()
            }

            pub fn unload_call(input: UnloadIn) -> TaskCall<UnloadIn, Unloaded, NoError> {
                Unload::call(input)
            }

            pub fn cool_down_call(input: CoolIn) -> TaskCall<CoolIn, Cooled, NoError> {
                CoolDown::call(input)
            }

            pub fn dock_session_call(
                input: SessionIn,
            ) -> DurableFunctionCall<SessionIn, SessionOut, NoError> {
                DockSession::call(input)
            }

            pub fn door_session_call(
                input: DoorIn,
            ) -> DurableFunctionCall<DoorIn, DoorOut, NoError> {
                DoorSession::call(input)
            }

            pub fn dock_parent_call(
                input: ParentIn,
            ) -> DurableFunctionCall<ParentIn, SessionOut, NoError> {
                DockParent::call(input)
            }

            pub fn dock_graph_call(input: ParentIn) -> horsies::GraphCall<ParentIn, SessionOut> {
                DockGraph::call(input)
            }
        }
    };
}

async_program!(isolated, Execution::Isolated);
async_program!(shared_async, Execution::Shared);

pub fn definitions(mode: Mode) -> Definitions {
    match mode {
        Mode::Isolated => isolated::definitions(),
        Mode::SharedAsync => shared_async::definitions(),
        Mode::SharedThread => panic!("LIM-02 runs on async seats only (isolated and shared_async)"),
    }
}

pub fn worker(mode: Mode) -> Worker {
    match mode {
        Mode::Isolated | Mode::SharedAsync => mixed_worker_seats(
            &format!("lim02-{}", mode.name()),
            ISOLATED_PROCESSES,
            SEATS_PER_SHARED_PROCESS,
        ),
        Mode::SharedThread => panic!("LIM-02 runs on async seats only (isolated and shared_async)"),
    }
}

pub fn unload_call(mode: Mode, input: UnloadIn) -> TaskCall<UnloadIn, Unloaded, NoError> {
    match mode {
        Mode::Isolated => isolated::unload_call(input),
        Mode::SharedAsync => shared_async::unload_call(input),
        Mode::SharedThread => panic!("LIM-02 runs on async seats only (isolated and shared_async)"),
    }
}

pub fn cool_down_call(mode: Mode, input: CoolIn) -> TaskCall<CoolIn, Cooled, NoError> {
    match mode {
        Mode::Isolated => isolated::cool_down_call(input),
        Mode::SharedAsync => shared_async::cool_down_call(input),
        Mode::SharedThread => panic!("LIM-02 runs on async seats only (isolated and shared_async)"),
    }
}

pub fn dock_session_call(
    mode: Mode,
    input: SessionIn,
) -> DurableFunctionCall<SessionIn, SessionOut, NoError> {
    match mode {
        Mode::Isolated => isolated::dock_session_call(input),
        Mode::SharedAsync => shared_async::dock_session_call(input),
        Mode::SharedThread => panic!("LIM-02 runs on async seats only (isolated and shared_async)"),
    }
}

pub fn door_session_call(
    mode: Mode,
    input: DoorIn,
) -> DurableFunctionCall<DoorIn, DoorOut, NoError> {
    match mode {
        Mode::Isolated => isolated::door_session_call(input),
        Mode::SharedAsync => shared_async::door_session_call(input),
        Mode::SharedThread => panic!("LIM-02 runs on async seats only (isolated and shared_async)"),
    }
}

pub fn dock_parent_call(
    mode: Mode,
    input: ParentIn,
) -> DurableFunctionCall<ParentIn, SessionOut, NoError> {
    match mode {
        Mode::Isolated => isolated::dock_parent_call(input),
        Mode::SharedAsync => shared_async::dock_parent_call(input),
        Mode::SharedThread => panic!("LIM-02 runs on async seats only (isolated and shared_async)"),
    }
}

pub fn dock_graph_call(mode: Mode, input: ParentIn) -> horsies::GraphCall<ParentIn, SessionOut> {
    match mode {
        Mode::Isolated => isolated::dock_graph_call(input),
        Mode::SharedAsync => shared_async::dock_graph_call(input),
        Mode::SharedThread => panic!("LIM-02 runs on async seats only (isolated and shared_async)"),
    }
}

pub type UnloadRef = TaskRunRef<UnloadIn, Unloaded, NoError>;
pub type LogRef = TaskRunRef<LogIn, Logged, NoError>;
pub type DoorHoldRef = TaskRunRef<HoldIn, DoorOut, NoError>;
pub type CoolRef = TaskRunRef<CoolIn, Cooled, NoError>;
pub type DockSessionRef = DurableRunRef<SessionIn, SessionOut, NoError>;
pub type DoorSessionRef = DurableRunRef<DoorIn, DoorOut, NoError>;
pub type DockParentRef = DurableRunRef<ParentIn, SessionOut, NoError>;
pub type DockGraphRef = GraphRunRef<ParentIn, SessionOut>;

pub fn unload_ref(id: horsies::TaskRunId) -> UnloadRef {
    isolated::Unload::ref_of(id)
}

pub fn door_hold_ref(id: horsies::TaskRunId) -> DoorHoldRef {
    isolated::DoorHold::ref_of(id)
}

pub fn dock_session_ref(id: horsies::WorkflowRunId) -> DockSessionRef {
    isolated::DockSession::ref_of(id)
}

pub fn door_session_ref(id: horsies::WorkflowRunId) -> DoorSessionRef {
    isolated::DoorSession::ref_of(id)
}

pub fn dock_parent_ref(id: horsies::WorkflowRunId) -> DockParentRef {
    isolated::DockParent::ref_of(id)
}

pub fn dock_graph_ref(id: horsies::WorkflowRunId) -> DockGraphRef {
    isolated::DockGraph::ref_of(id)
}

pub fn dock_session_definition() -> horsies::DefinitionRef<DockSessionRef> {
    isolated::DockSession::definition()
}

pub fn dock_graph_definition() -> horsies::DefinitionRef<DockGraphRef> {
    isolated::DockGraph::definition()
}

pub fn door_session_definition() -> horsies::DefinitionRef<DoorSessionRef> {
    isolated::DoorSession::definition()
}
