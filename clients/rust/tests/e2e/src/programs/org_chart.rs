//! Scenario CMP-07: an org-chart walk that reaches the tree depth limit and unwinds typed, and a chain of end hooks
//! that stops at the same limit.

use horsies::{
    Attempt, AttemptStop, Definitions, DurableFunction, DurableFunctionCall, DurableFunctionSpec,
    DurableRunRef, EndHook, Execution, NoError, RunEndHookInput, RunStop,
    Task, TaskSpec, Worker, WorkflowContext,
};
use serde::{Deserialize, Serialize};

use crate::programs::common::{BODY_TIMEOUT, WORKFLOW_DEADLINE, apply, mixed_worker, start_only};
use crate::selection::Mode;

pub const TREE_DEPTH_LIMIT: usize = 32;
pub const LAST_LEVEL: u32 = 40;
pub const CHAIN_DEFINITIONS: usize = 34;
pub const SHALLOW_START_LEVEL: u32 = 30;
pub const ISOLATED_PROCESSES: u32 = 2;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Walk {
    pub label: String,
    pub level: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Depth {
    pub level: u32,
    pub deepest: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Level {
    pub level: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Done {
    pub level: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Stamp {
    pub key: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Stamped {
    pub key: String,
}

pub mod shared_async {
    use super::*;

    pub const EXECUTION: Execution = Execution::Shared;

    pub struct Visit;

    impl Task for Visit {
        const NAME: &'static str = "cmp07_visit";
        type Input = Stamp;
        type Output = Stamped;
        type Error = NoError;

        fn spec() -> TaskSpec<Self> {
            TaskSpec::new(EXECUTION, BODY_TIMEOUT)
        }

        async fn run(attempt: Attempt, value: Stamp) -> Result<Stamped, AttemptStop<NoError>> {
            start_only("visit", &value.key, &attempt).await;
            apply("visit", &value.key, &attempt).await;
            Ok(Stamped { key: value.key })
        }
    }

    pub struct StampTask;

    impl Task for StampTask {
        const NAME: &'static str = "cmp07_stamp";
        type Input = Stamp;
        type Output = Stamped;
        type Error = NoError;

        fn spec() -> TaskSpec<Self> {
            TaskSpec::new(EXECUTION, BODY_TIMEOUT)
        }

        async fn run(attempt: Attempt, value: Stamp) -> Result<Stamped, AttemptStop<NoError>> {
            start_only("stamp", &value.key, &attempt).await;
            apply("stamp", &value.key, &attempt).await;
            Ok(Stamped { key: value.key })
        }
    }

    pub struct WalkDefinition;

    #[horsies::workflow]
    impl DurableFunction for WalkDefinition {
        const NAME: &'static str = "cmp07_walk";
        const VERSION: u16 = 1;
        type Input = Walk;
        type Output = Depth;
        type Error = NoError;

        fn spec() -> DurableFunctionSpec<Self> {
            DurableFunctionSpec::new(EXECUTION, WORKFLOW_DEADLINE)
        }

        async fn run(
            ctx: WorkflowContext,
            value: Walk,
        ) -> Result<Depth, RunStop<NoError>> {
            let key = format!("{}:{}", value.label, value.level);
            match ctx.run_step(Visit::call(Stamp { key })).await {
                Ok(_) => {}
                Err(failure) => return Err(failure.into()),
            }
            if value.level >= LAST_LEVEL {
                return Ok(Depth {
                    level: value.level,
                    deepest: value.level,
                });
            }
            match ctx
                .run_child(WalkDefinition::call(Walk {
                    label: value.label,
                    level: value.level + 1,
                }))
                .await
            {
                Ok(below) => Ok(Depth {
                    level: value.level,
                    deepest: below.deepest,
                }),
                Err(failure) => Err(failure.into()),
            }
        }
    }

    pub type C0 = Level;
    pub type C1 = RunEndHookInput<C0, Done, NoError>;
    pub type C2 = RunEndHookInput<C1, Done, NoError>;
    pub type C3 = RunEndHookInput<C2, Done, NoError>;
    pub type C4 = RunEndHookInput<C3, Done, NoError>;
    pub type C5 = RunEndHookInput<C4, Done, NoError>;
    pub type C6 = RunEndHookInput<C5, Done, NoError>;
    pub type C7 = RunEndHookInput<C6, Done, NoError>;
    pub type C8 = RunEndHookInput<C7, Done, NoError>;
    pub type C9 = RunEndHookInput<C8, Done, NoError>;
    pub type C10 = RunEndHookInput<C9, Done, NoError>;
    pub type C11 = RunEndHookInput<C10, Done, NoError>;
    pub type C12 = RunEndHookInput<C11, Done, NoError>;
    pub type C13 = RunEndHookInput<C12, Done, NoError>;
    pub type C14 = RunEndHookInput<C13, Done, NoError>;
    pub type C15 = RunEndHookInput<C14, Done, NoError>;
    pub type C16 = RunEndHookInput<C15, Done, NoError>;
    pub type C17 = RunEndHookInput<C16, Done, NoError>;
    pub type C18 = RunEndHookInput<C17, Done, NoError>;
    pub type C19 = RunEndHookInput<C18, Done, NoError>;
    pub type C20 = RunEndHookInput<C19, Done, NoError>;
    pub type C21 = RunEndHookInput<C20, Done, NoError>;
    pub type C22 = RunEndHookInput<C21, Done, NoError>;
    pub type C23 = RunEndHookInput<C22, Done, NoError>;
    pub type C24 = RunEndHookInput<C23, Done, NoError>;
    pub type C25 = RunEndHookInput<C24, Done, NoError>;
    pub type C26 = RunEndHookInput<C25, Done, NoError>;
    pub type C27 = RunEndHookInput<C26, Done, NoError>;
    pub type C28 = RunEndHookInput<C27, Done, NoError>;
    pub type C29 = RunEndHookInput<C28, Done, NoError>;
    pub type C30 = RunEndHookInput<C29, Done, NoError>;
    pub type C31 = RunEndHookInput<C30, Done, NoError>;
    pub type C32 = RunEndHookInput<C31, Done, NoError>;
    pub type C33 = RunEndHookInput<C32, Done, NoError>;

    pub struct Chain0;

    #[horsies::workflow]
    impl DurableFunction for Chain0 {
        const NAME: &'static str = "cmp07_chain_0";
        const VERSION: u16 = 1;
        type Input = C0;
        type Output = Done;
        type Error = NoError;

        fn spec() -> DurableFunctionSpec<Self> {
            let spec = DurableFunctionSpec::new(EXECUTION, WORKFLOW_DEADLINE);
            spec.end_hook(EndHook::workflow(Chain1::definition()))
        }

        async fn run(
            ctx: WorkflowContext,
            _value: C0,
        ) -> Result<Done, RunStop<NoError>> {
            match ctx
                .run_step(StampTask::call(Stamp {
                    key: "0".to_owned(),
                }))
                .await
            {
                Ok(_) => Ok(Done { level: 0 }),
                Err(failure) => Err(failure.into()),
            }
        }
    }

    pub struct Chain1;

    #[horsies::workflow]
    impl DurableFunction for Chain1 {
        const NAME: &'static str = "cmp07_chain_1";
        const VERSION: u16 = 1;
        type Input = C1;
        type Output = Done;
        type Error = NoError;

        fn spec() -> DurableFunctionSpec<Self> {
            let spec = DurableFunctionSpec::new(EXECUTION, WORKFLOW_DEADLINE);
            spec.end_hook(EndHook::workflow(Chain2::definition()))
        }

        async fn run(
            ctx: WorkflowContext,
            _value: C1,
        ) -> Result<Done, RunStop<NoError>> {
            match ctx
                .run_step(StampTask::call(Stamp {
                    key: "1".to_owned(),
                }))
                .await
            {
                Ok(_) => Ok(Done { level: 1 }),
                Err(failure) => Err(failure.into()),
            }
        }
    }

    pub struct Chain2;

    #[horsies::workflow]
    impl DurableFunction for Chain2 {
        const NAME: &'static str = "cmp07_chain_2";
        const VERSION: u16 = 1;
        type Input = C2;
        type Output = Done;
        type Error = NoError;

        fn spec() -> DurableFunctionSpec<Self> {
            let spec = DurableFunctionSpec::new(EXECUTION, WORKFLOW_DEADLINE);
            spec.end_hook(EndHook::workflow(Chain3::definition()))
        }

        async fn run(
            ctx: WorkflowContext,
            _value: C2,
        ) -> Result<Done, RunStop<NoError>> {
            match ctx
                .run_step(StampTask::call(Stamp {
                    key: "2".to_owned(),
                }))
                .await
            {
                Ok(_) => Ok(Done { level: 2 }),
                Err(failure) => Err(failure.into()),
            }
        }
    }

    pub struct Chain3;

    #[horsies::workflow]
    impl DurableFunction for Chain3 {
        const NAME: &'static str = "cmp07_chain_3";
        const VERSION: u16 = 1;
        type Input = C3;
        type Output = Done;
        type Error = NoError;

        fn spec() -> DurableFunctionSpec<Self> {
            let spec = DurableFunctionSpec::new(EXECUTION, WORKFLOW_DEADLINE);
            spec.end_hook(EndHook::workflow(Chain4::definition()))
        }

        async fn run(
            ctx: WorkflowContext,
            _value: C3,
        ) -> Result<Done, RunStop<NoError>> {
            match ctx
                .run_step(StampTask::call(Stamp {
                    key: "3".to_owned(),
                }))
                .await
            {
                Ok(_) => Ok(Done { level: 3 }),
                Err(failure) => Err(failure.into()),
            }
        }
    }

    pub struct Chain4;

    #[horsies::workflow]
    impl DurableFunction for Chain4 {
        const NAME: &'static str = "cmp07_chain_4";
        const VERSION: u16 = 1;
        type Input = C4;
        type Output = Done;
        type Error = NoError;

        fn spec() -> DurableFunctionSpec<Self> {
            let spec = DurableFunctionSpec::new(EXECUTION, WORKFLOW_DEADLINE);
            spec.end_hook(EndHook::workflow(Chain5::definition()))
        }

        async fn run(
            ctx: WorkflowContext,
            _value: C4,
        ) -> Result<Done, RunStop<NoError>> {
            match ctx
                .run_step(StampTask::call(Stamp {
                    key: "4".to_owned(),
                }))
                .await
            {
                Ok(_) => Ok(Done { level: 4 }),
                Err(failure) => Err(failure.into()),
            }
        }
    }

    pub struct Chain5;

    #[horsies::workflow]
    impl DurableFunction for Chain5 {
        const NAME: &'static str = "cmp07_chain_5";
        const VERSION: u16 = 1;
        type Input = C5;
        type Output = Done;
        type Error = NoError;

        fn spec() -> DurableFunctionSpec<Self> {
            let spec = DurableFunctionSpec::new(EXECUTION, WORKFLOW_DEADLINE);
            spec.end_hook(EndHook::workflow(Chain6::definition()))
        }

        async fn run(
            ctx: WorkflowContext,
            _value: C5,
        ) -> Result<Done, RunStop<NoError>> {
            match ctx
                .run_step(StampTask::call(Stamp {
                    key: "5".to_owned(),
                }))
                .await
            {
                Ok(_) => Ok(Done { level: 5 }),
                Err(failure) => Err(failure.into()),
            }
        }
    }

    pub struct Chain6;

    #[horsies::workflow]
    impl DurableFunction for Chain6 {
        const NAME: &'static str = "cmp07_chain_6";
        const VERSION: u16 = 1;
        type Input = C6;
        type Output = Done;
        type Error = NoError;

        fn spec() -> DurableFunctionSpec<Self> {
            let spec = DurableFunctionSpec::new(EXECUTION, WORKFLOW_DEADLINE);
            spec.end_hook(EndHook::workflow(Chain7::definition()))
        }

        async fn run(
            ctx: WorkflowContext,
            _value: C6,
        ) -> Result<Done, RunStop<NoError>> {
            match ctx
                .run_step(StampTask::call(Stamp {
                    key: "6".to_owned(),
                }))
                .await
            {
                Ok(_) => Ok(Done { level: 6 }),
                Err(failure) => Err(failure.into()),
            }
        }
    }

    pub struct Chain7;

    #[horsies::workflow]
    impl DurableFunction for Chain7 {
        const NAME: &'static str = "cmp07_chain_7";
        const VERSION: u16 = 1;
        type Input = C7;
        type Output = Done;
        type Error = NoError;

        fn spec() -> DurableFunctionSpec<Self> {
            let spec = DurableFunctionSpec::new(EXECUTION, WORKFLOW_DEADLINE);
            spec.end_hook(EndHook::workflow(Chain8::definition()))
        }

        async fn run(
            ctx: WorkflowContext,
            _value: C7,
        ) -> Result<Done, RunStop<NoError>> {
            match ctx
                .run_step(StampTask::call(Stamp {
                    key: "7".to_owned(),
                }))
                .await
            {
                Ok(_) => Ok(Done { level: 7 }),
                Err(failure) => Err(failure.into()),
            }
        }
    }

    pub struct Chain8;

    #[horsies::workflow]
    impl DurableFunction for Chain8 {
        const NAME: &'static str = "cmp07_chain_8";
        const VERSION: u16 = 1;
        type Input = C8;
        type Output = Done;
        type Error = NoError;

        fn spec() -> DurableFunctionSpec<Self> {
            let spec = DurableFunctionSpec::new(EXECUTION, WORKFLOW_DEADLINE);
            spec.end_hook(EndHook::workflow(Chain9::definition()))
        }

        async fn run(
            ctx: WorkflowContext,
            _value: C8,
        ) -> Result<Done, RunStop<NoError>> {
            match ctx
                .run_step(StampTask::call(Stamp {
                    key: "8".to_owned(),
                }))
                .await
            {
                Ok(_) => Ok(Done { level: 8 }),
                Err(failure) => Err(failure.into()),
            }
        }
    }

    pub struct Chain9;

    #[horsies::workflow]
    impl DurableFunction for Chain9 {
        const NAME: &'static str = "cmp07_chain_9";
        const VERSION: u16 = 1;
        type Input = C9;
        type Output = Done;
        type Error = NoError;

        fn spec() -> DurableFunctionSpec<Self> {
            let spec = DurableFunctionSpec::new(EXECUTION, WORKFLOW_DEADLINE);
            spec.end_hook(EndHook::workflow(Chain10::definition()))
        }

        async fn run(
            ctx: WorkflowContext,
            _value: C9,
        ) -> Result<Done, RunStop<NoError>> {
            match ctx
                .run_step(StampTask::call(Stamp {
                    key: "9".to_owned(),
                }))
                .await
            {
                Ok(_) => Ok(Done { level: 9 }),
                Err(failure) => Err(failure.into()),
            }
        }
    }

    pub struct Chain10;

    #[horsies::workflow]
    impl DurableFunction for Chain10 {
        const NAME: &'static str = "cmp07_chain_10";
        const VERSION: u16 = 1;
        type Input = C10;
        type Output = Done;
        type Error = NoError;

        fn spec() -> DurableFunctionSpec<Self> {
            let spec = DurableFunctionSpec::new(EXECUTION, WORKFLOW_DEADLINE);
            spec.end_hook(EndHook::workflow(Chain11::definition()))
        }

        async fn run(
            ctx: WorkflowContext,
            _value: C10,
        ) -> Result<Done, RunStop<NoError>> {
            match ctx
                .run_step(StampTask::call(Stamp {
                    key: "10".to_owned(),
                }))
                .await
            {
                Ok(_) => Ok(Done { level: 10 }),
                Err(failure) => Err(failure.into()),
            }
        }
    }

    pub struct Chain11;

    #[horsies::workflow]
    impl DurableFunction for Chain11 {
        const NAME: &'static str = "cmp07_chain_11";
        const VERSION: u16 = 1;
        type Input = C11;
        type Output = Done;
        type Error = NoError;

        fn spec() -> DurableFunctionSpec<Self> {
            let spec = DurableFunctionSpec::new(EXECUTION, WORKFLOW_DEADLINE);
            spec.end_hook(EndHook::workflow(Chain12::definition()))
        }

        async fn run(
            ctx: WorkflowContext,
            _value: C11,
        ) -> Result<Done, RunStop<NoError>> {
            match ctx
                .run_step(StampTask::call(Stamp {
                    key: "11".to_owned(),
                }))
                .await
            {
                Ok(_) => Ok(Done { level: 11 }),
                Err(failure) => Err(failure.into()),
            }
        }
    }

    pub struct Chain12;

    #[horsies::workflow]
    impl DurableFunction for Chain12 {
        const NAME: &'static str = "cmp07_chain_12";
        const VERSION: u16 = 1;
        type Input = C12;
        type Output = Done;
        type Error = NoError;

        fn spec() -> DurableFunctionSpec<Self> {
            let spec = DurableFunctionSpec::new(EXECUTION, WORKFLOW_DEADLINE);
            spec.end_hook(EndHook::workflow(Chain13::definition()))
        }

        async fn run(
            ctx: WorkflowContext,
            _value: C12,
        ) -> Result<Done, RunStop<NoError>> {
            match ctx
                .run_step(StampTask::call(Stamp {
                    key: "12".to_owned(),
                }))
                .await
            {
                Ok(_) => Ok(Done { level: 12 }),
                Err(failure) => Err(failure.into()),
            }
        }
    }

    pub struct Chain13;

    #[horsies::workflow]
    impl DurableFunction for Chain13 {
        const NAME: &'static str = "cmp07_chain_13";
        const VERSION: u16 = 1;
        type Input = C13;
        type Output = Done;
        type Error = NoError;

        fn spec() -> DurableFunctionSpec<Self> {
            let spec = DurableFunctionSpec::new(EXECUTION, WORKFLOW_DEADLINE);
            spec.end_hook(EndHook::workflow(Chain14::definition()))
        }

        async fn run(
            ctx: WorkflowContext,
            _value: C13,
        ) -> Result<Done, RunStop<NoError>> {
            match ctx
                .run_step(StampTask::call(Stamp {
                    key: "13".to_owned(),
                }))
                .await
            {
                Ok(_) => Ok(Done { level: 13 }),
                Err(failure) => Err(failure.into()),
            }
        }
    }

    pub struct Chain14;

    #[horsies::workflow]
    impl DurableFunction for Chain14 {
        const NAME: &'static str = "cmp07_chain_14";
        const VERSION: u16 = 1;
        type Input = C14;
        type Output = Done;
        type Error = NoError;

        fn spec() -> DurableFunctionSpec<Self> {
            let spec = DurableFunctionSpec::new(EXECUTION, WORKFLOW_DEADLINE);
            spec.end_hook(EndHook::workflow(Chain15::definition()))
        }

        async fn run(
            ctx: WorkflowContext,
            _value: C14,
        ) -> Result<Done, RunStop<NoError>> {
            match ctx
                .run_step(StampTask::call(Stamp {
                    key: "14".to_owned(),
                }))
                .await
            {
                Ok(_) => Ok(Done { level: 14 }),
                Err(failure) => Err(failure.into()),
            }
        }
    }

    pub struct Chain15;

    #[horsies::workflow]
    impl DurableFunction for Chain15 {
        const NAME: &'static str = "cmp07_chain_15";
        const VERSION: u16 = 1;
        type Input = C15;
        type Output = Done;
        type Error = NoError;

        fn spec() -> DurableFunctionSpec<Self> {
            let spec = DurableFunctionSpec::new(EXECUTION, WORKFLOW_DEADLINE);
            spec.end_hook(EndHook::workflow(Chain16::definition()))
        }

        async fn run(
            ctx: WorkflowContext,
            _value: C15,
        ) -> Result<Done, RunStop<NoError>> {
            match ctx
                .run_step(StampTask::call(Stamp {
                    key: "15".to_owned(),
                }))
                .await
            {
                Ok(_) => Ok(Done { level: 15 }),
                Err(failure) => Err(failure.into()),
            }
        }
    }

    pub struct Chain16;

    #[horsies::workflow]
    impl DurableFunction for Chain16 {
        const NAME: &'static str = "cmp07_chain_16";
        const VERSION: u16 = 1;
        type Input = C16;
        type Output = Done;
        type Error = NoError;

        fn spec() -> DurableFunctionSpec<Self> {
            let spec = DurableFunctionSpec::new(EXECUTION, WORKFLOW_DEADLINE);
            spec.end_hook(EndHook::workflow(Chain17::definition()))
        }

        async fn run(
            ctx: WorkflowContext,
            _value: C16,
        ) -> Result<Done, RunStop<NoError>> {
            match ctx
                .run_step(StampTask::call(Stamp {
                    key: "16".to_owned(),
                }))
                .await
            {
                Ok(_) => Ok(Done { level: 16 }),
                Err(failure) => Err(failure.into()),
            }
        }
    }

    pub struct Chain17;

    #[horsies::workflow]
    impl DurableFunction for Chain17 {
        const NAME: &'static str = "cmp07_chain_17";
        const VERSION: u16 = 1;
        type Input = C17;
        type Output = Done;
        type Error = NoError;

        fn spec() -> DurableFunctionSpec<Self> {
            let spec = DurableFunctionSpec::new(EXECUTION, WORKFLOW_DEADLINE);
            spec.end_hook(EndHook::workflow(Chain18::definition()))
        }

        async fn run(
            ctx: WorkflowContext,
            _value: C17,
        ) -> Result<Done, RunStop<NoError>> {
            match ctx
                .run_step(StampTask::call(Stamp {
                    key: "17".to_owned(),
                }))
                .await
            {
                Ok(_) => Ok(Done { level: 17 }),
                Err(failure) => Err(failure.into()),
            }
        }
    }

    pub struct Chain18;

    #[horsies::workflow]
    impl DurableFunction for Chain18 {
        const NAME: &'static str = "cmp07_chain_18";
        const VERSION: u16 = 1;
        type Input = C18;
        type Output = Done;
        type Error = NoError;

        fn spec() -> DurableFunctionSpec<Self> {
            let spec = DurableFunctionSpec::new(EXECUTION, WORKFLOW_DEADLINE);
            spec.end_hook(EndHook::workflow(Chain19::definition()))
        }

        async fn run(
            ctx: WorkflowContext,
            _value: C18,
        ) -> Result<Done, RunStop<NoError>> {
            match ctx
                .run_step(StampTask::call(Stamp {
                    key: "18".to_owned(),
                }))
                .await
            {
                Ok(_) => Ok(Done { level: 18 }),
                Err(failure) => Err(failure.into()),
            }
        }
    }

    pub struct Chain19;

    #[horsies::workflow]
    impl DurableFunction for Chain19 {
        const NAME: &'static str = "cmp07_chain_19";
        const VERSION: u16 = 1;
        type Input = C19;
        type Output = Done;
        type Error = NoError;

        fn spec() -> DurableFunctionSpec<Self> {
            let spec = DurableFunctionSpec::new(EXECUTION, WORKFLOW_DEADLINE);
            spec.end_hook(EndHook::workflow(Chain20::definition()))
        }

        async fn run(
            ctx: WorkflowContext,
            _value: C19,
        ) -> Result<Done, RunStop<NoError>> {
            match ctx
                .run_step(StampTask::call(Stamp {
                    key: "19".to_owned(),
                }))
                .await
            {
                Ok(_) => Ok(Done { level: 19 }),
                Err(failure) => Err(failure.into()),
            }
        }
    }

    pub struct Chain20;

    #[horsies::workflow]
    impl DurableFunction for Chain20 {
        const NAME: &'static str = "cmp07_chain_20";
        const VERSION: u16 = 1;
        type Input = C20;
        type Output = Done;
        type Error = NoError;

        fn spec() -> DurableFunctionSpec<Self> {
            let spec = DurableFunctionSpec::new(EXECUTION, WORKFLOW_DEADLINE);
            spec.end_hook(EndHook::workflow(Chain21::definition()))
        }

        async fn run(
            ctx: WorkflowContext,
            _value: C20,
        ) -> Result<Done, RunStop<NoError>> {
            match ctx
                .run_step(StampTask::call(Stamp {
                    key: "20".to_owned(),
                }))
                .await
            {
                Ok(_) => Ok(Done { level: 20 }),
                Err(failure) => Err(failure.into()),
            }
        }
    }

    pub struct Chain21;

    #[horsies::workflow]
    impl DurableFunction for Chain21 {
        const NAME: &'static str = "cmp07_chain_21";
        const VERSION: u16 = 1;
        type Input = C21;
        type Output = Done;
        type Error = NoError;

        fn spec() -> DurableFunctionSpec<Self> {
            let spec = DurableFunctionSpec::new(EXECUTION, WORKFLOW_DEADLINE);
            spec.end_hook(EndHook::workflow(Chain22::definition()))
        }

        async fn run(
            ctx: WorkflowContext,
            _value: C21,
        ) -> Result<Done, RunStop<NoError>> {
            match ctx
                .run_step(StampTask::call(Stamp {
                    key: "21".to_owned(),
                }))
                .await
            {
                Ok(_) => Ok(Done { level: 21 }),
                Err(failure) => Err(failure.into()),
            }
        }
    }

    pub struct Chain22;

    #[horsies::workflow]
    impl DurableFunction for Chain22 {
        const NAME: &'static str = "cmp07_chain_22";
        const VERSION: u16 = 1;
        type Input = C22;
        type Output = Done;
        type Error = NoError;

        fn spec() -> DurableFunctionSpec<Self> {
            let spec = DurableFunctionSpec::new(EXECUTION, WORKFLOW_DEADLINE);
            spec.end_hook(EndHook::workflow(Chain23::definition()))
        }

        async fn run(
            ctx: WorkflowContext,
            _value: C22,
        ) -> Result<Done, RunStop<NoError>> {
            match ctx
                .run_step(StampTask::call(Stamp {
                    key: "22".to_owned(),
                }))
                .await
            {
                Ok(_) => Ok(Done { level: 22 }),
                Err(failure) => Err(failure.into()),
            }
        }
    }

    pub struct Chain23;

    #[horsies::workflow]
    impl DurableFunction for Chain23 {
        const NAME: &'static str = "cmp07_chain_23";
        const VERSION: u16 = 1;
        type Input = C23;
        type Output = Done;
        type Error = NoError;

        fn spec() -> DurableFunctionSpec<Self> {
            let spec = DurableFunctionSpec::new(EXECUTION, WORKFLOW_DEADLINE);
            spec.end_hook(EndHook::workflow(Chain24::definition()))
        }

        async fn run(
            ctx: WorkflowContext,
            _value: C23,
        ) -> Result<Done, RunStop<NoError>> {
            match ctx
                .run_step(StampTask::call(Stamp {
                    key: "23".to_owned(),
                }))
                .await
            {
                Ok(_) => Ok(Done { level: 23 }),
                Err(failure) => Err(failure.into()),
            }
        }
    }

    pub struct Chain24;

    #[horsies::workflow]
    impl DurableFunction for Chain24 {
        const NAME: &'static str = "cmp07_chain_24";
        const VERSION: u16 = 1;
        type Input = C24;
        type Output = Done;
        type Error = NoError;

        fn spec() -> DurableFunctionSpec<Self> {
            let spec = DurableFunctionSpec::new(EXECUTION, WORKFLOW_DEADLINE);
            spec.end_hook(EndHook::workflow(Chain25::definition()))
        }

        async fn run(
            ctx: WorkflowContext,
            _value: C24,
        ) -> Result<Done, RunStop<NoError>> {
            match ctx
                .run_step(StampTask::call(Stamp {
                    key: "24".to_owned(),
                }))
                .await
            {
                Ok(_) => Ok(Done { level: 24 }),
                Err(failure) => Err(failure.into()),
            }
        }
    }

    pub struct Chain25;

    #[horsies::workflow]
    impl DurableFunction for Chain25 {
        const NAME: &'static str = "cmp07_chain_25";
        const VERSION: u16 = 1;
        type Input = C25;
        type Output = Done;
        type Error = NoError;

        fn spec() -> DurableFunctionSpec<Self> {
            let spec = DurableFunctionSpec::new(EXECUTION, WORKFLOW_DEADLINE);
            spec.end_hook(EndHook::workflow(Chain26::definition()))
        }

        async fn run(
            ctx: WorkflowContext,
            _value: C25,
        ) -> Result<Done, RunStop<NoError>> {
            match ctx
                .run_step(StampTask::call(Stamp {
                    key: "25".to_owned(),
                }))
                .await
            {
                Ok(_) => Ok(Done { level: 25 }),
                Err(failure) => Err(failure.into()),
            }
        }
    }

    pub struct Chain26;

    #[horsies::workflow]
    impl DurableFunction for Chain26 {
        const NAME: &'static str = "cmp07_chain_26";
        const VERSION: u16 = 1;
        type Input = C26;
        type Output = Done;
        type Error = NoError;

        fn spec() -> DurableFunctionSpec<Self> {
            let spec = DurableFunctionSpec::new(EXECUTION, WORKFLOW_DEADLINE);
            spec.end_hook(EndHook::workflow(Chain27::definition()))
        }

        async fn run(
            ctx: WorkflowContext,
            _value: C26,
        ) -> Result<Done, RunStop<NoError>> {
            match ctx
                .run_step(StampTask::call(Stamp {
                    key: "26".to_owned(),
                }))
                .await
            {
                Ok(_) => Ok(Done { level: 26 }),
                Err(failure) => Err(failure.into()),
            }
        }
    }

    pub struct Chain27;

    #[horsies::workflow]
    impl DurableFunction for Chain27 {
        const NAME: &'static str = "cmp07_chain_27";
        const VERSION: u16 = 1;
        type Input = C27;
        type Output = Done;
        type Error = NoError;

        fn spec() -> DurableFunctionSpec<Self> {
            let spec = DurableFunctionSpec::new(EXECUTION, WORKFLOW_DEADLINE);
            spec.end_hook(EndHook::workflow(Chain28::definition()))
        }

        async fn run(
            ctx: WorkflowContext,
            _value: C27,
        ) -> Result<Done, RunStop<NoError>> {
            match ctx
                .run_step(StampTask::call(Stamp {
                    key: "27".to_owned(),
                }))
                .await
            {
                Ok(_) => Ok(Done { level: 27 }),
                Err(failure) => Err(failure.into()),
            }
        }
    }

    pub struct Chain28;

    #[horsies::workflow]
    impl DurableFunction for Chain28 {
        const NAME: &'static str = "cmp07_chain_28";
        const VERSION: u16 = 1;
        type Input = C28;
        type Output = Done;
        type Error = NoError;

        fn spec() -> DurableFunctionSpec<Self> {
            let spec = DurableFunctionSpec::new(EXECUTION, WORKFLOW_DEADLINE);
            spec.end_hook(EndHook::workflow(Chain29::definition()))
        }

        async fn run(
            ctx: WorkflowContext,
            _value: C28,
        ) -> Result<Done, RunStop<NoError>> {
            match ctx
                .run_step(StampTask::call(Stamp {
                    key: "28".to_owned(),
                }))
                .await
            {
                Ok(_) => Ok(Done { level: 28 }),
                Err(failure) => Err(failure.into()),
            }
        }
    }

    pub struct Chain29;

    #[horsies::workflow]
    impl DurableFunction for Chain29 {
        const NAME: &'static str = "cmp07_chain_29";
        const VERSION: u16 = 1;
        type Input = C29;
        type Output = Done;
        type Error = NoError;

        fn spec() -> DurableFunctionSpec<Self> {
            let spec = DurableFunctionSpec::new(EXECUTION, WORKFLOW_DEADLINE);
            spec.end_hook(EndHook::workflow(Chain30::definition()))
        }

        async fn run(
            ctx: WorkflowContext,
            _value: C29,
        ) -> Result<Done, RunStop<NoError>> {
            match ctx
                .run_step(StampTask::call(Stamp {
                    key: "29".to_owned(),
                }))
                .await
            {
                Ok(_) => Ok(Done { level: 29 }),
                Err(failure) => Err(failure.into()),
            }
        }
    }

    pub struct Chain30;

    #[horsies::workflow]
    impl DurableFunction for Chain30 {
        const NAME: &'static str = "cmp07_chain_30";
        const VERSION: u16 = 1;
        type Input = C30;
        type Output = Done;
        type Error = NoError;

        fn spec() -> DurableFunctionSpec<Self> {
            let spec = DurableFunctionSpec::new(EXECUTION, WORKFLOW_DEADLINE);
            spec.end_hook(EndHook::workflow(Chain31::definition()))
        }

        async fn run(
            ctx: WorkflowContext,
            _value: C30,
        ) -> Result<Done, RunStop<NoError>> {
            match ctx
                .run_step(StampTask::call(Stamp {
                    key: "30".to_owned(),
                }))
                .await
            {
                Ok(_) => Ok(Done { level: 30 }),
                Err(failure) => Err(failure.into()),
            }
        }
    }

    pub struct Chain31;

    #[horsies::workflow]
    impl DurableFunction for Chain31 {
        const NAME: &'static str = "cmp07_chain_31";
        const VERSION: u16 = 1;
        type Input = C31;
        type Output = Done;
        type Error = NoError;

        fn spec() -> DurableFunctionSpec<Self> {
            let spec = DurableFunctionSpec::new(EXECUTION, WORKFLOW_DEADLINE);
            spec.end_hook(EndHook::workflow(Chain32::definition()))
        }

        async fn run(
            ctx: WorkflowContext,
            _value: C31,
        ) -> Result<Done, RunStop<NoError>> {
            match ctx
                .run_step(StampTask::call(Stamp {
                    key: "31".to_owned(),
                }))
                .await
            {
                Ok(_) => Ok(Done { level: 31 }),
                Err(failure) => Err(failure.into()),
            }
        }
    }

    pub struct Chain32;

    #[horsies::workflow]
    impl DurableFunction for Chain32 {
        const NAME: &'static str = "cmp07_chain_32";
        const VERSION: u16 = 1;
        type Input = C32;
        type Output = Done;
        type Error = NoError;

        fn spec() -> DurableFunctionSpec<Self> {
            let spec = DurableFunctionSpec::new(EXECUTION, WORKFLOW_DEADLINE);
            spec.end_hook(EndHook::workflow(Chain33::definition()))
        }

        async fn run(
            ctx: WorkflowContext,
            _value: C32,
        ) -> Result<Done, RunStop<NoError>> {
            match ctx
                .run_step(StampTask::call(Stamp {
                    key: "32".to_owned(),
                }))
                .await
            {
                Ok(_) => Ok(Done { level: 32 }),
                Err(failure) => Err(failure.into()),
            }
        }
    }

    pub struct Chain33;

    #[horsies::workflow]
    impl DurableFunction for Chain33 {
        const NAME: &'static str = "cmp07_chain_33";
        const VERSION: u16 = 1;
        type Input = C33;
        type Output = Done;
        type Error = NoError;

        fn spec() -> DurableFunctionSpec<Self> {
            let spec = DurableFunctionSpec::new(EXECUTION, WORKFLOW_DEADLINE);
            spec
        }

        async fn run(
            ctx: WorkflowContext,
            _value: C33,
        ) -> Result<Done, RunStop<NoError>> {
            match ctx
                .run_step(StampTask::call(Stamp {
                    key: "33".to_owned(),
                }))
                .await
            {
                Ok(_) => Ok(Done { level: 33 }),
                Err(failure) => Err(failure.into()),
            }
        }
    }

    pub fn definitions() -> Definitions {
        Definitions::new()
            .task::<Visit>()
            .task::<StampTask>()
            .durable_function::<WalkDefinition>()
            .durable_function::<Chain0>()
            .durable_function::<Chain1>()
            .durable_function::<Chain2>()
            .durable_function::<Chain3>()
            .durable_function::<Chain4>()
            .durable_function::<Chain5>()
            .durable_function::<Chain6>()
            .durable_function::<Chain7>()
            .durable_function::<Chain8>()
            .durable_function::<Chain9>()
            .durable_function::<Chain10>()
            .durable_function::<Chain11>()
            .durable_function::<Chain12>()
            .durable_function::<Chain13>()
            .durable_function::<Chain14>()
            .durable_function::<Chain15>()
            .durable_function::<Chain16>()
            .durable_function::<Chain17>()
            .durable_function::<Chain18>()
            .durable_function::<Chain19>()
            .durable_function::<Chain20>()
            .durable_function::<Chain21>()
            .durable_function::<Chain22>()
            .durable_function::<Chain23>()
            .durable_function::<Chain24>()
            .durable_function::<Chain25>()
            .durable_function::<Chain26>()
            .durable_function::<Chain27>()
            .durable_function::<Chain28>()
            .durable_function::<Chain29>()
            .durable_function::<Chain30>()
            .durable_function::<Chain31>()
            .durable_function::<Chain32>()
            .durable_function::<Chain33>()
    }

    pub fn walk_call(value: Walk) -> DurableFunctionCall<Walk, Depth, NoError> {
        WalkDefinition::call(value)
    }

    pub fn chain_call(value: Level) -> DurableFunctionCall<Level, Done, NoError> {
        Chain0::call(value)
    }
}

pub fn definitions(mode: Mode) -> Definitions {
    match mode {
        Mode::SharedAsync => shared_async::definitions(),
        Mode::Isolated | Mode::SharedThread => panic!("CMP-07 runs on shared_async bodies"),
    }
}

pub fn worker(mode: Mode) -> Worker {
    match mode {
        Mode::SharedAsync => mixed_worker(&format!("cmp07-{}", mode.name()), ISOLATED_PROCESSES),
        Mode::Isolated | Mode::SharedThread => panic!("CMP-07 runs on shared_async bodies"),
    }
}

pub fn walk_call(mode: Mode, value: Walk) -> DurableFunctionCall<Walk, Depth, NoError> {
    match mode {
        Mode::SharedAsync => shared_async::walk_call(value),
        Mode::Isolated | Mode::SharedThread => panic!("CMP-07 runs on shared_async bodies"),
    }
}

pub fn chain_call(mode: Mode, value: Level) -> DurableFunctionCall<Level, Done, NoError> {
    match mode {
        Mode::SharedAsync => shared_async::chain_call(value),
        Mode::Isolated | Mode::SharedThread => panic!("CMP-07 runs on shared_async bodies"),
    }
}

pub type WalkRef = DurableRunRef<Walk, Depth, NoError>;
pub type ChainRef = DurableRunRef<serde_json::Value, Done, NoError>;

pub fn walk_ref(id: horsies::WorkflowRunId) -> WalkRef {
    shared_async::WalkDefinition::ref_of(id)
}

pub fn walk_definition() -> horsies::DefinitionRef<WalkRef> {
    shared_async::WalkDefinition::definition()
}

/// A ref to chain run `level`, by its definition name and version, with no input decode: the chain inputs nest deeper
/// at every level.
pub fn chain_ref(level: usize, id: horsies::WorkflowRunId) -> ChainRef {
    let wire = serde_json::json!({
        "id": id.to_string(),
        "name": format!("cmp07_chain_{level}"),
        "version": 1,
    });
    serde_json::from_value(wire).expect("a chain run ref")
}
