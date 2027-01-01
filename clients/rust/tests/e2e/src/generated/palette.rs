//! The palette: task and workflow definitions for each case mode, and their bodies.

use std::time::Duration;

use perennial::blocking;
use perennial::{
    Attempt, AttemptStop, BlockingDatabaseStepSpec, BlockingDatabaseStepTask,
    BlockingDurableFunction, BlockingDurableFunctionSpec, BlockingTask, BlockingTaskSpec,
    BuiltInCode, CallerTransaction, DatabaseStepCall, DatabaseStepSpec, DatabaseStepStop,
    DatabaseStepTask, DefinitionRef, Definitions, DurableChildCall, DurableFunction,
    DurableFunctionCall, DurableFunctionSpec, Execution, Graph, GraphBuilder, GraphCall,
    GraphChildCall, GraphEnd, GraphSpec, InlineStepCall, NewSegment, NodeCall, Retry, RunDeadline,
    RunLimit, RunStop, StepCall, StepEndHookInput, Task, TaskCall, TaskRunRef, TaskSpec, WhenFull,
    WorkflowContext, sets::NewSegmentReason,
};

use crate::generated::case_model::{Mode, Run as CaseRun, canonical_run};
use crate::generated::ledger_gen::{self, AttemptFacts};
use crate::generated::logs::{HookRecord, with_logs};
use crate::generated::palette_types::{
    GEN_ASK, GEN_NOTE, GEN_PATCH, GEN_PUBLISHED, GEN_TIGHT, GenError, PaletteNodeValue, RunIn,
    TaskOutput, WorkIn,
};

pub const BODY_TIMEOUT: Duration = Duration::from_secs(60);
pub const GATED_BODY_TIMEOUT: Duration = Duration::from_secs(360);
pub const HOLD_VARIABLE: &str = "PERENNIAL_GEN_HOLD";

pub fn body_timeout() -> Duration {
    if std::env::var(HOLD_VARIABLE).is_ok() {
        GATED_BODY_TIMEOUT
    } else {
        BODY_TIMEOUT
    }
}

fn held_gates() -> Vec<(String, String)> {
    let Ok(text) = std::env::var(HOLD_VARIABLE) else {
        return Vec::new();
    };
    let Ok(value) = serde_json::from_str::<serde_json::Value>(&text) else {
        panic!("{HOLD_VARIABLE} is not JSON");
    };
    let Some(items) = value.as_array() else {
        panic!("{HOLD_VARIABLE} is not a JSON list");
    };
    items
        .iter()
        .filter_map(|item| {
            let pair = item.as_array()?;
            if pair.len() != 2 {
                return None;
            }
            let stage = pair[0].as_str()?;
            let path = pair[1].as_str()?;
            Some((stage.to_owned(), path.to_owned()))
        })
        .collect()
}

fn gate_name(stage: &str, path: &str) -> String {
    format!("hold:{stage}:{path}")
}

async fn hold_async(stage: &str, path: &str) {
    if !held_gates()
        .iter()
        .any(|(gate_stage, gate_path)| gate_stage == stage && gate_path == path)
    {
        return;
    }
    let gate = gate_name(stage, path);
    match ledger_gen::wait_gate(&gate, ledger_gen::GATE_BOUND).await {
        Ok(true) => {}
        Ok(false) => panic!(
            "{path}: gate {gate} not opened within {:?}",
            ledger_gen::GATE_BOUND
        ),
        Err(error) => panic!("{path}: the gate {gate} failed: {error}"),
    }
}

fn hold_blocking(stage: &str, path: &str) {
    if !held_gates()
        .iter()
        .any(|(gate_stage, gate_path)| gate_stage == stage && gate_path == path)
    {
        return;
    }
    let gate = gate_name(stage, path);
    match ledger_gen::wait_gate_blocking(&gate, ledger_gen::GATE_BOUND) {
        Ok(true) => {}
        Ok(false) => panic!(
            "{path}: gate {gate} not opened within {:?}",
            ledger_gen::GATE_BOUND
        ),
        Err(error) => panic!("{path}: the gate {gate} failed: {error}"),
    }
}
pub const TIME_UNIT: Duration = Duration::from_secs(3600);
pub const FAST_RETRY_DELAY: Duration = Duration::from_secs(1);
pub const EXPONENTIAL_MAX_DELAY: Duration = Duration::from_secs(4);
pub const KEY_KEEP_LONG_UNITS: u64 = 13;

pub const LOSS_CODES: [BuiltInCode; 13] = [
    BuiltInCode::AttemptLostWithWorker,
    BuiltInCode::AttemptCrashedItsChildProcess,
    BuiltInCode::AttemptLostWithSharedChildProcess,
    BuiltInCode::AttemptLostWhenReusedChildProcessDied,
    BuiltInCode::AttemptLostAtWorkerShutdown,
    BuiltInCode::AttemptLostSeatLeaseExpired,
    BuiltInCode::AttemptLostSeatDefect,
    BuiltInCode::AttemptLostSeatStartTimedOut,
    BuiltInCode::AttemptLostSeatStartFailed,
    BuiltInCode::AttemptLostBeforeBodyStart,
    BuiltInCode::AttemptLostAsChildProcessEnded,
    BuiltInCode::NeighbourBlockedLoop,
    BuiltInCode::NeighbourStuck,
];

pub const FANOUT_LIMIT: RunLimit = RunLimit::new("gen_fanout_places", 4, WhenFull::Wait);
pub const REFUSE_LIMIT: RunLimit = RunLimit::new("gen_refuse_place", 1, WhenFull::Refuse);
pub const WAIT_LIMIT: RunLimit = RunLimit::new("gen_wait_place", 1, WhenFull::Wait);

pub fn retry_for(name: &str) -> Retry<GenError> {
    match name {
        "gen_task_none" | "gen_task_fanout" | "gen_task_refuse" | "gen_db_step"
        | "gen_hook_task" => Retry::none(),
        "gen_task_declared" => Retry::fixed(3, FAST_RETRY_DELAY).on(GenError::GEN_ERROR),
        "gen_task_loss" => {
            if std::env::var("PERENNIAL_GEN_PLANT").is_ok_and(|value| value == "no_loss_retry") {
                Retry::none()
            } else {
                Retry::fixed(3, FAST_RETRY_DELAY).on_built_in(&LOSS_CODES)
            }
        }
        "gen_task_exponential" => Retry::exponential(3, FAST_RETRY_DELAY, EXPONENTIAL_MAX_DELAY)
            .on(GenError::GEN_ERROR)
            .on_built_in(&LOSS_CODES),
        "gen_task_slow" | "gen_task_wait" => Retry::fixed(2, TIME_UNIT).on(GenError::GEN_ERROR),
        "gen_db_step_retry" => Retry::fixed(2, FAST_RETRY_DELAY).on(GenError::GEN_ERROR),
        other => panic!("unknown palette task {other}"),
    }
}

fn db_retry_for(name: &str) -> Retry<GenError> {
    match name {
        "gen_db_step_retry" => Retry::fixed(2, FAST_RETRY_DELAY).on(GenError::GEN_ERROR),
        _ => Retry::none(),
    }
}

fn task_spec_async<D: Task<Input = WorkIn, Output = TaskOutput, Error = GenError>>(
    name: &str,
    execution: Execution,
) -> TaskSpec<D> {
    let spec = TaskSpec::new(execution, body_timeout()).retry(retry_for(name));
    match name {
        "gen_task_fanout" => spec.run_limit(FANOUT_LIMIT.per_creating_run()),
        "gen_task_refuse" => spec.run_limit(REFUSE_LIMIT),
        "gen_task_wait" => spec.run_limit(WAIT_LIMIT),
        _ => spec,
    }
}

fn task_spec_blocking<D: BlockingTask<Input = WorkIn, Output = TaskOutput, Error = GenError>>(
    name: &str,
    execution: Execution,
) -> BlockingTaskSpec<D> {
    let spec = BlockingTaskSpec::new(execution, body_timeout()).retry(retry_for(name));
    match name {
        "gen_task_fanout" => spec.run_limit(FANOUT_LIMIT.per_creating_run()),
        "gen_task_refuse" => spec.run_limit(REFUSE_LIMIT),
        "gen_task_wait" => spec.run_limit(WAIT_LIMIT),
        _ => spec,
    }
}

fn scripted_result(value: &WorkIn, number: u32) -> Result<PaletteNodeValue, GenError> {
    assert!(!value.script.is_empty(), "{}: an empty script", value.path);
    let index = usize::try_from(number.max(1))
        .unwrap_or(usize::MAX)
        .min(value.script.len())
        - 1;
    let step = &value.script[index];
    match step.behaviour.as_str() {
        "ok" => Ok(PaletteNodeValue::work_out(&value.path)),
        "declared" => {
            let code = step
                .error_code
                .clone()
                .unwrap_or_else(|| panic!("{}: a declared entry without a code", value.path));
            Err(GenError::new(code, value.path.clone(), Vec::new()))
        }
        "raises" => panic!("{}: scripted raise on attempt {number}", value.path),
        other => panic!("{}: unknown behaviour {other}", value.path),
    }
}

pub async fn task_body_async(
    attempt: Attempt,
    value: WorkIn,
) -> Result<TaskOutput, AttemptStop<GenError>> {
    let facts = AttemptFacts::of_attempt(&attempt);
    let run_id = attempt.run_id().to_string();
    let digest = value.digest();
    if let Err(error) = ledger_gen::record_start(
        &value.step_kind,
        &value.path,
        &facts,
        Some(&run_id),
        digest.as_deref(),
    )
    .await
    {
        panic!("{}: the ledger start failed: {error}", value.path);
    }
    hold_async("before_effect", &value.path).await;
    let result = scripted_result(&value, attempt.number());
    if result.is_ok() {
        if let Err(error) = ledger_gen::apply_effect(&value.step_kind, &value.path, &facts).await {
            panic!("{}: the ledger effect failed: {error}", value.path);
        }
        hold_async("after_effect", &value.path).await;
    }
    result.map_err(AttemptStop::Failed)
}

pub fn task_body_blocking(
    attempt: blocking::Attempt,
    value: WorkIn,
) -> Result<TaskOutput, AttemptStop<GenError>> {
    let facts = AttemptFacts::of_blocking_attempt(&attempt);
    let run_id = attempt.run_id().to_string();
    let digest = value.digest();
    if let Err(error) = ledger_gen::record_start_blocking(
        &value.step_kind,
        &value.path,
        &facts,
        Some(run_id),
        digest,
    ) {
        panic!("{}: the ledger start failed: {error}", value.path);
    }
    hold_blocking("before_effect", &value.path);
    let result = scripted_result(&value, attempt.number());
    if result.is_ok() {
        if let Err(error) = ledger_gen::apply_effect_blocking(&value.step_kind, &value.path, &facts)
        {
            panic!("{}: the ledger effect failed: {error}", value.path);
        }
        hold_blocking("after_effect", &value.path);
    }
    result.map_err(AttemptStop::Failed)
}

pub async fn db_body_async(
    tx: &mut CallerTransaction<'_>,
    value: WorkIn,
) -> Result<TaskOutput, DatabaseStepStop<GenError>> {
    let number = match ledger_gen::record_counted_start("database", &value.path).await {
        Ok(number) => number,
        Err(error) => panic!("{}: the ledger start failed: {error}", value.path),
    };
    if let Err(error) = tx
        .connection()
        .execute(ledger_gen::DB_ROW_INSERT, &[value.path.as_str().into()])
        .await
    {
        panic!("{}: the db row insert failed: {error:?}", value.path);
    }
    Ok(scripted_result(&value, u32::try_from(number).unwrap_or(0))?)
}

pub fn db_body_blocking(
    tx: &mut blocking::CallerTransaction<'_>,
    value: WorkIn,
) -> Result<TaskOutput, DatabaseStepStop<GenError>> {
    let number = match ledger_gen::record_counted_start_blocking("database", &value.path) {
        Ok(number) => number,
        Err(error) => panic!("{}: the ledger start failed: {error}", value.path),
    };
    if let Err(error) = tx
        .connection()
        .execute(ledger_gen::DB_ROW_INSERT, &[value.path.as_str().into()])
    {
        panic!("{}: the db row insert failed: {error:?}", value.path);
    }
    Ok(scripted_result(&value, u32::try_from(number).unwrap_or(0))?)
}

pub async fn hook_body_async(
    attempt: Attempt,
    value: StepEndHookInput<WorkIn, TaskOutput, GenError>,
) -> Result<TaskOutput, AttemptStop<GenError>> {
    let subject = value.input.path.clone();
    let path = format!("{subject}.hook");
    let run_id = attempt.run_id().to_string();
    with_logs(|logs| {
        logs.hooks.push(HookRecord {
            path: path.clone(),
            subject: subject.clone(),
            run_id: run_id.clone(),
        })
    });
    let facts = AttemptFacts::of_attempt(&attempt);
    if let Err(error) = ledger_gen::record_start("hook", &path, &facts, Some(&run_id), None).await {
        panic!("{path}: the ledger start failed: {error}");
    }
    if let Err(error) = ledger_gen::apply_effect("hook", &path, &facts).await {
        panic!("{path}: the ledger effect failed: {error}");
    }
    Ok(PaletteNodeValue::work_out(&path))
}

pub fn hook_body_blocking(
    attempt: blocking::Attempt,
    value: StepEndHookInput<WorkIn, TaskOutput, GenError>,
) -> Result<TaskOutput, AttemptStop<GenError>> {
    let subject = value.input.path.clone();
    let path = format!("{subject}.hook");
    let run_id = attempt.run_id().to_string();
    with_logs(|logs| {
        logs.hooks.push(HookRecord {
            path: path.clone(),
            subject: subject.clone(),
            run_id: run_id.clone(),
        })
    });
    let facts = AttemptFacts::of_blocking_attempt(&attempt);
    if let Err(error) = ledger_gen::record_start_blocking("hook", &path, &facts, Some(run_id), None)
    {
        panic!("{path}: the ledger start failed: {error}");
    }
    if let Err(error) = ledger_gen::apply_effect_blocking("hook", &path, &facts) {
        panic!("{path}: the ledger effect failed: {error}");
    }
    Ok(PaletteNodeValue::work_out(&path))
}

macro_rules! palette_task {
    ($ty:ident, $name:literal, async, $exec:expr) => {
        pub struct $ty;
        #[perennial::task]
        impl Task for $ty {
            const NAME: &'static str = $name;
            type Input = WorkIn;
            type Output = TaskOutput;
            type Error = GenError;
            fn spec() -> TaskSpec<Self> {
                task_spec_async::<Self>(Self::NAME, $exec)
            }
            async fn run(
                attempt: Attempt,
                input: WorkIn,
            ) -> Result<TaskOutput, AttemptStop<GenError>> {
                task_body_async(attempt, input).await
            }
        }
    };
    ($ty:ident, $name:literal, blocking, $exec:expr) => {
        pub struct $ty;
        #[perennial::task]
        impl BlockingTask for $ty {
            const NAME: &'static str = $name;
            type Input = WorkIn;
            type Output = TaskOutput;
            type Error = GenError;
            fn spec() -> BlockingTaskSpec<Self> {
                task_spec_blocking::<Self>(Self::NAME, $exec)
            }
            fn run(
                attempt: blocking::Attempt,
                input: WorkIn,
            ) -> Result<TaskOutput, AttemptStop<GenError>> {
                task_body_blocking(attempt, input)
            }
        }
    };
}

macro_rules! palette_db_task {
    ($ty:ident, $name:literal, async) => {
        pub struct $ty;
        impl DatabaseStepTask for $ty {
            const NAME: &'static str = $name;
            type Input = WorkIn;
            type Output = TaskOutput;
            type Error = GenError;
            fn spec() -> DatabaseStepSpec<Self> {
                DatabaseStepSpec::new(body_timeout()).retry(db_retry_for(Self::NAME))
            }
            async fn run(
                tx: &mut CallerTransaction<'_>,
                input: WorkIn,
            ) -> Result<TaskOutput, DatabaseStepStop<GenError>> {
                db_body_async(tx, input).await
            }
        }
    };
    ($ty:ident, $name:literal, blocking) => {
        pub struct $ty;
        impl BlockingDatabaseStepTask for $ty {
            const NAME: &'static str = $name;
            type Input = WorkIn;
            type Output = TaskOutput;
            type Error = GenError;
            fn spec() -> BlockingDatabaseStepSpec<Self> {
                BlockingDatabaseStepSpec::new(body_timeout()).retry(db_retry_for(Self::NAME))
            }
            fn run(
                tx: &mut blocking::CallerTransaction<'_>,
                input: WorkIn,
            ) -> Result<TaskOutput, DatabaseStepStop<GenError>> {
                db_body_blocking(tx, input)
            }
        }
    };
}

macro_rules! palette_hook_task {
    ($ty:ident, async, $exec:expr) => {
        pub struct $ty;
        #[perennial::task]
        impl Task for $ty {
            const NAME: &'static str = "gen_hook_task";
            type Input = StepEndHookInput<WorkIn, TaskOutput, GenError>;
            type Output = TaskOutput;
            type Error = GenError;
            fn spec() -> TaskSpec<Self> {
                TaskSpec::new($exec, body_timeout())
            }
            async fn run(
                attempt: Attempt,
                input: StepEndHookInput<WorkIn, TaskOutput, GenError>,
            ) -> Result<TaskOutput, AttemptStop<GenError>> {
                hook_body_async(attempt, input).await
            }
        }
    };
    ($ty:ident, blocking, $exec:expr) => {
        pub struct $ty;
        #[perennial::task]
        impl BlockingTask for $ty {
            const NAME: &'static str = "gen_hook_task";
            type Input = StepEndHookInput<WorkIn, TaskOutput, GenError>;
            type Output = TaskOutput;
            type Error = GenError;
            fn spec() -> BlockingTaskSpec<Self> {
                BlockingTaskSpec::new($exec, body_timeout())
            }
            fn run(
                attempt: blocking::Attempt,
                input: StepEndHookInput<WorkIn, TaskOutput, GenError>,
            ) -> Result<TaskOutput, AttemptStop<GenError>> {
                hook_body_blocking(attempt, input)
            }
        }
    };
}

pub type TaskCallMaker = fn(&str, WorkIn) -> Option<TaskCall<WorkIn, TaskOutput, GenError>>;
pub type NodeCallMaker = fn(&str, WorkIn) -> Option<NodeCall<WorkIn, TaskOutput, GenError>>;
pub type StepCallMaker = fn(&str, WorkIn) -> Option<StepCall<WorkIn, TaskOutput, GenError>>;
pub type InlineCallMaker = fn(&str, WorkIn) -> Option<InlineStepCall<WorkIn, TaskOutput, GenError>>;
pub type DatabaseCallMaker =
    fn(&str, WorkIn) -> Option<DatabaseStepCall<WorkIn, TaskOutput, GenError>>;
pub type HookDefinitionMaker = fn() -> DefinitionRef<
    TaskRunRef<StepEndHookInput<WorkIn, TaskOutput, GenError>, TaskOutput, GenError>,
>;

#[derive(Clone, Copy)]
pub struct PaletteOps {
    pub mode: Mode,
    pub inline_allowed: bool,
    pub task_call: TaskCallMaker,
    pub step_call: StepCallMaker,
    pub node_call: NodeCallMaker,
    pub durable_child_call: fn(u8, RunIn) -> DurableChildCall<RunIn, PaletteNodeValue, GenError>,
    pub graph_child_call: fn(RunIn) -> GraphChildCall<RunIn, PaletteNodeValue>,
    pub inline_call: InlineCallMaker,
    pub database_call: DatabaseCallMaker,
    pub hook_definition: HookDefinitionMaker,
    pub durable_call: fn(u8, RunIn) -> DurableFunctionCall<RunIn, PaletteNodeValue, GenError>,
    pub graph_call: fn(RunIn) -> GraphCall<RunIn, PaletteNodeValue>,
    pub async_new_segment: fn(&WorkflowContext, u8, RunIn) -> Result<NewSegment, NewSegmentReason>,
    pub blocking_new_segment:
        fn(&blocking::WorkflowContext, u8, RunIn) -> Result<NewSegment, NewSegmentReason>,
    pub durable_v1_ref:
        fn(perennial::WorkflowRunId) -> perennial::DurableRunRef<RunIn, PaletteNodeValue, GenError>,
    pub durable_v2_ref:
        fn(perennial::WorkflowRunId) -> perennial::DurableRunRef<RunIn, PaletteNodeValue, GenError>,
    pub graph_ref: fn(perennial::WorkflowRunId) -> perennial::GraphRunRef<RunIn, PaletteNodeValue>,
    pub definitions: fn() -> Definitions,
}

fn unavailable_async_new_segment(
    _ctx: &WorkflowContext,
    _version: u8,
    _input: RunIn,
) -> Result<NewSegment, NewSegmentReason> {
    panic!("a blocking palette has no async new_segment")
}

fn unavailable_blocking_new_segment(
    _ctx: &blocking::WorkflowContext,
    _version: u8,
    _input: RunIn,
) -> Result<NewSegment, NewSegmentReason> {
    panic!("an async palette has no blocking new_segment")
}

fn check_graph_input() -> RunIn {
    let run = CaseRun::Graph {
        path: "check1".to_owned(),
        nodes: vec![crate::generated::case_model::Node::TaskNode {
            id: "n0".to_owned(),
            work: crate::generated::case_model::Work {
                path: "check1.n0".to_owned(),
                palette_task: "gen_task_none".to_owned(),
                script: vec![crate::generated::case_model::Behaviour::ScriptOk {}],
                hook: false,
            },
            waits_for: None,
            bind: Vec::new(),
        }],
        end: crate::generated::case_model::GraphEnd {
            output: "n0".to_owned(),
            completes_when: crate::generated::case_model::Join::AllOf {
                refs: vec![crate::generated::case_model::Ref {
                    node: "n0".to_owned(),
                    ended: false,
                }],
            },
        },
    };
    RunIn {
        text: canonical_run(&run),
    }
}

macro_rules! add_task {
    (async, $defs:expr, $ty:ty) => {
        $defs.task::<$ty>()
    };
    (blocking, $defs:expr, $ty:ty) => {
        $defs.blocking_task::<$ty>()
    };
}
macro_rules! add_db {
    (async, $defs:expr, $ty:ty) => {
        $defs.database_step_task::<$ty>()
    };
    (blocking, $defs:expr, $ty:ty) => {
        $defs.blocking_database_step_task::<$ty>()
    };
}
macro_rules! add_hook {
    (async, $defs:expr, $ty:ty) => {
        $defs.task::<$ty>()
    };
    (blocking, $defs:expr, $ty:ty) => {
        $defs.blocking_task::<$ty>()
    };
}
macro_rules! add_durable {
    (async, $defs:expr, $ty:ty) => {
        $defs.durable_function::<$ty>()
    };
    (blocking, $defs:expr, $ty:ty) => {
        $defs.blocking_durable_function::<$ty>()
    };
}

macro_rules! define_durable {
    (async, $ty:ident, $version:literal, $mode:expr, [$($task:ident),+], $db:ident, $dbr:ident, $hook:ident, $v1:ident, $v2:ident, $graph:ident) => {
        #[perennial::workflow]
        impl DurableFunction for $ty {
            const NAME: &'static str = "gen_durable";
            const VERSION: u16 = $version;
            type Input = RunIn;
            type Output = PaletteNodeValue;
            type Error = GenError;

            fn spec() -> DurableFunctionSpec<Self> {
                DurableFunctionSpec::new(mode_execution($mode), RunDeadline::NoDeadline)
                    .signal(GEN_NOTE)
                    .signal(GEN_TIGHT)
                    .signal(GEN_ASK)
                    .publish(GEN_PUBLISHED)
                    .patch(GEN_PATCH)
                    $( .other_target(<$task>::definition()) )+
                    .other_target(<$db>::definition())
                    .other_target(<$dbr>::definition())
                    .other_target(<$hook>::definition())
                    .other_target(<$v1>::definition())
                    .other_target(<$v2>::definition())
                    .other_target(<$graph>::definition())
            }

            async fn run(ctx: WorkflowContext, input: RunIn) -> Result<PaletteNodeValue, RunStop<GenError>> {
                crate::generated::interpreter::interpret_durable_async(&OPS, ctx, input).await
            }
        }
    };
    (blocking, $ty:ident, $version:literal, $mode:expr, [$($task:ident),+], $db:ident, $dbr:ident, $hook:ident, $v1:ident, $v2:ident, $graph:ident) => {
        #[perennial::workflow]
        impl BlockingDurableFunction for $ty {
            const NAME: &'static str = "gen_durable";
            const VERSION: u16 = $version;
            type Input = RunIn;
            type Output = PaletteNodeValue;
            type Error = GenError;

            fn spec() -> BlockingDurableFunctionSpec<Self> {
                BlockingDurableFunctionSpec::new(mode_execution($mode), RunDeadline::NoDeadline)
                    .signal(GEN_NOTE)
                    .signal(GEN_TIGHT)
                    .signal(GEN_ASK)
                    .publish(GEN_PUBLISHED)
                    .patch(GEN_PATCH)
                    $( .other_target(<$task>::definition()) )+
                    .other_target(<$db>::definition())
                    .other_target(<$dbr>::definition())
                    .other_target(<$hook>::definition())
                    .other_target(<$v1>::definition())
                    .other_target(<$v2>::definition())
                    .other_target(<$graph>::definition())
            }

            fn run(
                ctx: blocking::WorkflowContext,
                input: RunIn,
            ) -> Result<PaletteNodeValue, RunStop<GenError>> {
                crate::generated::interpreter::interpret_durable_blocking(&OPS, ctx, input).map_err(|stop| *stop)
            }
        }
    };
}

pub fn mode_execution(mode: Mode) -> Execution {
    match mode {
        Mode::Isolated => Execution::Isolated,
        Mode::SharedAsync | Mode::SharedThread | Mode::Mixed => Execution::Shared,
    }
}

macro_rules! define_new_segment {
    (async, $v1:ident, $v2:ident) => {
        fn new_segment_async(
            ctx: &WorkflowContext,
            version: u8,
            input: RunIn,
        ) -> Result<NewSegment, NewSegmentReason> {
            match version {
                1 => ctx.new_segment::<$v1>(input),
                _ => ctx.new_segment::<$v2>(input),
            }
        }
        fn new_segment_blocking(
            ctx: &blocking::WorkflowContext,
            version: u8,
            input: RunIn,
        ) -> Result<NewSegment, NewSegmentReason> {
            unavailable_blocking_new_segment(ctx, version, input)
        }
        const NEW_SEGMENT_ASYNC: fn(
            &WorkflowContext,
            u8,
            RunIn,
        ) -> Result<NewSegment, NewSegmentReason> = new_segment_async;
        const NEW_SEGMENT_BLOCKING: fn(
            &blocking::WorkflowContext,
            u8,
            RunIn,
        ) -> Result<NewSegment, NewSegmentReason> = new_segment_blocking;
    };
    (blocking, $v1:ident, $v2:ident) => {
        fn new_segment_blocking(
            ctx: &blocking::WorkflowContext,
            version: u8,
            input: RunIn,
        ) -> Result<NewSegment, NewSegmentReason> {
            match version {
                1 => ctx.new_segment::<$v1>(input),
                _ => ctx.new_segment::<$v2>(input),
            }
        }
        fn new_segment_async(
            ctx: &WorkflowContext,
            version: u8,
            input: RunIn,
        ) -> Result<NewSegment, NewSegmentReason> {
            unavailable_async_new_segment(ctx, version, input)
        }
        const NEW_SEGMENT_ASYNC: fn(
            &WorkflowContext,
            u8,
            RunIn,
        ) -> Result<NewSegment, NewSegmentReason> = new_segment_async;
        const NEW_SEGMENT_BLOCKING: fn(
            &blocking::WorkflowContext,
            u8,
            RunIn,
        ) -> Result<NewSegment, NewSegmentReason> = new_segment_blocking;
    };
}

macro_rules! define_mode {
    ($module:ident, $mode:expr, $inline_allowed:expr,
     [$(
        $task_ty:ident : $task_name:literal : $task_form:ident : $task_exec:expr
     ),+],
     $db_step:ident : $db_step_form:ident : $db_step_exec:expr,
     $db_retry:ident : $db_retry_form:ident : $db_retry_exec:expr,
     $hook_ty:ident : $hook_form:ident : $hook_exec:expr,
     $durable_form:ident,
     $graph_exec:expr
    ) => {
        pub mod $module {
            use super::*;

            $(
                palette_task!($task_ty, $task_name, $task_form, $task_exec);
            )+
            palette_db_task!($db_step, "gen_db_step", $db_step_form);
            palette_db_task!($db_retry, "gen_db_step_retry", $db_retry_form);
            palette_hook_task!($hook_ty, $hook_form, $hook_exec);

            pub struct DurableV1;
            pub struct DurableV2;
            pub struct GenGraph;

            define_durable!($durable_form, DurableV1, 1, $mode, [$( $task_ty ),+], $db_step, $db_retry, $hook_ty, DurableV1, DurableV2, GenGraph);
            define_durable!($durable_form, DurableV2, 2, $mode, [$( $task_ty ),+], $db_step, $db_retry, $hook_ty, DurableV1, DurableV2, GenGraph);

            #[perennial::workflow]
            impl Graph for GenGraph {
                const NAME: &'static str = "gen_graph";
                const VERSION: u16 = 1;
                type Input = RunIn;
                type Output = PaletteNodeValue;

                fn spec() -> GraphSpec<Self> {
                    GraphSpec::new($graph_exec, RunDeadline::NoDeadline, check_graph_input())
                        .signal(GEN_NOTE)
                        .signal(GEN_TIGHT)
                        $( .other_target(<$task_ty>::definition()) )+
                        .other_target(<$db_step>::definition())
                        .other_target(<$db_retry>::definition())
                        .other_target(<$hook_ty>::definition())
                        .other_target(DurableV1::definition())
                        .other_target(DurableV2::definition())
                        .other_target(GenGraph::definition())
                }

                fn build(g: &mut GraphBuilder, input: RunIn) -> GraphEnd<PaletteNodeValue> {
                    crate::generated::interpreter::build_graph(&OPS, g, input)
                }
            }

            pub fn task_call(name: &str, input: WorkIn) -> Option<TaskCall<WorkIn, TaskOutput, GenError>> {
                match name {
                    $(
                        $task_name => Some(<$task_ty>::call(input)),
                    )+
                    _ => None,
                }
            }

            pub fn step_call(name: &str, input: WorkIn) -> Option<StepCall<WorkIn, TaskOutput, GenError>> {
                match name {
                    $(
                        $task_name => Some(<$task_ty>::step_call(input)),
                    )+
                    _ => None,
                }
            }

            pub fn node_call(name: &str, input: WorkIn) -> Option<NodeCall<WorkIn, TaskOutput, GenError>> {
                match name {
                    $(
                        $task_name => Some(<$task_ty>::node_call(input)),
                    )+
                    _ => None,
                }
            }

            pub fn durable_child_call(version: u8, input: RunIn) -> DurableChildCall<RunIn, PaletteNodeValue, GenError> {
                match version {
                    1 => DurableV1::child_call(input),
                    _ => DurableV2::child_call(input),
                }
            }

            pub fn graph_child_call(input: RunIn) -> GraphChildCall<RunIn, PaletteNodeValue> {
                GenGraph::child_call(input)
            }

            pub fn inline_call(name: &str, input: WorkIn) -> Option<InlineStepCall<WorkIn, TaskOutput, GenError>> {
                if !$inline_allowed {
                    return None;
                }
                match name {
                    $(
                        $task_name => Some(<$task_ty>::inline_call(input)),
                    )+
                    _ => None,
                }
            }

            pub fn database_call(name: &str, input: WorkIn) -> Option<DatabaseStepCall<WorkIn, TaskOutput, GenError>> {
                match name {
                    "gen_db_step" => Some(<$db_step>::call(input)),
                    "gen_db_step_retry" => Some(<$db_retry>::call(input)),
                    _ => None,
                }
            }

            pub fn durable_call(version: u8, input: RunIn) -> DurableFunctionCall<RunIn, PaletteNodeValue, GenError> {
                match version {
                    1 => DurableV1::call(input),
                    _ => DurableV2::call(input),
                }
            }

            pub fn graph_call(input: RunIn) -> GraphCall<RunIn, PaletteNodeValue> {
                GenGraph::call(input)
            }

            pub fn hook_definition() -> DefinitionRef<
                TaskRunRef<StepEndHookInput<WorkIn, TaskOutput, GenError>, TaskOutput, GenError>,
            > {
                <$hook_ty>::definition()
            }

            define_new_segment!($durable_form, DurableV1, DurableV2);

            pub fn durable_v1_ref(
                id: perennial::WorkflowRunId,
            ) -> perennial::DurableRunRef<RunIn, PaletteNodeValue, GenError> {
                DurableV1::ref_of(id)
            }

            pub fn durable_v2_ref(
                id: perennial::WorkflowRunId,
            ) -> perennial::DurableRunRef<RunIn, PaletteNodeValue, GenError> {
                DurableV2::ref_of(id)
            }

            pub fn graph_ref(
                id: perennial::WorkflowRunId,
            ) -> perennial::GraphRunRef<RunIn, PaletteNodeValue> {
                GenGraph::ref_of(id)
            }

            pub fn definitions() -> Definitions {
                let defs = Definitions::new();
                $( let defs = add_task!($task_form, defs, $task_ty); )+
                let defs = add_db!($db_step_form, defs, $db_step);
                let defs = add_db!($db_retry_form, defs, $db_retry);
                let defs = add_hook!($hook_form, defs, $hook_ty);
                let defs = add_durable!($durable_form, defs, DurableV1);
                let defs = add_durable!($durable_form, defs, DurableV2);
                defs.graph::<GenGraph>()
            }

            pub const OPS: PaletteOps = PaletteOps {
                mode: $mode,
                inline_allowed: $inline_allowed,
                task_call,
                step_call,
                node_call,
                durable_child_call,
                graph_child_call,
                inline_call,
                database_call,
                hook_definition,
                durable_call,
                graph_call,
                async_new_segment: NEW_SEGMENT_ASYNC,
                blocking_new_segment: NEW_SEGMENT_BLOCKING,
                durable_v1_ref,
                durable_v2_ref,
                graph_ref,
                definitions,
            };
        }
    };
}

define_mode!(
    isolated,
    Mode::Isolated,
    false,
    [
        GenTaskNone: "gen_task_none": async: Execution::Isolated,
        GenTaskDeclared: "gen_task_declared": async: Execution::Isolated,
        GenTaskLoss: "gen_task_loss": async: Execution::Isolated,
        GenTaskExponential: "gen_task_exponential": async: Execution::Isolated,
        GenTaskSlow: "gen_task_slow": async: Execution::Isolated,
        GenTaskFanout: "gen_task_fanout": async: Execution::Isolated,
        GenTaskRefuse: "gen_task_refuse": async: Execution::Isolated,
        GenTaskWait: "gen_task_wait": async: Execution::Isolated
    ],
    GenDbStep: async: Execution::Isolated,
    GenDbStepRetry: async: Execution::Isolated,
    GenHookTask: async: Execution::Isolated,
    async,
    Execution::Isolated
);

define_mode!(
    shared_async,
    Mode::SharedAsync,
    true,
    [
        GenTaskNone: "gen_task_none": async: Execution::Shared,
        GenTaskDeclared: "gen_task_declared": async: Execution::Shared,
        GenTaskLoss: "gen_task_loss": async: Execution::Shared,
        GenTaskExponential: "gen_task_exponential": async: Execution::Shared,
        GenTaskSlow: "gen_task_slow": async: Execution::Shared,
        GenTaskFanout: "gen_task_fanout": async: Execution::Shared,
        GenTaskRefuse: "gen_task_refuse": async: Execution::Shared,
        GenTaskWait: "gen_task_wait": async: Execution::Shared
    ],
    GenDbStep: async: Execution::Shared,
    GenDbStepRetry: async: Execution::Shared,
    GenHookTask: async: Execution::Shared,
    async,
    Execution::Shared
);

define_mode!(
    shared_thread,
    Mode::SharedThread,
    false,
    [
        GenTaskNone: "gen_task_none": blocking: Execution::Shared,
        GenTaskDeclared: "gen_task_declared": blocking: Execution::Shared,
        GenTaskLoss: "gen_task_loss": blocking: Execution::Shared,
        GenTaskExponential: "gen_task_exponential": blocking: Execution::Shared,
        GenTaskSlow: "gen_task_slow": blocking: Execution::Shared,
        GenTaskFanout: "gen_task_fanout": blocking: Execution::Shared,
        GenTaskRefuse: "gen_task_refuse": blocking: Execution::Shared,
        GenTaskWait: "gen_task_wait": blocking: Execution::Shared
    ],
    GenDbStep: blocking: Execution::Shared,
    GenDbStepRetry: blocking: Execution::Shared,
    GenHookTask: blocking: Execution::Shared,
    blocking,
    Execution::Shared
);

define_mode!(
    mixed,
    Mode::Mixed,
    false,
    [
        GenTaskNone: "gen_task_none": async: Execution::Isolated,
        GenTaskDeclared: "gen_task_declared": async: Execution::Shared,
        GenTaskLoss: "gen_task_loss": blocking: Execution::Shared,
        GenTaskExponential: "gen_task_exponential": blocking: Execution::Isolated,
        GenTaskSlow: "gen_task_slow": async: Execution::Shared,
        GenTaskFanout: "gen_task_fanout": blocking: Execution::Shared,
        GenTaskRefuse: "gen_task_refuse": async: Execution::Shared,
        GenTaskWait: "gen_task_wait": blocking: Execution::Isolated
    ],
    GenDbStep: async: Execution::Shared,
    GenDbStepRetry: blocking: Execution::Shared,
    GenHookTask: async: Execution::Isolated,
    async,
    Execution::Isolated
);

pub fn ops(mode: Mode) -> PaletteOps {
    match mode {
        Mode::Isolated => isolated::OPS,
        Mode::SharedAsync => shared_async::OPS,
        Mode::SharedThread => shared_thread::OPS,
        Mode::Mixed => mixed::OPS,
    }
}

pub fn definitions(mode: Mode) -> Definitions {
    (ops(mode).definitions)()
}
