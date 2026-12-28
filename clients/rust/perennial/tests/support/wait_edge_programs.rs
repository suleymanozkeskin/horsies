//! The programs of the wait edge tests. Every client has the same programs with the same names, so the edges that
//! each client sends can be compared by name.
//!
//! - `unlimited_durable_parent`: a durable parent with no run limit runs a durable child with a run limit.
//! - `unlimited_graph_parent`: a graph parent with no run limit starts the same child.
//! - `limit_cycle`: durable function A (limit A) runs B (limit B), and B runs A.
//! - `limit_cycle_through_unlimited`: durable function A (limit A) runs U (no limit), and U runs A.
//!
//! - `dynamic_parent`: a durable parent whose body runs a child through a function without `.other_target`.
//! - `dynamic_parent_with_among`: the same body, whose call lists `LimitedChild` in `among`.
//! - `dynamic_task_parent`: a durable parent whose body runs a task through a function, and lists `WeTask` in `among`.
//!
//! The file is included by the unit tests of the crate and by the end-to-end test; it names the crate as `perennial`.

use std::time::Duration;

use perennial::{
    AllOf, AttemptStop, Definitions, DurableChildCall, DurableFunction, DurableFunctionSpec,
    Execution, Graph, GraphBuilder, GraphEnd, GraphSpec, NoError, Queue, Retention, RunDeadline,
    RunLimit, RunStop, StepCall, Task, TaskSpec, WhenFull, WorkflowContext,
};

const QUEUE: Queue = Queue::new("we_q", 1);
const LIMIT_A: RunLimit = RunLimit::new("we_limit_a", 1, WhenFull::Refuse);
const LIMIT_B: RunLimit = RunLimit::new("we_limit_b", 1, WhenFull::Refuse);

struct WeTask;

#[perennial::task]
impl Task for WeTask {
    const NAME: &'static str = "we_task";
    type Input = i64;
    type Output = i64;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30))
            .queue(QUEUE)
            .retention(Retention::days(1))
    }

    async fn run(_attempt: perennial::Attempt, input: i64) -> Result<i64, AttemptStop<NoError>> {
        Ok(input)
    }
}

struct LimitedChild;

#[perennial::workflow]
impl DurableFunction for LimitedChild {
    const NAME: &'static str = "we_limited_child";
    const VERSION: u16 = 1;
    type Input = i64;
    type Output = i64;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, RunDeadline::NoDeadline)
            .queue(QUEUE)
            .retention(Retention::days(1))
            .run_limit(LIMIT_A)
    }

    async fn run(ctx: WorkflowContext, input: i64) -> Result<i64, RunStop<NoError>> {
        match ctx.run_step(WeTask::step_call(input)).await {
            Ok(value) => Ok(value),
            Err(_refused) => Ok(-1),
        }
    }
}

struct DurableParent;

#[perennial::workflow]
impl DurableFunction for DurableParent {
    const NAME: &'static str = "we_parent";
    const VERSION: u16 = 1;
    type Input = i64;
    type Output = i64;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, RunDeadline::NoDeadline)
            .queue(QUEUE)
            .retention(Retention::days(1))
    }

    async fn run(ctx: WorkflowContext, input: i64) -> Result<i64, RunStop<NoError>> {
        match ctx.run_child(LimitedChild::child_call(input)).await {
            Ok(value) => Ok(value),
            Err(_refused) => Ok(-1),
        }
    }
}

struct GraphParent;

#[perennial::workflow]
impl Graph for GraphParent {
    const NAME: &'static str = "we_graph_parent";
    const VERSION: u16 = 1;
    type Input = i64;
    type Output = i64;

    fn spec() -> GraphSpec<Self> {
        GraphSpec::new(Execution::Shared, RunDeadline::NoDeadline, 1)
            .queue(QUEUE)
            .retention(Retention::days(1))
    }

    fn build(g: &mut GraphBuilder, input: i64) -> GraphEnd<i64> {
        let child = g.child("child", LimitedChild::child_call(input));
        let done = g.task_after(
            "done",
            WeTask::node_call(input),
            AllOf::new().completed(&child),
        );
        g.end(&done, AllOf::new().completed(&done))
    }
}

struct CycleA;

#[perennial::workflow]
impl DurableFunction for CycleA {
    const NAME: &'static str = "we_cycle_a";
    const VERSION: u16 = 1;
    type Input = i64;
    type Output = i64;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, RunDeadline::NoDeadline)
            .queue(QUEUE)
            .retention(Retention::days(1))
            .run_limit(LIMIT_A)
    }

    async fn run(ctx: WorkflowContext, input: i64) -> Result<i64, RunStop<NoError>> {
        match ctx.run_child(CycleB::child_call(input)).await {
            Ok(value) => Ok(value),
            Err(_refused) => Ok(-1),
        }
    }
}

struct CycleB;

#[perennial::workflow]
impl DurableFunction for CycleB {
    const NAME: &'static str = "we_cycle_b";
    const VERSION: u16 = 1;
    type Input = i64;
    type Output = i64;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, RunDeadline::NoDeadline)
            .queue(QUEUE)
            .retention(Retention::days(1))
            .run_limit(LIMIT_B)
    }

    async fn run(ctx: WorkflowContext, input: i64) -> Result<i64, RunStop<NoError>> {
        match ctx.run_child(CycleA::child_call(input)).await {
            Ok(value) => Ok(value),
            Err(_refused) => Ok(-1),
        }
    }
}

struct ThroughA;

#[perennial::workflow]
impl DurableFunction for ThroughA {
    const NAME: &'static str = "we_through_a";
    const VERSION: u16 = 1;
    type Input = i64;
    type Output = i64;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, RunDeadline::NoDeadline)
            .queue(QUEUE)
            .retention(Retention::days(1))
            .run_limit(LIMIT_A)
    }

    async fn run(ctx: WorkflowContext, input: i64) -> Result<i64, RunStop<NoError>> {
        match ctx.run_child(ThroughUnlimited::child_call(input)).await {
            Ok(value) => Ok(value),
            Err(_refused) => Ok(-1),
        }
    }
}

struct ThroughUnlimited;

#[perennial::workflow]
impl DurableFunction for ThroughUnlimited {
    const NAME: &'static str = "we_through_unlimited";
    const VERSION: u16 = 1;
    type Input = i64;
    type Output = i64;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, RunDeadline::NoDeadline)
            .queue(QUEUE)
            .retention(Retention::days(1))
    }

    async fn run(ctx: WorkflowContext, input: i64) -> Result<i64, RunStop<NoError>> {
        match ctx.run_child(ThroughA::child_call(input)).await {
            Ok(value) => Ok(value),
            Err(_refused) => Ok(-1),
        }
    }
}

fn chosen_child(input: i64) -> DurableChildCall<i64, i64, NoError> {
    LimitedChild::child_call(input)
}

struct DynamicParent;

#[perennial::workflow]
impl DurableFunction for DynamicParent {
    const NAME: &'static str = "we_dynamic_parent";
    const VERSION: u16 = 1;
    type Input = i64;
    type Output = i64;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, RunDeadline::NoDeadline)
            .queue(QUEUE)
            .retention(Retention::days(1))
    }

    async fn run(ctx: WorkflowContext, input: i64) -> Result<i64, RunStop<NoError>> {
        match ctx.run_child(chosen_child(input)).await {
            Ok(value) => Ok(value),
            Err(_refused) => Ok(-1),
        }
    }
}

struct UnrelatedTask;

#[perennial::task]
impl Task for UnrelatedTask {
    const NAME: &'static str = "we_unrelated_task";
    type Input = i64;
    type Output = i64;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30))
            .queue(QUEUE)
            .retention(Retention::days(1))
    }

    async fn run(_attempt: perennial::Attempt, input: i64) -> Result<i64, AttemptStop<NoError>> {
        Ok(input)
    }
}

struct DynamicParentWithAmong;

#[perennial::workflow]
impl DurableFunction for DynamicParentWithAmong {
    const NAME: &'static str = "we_dynamic_parent_declared";
    const VERSION: u16 = 1;
    type Input = i64;
    type Output = i64;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, RunDeadline::NoDeadline)
            .queue(QUEUE)
            .retention(Retention::days(1))
    }

    async fn run(ctx: WorkflowContext, input: i64) -> Result<i64, RunStop<NoError>> {
        match ctx
            .run_child(chosen_child(input).among([LimitedChild::definition()]))
            .await
        {
            Ok(value) => Ok(value),
            Err(_refused) => Ok(-1),
        }
    }
}

pub fn dynamic_parent() -> Definitions {
    Definitions::new()
        .task::<WeTask>()
        .durable_function::<DynamicParent>()
        .durable_function::<LimitedChild>()
}

pub fn dynamic_parent_with_among() -> Definitions {
    Definitions::new()
        .task::<WeTask>()
        .durable_function::<DynamicParentWithAmong>()
        .durable_function::<LimitedChild>()
}

pub fn dynamic_parent_with_among_and_unrelated_task() -> Definitions {
    Definitions::new()
        .task::<WeTask>()
        .task::<UnrelatedTask>()
        .durable_function::<DynamicParentWithAmong>()
        .durable_function::<LimitedChild>()
}

fn chosen_task(input: i64) -> StepCall<i64, i64, NoError> {
    WeTask::step_call(input)
}

struct DynamicTaskParent;

#[perennial::workflow]
impl DurableFunction for DynamicTaskParent {
    const NAME: &'static str = "we_dynamic_task_parent";
    const VERSION: u16 = 1;
    type Input = i64;
    type Output = i64;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, RunDeadline::NoDeadline)
            .queue(QUEUE)
            .retention(Retention::days(1))
    }

    async fn run(ctx: WorkflowContext, input: i64) -> Result<i64, RunStop<NoError>> {
        match ctx
            .run_step(chosen_task(input).among([WeTask::definition()]))
            .await
        {
            Ok(value) => Ok(value),
            Err(_refused) => Ok(-1),
        }
    }
}

pub fn dynamic_task_parent_with_among() -> Definitions {
    Definitions::new()
        .task::<WeTask>()
        .durable_function::<DynamicTaskParent>()
}

pub fn dynamic_task_parent_with_among_and_unrelated_task() -> Definitions {
    Definitions::new()
        .task::<WeTask>()
        .task::<UnrelatedTask>()
        .durable_function::<DynamicTaskParent>()
}

pub fn unlimited_durable_parent() -> Definitions {
    Definitions::new()
        .task::<WeTask>()
        .durable_function::<DurableParent>()
        .durable_function::<LimitedChild>()
}

pub fn unlimited_graph_parent() -> Definitions {
    Definitions::new()
        .task::<WeTask>()
        .graph::<GraphParent>()
        .durable_function::<LimitedChild>()
}

pub fn limit_cycle() -> Definitions {
    Definitions::new()
        .task::<WeTask>()
        .durable_function::<CycleA>()
        .durable_function::<CycleB>()
}

pub fn limit_cycle_through_unlimited() -> Definitions {
    Definitions::new()
        .task::<WeTask>()
        .durable_function::<ThroughA>()
        .durable_function::<ThroughUnlimited>()
}
