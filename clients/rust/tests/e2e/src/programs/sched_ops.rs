//! Scenario SCH-02: schedule operations.
//!
//! Code schedules: `tick` (the task `tick`, every 1 s) and `nightly` (the graph `nightly_graph`, every 2 s, catch-up
//! 2). The data schedule `audit` (the durable function `audit`) is made, changed and removed at run time. Every body
//! applies one effect keyed by the fire time of the schedule that made its run (`root_origin`), so a fire time that
//! made two runs shows as a repeated effect.

use std::time::Duration;

use chrono_tz::UTC;
use perennial::{
    AllOf, Attempt, AttemptStop, Client, Config, Database, Definitions, DurableFunction,
    DurableFunctionCall, DurableFunctionSpec, DurableRunRef, Execution, Graph, GraphBuilder,
    GraphCall, GraphEnd, GraphRunRef, GraphSpec, InvalidConfig, NoError, Origin, RunStop, Schedule,
    SchedulePattern, ScheduleSet, Scheduler, Task, TaskCall, TaskRunRef, TaskSpec, Worker,
    WorkflowContext,
};
use serde::{Deserialize, Serialize};

use crate::flt_helpers::mixed_worker_seats;
use crate::programs::common::{BODY_TIMEOUT, WORKFLOW_DEADLINE, apply, start_only};
use crate::sch_helpers::datetime_key;
use crate::selection::{Mode, Selection};

pub const TICK_EVERY: Duration = Duration::from_secs(1);
pub const NIGHTLY_EVERY: Duration = Duration::from_secs(2);
pub const NIGHTLY_CATCH_UP: u32 = 2;
pub const TICK_CATCH_UP: u32 = 3;
pub const AUDIT_FIRST_EVERY: Duration = Duration::from_secs(1);
pub const AUDIT_CHANGED_EVERY: Duration = Duration::from_secs(3600);
pub const ISOLATED_PROCESSES: u32 = 2;
pub const SEATS_PER_SHARED_PROCESS: u32 = 8;
pub const SCHEDULER_CHECK_INTERVAL: Duration = Duration::from_secs(1);

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Label {
    pub label: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Done {
    pub label: String,
}

pub fn fire_key(origin: &Origin) -> String {
    match origin {
        Origin::ScheduledFire { fire_time, .. } => datetime_key(*fire_time),
        other => panic!("a scheduled run with the origin {other:?}"),
    }
}

macro_rules! effect_body {
    ($struct:ident, name = $name:literal, effect = $effect:literal) => {
        pub struct $struct;
        #[perennial::task]
        impl Task for $struct {
            const NAME: &'static str = $name;
            type Input = Label;
            type Output = Done;
            type Error = NoError;

            fn spec() -> TaskSpec<Self> {
                TaskSpec::new(Execution::Shared, BODY_TIMEOUT)
            }

            async fn run(attempt: Attempt, input: Label) -> Result<Done, AttemptStop<NoError>> {
                let key = fire_key(attempt.root_origin());
                start_only($effect, &key, &attempt).await;
                apply($effect, &key, &attempt).await;
                Ok(Done { label: input.label })
            }
        }
    };
}

effect_body!(Tick, name = "sch02_tick", effect = "tick");
effect_body!(RollNode, name = "sch02_roll", effect = "nightly");
effect_body!(AuditStep, name = "sch02_audit_step", effect = "audit");

pub struct NightlyGraph;
#[perennial::workflow]
impl Graph for NightlyGraph {
    const NAME: &'static str = "sch02_nightly_graph";
    const VERSION: u16 = 1;
    type Input = Label;
    type Output = Done;

    fn spec() -> GraphSpec<Self> {
        GraphSpec::new(
            Execution::Shared,
            WORKFLOW_DEADLINE,
            Label {
                label: "check".to_owned(),
            },
        )
    }

    fn build(g: &mut GraphBuilder, value: Label) -> GraphEnd<Done> {
        let roll = g.task("roll", RollNode::node_call(Label { label: value.label }));
        g.end(&roll, AllOf::new().completed(&roll))
    }
}

pub struct Audit;
#[perennial::workflow]
impl DurableFunction for Audit {
    const NAME: &'static str = "sch02_audit";
    const VERSION: u16 = 1;
    type Input = Label;
    type Output = Done;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE)
    }

    async fn run(ctx: WorkflowContext, value: Label) -> Result<Done, RunStop<NoError>> {
        match ctx
            .run_step(AuditStep::step_call(Label { label: value.label }))
            .await
        {
            Ok(done) => Ok(done),
            Err(failure) => Err(failure.into()),
        }
    }
}

pub fn definitions(mode: Mode) -> Definitions {
    match mode {
        Mode::SharedAsync => Definitions::new()
            .task::<Tick>()
            .task::<RollNode>()
            .task::<AuditStep>()
            .graph::<NightlyGraph>()
            .durable_function::<Audit>()
            .schedules(
                ScheduleSet::new("test")
                    .schedule(Schedule::new(
                        "tick",
                        Tick::call(Label {
                            label: "tick".to_owned(),
                        }),
                        SchedulePattern::interval(TICK_EVERY),
                        UTC,
                        TICK_CATCH_UP,
                    ))
                    .schedule(Schedule::new(
                        "nightly",
                        NightlyGraph::call(Label {
                            label: "nightly".to_owned(),
                        }),
                        SchedulePattern::interval(NIGHTLY_EVERY),
                        UTC,
                        NIGHTLY_CATCH_UP,
                    )),
            ),
        Mode::Isolated | Mode::SharedThread => panic!("SCH-02 runs on shared_async"),
    }
}

pub fn worker(mode: Mode) -> Worker {
    match mode {
        Mode::SharedAsync => mixed_worker_seats(
            "sch02-shared-async",
            ISOLATED_PROCESSES,
            SEATS_PER_SHARED_PROCESS,
        ),
        Mode::Isolated | Mode::SharedThread => panic!("SCH-02 runs on shared_async"),
    }
}

pub fn create_worker_client(
    selection: Selection,
    database_url: &str,
) -> Result<Client, InvalidConfig> {
    Client::create(
        definitions(selection.mode),
        Config::new(Database::new(database_url))
            .worker(worker(selection.mode))
            .scheduler(Scheduler::new().check_interval(SCHEDULER_CHECK_INTERVAL)),
    )
}

pub fn tick_call(input: Label) -> TaskCall<Label, Done, NoError> {
    Tick::call(input)
}

pub fn audit_call(mode: Mode, input: Label) -> DurableFunctionCall<Label, Done, NoError> {
    match mode {
        Mode::SharedAsync => Audit::call(input),
        Mode::Isolated | Mode::SharedThread => panic!("SCH-02 runs on shared_async"),
    }
}

pub fn nightly_call(mode: Mode, input: Label) -> GraphCall<Label, Done> {
    match mode {
        Mode::SharedAsync => NightlyGraph::call(input),
        Mode::Isolated | Mode::SharedThread => panic!("SCH-02 runs on shared_async"),
    }
}

pub type TickRef = TaskRunRef<Label, Done, NoError>;
pub type AuditRef = DurableRunRef<Label, Done, NoError>;
pub type NightlyRef = GraphRunRef<Label, Done>;

pub fn tick_ref(id: perennial::TaskRunId) -> TickRef {
    Tick::ref_of(id)
}

pub fn audit_ref(id: perennial::WorkflowRunId) -> AuditRef {
    Audit::ref_of(id)
}

pub fn nightly_ref(id: perennial::WorkflowRunId) -> NightlyRef {
    NightlyGraph::ref_of(id)
}

pub fn audit_definition() -> perennial::DefinitionRef<AuditRef> {
    Audit::definition()
}

pub fn nightly_definition() -> perennial::DefinitionRef<NightlyRef> {
    NightlyGraph::definition()
}
