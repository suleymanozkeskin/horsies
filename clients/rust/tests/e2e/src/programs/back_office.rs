//! Scenario SCH-01: back office.
//!
//! One scheduler (inside the worker) fires three schedules every 2 s:
//! - `rollup` fires the graph `daily_rollup` (one node, the task `rollup_node`), catch-up 1;
//! - `sync` fires the durable function `sync_accounts` (one step, the task `sync_step`), catch-up 2;
//! - `quota` fires the durable function `quota_check` under the run limit `sch01_quota` (one open run, `Refuse`),
//!   catch-up 1. Its step `quota_step` is limited too (`sch01_quota_step`, 3 open runs, `Wait`). A run of
//!   `quota_check` with `hold = true` stands at the gate `quota_hold` in its step. `quota_check` has the run end hook
//!   `quota_report` (a durable function), which runs one step `report_step` per ended run.

use std::io::Write;
use std::path::PathBuf;
use std::time::Duration;

use chrono_tz::UTC;
use perennial::{
    AllOf, Attempt, AttemptStop, Client, Config, Database, Definitions, DurableFunction,
    DurableFunctionCall, DurableFunctionSpec, DurableRunRef, EndHook, Execution, Graph,
    GraphBuilder, GraphCall, GraphEnd, GraphRunRef, GraphSpec, InvalidConfig, NoError, Origin,
    Queue, RunEndHookInput, RunLimit, RunStop, Schedule, SchedulePattern, ScheduleSet, Scheduler,
    Task, TaskRunRef, TaskSpec, WhenFull, Worker, WorkflowContext,
};
use serde::{Deserialize, Serialize};

use crate::flt_helpers::mixed_worker_seats;
use crate::ledger::DATABASE_URL_VARIABLE;
use crate::programs::common::{
    BODY_TIMEOUT, GATED_BODY_TIMEOUT, WORKFLOW_DEADLINE, apply, start_only, wait_at_gate,
};
use crate::sch_helpers::datetime_key;
use crate::selection::Mode;

pub const EVERY: Duration = Duration::from_secs(2);
pub const SYNC_CATCH_UP: u32 = 2;
pub const QUOTA_LIMIT_NAME: &str = "sch01_quota";
pub const QUOTA_HOLD_GATE: &str = "quota_hold";
pub const ISOLATED_PROCESSES: u32 = 2;
pub const SEATS_PER_SHARED_PROCESS: u32 = 8;
pub const SCHEDULER_CHECK_INTERVAL: Duration = Duration::from_secs(1);

pub const QUOTA: RunLimit = RunLimit::new(QUOTA_LIMIT_NAME, 1, WhenFull::Refuse);
/// The queue of the `daily_rollup` wake-ups: a pause of it keeps a fired graph unbuilt.
pub const ROLLUP_QUEUE_NAME: &str = "sch01_rollup";
pub const ROLLUP_QUEUE: Queue = Queue::new(ROLLUP_QUEUE_NAME, 50);
pub const QUOTA_STEP: RunLimit = RunLimit::new("sch01_quota_step", 3, WhenFull::Wait);

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Label {
    pub label: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QuotaIn {
    pub label: String,
    pub hold: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Done {
    pub label: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReportIn {
    pub ended_run: String,
}

pub fn fire_key(origin: &Origin) -> String {
    match origin {
        Origin::ScheduledFire { fire_time, .. } => datetime_key(*fire_time),
        Origin::SentByCaller => "hand".to_owned(),
        other => panic!("a run with the origin {other:?}"),
    }
}

pub struct RollupNode;
#[perennial::task]
impl Task for RollupNode {
    const NAME: &'static str = "sch01_rollup_node";
    type Input = Label;
    type Output = Done;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, BODY_TIMEOUT)
    }

    async fn run(attempt: Attempt, input: Label) -> Result<Done, AttemptStop<NoError>> {
        let key = fire_key(attempt.root_origin());
        start_only("rollup", &key, &attempt).await;
        apply("rollup", &key, &attempt).await;
        Ok(Done { label: input.label })
    }
}

pub struct SyncStep;
#[perennial::task]
impl Task for SyncStep {
    const NAME: &'static str = "sch01_sync_step";
    type Input = Label;
    type Output = Done;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, BODY_TIMEOUT)
    }

    async fn run(attempt: Attempt, input: Label) -> Result<Done, AttemptStop<NoError>> {
        let key = fire_key(attempt.root_origin());
        start_only("sync", &key, &attempt).await;
        apply("sync", &key, &attempt).await;
        Ok(Done { label: input.label })
    }
}

pub struct QuotaStep;
#[perennial::task]
impl Task for QuotaStep {
    const NAME: &'static str = "sch01_quota_step";
    type Input = QuotaIn;
    type Output = Done;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, GATED_BODY_TIMEOUT).run_limit(QUOTA_STEP)
    }

    async fn run(attempt: Attempt, input: QuotaIn) -> Result<Done, AttemptStop<NoError>> {
        let key = fire_key(attempt.root_origin());
        start_only("quota", &key, &attempt).await;
        if input.hold {
            wait_at_gate("quota", &key, QUOTA_HOLD_GATE).await;
        }
        apply("quota", &key, &attempt).await;
        Ok(Done { label: input.label })
    }
}

pub struct ReportStep;
#[perennial::task]
impl Task for ReportStep {
    const NAME: &'static str = "sch01_report_step";
    type Input = ReportIn;
    type Output = Done;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, BODY_TIMEOUT)
    }

    async fn run(attempt: Attempt, input: ReportIn) -> Result<Done, AttemptStop<NoError>> {
        start_only("report", &input.ended_run, &attempt).await;
        apply("report", &input.ended_run, &attempt).await;
        Ok(Done {
            label: input.ended_run,
        })
    }
}

pub struct DailyRollup;
#[perennial::workflow]
impl Graph for DailyRollup {
    const NAME: &'static str = "sch01_daily_rollup";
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
        .queue(ROLLUP_QUEUE)
    }

    fn build(g: &mut GraphBuilder, value: Label) -> GraphEnd<Done> {
        record_rollup_build(&value.label);
        let roll = g.task("roll", RollupNode::node_call(Label { label: value.label }));
        g.end(&roll, AllOf::new().completed(&roll))
    }
}

pub struct SyncAccounts;
#[perennial::workflow]
impl DurableFunction for SyncAccounts {
    const NAME: &'static str = "sch01_sync_accounts";
    const VERSION: u16 = 1;
    type Input = Label;
    type Output = Done;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE)
    }

    async fn run(ctx: WorkflowContext, value: Label) -> Result<Done, RunStop<NoError>> {
        match ctx
            .run_step(SyncStep::step_call(Label { label: value.label }))
            .await
        {
            Ok(done) => Ok(done),
            Err(failure) => Err(failure.into()),
        }
    }
}

pub struct QuotaReport;
#[perennial::workflow]
impl DurableFunction for QuotaReport {
    const NAME: &'static str = "sch01_quota_report";
    const VERSION: u16 = 1;
    type Input = RunEndHookInput<QuotaIn, Done, NoError>;
    type Output = Done;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE)
    }

    async fn run(
        ctx: WorkflowContext,
        value: RunEndHookInput<QuotaIn, Done, NoError>,
    ) -> Result<Done, RunStop<NoError>> {
        match ctx
            .run_step(ReportStep::step_call(ReportIn {
                ended_run: value.run.id().to_string(),
            }))
            .await
        {
            Ok(done) => Ok(done),
            Err(failure) => Err(failure.into()),
        }
    }
}

pub struct QuotaCheck;
#[perennial::workflow]
impl DurableFunction for QuotaCheck {
    const NAME: &'static str = "sch01_quota_check";
    const VERSION: u16 = 1;
    type Input = QuotaIn;
    type Output = Done;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE)
            .run_limit(QUOTA)
            .end_hook(EndHook::workflow(QuotaReport::definition()))
    }

    async fn run(ctx: WorkflowContext, value: QuotaIn) -> Result<Done, RunStop<NoError>> {
        match ctx.run_step(QuotaStep::step_call(value)).await {
            Ok(done) => Ok(done),
            Err(failure) => Err(failure.into()),
        }
    }
}

/// The file that records the process of each `daily_rollup` graph build of one scenario database.
fn rollup_build_file(url: &str) -> PathBuf {
    let database = url.rsplit('/').next().unwrap_or(url);
    let database = database.split('?').next().unwrap_or(database);
    std::env::temp_dir().join(format!("sch01_rollup_builds_{database}"))
}

fn record_rollup_build(label: &str) {
    if label == "check" {
        return;
    }
    let url = match std::env::var(DATABASE_URL_VARIABLE) {
        Ok(url) => url,
        Err(std::env::VarError::NotPresent) => return,
        Err(cause) => panic!("the database URL of the builder: {cause}"),
    };
    let mut file = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(rollup_build_file(&url))
        .expect("the build record file");
    writeln!(file, "{}", std::process::id()).expect("the build record");
}

/// The process id of each recorded `daily_rollup` graph build.
pub fn rollup_build_pids(url: &str) -> Vec<u32> {
    match std::fs::read_to_string(rollup_build_file(url)) {
        Ok(text) => text
            .lines()
            .map(|line| line.parse().expect("a recorded process id"))
            .collect(),
        Err(cause) if cause.kind() == std::io::ErrorKind::NotFound => Vec::new(),
        Err(cause) => panic!("the build record file: {cause}"),
    }
}

pub fn definitions(mode: Mode) -> Definitions {
    match mode {
        Mode::SharedAsync => Definitions::new()
            .task::<RollupNode>()
            .task::<SyncStep>()
            .task::<QuotaStep>()
            .task::<ReportStep>()
            .graph::<DailyRollup>()
            .durable_function::<SyncAccounts>()
            .durable_function::<QuotaCheck>()
            .durable_function::<QuotaReport>()
            .schedules(
                ScheduleSet::new("test")
                    .schedule(Schedule::new(
                        "rollup",
                        DailyRollup::call(Label {
                            label: "rollup".to_owned(),
                        }),
                        SchedulePattern::interval(EVERY),
                        UTC,
                        1,
                    ))
                    .schedule(Schedule::new(
                        "sync",
                        SyncAccounts::call(Label {
                            label: "sync".to_owned(),
                        }),
                        SchedulePattern::interval(EVERY),
                        UTC,
                        SYNC_CATCH_UP,
                    ))
                    .schedule(Schedule::new(
                        "quota",
                        QuotaCheck::call(QuotaIn {
                            label: "quota".to_owned(),
                            hold: false,
                        }),
                        SchedulePattern::interval(EVERY),
                        UTC,
                        1,
                    )),
            ),
        Mode::Isolated | Mode::SharedThread => panic!("SCH-01 runs on shared_async"),
    }
}

pub fn worker(mode: Mode) -> Worker {
    match mode {
        Mode::SharedAsync => mixed_worker_seats(
            "sch01-shared-async",
            ISOLATED_PROCESSES,
            SEATS_PER_SHARED_PROCESS,
        ),
        Mode::Isolated | Mode::SharedThread => panic!("SCH-01 runs on shared_async"),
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

use crate::selection::Selection;

pub fn quota_check_call(mode: Mode, input: QuotaIn) -> DurableFunctionCall<QuotaIn, Done, NoError> {
    match mode {
        Mode::SharedAsync => QuotaCheck::call(input),
        Mode::Isolated | Mode::SharedThread => panic!("SCH-01 runs on shared_async"),
    }
}

pub fn rollup_call(mode: Mode, input: Label) -> GraphCall<Label, Done> {
    match mode {
        Mode::SharedAsync => DailyRollup::call(input),
        Mode::Isolated | Mode::SharedThread => panic!("SCH-01 runs on shared_async"),
    }
}

pub fn sync_call(mode: Mode, input: Label) -> DurableFunctionCall<Label, Done, NoError> {
    match mode {
        Mode::SharedAsync => SyncAccounts::call(input),
        Mode::Isolated | Mode::SharedThread => panic!("SCH-01 runs on shared_async"),
    }
}

pub type RollupRef = GraphRunRef<Label, Done>;
pub type SyncRef = DurableRunRef<Label, Done, NoError>;
pub type QuotaRef = DurableRunRef<QuotaIn, Done, NoError>;
pub type QuotaReportRef = DurableRunRef<RunEndHookInput<QuotaIn, Done, NoError>, Done, NoError>;
pub type RollupNodeRef = TaskRunRef<Label, Done, NoError>;
pub type SyncStepRef = TaskRunRef<Label, Done, NoError>;
pub type QuotaStepRef = TaskRunRef<QuotaIn, Done, NoError>;
pub type ReportStepRef = TaskRunRef<ReportIn, Done, NoError>;

pub fn rollup_ref(id: perennial::WorkflowRunId) -> RollupRef {
    DailyRollup::ref_of(id)
}

pub fn sync_ref(id: perennial::WorkflowRunId) -> SyncRef {
    SyncAccounts::ref_of(id)
}

pub fn quota_ref(id: perennial::WorkflowRunId) -> QuotaRef {
    QuotaCheck::ref_of(id)
}

pub fn quota_report_ref(id: perennial::WorkflowRunId) -> QuotaReportRef {
    QuotaReport::ref_of(id)
}

pub fn rollup_node_ref(id: perennial::TaskRunId) -> RollupNodeRef {
    RollupNode::ref_of(id)
}

pub fn sync_step_ref(id: perennial::TaskRunId) -> SyncStepRef {
    SyncStep::ref_of(id)
}

pub fn quota_step_ref(id: perennial::TaskRunId) -> QuotaStepRef {
    QuotaStep::ref_of(id)
}

pub fn report_step_ref(id: perennial::TaskRunId) -> ReportStepRef {
    ReportStep::ref_of(id)
}

pub fn rollup_node_definition() -> perennial::DefinitionRef<RollupNodeRef> {
    RollupNode::definition()
}

pub fn quota_report_definition() -> perennial::DefinitionRef<QuotaReportRef> {
    QuotaReport::definition()
}

pub fn quota_check_definition() -> perennial::DefinitionRef<QuotaRef> {
    QuotaCheck::definition()
}

pub fn daily_rollup_definition() -> perennial::DefinitionRef<RollupRef> {
    DailyRollup::definition()
}

pub fn sync_accounts_definition() -> perennial::DefinitionRef<SyncRef> {
    SyncAccounts::definition()
}
