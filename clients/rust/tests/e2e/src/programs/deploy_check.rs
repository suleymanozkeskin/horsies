//! Scenario OBS-02: two builds of a permit program, and the builds that a deploy check loads.
//!
//! - build `DeployPermit`: durable `permit_review` version 1 (steps: task `lookup`, wait for the signal `verdict`,
//!   task `file_permit`), and the task `isolated_report` that runs on an isolated seat. It is the registrar worker
//!   build.
//! - build `DeployNotice`: only the durable `notice_board` and the task `note`. It drops `permit_review`, the signal
//!   `verdict` and the tasks `lookup` and `file_permit`.
//! - build `DeploySharedWorker`: `permit_review` as in build `DeployPermit` without `isolated_report`, served by a
//!   worker with shared async children only.

use std::convert::Infallible;
use std::time::Duration;

use perennial::{
    Attempt, AttemptStop, BoundedWaitAnswer, Definitions, DurableFunction, DurableFunctionCall,
    DurableFunctionSpec, DurableRunRef, Execution, MatchKeyRequired, NoError, PerennialError,
    RunStop, SharedAsyncProcesses, SharedProcessSpec, Signal, Task, TaskRunRef, TaskSpec, Worker,
    WorkflowContext, WorkflowPolicy,
};
use serde::{Deserialize, Serialize};

use crate::flt_helpers::mixed_worker_seats;
use crate::liveness::{
    BEAT_INTERVAL, CLAIM_LEASE, LIVENESS_MARGIN, MAX_DRAIN_TIME, SELF_STOP_AFTER,
    SHUTDOWN_WAIT_LIMIT, WAKE_UP_CRASH_LIMIT,
};
use crate::programs::common::BODY_TIMEOUT;
use crate::selection::{Build, Mode};

pub const PERMIT_WORKFLOW: &str = "obs02_permit_review";
pub const VERDICT_SIGNAL: &str = "obs02_verdict";
pub const LOOKUP_TASK_NAME: &str = "obs02_lookup";
pub const FILE_PERMIT_TASK_NAME: &str = "obs02_file_permit";
pub const ISOLATED_REPORT_TASK_NAME: &str = "obs02_isolated_report";
pub const NOTE_TASK_NAME: &str = "obs02_note";
pub const WORKFLOW_DEADLINE: Duration = Duration::from_secs(15 * 60);
pub const VERDICT_WINDOW: Duration = Duration::from_secs(10 * 60);
pub const SHARED_SEATS: u32 = 6;

pub const VERDICT: Signal<Verdict, Infallible, MatchKeyRequired> =
    Signal::new(VERDICT_SIGNAL, 2).match_key_required();

/// The signal as another service declares it: the same name, and no match key.
const VERDICT_WITH_NO_KEY: Signal<Verdict, Infallible> = Signal::new(VERDICT_SIGNAL, 2);

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Verdict {
    pub officer: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Permit {
    pub permit_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Stamped {
    pub permit_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Filed {
    pub permit_id: String,
    pub officer: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FileIn {
    pub permit_id: String,
    pub officer: String,
}

async_effect_task!(
    Note,
    name = "obs02_note",
    input = Permit,
    output = Stamped,
    body = "note",
    key = |input: &Permit| input.permit_id.clone(),
    result = |input: Permit| Stamped {
        permit_id: input.permit_id
    },
    gate = None,
    spec = TaskSpec::new(Execution::Shared, BODY_TIMEOUT),
);

async_effect_task!(
    Lookup,
    name = "obs02_lookup",
    input = Permit,
    output = Stamped,
    body = "lookup",
    key = |input: &Permit| input.permit_id.clone(),
    result = |input: Permit| Stamped {
        permit_id: input.permit_id
    },
    gate = None,
    spec = TaskSpec::new(Execution::Shared, BODY_TIMEOUT),
);

async_effect_task!(
    FilePermit,
    name = "obs02_file_permit",
    input = FileIn,
    output = Filed,
    body = "file",
    key = |input: &FileIn| input.permit_id.clone(),
    result = |input: FileIn| Filed {
        permit_id: input.permit_id,
        officer: input.officer
    },
    gate = None,
    spec = TaskSpec::new(Execution::Shared, BODY_TIMEOUT),
);

async_effect_task!(
    IsolatedReport,
    name = "obs02_isolated_report",
    input = Permit,
    output = Stamped,
    body = "report",
    key = |input: &Permit| input.permit_id.clone(),
    result = |input: Permit| Stamped {
        permit_id: input.permit_id
    },
    gate = None,
    spec = TaskSpec::new(Execution::Isolated, BODY_TIMEOUT),
);

pub struct NoticeBoard;

#[perennial::workflow]
impl DurableFunction for NoticeBoard {
    const NAME: &'static str = "obs02_notice_board";
    const VERSION: u16 = 1;
    type Input = Permit;
    type Output = Stamped;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE)
    }

    async fn run(ctx: WorkflowContext, value: Permit) -> Result<Stamped, RunStop<NoError>> {
        let done = ctx.run_step(Note::step_call(value)).await?;
        Ok(done)
    }
}

pub struct PermitReview;

#[perennial::workflow]
impl DurableFunction for PermitReview {
    const NAME: &'static str = PERMIT_WORKFLOW;
    const VERSION: u16 = 1;
    type Input = Permit;
    type Output = Filed;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE).signal(VERDICT)
    }

    async fn run(ctx: WorkflowContext, value: Permit) -> Result<Filed, RunStop<NoError>> {
        let permit_id = value.permit_id.clone();
        ctx.run_step(Lookup::step_call(value)).await?;
        let officer = match ctx
            .wait(VERDICT.arrival_matching(&permit_id), VERDICT_WINDOW)
            .await
        {
            BoundedWaitAnswer::Member(received) => received.payload.officer,
            BoundedWaitAnswer::TimeReached(_) => {
                panic!("permit {permit_id}: no verdict within the window")
            }
        };
        let filed = ctx
            .run_step(FilePermit::step_call(FileIn {
                permit_id: permit_id.clone(),
                officer,
            }))
            .await?;
        Ok(filed)
    }
}

/// Version 2 of the permit workflow, as another service declares it.
struct PermitReviewOfOtherService;

#[perennial::workflow]
impl DurableFunction for PermitReviewOfOtherService {
    const NAME: &'static str = PERMIT_WORKFLOW;
    const VERSION: u16 = 2;
    type Input = Permit;
    type Output = String;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE).signal(VERDICT_WITH_NO_KEY)
    }

    async fn run(ctx: WorkflowContext, value: Permit) -> Result<String, RunStop<NoError>> {
        match ctx
            .wait(VERDICT_WITH_NO_KEY.arrival(), VERDICT_WINDOW)
            .await
        {
            BoundedWaitAnswer::Member(received) => Ok(received.payload.officer),
            BoundedWaitAnswer::TimeReached(_) => {
                panic!("permit {}: no verdict within the window", value.permit_id)
            }
        }
    }
}

/// The definitions of a service that declares the verdict signal with another match key rule.
pub fn other_service_definitions() -> Definitions {
    Definitions::new().durable_function::<PermitReviewOfOtherService>()
}

pub fn definitions_for_build(build: Build) -> Definitions {
    match build {
        Build::DeployPermit => Definitions::new()
            .task::<Lookup>()
            .task::<FilePermit>()
            .task::<IsolatedReport>()
            .durable_function::<PermitReview>(),
        Build::DeployNotice => Definitions::new()
            .task::<Note>()
            .durable_function::<NoticeBoard>(),
        Build::DeploySharedWorker => Definitions::new()
            .task::<Lookup>()
            .task::<FilePermit>()
            .durable_function::<PermitReview>(),
        other => panic!("OBS-02 has no deploy build {other:?}"),
    }
}

pub fn definitions(mode: Mode, build: Build) -> Definitions {
    match mode {
        Mode::SharedAsync => definitions_for_build(build),
        Mode::Isolated | Mode::SharedThread => {
            panic!("OBS-02 runs on async bodies (shared_async)")
        }
    }
}

/// A worker with shared async children only: it serves no isolated route.
pub fn shared_async_worker(name: &str) -> Worker {
    let spec = SharedProcessSpec {
        count: 1,
        seats_per_process: SHARED_SEATS,
        max_drain_time: MAX_DRAIN_TIME,
    };
    Worker::new(name)
        .shared_async(SharedAsyncProcesses::new(spec))
        .workflows(WorkflowPolicy::new(WAKE_UP_CRASH_LIMIT))
        .claim_lease(CLAIM_LEASE)
        .beat_interval(BEAT_INTERVAL)
        .self_stop_after(SELF_STOP_AFTER)
        .liveness_margin(LIVENESS_MARGIN)
        .shutdown_wait_limit(SHUTDOWN_WAIT_LIMIT)
}

pub fn worker_for_build(build: Build) -> Worker {
    match build {
        Build::DeployPermit => mixed_worker_seats("obs02-registrar", 1, SHARED_SEATS),
        Build::DeployNotice | Build::DeploySharedWorker => shared_async_worker("obs02"),
        other => panic!("OBS-02 has no deploy build {other:?}"),
    }
}

pub fn worker(mode: Mode, build: Build) -> Worker {
    match mode {
        Mode::SharedAsync => worker_for_build(build),
        Mode::Isolated | Mode::SharedThread => {
            panic!("OBS-02 runs on async bodies (shared_async)")
        }
    }
}

pub type PermitReviewRef = DurableRunRef<Permit, Filed, NoError>;
pub type PermitTaskRef = TaskRunRef<Permit, Stamped, NoError>;
pub type FilePermitRef = TaskRunRef<FileIn, Filed, NoError>;

pub fn permit_review_call(input: Permit) -> DurableFunctionCall<Permit, Filed, NoError> {
    PermitReview::call(input)
}

pub fn lookup_call(input: Permit) -> perennial::TaskCall<Permit, Stamped, NoError> {
    Lookup::call(input)
}

pub fn isolated_report_call(input: Permit) -> perennial::TaskCall<Permit, Stamped, NoError> {
    IsolatedReport::call(input)
}

pub fn note_call(input: Permit) -> perennial::TaskCall<Permit, Stamped, NoError> {
    Note::call(input)
}

pub fn permit_review_ref(id: perennial::WorkflowRunId) -> PermitReviewRef {
    PermitReview::ref_of(id)
}

pub fn permit_review_definition() -> perennial::DefinitionRef<PermitReviewRef> {
    PermitReview::definition()
}

pub fn lookup_ref(id: perennial::TaskRunId) -> PermitTaskRef {
    Lookup::ref_of(id)
}

pub fn lookup_definition() -> perennial::DefinitionRef<PermitTaskRef> {
    Lookup::definition()
}

pub fn file_permit_ref(id: perennial::TaskRunId) -> FilePermitRef {
    FilePermit::ref_of(id)
}

pub fn file_permit_definition() -> perennial::DefinitionRef<FilePermitRef> {
    FilePermit::definition()
}

pub fn isolated_report_ref(id: perennial::TaskRunId) -> PermitTaskRef {
    IsolatedReport::ref_of(id)
}

// The imports keep the task types visible to the check harness of the module.
#[allow(dead_code)]
fn task_contract<D: Task>() {}
#[allow(dead_code)]
fn outcome_contract<E: PerennialError>() {}
#[allow(dead_code)]
fn attempt_contract(_: Attempt, _: AttemptStop<NoError>) {}
