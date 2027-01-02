//! Scenario MIX-01: claims intake across the three seat kinds.
//!
//! The durable function `intake` runs its wake-ups on shared async seats. It starts two queued steps and waits for
//! both: `scan_documents` runs alone in an isolated child process, `score_claim` runs on a thread seat (a blocking
//! body) and does not look at stop requests. When both end, the step `record` (a shared async task) writes the
//! claim. `blocker` is a shared async task whose first attempt blocks the shared event loop (the blocked-loop
//! event).

use std::time::Duration;

use perennial::blocking;
use perennial::{
    Attempt, AttemptStop, BlockingTask, BlockingTaskSpec, BuiltInCode, Definitions,
    DurableFunction, DurableFunctionCall, DurableFunctionSpec, DurableRunRef, Execution, NoError,
    Retry, RunStop, Task, TaskRunRef, TaskSpec, Worker, WorkflowContext,
};
use serde::{Deserialize, Serialize};

use crate::flt_helpers::mixed_worker_seats;
use crate::programs::common::{
    GATED_BODY_TIMEOUT, LOSS_CODES, RETRY_DELAY, WORKFLOW_DEADLINE, apply, start_only, wait_at_gate,
};
use crate::selection::Mode;

pub const SCAN_GATE: &str = "scan";
pub const SCORE_GATE: &str = "score";
pub const RECORD_GATE: &str = "record";
pub const SCAN_STEP: u32 = 1;
pub const SCORE_STEP: u32 = 2;
pub const RECORD_STEP: u32 = 4;
pub const DOCUMENTS_PER_CLAIM: u32 = 3;
pub const SCORE_OF_CLAIM: u32 = 87;
pub const ISOLATED_PROCESSES: u32 = 2;
pub const SEATS_PER_SHARED_PROCESS: u32 = 4;
pub const ATTEMPTS: u32 = 2;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Claim {
    pub claim_id: String,
    pub hold_record: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScanIn {
    pub claim_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Scanned {
    pub claim_id: String,
    pub documents: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScoreIn {
    pub claim_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Scored {
    pub claim_id: String,
    pub score: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecordIn {
    pub claim_id: String,
    pub scanned: Scanned,
    pub scored: Scored,
    pub hold: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Recorded {
    pub claim_id: String,
    pub documents: u32,
    pub score: u32,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BlockIn {
    pub claim_id: String,
    pub seconds: f64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Blocked {
    pub claim_id: String,
}

fn loss_retry() -> Retry<NoError> {
    Retry::fixed(ATTEMPTS, RETRY_DELAY).on_built_in(&LOSS_CODES)
}

fn block_retry() -> Retry<NoError> {
    Retry::fixed(ATTEMPTS, RETRY_DELAY).on_built_in(&[
        BuiltInCode::TaskBlockedEventLoop,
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
    ])
}

async_effect_task!(
    ScanDocuments,
    name = "mix01_scan_documents",
    input = ScanIn,
    output = Scanned,
    body = "scan",
    key = |input: &ScanIn| input.claim_id.clone(),
    result = |input: ScanIn| Scanned {
        claim_id: input.claim_id,
        documents: DOCUMENTS_PER_CLAIM,
    },
    gate = Some(SCAN_GATE),
    spec = TaskSpec::new(Execution::Isolated, GATED_BODY_TIMEOUT).retry(loss_retry()),
);

blocking_effect_task!(
    ScoreClaim,
    name = "mix01_score_claim",
    input = ScoreIn,
    output = Scored,
    body = "score",
    key = |input: &ScoreIn| input.claim_id.clone(),
    result = |input: ScoreIn| Scored {
        claim_id: input.claim_id,
        score: SCORE_OF_CLAIM,
    },
    gate = Some(SCORE_GATE),
    spec = BlockingTaskSpec::new(Execution::Shared, GATED_BODY_TIMEOUT).retry(loss_retry()),
);

pub struct Record;
#[perennial::task]
impl Task for Record {
    const NAME: &'static str = "mix01_record";
    type Input = RecordIn;
    type Output = Recorded;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, GATED_BODY_TIMEOUT).retry(loss_retry())
    }

    async fn run(attempt: Attempt, input: RecordIn) -> Result<Recorded, AttemptStop<NoError>> {
        start_only("record", &input.claim_id, &attempt).await;
        if input.hold {
            wait_at_gate("record", &input.claim_id, RECORD_GATE).await;
        }
        apply("record", &input.claim_id, &attempt).await;
        Ok(Recorded {
            claim_id: input.claim_id,
            documents: input.scanned.documents,
            score: input.scored.score,
        })
    }
}

pub struct Blocker;
#[perennial::task]
impl Task for Blocker {
    const NAME: &'static str = "mix01_blocker";
    type Input = BlockIn;
    type Output = Blocked;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, GATED_BODY_TIMEOUT).retry(block_retry())
    }

    async fn run(attempt: Attempt, input: BlockIn) -> Result<Blocked, AttemptStop<NoError>> {
        start_only("block", &input.claim_id, &attempt).await;
        if attempt.number() == 1 {
            std::thread::sleep(Duration::from_secs_f64(input.seconds));
        }
        apply("block", &input.claim_id, &attempt).await;
        Ok(Blocked {
            claim_id: input.claim_id,
        })
    }
}

pub struct Intake;
#[perennial::workflow]
impl DurableFunction for Intake {
    const NAME: &'static str = "mix01_intake";
    const VERSION: u16 = 1;
    type Input = Claim;
    type Output = Recorded;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE)
    }

    async fn run(ctx: WorkflowContext, input: Claim) -> Result<Recorded, RunStop<NoError>> {
        let scan = ctx
            .start_step(ScanDocuments::step_call(ScanIn {
                claim_id: input.claim_id.clone(),
            }))
            .await;
        let score = ctx
            .start_step(ScoreClaim::step_call(ScoreIn {
                claim_id: input.claim_id.clone(),
            }))
            .await;
        let (scanned, scored) = ctx.wait_all((scan, score)).await;
        let scanned = match scanned {
            Ok(scanned) => scanned,
            Err(failure) => return Err(failure.into()),
        };
        let scored = match scored {
            Ok(scored) => scored,
            Err(failure) => return Err(failure.into()),
        };
        match ctx
            .run_step(Record::step_call(RecordIn {
                claim_id: input.claim_id.clone(),
                scanned,
                scored,
                hold: input.hold_record,
            }))
            .await
        {
            Ok(recorded) => Ok(recorded),
            Err(failure) => Err(failure.into()),
        }
    }
}

pub fn definitions(_mode: Mode) -> Definitions {
    Definitions::new()
        .task::<ScanDocuments>()
        .blocking_task::<ScoreClaim>()
        .task::<Record>()
        .task::<Blocker>()
        .durable_function::<Intake>()
}

pub fn worker(_mode: Mode) -> Worker {
    mixed_worker_seats("mix01", ISOLATED_PROCESSES, SEATS_PER_SHARED_PROCESS)
}

pub fn intake_call(input: Claim) -> DurableFunctionCall<Claim, Recorded, NoError> {
    Intake::call(input)
}

pub fn blocker_call(input: BlockIn) -> perennial::TaskCall<BlockIn, Blocked, NoError> {
    Blocker::call(input)
}

pub type IntakeRef = DurableRunRef<Claim, Recorded, NoError>;
pub type ScanRef = TaskRunRef<ScanIn, Scanned, NoError>;
pub type ScoreRef = TaskRunRef<ScoreIn, Scored, NoError>;
pub type RecordRef = TaskRunRef<RecordIn, Recorded, NoError>;
pub type BlockerRef = TaskRunRef<BlockIn, Blocked, NoError>;

pub fn intake_ref(id: perennial::WorkflowRunId) -> IntakeRef {
    Intake::ref_of(id)
}

pub fn scan_ref(id: perennial::TaskRunId) -> ScanRef {
    ScanDocuments::ref_of(id)
}

pub fn score_ref(id: perennial::TaskRunId) -> ScoreRef {
    ScoreClaim::ref_of(id)
}

pub fn record_ref(id: perennial::TaskRunId) -> RecordRef {
    Record::ref_of(id)
}

pub fn blocker_ref(id: perennial::TaskRunId) -> BlockerRef {
    Blocker::ref_of(id)
}
