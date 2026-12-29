//! Scenario DUR-07: the wait_all load point.
//!
//! Durable function `load_point` starts one queued step `member` per member (1,000), waits on all of them with
//! `wait_all_list`, and returns every member outcome in order. Each member body records its start, waits at the gate
//! `load_point_hold`, and applies its effect once. A member whose input sets `finish` also waits at the gate
//! `load_point_finish` after the hold gate: the two-worker kill variant holds all but one member at that second gate
//! after the first member ended, kills one worker while they wait, and then opens the gate.
//!
//! The worker has one shared async process with one seat per member, so all 1,000 bodies run at once. Each worker
//! child polls the gates with one database connection and limits the ledger connections of its bodies with
//! `DB_SLOTS`: the scenario stays far below the server's 300 connections.

use std::collections::HashMap;
use std::sync::{LazyLock, Mutex};
use std::time::Duration;

use perennial::{
    Attempt, AttemptStop, Definitions, DurableFunction, DurableFunctionCall, DurableFunctionSpec,
    DurableRunRef, Execution, NoError, Retry, RunStop, SharedAsyncProcesses, SharedProcessSpec,
    Task, TaskRunId, TaskRunRef, TaskSpec, Worker, WorkflowContext, WorkflowPolicy, WorkflowRunId,
};
use serde::{Deserialize, Serialize};
use tokio::sync::{Semaphore, watch};

use crate::ledger::{self, BodyAttempt, GateAnswer};
use crate::liveness::{
    BEAT_INTERVAL, CLAIM_LEASE, LIVENESS_MARGIN, MAX_DRAIN_TIME, SELF_STOP_AFTER,
    SHUTDOWN_WAIT_LIMIT, WAKE_UP_CRASH_LIMIT,
};
use crate::programs::common::{GATED_BODY_TIMEOUT, LOSS_CODES, RETRY_DELAY, WORKFLOW_DEADLINE};
use crate::selection::Mode;

pub const MEMBER_COUNT: u32 = 1_000;
/// The member count that the wait_all wake promise names.
pub const HOLD_GATE: &str = "load_point_hold";
/// The gate that every member stands at once the run started all of them.
pub const FINISH_GATE: &str = "load_point_finish";
/// The second gate of the kill variant: the members other than the first one wait here while the kill lands.
pub const SEGMENT_STEPS: u32 = 2_000;
/// Steps per segment: 1,000 member steps and the one wait_all step fit in one segment. The default 1,000 would roll
/// the segment at the wait and add wake-ups that belong to the segment roll, not to the wait.
pub const SEATS: u32 = MEMBER_COUNT;
/// Seats of the one shared async process: one per member, so every member runs at once.
pub const DB_SLOTS_COUNT: usize = 16;
/// How long a wake-up of the run keeps its claim after the last member end while members are in flight (the default).
pub const WAKE_UP_LINGER: Duration = Duration::from_secs(2);
/// Bodies of one worker process that may hold a ledger connection at once. Named after the measured peak connections
/// of the scenario (see the report); it keeps the load point below the server maximum of 300 connections.
pub const MEMBER_ATTEMPTS: u32 = 3;
/// Attempts of a member body: one, plus a retry for each of two possible worker losses.

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemberIn {
    pub index: u32,
    pub finish: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Member {
    pub index: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LoadIn {
    pub members: u32,
    pub finish: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LoadDone {
    pub count: u32,
    pub members: Vec<u32>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SharedGateState {
    Pending,
    Open,
    TimedOut,
}

static GATES: LazyLock<Mutex<HashMap<String, watch::Receiver<SharedGateState>>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));
static DB_SLOTS: LazyLock<Semaphore> = LazyLock::new(|| Semaphore::new(DB_SLOTS_COUNT));

fn gate_receiver(gate: &str) -> watch::Receiver<SharedGateState> {
    let mut gates = match GATES.lock() {
        Ok(guard) => guard,
        Err(_) => panic!("the gate map lock was poisoned"),
    };
    if let Some(receiver) = gates.get(gate) {
        return receiver.clone();
    }
    let (sender, receiver) = watch::channel(SharedGateState::Pending);
    let gate_name = gate.to_owned();
    tokio::spawn(async move {
        let url = match std::env::var(ledger::DATABASE_URL_VARIABLE) {
            Ok(url) if !url.is_empty() => url,
            _ => panic!(
                "the gate watcher of {gate_name} has no {}",
                ledger::DATABASE_URL_VARIABLE
            ),
        };
        let state = match ledger::wait_gate_at(&url, &gate_name, ledger::GATE_BOUND).await {
            Ok(GateAnswer::Open) => SharedGateState::Open,
            Ok(GateAnswer::TimedOut(_)) | Err(_) => SharedGateState::TimedOut,
        };
        let _ = sender.send(state);
    });
    gates.insert(gate.to_owned(), receiver.clone());
    receiver
}

/// Wait until the harness opens `gate`. One poller connection per worker process serves every member at the gate.
async fn wait_at_shared_gate(gate: &str) {
    let mut receiver = gate_receiver(gate);
    loop {
        let state = *receiver.borrow();
        match state {
            SharedGateState::Pending => {
                if receiver.changed().await.is_err() {
                    panic!("the gate watcher of {gate} stopped");
                }
            }
            SharedGateState::Open => return,
            SharedGateState::TimedOut => panic!(
                "the gate {gate} was never opened within {} s",
                ledger::GATE_BOUND.as_secs()
            ),
        }
    }
}

async fn acquire_db_slot() -> tokio::sync::SemaphorePermit<'static> {
    match DB_SLOTS.acquire().await {
        Ok(permit) => permit,
        Err(_) => panic!("the ledger slot pool closed"),
    }
}

pub struct MemberTask;

#[perennial::task]
impl Task for MemberTask {
    const NAME: &'static str = "dur07_member";
    type Input = MemberIn;
    type Output = Member;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, GATED_BODY_TIMEOUT)
            .retry(Retry::fixed(MEMBER_ATTEMPTS, RETRY_DELAY).on_built_in(&LOSS_CODES))
    }

    async fn run(attempt: Attempt, value: MemberIn) -> Result<Member, AttemptStop<NoError>> {
        let facts = BodyAttempt::of_attempt(&attempt);
        let key = value.index.to_string();
        {
            let _permit = acquire_db_slot().await;
            if let Err(error) = ledger::record_start("member", &key, &facts).await {
                panic!("member {key}: the ledger failed: {error}");
            }
        }
        wait_at_shared_gate(HOLD_GATE).await;
        if value.finish {
            wait_at_shared_gate(FINISH_GATE).await;
        }
        {
            let _permit = acquire_db_slot().await;
            if let Err(error) = ledger::apply_effect("member", &key, &facts).await {
                panic!("member {key}: the ledger failed: {error}");
            }
        }
        Ok(Member { index: value.index })
    }
}

pub struct LoadPoint;

#[perennial::workflow]
impl DurableFunction for LoadPoint {
    const NAME: &'static str = "dur07_load_point";
    const VERSION: u16 = 1;
    type Input = LoadIn;
    type Output = LoadDone;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE)
            .max_steps_per_segment(SEGMENT_STEPS)
    }

    async fn run(ctx: WorkflowContext, value: LoadIn) -> Result<LoadDone, RunStop<NoError>> {
        let mut pending = Vec::new();
        for index in 0..value.members {
            pending.push(
                ctx.start_step(MemberTask::step_call(MemberIn {
                    index,
                    finish: value.finish && index != 0,
                }))
                .await,
            );
        }
        let mut members = Vec::new();
        for outcome in ctx.wait_all_list(pending).await {
            let member: Member = outcome?;
            members.push(member.index);
        }
        let count = u32::try_from(members.len()).expect("the member count fits u32");
        Ok(LoadDone { count, members })
    }
}

pub fn definitions(_mode: Mode) -> Definitions {
    Definitions::new()
        .task::<MemberTask>()
        .durable_function::<LoadPoint>()
}

pub fn worker(_mode: Mode) -> Worker {
    Worker::new("dur07-shared-async")
        .shared_async(SharedAsyncProcesses::new(SharedProcessSpec {
            count: 1,
            seats_per_process: SEATS,
            max_drain_time: MAX_DRAIN_TIME,
        }))
        .workflows(WorkflowPolicy::new(WAKE_UP_CRASH_LIMIT).linger(WAKE_UP_LINGER))
        .claim_lease(CLAIM_LEASE)
        .beat_interval(BEAT_INTERVAL)
        .self_stop_after(SELF_STOP_AFTER)
        .liveness_margin(LIVENESS_MARGIN)
        .shutdown_wait_limit(SHUTDOWN_WAIT_LIMIT)
}

pub fn load_point_call(input: LoadIn) -> DurableFunctionCall<LoadIn, LoadDone, NoError> {
    LoadPoint::call(input)
}

pub type LoadRef = DurableRunRef<LoadIn, LoadDone, NoError>;
pub type MemberRef = TaskRunRef<MemberIn, Member, NoError>;

pub fn load_point_ref(id: WorkflowRunId) -> LoadRef {
    LoadPoint::ref_of(id)
}

pub fn member_ref(id: TaskRunId) -> MemberRef {
    MemberTask::ref_of(id)
}

/// The bounded wait of the scenario: named after the measurement in the report.
pub const START_BOUND: Duration = Duration::from_secs(120);
pub const END_BOUND: Duration = Duration::from_secs(180);
