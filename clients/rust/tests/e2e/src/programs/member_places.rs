//! Scenario DUR-03, the places of a per-creating-run limit: which waiting member gets a place, and what wakes the creating
//! run.
//!
//! The durable function `start_members` starts `MEMBERS` steps of the task `member`, in the order of their numbers, and
//! waits for all of them. The run limit `dur03_member_places` gives `PLACES` places to the members of one creating run;
//! the others wait. Each member stands at a gate of its own, `dur03_member:<number>`, so a scenario ends one member at a
//! time.
//!
//! The worker has a seat for every member, so only the limit holds a member back. The members run on isolated seats and
//! the wake-ups on shared async seats.

use horsies::{
    Attempt, AttemptStop, Definitions, DurableFunction, DurableFunctionCall, DurableFunctionSpec,
    Execution, IsolatedProcesses, NoError, RunLimit, RunStop, SharedAsyncProcesses, Task, TaskSpec,
    WhenFull, Worker, WorkflowContext, WorkflowPolicy,
};
use serde::{Deserialize, Serialize};

use crate::liveness::{MAX_DRAIN_TIME, SHUTDOWN_WAIT_LIMIT, WAKE_UP_CRASH_LIMIT};
use crate::mod_helpers::shared_spec;
use crate::programs::common::{GATED_BODY_TIMEOUT, WORKFLOW_DEADLINE, effect_core};

pub const LIMIT_NAME: &str = "dur03_member_places";
pub const PLACES: u32 = 3;
pub const MEMBERS: u32 = 8;

pub const LIMIT: RunLimit = RunLimit::new(LIMIT_NAME, PLACES, WhenFull::Wait);

pub fn member_gate(number: u32) -> String {
    format!("dur03_member:{number}")
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemberIn {
    pub number: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemberEnded {
    pub number: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StartIn {
    pub members: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AllEnded {
    pub numbers: Vec<u32>,
}

pub struct Member;

#[horsies::task]
impl Task for Member {
    const NAME: &'static str = "dur03_member";
    type Input = MemberIn;
    type Output = MemberEnded;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, GATED_BODY_TIMEOUT)
            .run_limit(LIMIT.per_creating_run::<MemberIn>())
    }

    async fn run(attempt: Attempt, value: MemberIn) -> Result<MemberEnded, AttemptStop<NoError>> {
        let gate = member_gate(value.number);
        effect_core("member", &value.number.to_string(), &attempt, Some(&gate)).await;
        Ok(MemberEnded {
            number: value.number,
        })
    }
}

pub struct StartMembers;

#[horsies::workflow]
impl DurableFunction for StartMembers {
    const NAME: &'static str = "dur03_start_members";
    const VERSION: u16 = 1;
    type Input = StartIn;
    type Output = AllEnded;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE)
    }

    async fn run(ctx: WorkflowContext, value: StartIn) -> Result<AllEnded, RunStop<NoError>> {
        let mut members = Vec::new();
        for number in 1..=value.members {
            members.push(ctx.start_step(Member::step_call(MemberIn { number })).await);
        }
        let mut numbers = Vec::new();
        for outcome in ctx.wait_all_list(members).await {
            match outcome {
                Ok(ended) => numbers.push(ended.number),
                Err(failure) => return Err(failure.into()),
            }
        }
        Ok(AllEnded { numbers })
    }
}

pub fn definitions() -> Definitions {
    Definitions::new()
        .task::<Member>()
        .durable_function::<StartMembers>()
}

/// A worker with a task seat for every member.
pub fn worker() -> Worker {
    Worker::new("dur03-seat-for-every-member")
        .isolated(IsolatedProcesses::new(MEMBERS))
        .shared_async(SharedAsyncProcesses::new(shared_spec(1, 2, MAX_DRAIN_TIME)))
        .workflows(WorkflowPolicy::new(WAKE_UP_CRASH_LIMIT))
        .shutdown_wait_limit(SHUTDOWN_WAIT_LIMIT)
}

pub fn start_members_call(members: u32) -> DurableFunctionCall<StartIn, AllEnded, NoError> {
    StartMembers::call(StartIn { members })
}
