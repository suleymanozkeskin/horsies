//! Tasks that return fencing tokens and attempt numbers across all execution
//! modes (v0.9.0).

use std::time::Duration;

use horsies::{
    blocking, Attempt, BlockingTask, Execution, HorsiesError, OnStopRequest, Retention, Retry,
    Task, TaskDefinitionSpec,
};
use serde::{Deserialize, Serialize};

use crate::instance::DEFAULT_QUEUE;
use crate::markers;
use crate::tasks::basic::TokenInput;

#[derive(Debug, Clone, PartialEq, Eq, HorsiesError, Serialize, Deserialize)]
pub enum FenceCode {
    #[horsies(code = "TRANSIENT")]
    Transient { detail: String },
    #[horsies(code = "MARKER_FAILED")]
    MarkerFailed { detail: String },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Fence {
    pub task_id: String,
    pub value: u64,
    pub attempt: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FenceRun {
    pub fence: Fence,
    pub counted_run: u32,
}

fn isolated_exec() -> Execution<horsies::AnyBody> {
    Execution::isolated(
        DEFAULT_QUEUE,
        Duration::from_secs(2),
        OnStopRequest::KillAfterGrace,
    )
}

fn fence_from_async(attempt: &Attempt) -> Fence {
    Fence {
        task_id: attempt.run().to_string(),
        value: attempt.fencing_token(),
        attempt: attempt.number(),
    }
}

fn fence_from_blocking(attempt: &blocking::Attempt) -> Fence {
    Fence {
        task_id: attempt.run().to_string(),
        value: attempt.fencing_token(),
        attempt: attempt.number(),
    }
}

pub struct FenceIsolatedAsync;
impl Task for FenceIsolatedAsync {
    const NAME: &'static str = "e2e_fence_isolated_async";
    type Input = ();
    type Output = Fence;
    type Error = FenceCode;
    fn spec() -> TaskDefinitionSpec<Self> {
        TaskDefinitionSpec::new(
            isolated_exec(),
            Duration::from_secs(30),
            Retry::none(),
            Retention::days(7),
        )
    }
    async fn run(attempt: Attempt, _input: ()) -> Result<Fence, FenceCode> {
        Ok(fence_from_async(&attempt))
    }
}

pub struct FenceIsolatedBlocking;
impl BlockingTask for FenceIsolatedBlocking {
    const NAME: &'static str = "e2e_fence_isolated_blocking";
    type Input = ();
    type Output = Fence;
    type Error = FenceCode;
    fn spec() -> TaskDefinitionSpec<Self, horsies::BlockingBody> {
        TaskDefinitionSpec::new_blocking(
            isolated_exec(),
            Duration::from_secs(30),
            Retry::none(),
            Retention::days(7),
        )
    }
    fn run(attempt: blocking::Attempt, _input: ()) -> Result<Fence, FenceCode> {
        Ok(fence_from_blocking(&attempt))
    }
}

pub struct FenceSharedAsync;
impl Task for FenceSharedAsync {
    const NAME: &'static str = "e2e_fence_shared_async";
    type Input = ();
    type Output = Fence;
    type Error = FenceCode;
    fn spec() -> TaskDefinitionSpec<Self> {
        TaskDefinitionSpec::new(
            Execution::shared_async(DEFAULT_QUEUE, Duration::from_secs(2)),
            Duration::from_secs(30),
            Retry::none(),
            Retention::days(7),
        )
    }
    async fn run(attempt: Attempt, _input: ()) -> Result<Fence, FenceCode> {
        Ok(fence_from_async(&attempt))
    }
}

pub struct FenceSharedThread;
impl BlockingTask for FenceSharedThread {
    const NAME: &'static str = "e2e_fence_shared_thread";
    type Input = ();
    type Output = Fence;
    type Error = FenceCode;
    fn spec() -> TaskDefinitionSpec<Self, horsies::BlockingBody> {
        TaskDefinitionSpec::new_blocking(
            Execution::shared_thread(DEFAULT_QUEUE),
            Duration::from_secs(30),
            Retry::none(),
            Retention::days(7),
        )
    }
    fn run(attempt: blocking::Attempt, _input: ()) -> Result<Fence, FenceCode> {
        Ok(fence_from_blocking(&attempt))
    }
}

pub struct FenceRetry;
impl Task for FenceRetry {
    const NAME: &'static str = "e2e_fence_retry";
    type Input = TokenInput;
    type Output = FenceRun;
    type Error = FenceCode;
    fn spec() -> TaskDefinitionSpec<Self> {
        TaskDefinitionSpec::new(
            isolated_exec(),
            Duration::from_secs(30),
            Retry::fixed(2, Duration::from_secs(1)).on_error(FenceCode::TRANSIENT),
            Retention::days(7),
        )
    }
    async fn run(attempt: Attempt, input: TokenInput) -> Result<FenceRun, FenceCode> {
        let fence = fence_from_async(&attempt);
        let counted_run =
            markers::next_attempt(&input.token).map_err(|e| FenceCode::MarkerFailed {
                detail: e.to_string(),
            })?;
        if counted_run == 1 {
            Err(FenceCode::Transient {
                detail: format!("run 1 fence {}", fence.value),
            })
        } else {
            Ok(FenceRun { fence, counted_run })
        }
    }
}
