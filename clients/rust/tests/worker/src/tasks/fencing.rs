//! Tasks that return fencing tokens and attempt numbers across all execution
//! modes (v0.9.0).

use std::time::Duration;

use perennial::{
    Attempt, AttemptStop, BlockingTask, BlockingTaskSpec, Execution, PerennialError, Retention,
    Retry, Task, TaskSpec, blocking,
};
use serde::{Deserialize, Serialize};

use crate::instance::DEFAULT_QUEUE;
use crate::markers;
use crate::tasks::basic::TokenInput;

#[derive(Debug, Clone, PartialEq, Eq, PerennialError, Serialize, Deserialize)]
pub enum FenceCode {
    #[perennial(code = "TRANSIENT")]
    Transient { detail: String },
    #[perennial(code = "MARKER_FAILED")]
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

fn fence_from_async(attempt: &Attempt) -> Fence {
    Fence {
        task_id: attempt.run_id().to_string(),
        value: attempt.fencing_token(),
        attempt: attempt.number(),
    }
}

fn fence_from_blocking(attempt: &blocking::Attempt) -> Fence {
    Fence {
        task_id: attempt.run_id().to_string(),
        value: attempt.fencing_token(),
        attempt: attempt.number(),
    }
}

pub struct FenceIsolatedAsync;
#[perennial::task]
impl Task for FenceIsolatedAsync {
    const NAME: &'static str = "e2e_fence_isolated_async";
    type Input = ();
    type Output = Fence;
    type Error = FenceCode;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, Duration::from_secs(30))
            .queue(DEFAULT_QUEUE)
            .cancel_grace(Duration::from_secs(2))
            .retention(Retention::days(7))
    }
    async fn run(attempt: Attempt, _input: ()) -> Result<Fence, AttemptStop<FenceCode>> {
        Ok(fence_from_async(&attempt))
    }
}

pub struct FenceIsolatedBlocking;
#[perennial::task]
impl BlockingTask for FenceIsolatedBlocking {
    const NAME: &'static str = "e2e_fence_isolated_blocking";
    type Input = ();
    type Output = Fence;
    type Error = FenceCode;
    fn spec() -> BlockingTaskSpec<Self> {
        BlockingTaskSpec::new(Execution::Isolated, Duration::from_secs(30))
            .queue(DEFAULT_QUEUE)
            .cancel_grace(Duration::from_secs(2))
            .retention(Retention::days(7))
    }
    fn run(attempt: blocking::Attempt, _input: ()) -> Result<Fence, AttemptStop<FenceCode>> {
        Ok(fence_from_blocking(&attempt))
    }
}

pub struct FenceSharedAsync;
#[perennial::task]
impl Task for FenceSharedAsync {
    const NAME: &'static str = "e2e_fence_shared_async";
    type Input = ();
    type Output = Fence;
    type Error = FenceCode;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30))
            .queue(DEFAULT_QUEUE)
            .cancel_grace(Duration::from_secs(2))
            .retention(Retention::days(7))
    }
    async fn run(attempt: Attempt, _input: ()) -> Result<Fence, AttemptStop<FenceCode>> {
        Ok(fence_from_async(&attempt))
    }
}

pub struct FenceSharedThread;
#[perennial::task]
impl BlockingTask for FenceSharedThread {
    const NAME: &'static str = "e2e_fence_shared_thread";
    type Input = ();
    type Output = Fence;
    type Error = FenceCode;
    fn spec() -> BlockingTaskSpec<Self> {
        BlockingTaskSpec::new(Execution::Shared, Duration::from_secs(30))
            .queue(DEFAULT_QUEUE)
            .retention(Retention::days(7))
    }
    fn run(attempt: blocking::Attempt, _input: ()) -> Result<Fence, AttemptStop<FenceCode>> {
        Ok(fence_from_blocking(&attempt))
    }
}

pub struct FenceRetry;
#[perennial::task]
impl Task for FenceRetry {
    const NAME: &'static str = "e2e_fence_retry";
    type Input = TokenInput;
    type Output = FenceRun;
    type Error = FenceCode;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, Duration::from_secs(30))
            .queue(DEFAULT_QUEUE)
            .cancel_grace(Duration::from_secs(2))
            .retry(Retry::fixed(2, Duration::from_secs(1)).on(FenceCode::TRANSIENT))
            .retention(Retention::days(7))
    }
    async fn run(attempt: Attempt, input: TokenInput) -> Result<FenceRun, AttemptStop<FenceCode>> {
        let fence = fence_from_async(&attempt);
        let counted_run =
            markers::next_attempt(&input.token).map_err(|e| FenceCode::MarkerFailed {
                detail: e.to_string(),
            })?;
        if counted_run == 1 {
            Err(FenceCode::Transient {
                detail: format!("run 1 fence {}", fence.value),
            }
            .into())
        } else {
            Ok(FenceRun { fence, counted_run })
        }
    }
}
