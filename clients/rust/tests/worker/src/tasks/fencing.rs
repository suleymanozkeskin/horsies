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

/// The attempts of one run of [`FenceChain`].
pub const CHAIN_ATTEMPTS: u32 = 2;
/// The body starts of one token that fail: all attempts of a sent run and of
/// its first rerun.
pub const CHAIN_FAILED_STARTS: u32 = 2 * CHAIN_ATTEMPTS;

/// One body start of [`FenceChain`], as it stands in the marker of the chain.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChainStart {
    pub operation_key: String,
    pub attempt: u32,
    pub fencing_token: u64,
}

/// The marker that holds one line for each body start of the chain `token`.
pub fn chain_marker(token: &str) -> String {
    format!("{token}-chain")
}

/// Fails its first [`CHAIN_FAILED_STARTS`] body starts of a token and
/// completes the next one. A sent run and its first rerun fail, and the rerun
/// of that rerun completes.
pub struct FenceChain;
#[perennial::task]
impl Task for FenceChain {
    const NAME: &'static str = "e2e_fence_chain";
    type Input = TokenInput;
    type Output = u32;
    type Error = FenceCode;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, Duration::from_secs(30))
            .queue(DEFAULT_QUEUE)
            .cancel_grace(Duration::from_secs(2))
            .retry(Retry::fixed(CHAIN_ATTEMPTS, Duration::from_secs(1)).on(FenceCode::TRANSIENT))
            .retention(Retention::days(7))
    }
    async fn run(attempt: Attempt, input: TokenInput) -> Result<u32, AttemptStop<FenceCode>> {
        let start = ChainStart {
            operation_key: attempt.operation_key().to_owned(),
            attempt: attempt.number(),
            fencing_token: attempt.fencing_token(),
        };
        let line = serde_json::to_string(&start).map_err(|e| FenceCode::MarkerFailed {
            detail: e.to_string(),
        })?;
        let number = markers::next_attempt(&input.token)
            .and_then(|number| {
                markers::append_line(&chain_marker(&input.token), &line).map(|()| number)
            })
            .map_err(|e| FenceCode::MarkerFailed {
                detail: e.to_string(),
            })?;
        if number <= CHAIN_FAILED_STARTS {
            return Err(FenceCode::Transient {
                detail: format!("start {number}"),
            }
            .into());
        }
        Ok(number)
    }
}
