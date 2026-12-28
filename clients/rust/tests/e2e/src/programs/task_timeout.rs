//! The program of the task timeout test: an isolated task whose child process takes long to exit when it is killed.

use std::time::Duration;

use perennial::{
    Attempt, AttemptStop, Definitions, Execution, NoError, Task, TaskCall, TaskSpec, Worker,
};
use serde::{Deserialize, Serialize};

use crate::flt_helpers::mixed_worker_seats;
use crate::programs::common::start_only;

/// The memory that `HoldMemory` writes. The system frees it page by page when it kills the process, so the process takes
/// tens of milliseconds to exit. An end that Perennial writes before the exit is then visible.
pub const HELD_BYTES: usize = 1 << 30;
const HOLD_TIMEOUT: Duration = Duration::from_secs(3);
/// Far above the timeout, so only the timeout ends the body.
const HOLD: Duration = Duration::from_secs(60);

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HoldIn {
    pub key: String,
}

pub struct HoldMemory;

#[perennial::task]
impl Task for HoldMemory {
    const NAME: &'static str = "tt_hold_memory";
    type Input = HoldIn;
    type Output = u64;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, HOLD_TIMEOUT)
    }

    async fn run(attempt: Attempt, value: HoldIn) -> Result<u64, AttemptStop<NoError>> {
        let held = vec![1_u8; HELD_BYTES];
        start_only("hold_memory", &value.key, &attempt).await;
        tokio::time::sleep(HOLD).await;
        // The sum reads every byte, so the compiler keeps the memory until here.
        Ok(held.iter().map(|byte| u64::from(*byte)).sum())
    }
}

pub fn definitions() -> Definitions {
    Definitions::new().task::<HoldMemory>()
}

pub fn worker() -> Worker {
    mixed_worker_seats("task-timeout", 1, 1)
}

pub fn hold_memory_call(value: HoldIn) -> TaskCall<HoldIn, u64, NoError> {
    HoldMemory::call(value)
}
