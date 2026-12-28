//! The program of the ignored stop request test: an async task on a shared seat that never reads `stop_request()`.
//!
//! The body records its start and then stands in one await. It records the effect `dropped_at_await` when its future is
//! dropped in that await, and the effect `ran_to_end` when the await ends by itself.

use std::time::Duration;

use perennial::{
    Attempt, AttemptStop, Definitions, Execution, NoError, Task, TaskCall, TaskSpec, Worker,
};
use serde::{Deserialize, Serialize};

use crate::flt_helpers::mixed_worker_seats;
use crate::ledger::{self, BodyAttempt};
use crate::programs::common::{apply, start_only};

/// The `cancel_grace` of the task.
pub const CANCEL_GRACE: Duration = Duration::from_secs(1);
/// The one await of the body: far above the grace, so only a stop ends it early.
const AWAITED: Duration = Duration::from_secs(30);
/// Far above the await, so the timeout ends nothing.
const BODY_TIMEOUT: Duration = Duration::from_secs(60);

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeafIn {
    pub key: String,
}

/// Records the drop of the body future while the body stands in its await.
struct DropRecord {
    key: String,
    facts: BodyAttempt,
    awaiting: bool,
}

impl Drop for DropRecord {
    fn drop(&mut self) {
        if !self.awaiting {
            return;
        }
        // A drop cannot fail the body. A lost record fails the assertion of the test that reads it.
        if let Err(error) =
            ledger::apply_effect_blocking("dropped_at_await", &self.key, &self.facts)
        {
            eprintln!("ignores_stop {}: the drop record: {error}", self.key);
        }
    }
}

pub struct IgnoresStop;

#[perennial::task]
impl Task for IgnoresStop {
    const NAME: &'static str = "stop_ignores_request";
    type Input = DeafIn;
    type Output = String;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, BODY_TIMEOUT).cancel_grace(CANCEL_GRACE)
    }

    async fn run(attempt: Attempt, value: DeafIn) -> Result<String, AttemptStop<NoError>> {
        let mut record = DropRecord {
            key: value.key.clone(),
            facts: BodyAttempt::of_attempt(&attempt),
            awaiting: false,
        };
        start_only("ignores_stop", &value.key, &attempt).await;
        record.awaiting = true;
        tokio::time::sleep(AWAITED).await;
        record.awaiting = false;
        apply("ran_to_end", &value.key, &attempt).await;
        Ok(value.key)
    }
}

pub fn definitions() -> Definitions {
    Definitions::new().task::<IgnoresStop>()
}

pub fn worker() -> Worker {
    mixed_worker_seats("ignored-stop", 1, 1)
}

pub fn ignores_stop_call(value: DeafIn) -> TaskCall<DeafIn, String, NoError> {
    IgnoresStop::call(value)
}
