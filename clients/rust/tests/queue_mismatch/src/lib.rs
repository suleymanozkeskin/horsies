//! The definitions and configurations of the v9 queue check scenarios.
//!
//! In 0.9.0, queues are typed [`Queue`] values carried by each task's
//! [`Execution`] and checked statically by [`horsies::check`] and
//! [`horsies::Client::create`].

use std::time::Duration;

use horsies::{
    Attempt, Config, Database, Definitions, Execution, NoError, Queue, Retention, Retry,
    SharedAsyncProcesses, SharedProcessSpec, Task, TaskDefinitionSpec, Worker,
};
use serde::{Deserialize, Serialize};

/// A URL that no offline scenario connects to: checks run before any connect.
pub const UNUSED_DATABASE_URL: &str = "postgresql://guard_test:guard_test@localhost:1/guard_test";

pub const DEFAULT_QUEUE: Queue = Queue::new("default", 1);
pub const FAST_QUEUE: Queue = Queue::new("fast", 1);
pub const SLOW_QUEUE: Queue = Queue::new("slow", 50);
pub const CONFLICTING_FAST_QUEUE: Queue = Queue::new("fast", 25);
pub const OUT_OF_RANGE_QUEUE: Queue = Queue::new("bad_prio", 0);

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ComputeInput {
    pub a: i64,
    pub b: i64,
}

pub struct Ping;
impl Task for Ping {
    const NAME: &'static str = "ping";
    type Input = ();
    type Output = String;
    type Error = NoError;

    fn spec() -> TaskDefinitionSpec<Self> {
        TaskDefinitionSpec::new(
            Execution::shared_async(DEFAULT_QUEUE, Duration::from_secs(2)),
            Duration::from_secs(30),
            Retry::none(),
            Retention::days(7),
        )
    }

    async fn run(_attempt: Attempt, _input: ()) -> Result<String, NoError> {
        Ok("pong".to_owned())
    }
}

pub struct FastCompute;
impl Task for FastCompute {
    const NAME: &'static str = "fast_compute";
    type Input = ComputeInput;
    type Output = i64;
    type Error = NoError;

    fn spec() -> TaskDefinitionSpec<Self> {
        TaskDefinitionSpec::new(
            Execution::shared_async(FAST_QUEUE, Duration::from_secs(2)),
            Duration::from_secs(30),
            Retry::none(),
            Retention::days(7),
        )
    }

    async fn run(_attempt: Attempt, input: ComputeInput) -> Result<i64, NoError> {
        Ok(input.a + input.b)
    }
}

pub struct SlowCompute;
impl Task for SlowCompute {
    const NAME: &'static str = "slow_compute";
    type Input = ComputeInput;
    type Output = i64;
    type Error = NoError;

    fn spec() -> TaskDefinitionSpec<Self> {
        TaskDefinitionSpec::new(
            Execution::shared_async(SLOW_QUEUE, Duration::from_secs(2)),
            Duration::from_secs(30),
            Retry::none(),
            Retention::days(7),
        )
    }

    async fn run(_attempt: Attempt, input: ComputeInput) -> Result<i64, NoError> {
        Ok(input.a * input.b)
    }
}

pub struct ConflictingFastCompute;
impl Task for ConflictingFastCompute {
    const NAME: &'static str = "conflicting_fast_compute";
    type Input = ComputeInput;
    type Output = i64;
    type Error = NoError;

    fn spec() -> TaskDefinitionSpec<Self> {
        TaskDefinitionSpec::new(
            Execution::shared_async(CONFLICTING_FAST_QUEUE, Duration::from_secs(2)),
            Duration::from_secs(30),
            Retry::none(),
            Retention::days(7),
        )
    }

    async fn run(_attempt: Attempt, input: ComputeInput) -> Result<i64, NoError> {
        Ok(input.a - input.b)
    }
}

pub struct OutOfRangeQueueTask;
impl Task for OutOfRangeQueueTask {
    const NAME: &'static str = "out_of_range_queue_task";
    type Input = ();
    type Output = ();
    type Error = NoError;

    fn spec() -> TaskDefinitionSpec<Self> {
        TaskDefinitionSpec::new(
            Execution::shared_async(OUT_OF_RANGE_QUEUE, Duration::from_secs(2)),
            Duration::from_secs(30),
            Retry::none(),
            Retention::days(7),
        )
    }

    async fn run(_attempt: Attempt, _input: ()) -> Result<(), NoError> {
        Ok(())
    }
}

pub fn sender_config(database_url: &str) -> Config {
    Config::new(Database::new(database_url))
}

pub fn worker_config(database_url: &str) -> Config {
    let worker =
        Worker::new("guard-worker").shared_async(SharedAsyncProcesses::new(SharedProcessSpec {
            count: 1,
            seats_per_process: 4,
            max_drain_time: Duration::from_secs(10),
        }));
    Config::new(Database::new(database_url)).worker(worker)
}

pub fn default_defs() -> Definitions {
    Definitions::new().task::<Ping>()
}

pub fn multi_queue_defs() -> Definitions {
    Definitions::new()
        .task::<FastCompute>()
        .task::<SlowCompute>()
}
