//! The facts and health checks of live workers: one set of tasks, and one worker per case.

use std::time::Duration;

use perennial::{
    Attempt, AttemptStop, BlockingTask, BlockingTaskSpec, Definitions, Execution,
    IsolatedProcesses, NoError, SharedAsyncProcesses, SharedProcessSpec, SharedThreadProcesses,
    Task, TaskSpec, Worker, blocking,
};
use serde::{Deserialize, Serialize};

use crate::selection::Program;

/// The `max_drain_time` of the drain worker: above the about 30 s between two worker snapshots, so a snapshot is
/// written while the child process drains.
pub const DRAIN_LIMIT: Duration = Duration::from_secs(60);

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Seconds {
    pub millis: u64,
}

macro_rules! async_sleeper {
    ($struct:ident, $name:literal, $execution:expr, $timeout:expr) => {
        pub struct $struct;

        #[perennial::task]
        impl Task for $struct {
            const NAME: &'static str = $name;
            type Input = Seconds;
            type Output = Seconds;
            type Error = NoError;

            fn spec() -> TaskSpec<Self> {
                TaskSpec::new($execution, $timeout)
            }

            async fn run(
                _attempt: Attempt,
                value: Seconds,
            ) -> Result<Seconds, AttemptStop<NoError>> {
                tokio::time::sleep(Duration::from_millis(value.millis)).await;
                Ok(value)
            }
        }
    };
}

macro_rules! thread_sleeper {
    ($struct:ident, $name:literal, $timeout:expr) => {
        pub struct $struct;

        #[perennial::task]
        impl BlockingTask for $struct {
            const NAME: &'static str = $name;
            type Input = Seconds;
            type Output = Seconds;
            type Error = NoError;

            fn spec() -> BlockingTaskSpec<Self> {
                BlockingTaskSpec::new(Execution::Shared, $timeout)
            }

            fn run(
                _attempt: blocking::Attempt,
                value: Seconds,
            ) -> Result<Seconds, AttemptStop<NoError>> {
                // The sleep blocks the thread, so a run past its timeout stays on its seat.
                std::thread::sleep(Duration::from_millis(value.millis));
                Ok(value)
            }
        }
    };
}

async_sleeper!(
    Slow,
    "wf_slow",
    Execution::Isolated,
    Duration::from_secs(60)
);
async_sleeper!(
    Quick,
    "wf_isolated_quick",
    Execution::Isolated,
    Duration::from_secs(30)
);
async_sleeper!(
    SharedSleep,
    "wf_shared_sleep",
    Execution::Shared,
    Duration::from_secs(60)
);
thread_sleeper!(
    PastTimeout,
    "wf_thread_past_its_timeout",
    Duration::from_secs(1)
);
thread_sleeper!(Neighbour, "wf_thread_neighbour", Duration::from_secs(300));

pub fn definitions(program: Program) -> Definitions {
    match program {
        Program::FactsClaimed | Program::FactsSplit | Program::FactsFull => Definitions::new()
            .task::<Slow>()
            .task::<Quick>()
            .task::<SharedSleep>(),
        // A build that has no body for `wf_isolated_quick`.
        Program::FactsWithoutQuick => Definitions::new().task::<Slow>(),
        Program::FactsDrain => Definitions::new()
            .blocking_task::<PastTimeout>()
            .blocking_task::<Neighbour>(),
        other => panic!("{other:?} is not a worker facts program"),
    }
}

pub fn worker(program: Program) -> Worker {
    let shared = |count, seats_per_process, max_drain_time| SharedProcessSpec {
        count,
        seats_per_process,
        max_drain_time,
    };
    match program {
        // One child and one claim-ahead place: the first run takes the child, the second is claimed and waits for it.
        Program::FactsClaimed => Worker::new("wf-claimed")
            .isolated(IsolatedProcesses::new(1))
            .prefetch_buffer(1),
        Program::FactsSplit => Worker::new("wf-split")
            .isolated(IsolatedProcesses::new(1))
            .shared_async(SharedAsyncProcesses::new(shared(
                2,
                4,
                Duration::from_secs(5),
            ))),
        Program::FactsFull => Worker::new("wf-full").isolated(IsolatedProcesses::new(1)),
        Program::FactsWithoutQuick => {
            Worker::new("wf-without-quick").isolated(IsolatedProcesses::new(1))
        }
        Program::FactsDrain => Worker::new("wf-drain")
            .shared_thread(SharedThreadProcesses::new(shared(1, 2, DRAIN_LIMIT))),
        other => panic!("{other:?} is not a worker facts program"),
    }
}
