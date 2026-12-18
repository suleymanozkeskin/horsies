//! The app of the ended-span test: one isolated task that outlives its timeout, and the worker that serves it with an
//! OTLP trace endpoint.

use std::time::Duration;

use horsies::{
    Attempt, AttemptStop, Config, Database, Definitions, Execution, IsolatedProcesses, NoError,
    Task, TaskSpec, Telemetry, Worker,
};

/// The timeout of [`HoldUntilTimeout`]: the worker kills its child at this time.
pub const TASK_TIMEOUT: Duration = Duration::from_secs(2);

/// How long the body waits: far past [`TASK_TIMEOUT`].
const BODY_WAIT: Duration = Duration::from_secs(60);

pub struct HoldUntilTimeout;

impl Task for HoldUntilTimeout {
    const NAME: &'static str = "span_hold_until_timeout";
    type Input = ();
    type Output = ();
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, TASK_TIMEOUT)
    }

    async fn run(_attempt: Attempt, _input: ()) -> Result<(), AttemptStop<NoError>> {
        tokio::time::sleep(BODY_WAIT).await;
        Ok(())
    }
}

pub fn definitions() -> Definitions {
    Definitions::new().task::<HoldUntilTimeout>()
}

/// The config of the worker: one isolated child, spans exported to `otlp_trace_endpoint`.
pub fn worker_config(database_url: &str, otlp_trace_endpoint: &str) -> Config {
    Config::new(Database::new(database_url))
        .worker(Worker::new("ended-spans").isolated(IsolatedProcesses::new(1)))
        .telemetry(Telemetry::new().otlp_trace_endpoint(otlp_trace_endpoint))
}
