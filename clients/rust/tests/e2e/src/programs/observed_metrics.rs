//! Scenario OBS-01 metrics: programs on a worker with a metrics endpoint.
//!
//! The worker reads the metrics port from `PERENNIAL_METRICS_PORT`. The CMP-01 shared async plan runs on one worker, and
//! the test scrapes `/metrics` and compares the series with the database history of one composed run.
//!
//! The durable function `obs01_receiver` takes the letter with the match key of its input and ends. A letter with
//! another match key stays with the run to its end. The task `obs01_receiver_ended` starts when the run ends.

use std::convert::Infallible;
use std::time::Duration;

use perennial::{
    Attempt, AttemptStop, BoundedWaitAnswer, Client, Config, Database, Definitions,
    DurableFunction, DurableFunctionCall, DurableFunctionSpec, EndHook, Execution, InvalidConfig,
    MatchKeyRequired, MetricsEndpoint, NoError, RunEndHookInput, RunStop, Signal, Task, TaskSpec,
    Telemetry, Worker, WorkflowContext,
};
use serde::{Deserialize, Serialize};

use crate::flt_helpers::mixed_worker_seats;
use crate::programs::common::BODY_TIMEOUT;
use crate::programs::fulfilment::{self, Plan};
use crate::selection::Mode;

pub const METRICS_PORT_VARIABLE: &str = "PERENNIAL_METRICS_PORT";
pub const PLAN: Plan = Plan::SharedAsync;
const WORKFLOW_DEADLINE: Duration = Duration::from_secs(10 * 60);
/// The bound of the wait for a letter: far above the run time of the scenario, so only a letter ends the wait.
const LETTER_WINDOW: Duration = Duration::from_secs(5 * 60);

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Letter {
    pub text: String,
}

pub const LETTER: Signal<Letter, Infallible, MatchKeyRequired> =
    Signal::new("obs01_letter", 4).match_key_required();

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReceiverIn {
    /// The match key of the letter that the run takes.
    pub awaited: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReceiverOut {
    pub text: String,
}

pub struct ReceiverEnded;

#[perennial::task]
impl Task for ReceiverEnded {
    const NAME: &'static str = "obs01_receiver_ended";
    type Input = RunEndHookInput<ReceiverIn, ReceiverOut, NoError>;
    type Output = ReceiverOut;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, BODY_TIMEOUT)
    }

    async fn run(
        _attempt: Attempt,
        value: RunEndHookInput<ReceiverIn, ReceiverOut, NoError>,
    ) -> Result<ReceiverOut, AttemptStop<NoError>> {
        Ok(ReceiverOut {
            text: value.input.awaited,
        })
    }
}

pub struct Receiver;

#[perennial::workflow]
impl DurableFunction for Receiver {
    const NAME: &'static str = "obs01_receiver";
    const VERSION: u16 = 1;
    type Input = ReceiverIn;
    type Output = ReceiverOut;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Isolated, WORKFLOW_DEADLINE)
            .signal(LETTER)
            .end_hook(EndHook::task(ReceiverEnded::definition(), None))
    }

    async fn run(ctx: WorkflowContext, value: ReceiverIn) -> Result<ReceiverOut, RunStop<NoError>> {
        match ctx
            .wait(LETTER.arrival_matching(&value.awaited), LETTER_WINDOW)
            .await
        {
            BoundedWaitAnswer::Member(received) => Ok(ReceiverOut {
                text: received.payload.text,
            }),
            BoundedWaitAnswer::TimeReached(_) => {
                panic!(
                    "obs01_receiver: no letter {} within the bound",
                    value.awaited
                )
            }
        }
    }
}

/// The definitions of the isolated worker: the durable function that takes one letter, and its end hook.
pub fn receiver_definitions() -> Definitions {
    Definitions::new()
        .task::<ReceiverEnded>()
        .durable_function::<Receiver>()
}

pub fn receiver_call(input: ReceiverIn) -> DurableFunctionCall<ReceiverIn, ReceiverOut, NoError> {
    Receiver::call(input)
}

pub fn definitions() -> Definitions {
    fulfilment::definitions(PLAN)
}

pub fn worker() -> Worker {
    fulfilment::worker(PLAN)
}

/// The worker client of one mode: the isolated worker serves `obs01_receiver`, the shared one the CMP-01 plan.
pub fn client(mode: Mode, url: &str, port: Option<u16>) -> Result<Client, InvalidConfig> {
    let (definitions, worker) = match mode {
        Mode::Isolated => (
            receiver_definitions(),
            mixed_worker_seats("obs01-receiver", 2, 1),
        ),
        Mode::SharedAsync => (definitions(), worker()),
        Mode::SharedThread => panic!("OBS-01 metrics run on isolated and shared async seats"),
    };
    let telemetry = match port {
        Some(port) => Telemetry::new().metrics(MetricsEndpoint::new(port)),
        None => Telemetry::new(),
    };
    Client::create(
        definitions,
        Config::new(Database::new(url))
            .worker(worker)
            .telemetry(telemetry),
    )
}

pub fn port_from_environment() -> Option<u16> {
    match std::env::var(METRICS_PORT_VARIABLE) {
        Ok(text) if !text.is_empty() => Some(text.parse::<u16>().unwrap_or_else(|cause| {
            panic!("{METRICS_PORT_VARIABLE}={text:?} is not a port: {cause}")
        })),
        Ok(_) | Err(_) => None,
    }
}
