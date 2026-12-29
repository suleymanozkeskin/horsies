//! The definitions of [`crate::instance::Instance::DefinitionProblems`]: `create` refuses them with the core's
//! problems, each once (v0.9.0).
//!
//! - A signal of one workflow with the buffer limit 8 on version 1 and 16 on version 2: `SIGNAL_BUFFER_LIMIT_CONFLICT`.
//! - A task name declared by two tasks: `TASK_NAME_REPEATED`.
//! - A schedule whose cron text has three fields: `CRON_EXPRESSION_MALFORMED`.

use std::convert::Infallible;
use std::time::Duration;

use chrono_tz::Tz;
use perennial::{
    Attempt, AttemptStop, Definitions, DurableFunction, DurableFunctionSpec, Execution, NoError,
    Retention, RunStop, Schedule, SchedulePattern, ScheduleSet, Signal, Task, TaskSpec,
    WorkflowContext,
};

use crate::instance::DEFAULT_QUEUE;

/// The name that two tasks declare.
pub const NAMED_TWICE: &str = "e2e_named_twice";
/// The workflow whose two versions give one signal two buffer limits.
pub const SIGNAL_LIMITS_WORKFLOW: &str = "e2e_signal_limits";
/// The signal of [`SIGNAL_LIMITS_WORKFLOW`].
pub const SIGNAL_NAME: &str = "e2e_ping";
/// The schedule whose cron text the core refuses.
pub const BAD_CRON_SCHEDULE: &str = "e2e_bad_cron";
/// A cron text of three fields (a cron text has five).
pub const BAD_CRON_TEXT: &str = "not a cron";

const PING_OF_8: Signal<String, Infallible> = Signal::new(SIGNAL_NAME, 8);
const PING_OF_16: Signal<String, Infallible> = Signal::new(SIGNAL_NAME, 16);

pub struct NamedTwiceFirst;
#[perennial::task]
impl Task for NamedTwiceFirst {
    const NAME: &'static str = NAMED_TWICE;
    type Input = ();
    type Output = String;
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, Duration::from_secs(30))
            .queue(DEFAULT_QUEUE)
            .retention(Retention::days(7))
    }
    async fn run(_attempt: Attempt, _input: ()) -> Result<String, AttemptStop<NoError>> {
        Ok("never runs".to_owned())
    }
}

pub struct NamedTwiceSecond;
#[perennial::task]
impl Task for NamedTwiceSecond {
    const NAME: &'static str = NAMED_TWICE;
    type Input = ();
    type Output = String;
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, Duration::from_secs(60))
            .queue(DEFAULT_QUEUE)
            .retention(Retention::days(7))
    }
    async fn run(_attempt: Attempt, _input: ()) -> Result<String, AttemptStop<NoError>> {
        Ok("never runs".to_owned())
    }
}

pub struct SignalLimitsV1;
#[perennial::workflow]
impl DurableFunction for SignalLimitsV1 {
    const NAME: &'static str = SIGNAL_LIMITS_WORKFLOW;
    const VERSION: u16 = 1;
    type Input = ();
    type Output = ();
    type Error = NoError;
    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Isolated, Duration::from_secs(300))
            .queue(DEFAULT_QUEUE)
            .retention(Retention::days(7))
            .signal(PING_OF_8)
    }
    async fn run(_ctx: WorkflowContext, _input: ()) -> Result<(), RunStop<NoError>> {
        Ok(())
    }
}

pub struct SignalLimitsV2;
#[perennial::workflow]
impl DurableFunction for SignalLimitsV2 {
    const NAME: &'static str = SIGNAL_LIMITS_WORKFLOW;
    const VERSION: u16 = 2;
    type Input = ();
    type Output = ();
    type Error = NoError;
    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Isolated, Duration::from_secs(300))
            .queue(DEFAULT_QUEUE)
            .retention(Retention::days(7))
            .signal(PING_OF_16)
    }
    async fn run(_ctx: WorkflowContext, _input: ()) -> Result<(), RunStop<NoError>> {
        Ok(())
    }
}

/// The definitions of [`crate::instance::Instance::DefinitionProblems`].
pub fn definitions() -> Definitions {
    Definitions::new()
        .task::<NamedTwiceFirst>()
        .task::<NamedTwiceSecond>()
        .durable_function::<SignalLimitsV1>()
        .durable_function::<SignalLimitsV2>()
        .schedules(ScheduleSet::new("test").schedule(Schedule::new(
            BAD_CRON_SCHEDULE,
            NamedTwiceFirst::call(()),
            SchedulePattern::cron(BAD_CRON_TEXT),
            Tz::UTC,
            1,
        )))
}
