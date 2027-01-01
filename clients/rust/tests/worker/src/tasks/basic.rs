//! Basic task definitions for the Rust E2E worker suite.

use std::collections::BTreeMap;
use std::time::Duration;

use perennial::{
    Attempt, AttemptStop, BlockingTask, BlockingTaskSpec, BuiltInCode, Execution, NoError,
    PROCESS_LOSS_CODES, PerennialError, PublishedValue, Retention, Retry, SendOutcome, Task,
    TaskSpec, blocking,
};
use serde::{Deserialize, Serialize};

use crate::instance::DEFAULT_QUEUE;
use crate::markers;

pub const PROGRESS_VALUE: PublishedValue<String> = PublishedValue::new("progress");

#[derive(Debug, Clone, PartialEq, Eq, PerennialError, Serialize, Deserialize)]
pub enum BasicCode {
    #[perennial(code = "DELIBERATE_ERROR")]
    DeliberateError { detail: String },
    #[perennial(code = "PERMANENT")]
    Permanent { detail: String },
    #[perennial(code = "DOUBLE_EXECUTION")]
    DoubleExecution { token: String },
    #[perennial(code = "MARKER_FAILED")]
    MarkerFailed { detail: String },
    #[perennial(code = "SEND_FAILED")]
    SendFailed { detail: String },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SimpleInput {
    pub x: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct KwargsInput {
    pub required: i64,
    pub optional: Option<String>,
    pub multiplier: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ComplexOutput {
    pub value: i64,
    pub nested: BTreeMap<String, Vec<i64>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DurationInput {
    pub duration_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TokenInput {
    pub token: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SlowTokenInput {
    pub token: String,
    pub duration_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PidInput {
    pub sleep_ms: u64,
}

pub struct Healthcheck;
#[perennial::task]
impl Task for Healthcheck {
    const NAME: &'static str = "e2e_healthcheck";
    type Input = ();
    type Output = String;
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, Duration::from_secs(30))
            .queue(DEFAULT_QUEUE)
            .cancel_grace(Duration::from_secs(2))
            .retention(Retention::days(7))
    }
    async fn run(_attempt: Attempt, _input: ()) -> Result<String, AttemptStop<NoError>> {
        Ok("ready".to_owned())
    }
}

pub struct Simple;
#[perennial::task]
impl Task for Simple {
    const NAME: &'static str = "e2e_simple";
    type Input = SimpleInput;
    type Output = i64;
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, Duration::from_secs(30))
            .queue(DEFAULT_QUEUE)
            .cancel_grace(Duration::from_secs(2))
            .retention(Retention::days(7))
            .publish(PROGRESS_VALUE)
    }
    async fn run(attempt: Attempt, input: SimpleInput) -> Result<i64, AttemptStop<NoError>> {
        let _ = attempt
            .publish(PROGRESS_VALUE, format!("x={}", input.x))
            .await;
        attempt
            .output()
            .write(format!("simple:{}", input.x).as_bytes())
            .await;
        Ok(input.x * 2)
    }
}

pub struct Kwargs;
#[perennial::task]
impl Task for Kwargs {
    const NAME: &'static str = "e2e_kwargs";
    type Input = KwargsInput;
    type Output = String;
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, Duration::from_secs(30))
            .queue(DEFAULT_QUEUE)
            .cancel_grace(Duration::from_secs(2))
            .retention(Retention::days(7))
    }
    async fn run(_attempt: Attempt, input: KwargsInput) -> Result<String, AttemptStop<NoError>> {
        let product = input.required * input.multiplier.unwrap_or(1);
        let opt = input.optional.unwrap_or_else(|| "default".to_owned());
        Ok(format!("{product}_{opt}"))
    }
}

pub struct DeliberateErrorTask;
#[perennial::task]
impl Task for DeliberateErrorTask {
    const NAME: &'static str = "e2e_error";
    type Input = ();
    type Output = i64;
    type Error = BasicCode;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, Duration::from_secs(30))
            .queue(DEFAULT_QUEUE)
            .cancel_grace(Duration::from_secs(2))
            .retention(Retention::days(7))
    }
    async fn run(_attempt: Attempt, _input: ()) -> Result<i64, AttemptStop<BasicCode>> {
        Err(BasicCode::DeliberateError {
            detail: "This is intentional".to_owned(),
        }
        .into())
    }
}

pub struct NoRetryTask;
#[perennial::task]
impl Task for NoRetryTask {
    const NAME: &'static str = "e2e_no_retry";
    type Input = ();
    type Output = String;
    type Error = BasicCode;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, Duration::from_secs(30))
            .queue(DEFAULT_QUEUE)
            .cancel_grace(Duration::from_secs(2))
            .retention(Retention::days(7))
    }
    async fn run(_attempt: Attempt, _input: ()) -> Result<String, AttemptStop<BasicCode>> {
        Err(BasicCode::Permanent {
            detail: "not retryable".to_owned(),
        }
        .into())
    }
}

pub struct ComplexResultTask;
#[perennial::task]
impl Task for ComplexResultTask {
    const NAME: &'static str = "e2e_complex_result";
    type Input = ();
    type Output = ComplexOutput;
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, Duration::from_secs(30))
            .queue(DEFAULT_QUEUE)
            .cancel_grace(Duration::from_secs(2))
            .retention(Retention::days(7))
    }
    async fn run(_attempt: Attempt, _input: ()) -> Result<ComplexOutput, AttemptStop<NoError>> {
        Ok(ComplexOutput {
            value: 42,
            nested: BTreeMap::from([
                ("a".to_owned(), vec![1, 2, 3]),
                ("b".to_owned(), vec![4, 5]),
            ]),
        })
    }
}

pub struct Slow;
#[perennial::task]
impl BlockingTask for Slow {
    const NAME: &'static str = "e2e_slow";
    type Input = DurationInput;
    type Output = String;
    type Error = NoError;
    fn spec() -> BlockingTaskSpec<Self> {
        BlockingTaskSpec::new(Execution::Isolated, Duration::from_secs(60))
            .queue(DEFAULT_QUEUE)
            .cancel_grace(Duration::from_secs(2))
            .retention(Retention::days(7))
    }
    fn run(
        _attempt: blocking::Attempt,
        input: DurationInput,
    ) -> Result<String, AttemptStop<NoError>> {
        std::thread::sleep(Duration::from_millis(input.duration_ms));
        Ok(format!("slept_{}", input.duration_ms))
    }
}

pub struct TimeoutSleeper;
#[perennial::task]
impl BlockingTask for TimeoutSleeper {
    const NAME: &'static str = "e2e_timeout_sleeper";
    type Input = DurationInput;
    type Output = String;
    type Error = NoError;
    fn spec() -> BlockingTaskSpec<Self> {
        BlockingTaskSpec::new(Execution::Isolated, Duration::from_secs(2))
            .queue(DEFAULT_QUEUE)
            .cancel_grace(Duration::from_secs(2))
            .retention(Retention::days(7))
    }
    fn run(
        _attempt: blocking::Attempt,
        input: DurationInput,
    ) -> Result<String, AttemptStop<NoError>> {
        std::thread::sleep(Duration::from_millis(input.duration_ms));
        Ok(format!("slept_{}", input.duration_ms))
    }
}

pub struct AsyncTimeoutSleeper;
#[perennial::task]
impl Task for AsyncTimeoutSleeper {
    const NAME: &'static str = "e2e_async_timeout_sleeper";
    type Input = DurationInput;
    type Output = String;
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, Duration::from_secs(2))
            .queue(DEFAULT_QUEUE)
            .cancel_grace(Duration::from_secs(2))
            .retention(Retention::days(7))
    }
    async fn run(_attempt: Attempt, input: DurationInput) -> Result<String, AttemptStop<NoError>> {
        tokio::time::sleep(Duration::from_millis(input.duration_ms)).await;
        Ok(format!("slept_{}", input.duration_ms))
    }
}

pub struct TimeoutRetrySleeper;
#[perennial::task]
impl Task for TimeoutRetrySleeper {
    const NAME: &'static str = "e2e_timeout_retry_sleeper";
    type Input = DurationInput;
    type Output = String;
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, Duration::from_secs(1))
            .queue(DEFAULT_QUEUE)
            .cancel_grace(Duration::from_secs(2))
            .retry(Retry::fixed(2, Duration::from_secs(1)).on_built_in(&[BuiltInCode::TaskTimeout]))
            .retention(Retention::days(7))
    }
    async fn run(_attempt: Attempt, input: DurationInput) -> Result<String, AttemptStop<NoError>> {
        tokio::time::sleep(Duration::from_millis(input.duration_ms)).await;
        Ok(format!("slept_{}", input.duration_ms))
    }
}

pub struct Pid;
#[perennial::task]
impl Task for Pid {
    const NAME: &'static str = "e2e_pid";
    type Input = PidInput;
    type Output = u32;
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, Duration::from_secs(30))
            .queue(DEFAULT_QUEUE)
            .cancel_grace(Duration::from_secs(2))
            .retention(Retention::days(7))
    }
    async fn run(_attempt: Attempt, input: PidInput) -> Result<u32, AttemptStop<NoError>> {
        if input.sleep_ms > 0 {
            tokio::time::sleep(Duration::from_millis(input.sleep_ms)).await;
        }
        Ok(std::process::id())
    }
}

pub struct Panics;
#[perennial::task]
impl Task for Panics {
    const NAME: &'static str = "e2e_panic";
    type Input = ();
    type Output = i64;
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, Duration::from_secs(30))
            .queue(DEFAULT_QUEUE)
            .cancel_grace(Duration::from_secs(2))
            .retention(Retention::days(7))
    }
    async fn run(_attempt: Attempt, _input: ()) -> Result<i64, AttemptStop<NoError>> {
        panic!("Deliberate exception");
    }
}

pub struct Abort;
#[perennial::task]
impl BlockingTask for Abort {
    const NAME: &'static str = "e2e_abort";
    type Input = ();
    type Output = String;
    type Error = NoError;
    fn spec() -> BlockingTaskSpec<Self> {
        BlockingTaskSpec::new(Execution::Isolated, Duration::from_secs(30))
            .queue(DEFAULT_QUEUE)
            .cancel_grace(Duration::from_secs(2))
            .retention(Retention::days(7))
    }
    fn run(_attempt: blocking::Attempt, _input: ()) -> Result<String, AttemptStop<NoError>> {
        std::process::abort();
    }
}

pub struct CrashMidBody;
#[perennial::task]
impl BlockingTask for CrashMidBody {
    const NAME: &'static str = "e2e_crash_mid_body";
    type Input = TokenInput;
    type Output = String;
    type Error = BasicCode;
    fn spec() -> BlockingTaskSpec<Self> {
        BlockingTaskSpec::new(Execution::Isolated, Duration::from_secs(30))
            .queue(DEFAULT_QUEUE)
            .cancel_grace(Duration::from_secs(2))
            .retention(Retention::days(7))
    }
    fn run(
        _attempt: blocking::Attempt,
        input: TokenInput,
    ) -> Result<String, AttemptStop<BasicCode>> {
        let line = format!("{} {}", std::process::id(), markers::unix_millis());
        markers::append_line(&format!("{}-body", input.token), &line).map_err(|e| {
            BasicCode::MarkerFailed {
                detail: e.to_string(),
            }
        })?;
        std::process::abort();
    }
}

/// The attempts of [`CrashEveryAttempt`]: its policy retries a crash until this many attempts have been made.
pub const CRASH_EVERY_ATTEMPT_ATTEMPTS: u32 = 4;

/// A policy that retries the crash of the own child must name every process-loss code too (the check refuses it
/// otherwise).
const CRASH_AND_LOSS_CODES: &[BuiltInCode] = &[
    BuiltInCode::AttemptCrashedItsChildProcess,
    BuiltInCode::AttemptLostWithSharedChildProcess,
    BuiltInCode::AttemptLostWhenReusedChildProcessDied,
    BuiltInCode::AttemptLostWithWorker,
    BuiltInCode::AttemptLostAtWorkerShutdown,
    BuiltInCode::AttemptLostSeatLeaseExpired,
    BuiltInCode::AttemptLostSeatDefect,
    BuiltInCode::AttemptLostSeatStartTimedOut,
    BuiltInCode::AttemptLostSeatStartFailed,
    BuiltInCode::AttemptLostBeforeBodyStart,
    BuiltInCode::AttemptLostAsChildProcessEnded,
    BuiltInCode::NeighbourBlockedLoop,
    BuiltInCode::NeighbourStuck,
];

/// A blocking task that kills its own child process in every attempt and retries a crash: the body appends one line
/// to the marker `<token>-body` at each start and aborts.
pub struct CrashEveryAttempt;
#[perennial::task]
impl BlockingTask for CrashEveryAttempt {
    const NAME: &'static str = "e2e_crash_every_attempt";
    type Input = TokenInput;
    type Output = String;
    type Error = BasicCode;
    fn spec() -> BlockingTaskSpec<Self> {
        BlockingTaskSpec::new(Execution::Isolated, Duration::from_secs(30))
            .queue(DEFAULT_QUEUE)
            .cancel_grace(Duration::from_secs(2))
            .retry(
                Retry::fixed(CRASH_EVERY_ATTEMPT_ATTEMPTS, Duration::from_secs(1))
                    .on_built_in(CRASH_AND_LOSS_CODES),
            )
            .retention(Retention::days(7))
    }
    fn run(
        attempt: blocking::Attempt,
        input: TokenInput,
    ) -> Result<String, AttemptStop<BasicCode>> {
        let line = format!("{} {}", attempt.number(), std::process::id());
        markers::append_line(&format!("{}-body", input.token), &line).map_err(|e| {
            BasicCode::MarkerFailed {
                detail: e.to_string(),
            }
        })?;
        std::process::abort();
    }
}

/// An input that cannot be written: its `Serialize` always fails, so the client refuses a send of it.
#[derive(Debug, Deserialize)]
pub struct UnwritableInput;

impl Serialize for UnwritableInput {
    fn serialize<S: serde::Serializer>(&self, _serializer: S) -> Result<S::Ok, S::Error> {
        Err(serde::ser::Error::custom("this input cannot be written"))
    }
}

/// A task whose input cannot be written: it is never sent, so its body never runs.
pub struct RefusesItsInput;
#[perennial::task]
impl Task for RefusesItsInput {
    const NAME: &'static str = "e2e_refuses_its_input";
    type Input = UnwritableInput;
    type Output = String;
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, Duration::from_secs(30))
            .queue(DEFAULT_QUEUE)
            .cancel_grace(Duration::from_secs(2))
            .retention(Retention::days(7))
    }
    async fn run(
        _attempt: Attempt,
        _input: UnwritableInput,
    ) -> Result<String, AttemptStop<NoError>> {
        Ok("never sent".to_owned())
    }
}

pub struct Idempotent;
#[perennial::task]
impl Task for Idempotent {
    const NAME: &'static str = "e2e_idempotent";
    type Input = TokenInput;
    type Output = String;
    type Error = BasicCode;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, Duration::from_secs(30))
            .queue(DEFAULT_QUEUE)
            .cancel_grace(Duration::from_secs(2))
            .retention(Retention::days(7))
    }
    async fn run(_attempt: Attempt, input: TokenInput) -> Result<String, AttemptStop<BasicCode>> {
        let created =
            markers::create_once(&format!("idempotent-{}", input.token), "ran").map_err(|e| {
                BasicCode::MarkerFailed {
                    detail: e.to_string(),
                }
            })?;
        if !created {
            return Err(BasicCode::DoubleExecution { token: input.token }.into());
        }
        Ok(format!("done_{}", input.token))
    }
}

pub struct SlowIdempotent;
#[perennial::task]
impl BlockingTask for SlowIdempotent {
    const NAME: &'static str = "e2e_slow_idempotent";
    type Input = SlowTokenInput;
    type Output = String;
    type Error = BasicCode;
    fn spec() -> BlockingTaskSpec<Self> {
        BlockingTaskSpec::new(Execution::Isolated, Duration::from_secs(60))
            .queue(DEFAULT_QUEUE)
            .cancel_grace(Duration::from_secs(2))
            .retention(Retention::days(7))
    }
    fn run(
        _attempt: blocking::Attempt,
        input: SlowTokenInput,
    ) -> Result<String, AttemptStop<BasicCode>> {
        let line = format!("{} {}", std::process::id(), markers::unix_millis());
        markers::append_line(&format!("{}-started", input.token), &line).map_err(|e| {
            BasicCode::MarkerFailed {
                detail: e.to_string(),
            }
        })?;
        std::thread::sleep(Duration::from_millis(input.duration_ms));
        Ok(format!("done_{}", input.token))
    }
}

pub struct AsyncSends;
#[perennial::task]
impl Task for AsyncSends {
    const NAME: &'static str = "e2e_async_sends";
    type Input = SimpleInput;
    type Output = String;
    type Error = BasicCode;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, Duration::from_secs(30))
            .queue(DEFAULT_QUEUE)
            .cancel_grace(Duration::from_secs(2))
            .retention(Retention::days(7))
    }
    async fn run(attempt: Attempt, input: SimpleInput) -> Result<String, AttemptStop<BasicCode>> {
        match attempt
            .app()
            .send(Simple::call(SimpleInput { x: input.x }))
            .await
        {
            SendOutcome::Sent(sent) => Ok(sent.run.id().to_string()),
            other => Err(BasicCode::SendFailed {
                detail: format!("{other:?}"),
            }
            .into()),
        }
    }
}

pub struct Stamp;
#[perennial::task]
impl Task for Stamp {
    const NAME: &'static str = "e2e_stamp";
    type Input = DurationInput;
    type Output = String;
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, Duration::from_secs(30))
            .queue(DEFAULT_QUEUE)
            .cancel_grace(Duration::from_secs(2))
            .retention(Retention::days(7))
    }
    async fn run(_attempt: Attempt, input: DurationInput) -> Result<String, AttemptStop<NoError>> {
        let start = markers::unix_millis();
        tokio::time::sleep(Duration::from_millis(input.duration_ms)).await;
        let end = markers::unix_millis();
        Ok(format!("{}:{start}:{end}", std::process::id()))
    }
}

/// A slow blocking task whose retry policy lists every process loss: a worker that dies with its child makes the
/// next attempt run. Each start of the body appends a line to the marker `<token>-started`.
pub struct SlowRetriedOnLoss;
#[perennial::task]
impl BlockingTask for SlowRetriedOnLoss {
    const NAME: &'static str = "e2e_slow_retried_on_loss";
    type Input = SlowTokenInput;
    type Output = String;
    type Error = BasicCode;
    fn spec() -> BlockingTaskSpec<Self> {
        BlockingTaskSpec::new(Execution::Isolated, Duration::from_secs(60))
            .queue(DEFAULT_QUEUE)
            .cancel_grace(Duration::from_secs(2))
            .retry(Retry::fixed(2, Duration::from_secs(1)).on_built_in(PROCESS_LOSS_CODES))
            .retention(Retention::days(7))
    }
    fn run(
        _attempt: blocking::Attempt,
        input: SlowTokenInput,
    ) -> Result<String, AttemptStop<BasicCode>> {
        let line = format!("{} {}", std::process::id(), markers::unix_millis());
        markers::append_line(&format!("{}-started", input.token), &line).map_err(|e| {
            BasicCode::MarkerFailed {
                detail: e.to_string(),
            }
        })?;
        std::thread::sleep(Duration::from_millis(input.duration_ms));
        Ok(format!("done_{}", input.token))
    }
}
