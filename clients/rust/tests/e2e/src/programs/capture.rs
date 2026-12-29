//! Scenario TSK-01: payment capture.
//!
//! Task `capture` retries by exponential backoff (4 attempts, base 1 s, no jitter) on the declared error
//! `GatewayBusy`. Each attempt reads its fencing token twice, writes the output chunks `attempt <n> step <k>`
//! (k = 1, 2), reads the value that an earlier attempt published, publishes `PROGRESS` as `<n><<value read, or none>`,
//! and then ends by its case: `recovers`, `exhausts`, `not_listed`, `blocked` or `outlives`. Task `hold` waits at the
//! gate `tsk01_hold`; `slow_hold` and `late_capture` share the queue `tsk01_capped` (`Cap::AtMost(1)`).
//! Tasks `capture_jitter` (base 2 s, 50 % jitter), `capture_capped` (base 1 s, maximum delay 2 s, 5 attempts) and
//! `capture_capped_jitter` (the same maximum with 50 % jitter, 6 attempts) run the body of `capture` with their own
//! retry policy. Task `stream` writes output chunk 1, waits at the gate `tsk01_stream`, writes chunk 2 and completes.

use std::time::Duration;

use perennial::blocking;
use perennial::{
    Attempt, AttemptStop, BlockingTask, BlockingTaskSpec, Cap, Definitions, Execution,
    PerennialError, PublishedReadAnswer, PublishedValue, Queue, Retry, Task, TaskCall, TaskRunRef,
    TaskSpec, Worker,
};
use serde::{Deserialize, Serialize};

use crate::flt_helpers::mixed_worker_seats;
use crate::programs::common::{
    GATED_BODY_TIMEOUT, apply, apply_blocking, start_only, start_only_blocking, wait_at_gate,
    wait_at_gate_blocking,
};
use crate::selection::Mode;

pub const RETRY_ATTEMPTS: u32 = 4;
pub const RETRY_BASE: Duration = Duration::from_secs(1);
pub const RETRY_MAX_DELAY: Duration = Duration::from_secs(10);
pub const RECOVERS_ON: u32 = 3;
pub const WIDE_RETRY_BASE: Duration = Duration::from_secs(4);
pub const EVERY_ATTEMPT_START_BY: Duration = Duration::from_secs(3);
pub const FIRST_ATTEMPT_START_BY: Duration = Duration::from_secs(1);
/// `outlives`: its attempt has time to wait for one of the few seats, and its body lasts longer than this deadline.
pub const OUTLIVES_START_BY: Duration = Duration::from_secs(5);
pub const OUTLIVES_FOR: Duration = Duration::from_secs(6);
pub const SLOW_FOR: Duration = Duration::from_secs(3);
pub const BODY_TIMEOUT_LONG: Duration = Duration::from_secs(30);
pub const JITTER_RETRY_BASE: Duration = Duration::from_secs(2);
pub const JITTER_PERCENT: u32 = 50;
pub const CAPPED_ATTEMPTS: u32 = 5;
pub const CAPPED_MAX_DELAY: Duration = Duration::from_secs(2);
/// With `RETRY_BASE` 1 s the delays without a maximum would be 1, 2, 4 and 8 s: the last two are above it.
pub const CAPPED_JITTER_ATTEMPTS: u32 = 6;
pub const HOLD_GATE: &str = "tsk01_hold";
pub const STREAM_GATE: &str = "tsk01_stream";
pub const CAPPED_QUEUE: &str = "tsk01_capped";
pub const ISOLATED_PROCESSES: u32 = 2;
pub const SEATS_PER_SHARED_PROCESS: u32 = 4;

pub const CAPPED: Queue = Queue::new(CAPPED_QUEUE, 50).cap(Cap::AtMost(1));
pub const PROGRESS: PublishedValue<String> = PublishedValue::new("tsk01_progress");

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CaptureIn {
    pub r#ref: String,
    pub case: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Captured {
    pub r#ref: String,
    pub attempt: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HoldIn {
    pub r#ref: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Held {
    pub r#ref: String,
}

#[derive(Debug, Clone, PartialEq, Eq, PerennialError, Serialize, Deserialize)]
pub enum CaptureError {
    #[perennial(code = "TSK01_GATEWAY_BUSY")]
    GatewayBusy { attempt: u32 },
    #[perennial(code = "TSK01_CARD_DECLINED")]
    CardDeclined { attempt: u32 },
}

pub fn progress_text(attempt: u32, earlier: &str) -> String {
    format!("{attempt}<{earlier}")
}

pub fn chunk_text(attempt: u32, step: u32) -> Vec<u8> {
    format!("attempt {attempt} step {step}").into_bytes()
}

fn ending(value: &CaptureIn, attempt: u32) -> Option<CaptureError> {
    match value.case.as_str() {
        "recovers" => {
            if attempt < RECOVERS_ON {
                Some(CaptureError::GatewayBusy { attempt })
            } else {
                None
            }
        }
        "exhausts" | "blocked" => Some(CaptureError::GatewayBusy { attempt }),
        "not_listed" => Some(CaptureError::CardDeclined { attempt }),
        "outlives" => None,
        unknown => panic!("no such case {unknown}"),
    }
}

fn capture_retry() -> Retry<CaptureError> {
    Retry::exponential(RETRY_ATTEMPTS, RETRY_BASE, RETRY_MAX_DELAY)
        .on(CaptureError::TSK01_GATEWAY_BUSY)
}

fn wide_retry() -> Retry<CaptureError> {
    Retry::exponential(RETRY_ATTEMPTS, WIDE_RETRY_BASE, RETRY_MAX_DELAY)
        .on(CaptureError::TSK01_GATEWAY_BUSY)
}

fn jitter_retry() -> Retry<CaptureError> {
    Retry::exponential(RETRY_ATTEMPTS, JITTER_RETRY_BASE, RETRY_MAX_DELAY)
        .jitter_pct(JITTER_PERCENT)
        .on(CaptureError::TSK01_GATEWAY_BUSY)
}

fn capped_retry() -> Retry<CaptureError> {
    Retry::exponential(CAPPED_ATTEMPTS, RETRY_BASE, CAPPED_MAX_DELAY)
        .on(CaptureError::TSK01_GATEWAY_BUSY)
}

fn capped_jitter_retry() -> Retry<CaptureError> {
    Retry::exponential(CAPPED_JITTER_ATTEMPTS, RETRY_BASE, CAPPED_MAX_DELAY)
        .jitter_pct(JITTER_PERCENT)
        .on(CaptureError::TSK01_GATEWAY_BUSY)
}

macro_rules! async_program {
    ($module:ident, $execution:expr) => {
        pub mod $module {
            use super::*;

            async fn capture_body(
                attempt: Attempt,
                input: CaptureIn,
            ) -> Result<Captured, AttemptStop<CaptureError>> {
                let first = attempt.fencing_token();
                let second = attempt.fencing_token();
                if first != second {
                    panic!("two reads of the fencing token in one attempt: {first}, {second}");
                }
                start_only("capture", &input.r#ref, &attempt).await;
                for step in [1_u32, 2_u32] {
                    attempt
                        .output()
                        .write(&chunk_text(attempt.number(), step))
                        .await;
                }
                let earlier_text = match attempt.read_published(PROGRESS).await {
                    Ok(PublishedReadAnswer::Published(earlier)) => earlier,
                    Ok(PublishedReadAnswer::NotPublishedYet) | Err(_) => "none".to_owned(),
                };
                attempt
                    .publish(PROGRESS, progress_text(attempt.number(), &earlier_text))
                    .await;
                if input.case == "outlives" {
                    tokio::time::sleep(OUTLIVES_FOR).await;
                }
                if let Some(failure) = ending(&input, attempt.number()) {
                    return Err(failure.into());
                }
                apply("capture", &input.r#ref, &attempt).await;
                Ok(Captured {
                    r#ref: input.r#ref,
                    attempt: attempt.number(),
                })
            }

            pub struct Capture;
            #[perennial::task]
            impl Task for Capture {
                const NAME: &'static str = "tsk01_capture";
                type Input = CaptureIn;
                type Output = Captured;
                type Error = CaptureError;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new($execution, BODY_TIMEOUT_LONG)
                        .retry(capture_retry())
                        .publish(PROGRESS)
                }

                async fn run(
                    attempt: Attempt,
                    input: CaptureIn,
                ) -> Result<Captured, AttemptStop<CaptureError>> {
                    capture_body(attempt, input).await
                }
            }

            pub struct CaptureJitter;
            #[perennial::task]
            impl Task for CaptureJitter {
                const NAME: &'static str = "tsk01_capture_jitter";
                type Input = CaptureIn;
                type Output = Captured;
                type Error = CaptureError;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new($execution, BODY_TIMEOUT_LONG)
                        .retry(jitter_retry())
                        .publish(PROGRESS)
                }

                async fn run(
                    attempt: Attempt,
                    input: CaptureIn,
                ) -> Result<Captured, AttemptStop<CaptureError>> {
                    capture_body(attempt, input).await
                }
            }

            pub struct CaptureCapped;
            #[perennial::task]
            impl Task for CaptureCapped {
                const NAME: &'static str = "tsk01_capture_capped";
                type Input = CaptureIn;
                type Output = Captured;
                type Error = CaptureError;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new($execution, BODY_TIMEOUT_LONG)
                        .retry(capped_retry())
                        .publish(PROGRESS)
                }

                async fn run(
                    attempt: Attempt,
                    input: CaptureIn,
                ) -> Result<Captured, AttemptStop<CaptureError>> {
                    capture_body(attempt, input).await
                }
            }

            pub struct CaptureCappedJitter;
            #[perennial::task]
            impl Task for CaptureCappedJitter {
                const NAME: &'static str = "tsk01_capture_capped_jitter";
                type Input = CaptureIn;
                type Output = Captured;
                type Error = CaptureError;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new($execution, BODY_TIMEOUT_LONG)
                        .retry(capped_jitter_retry())
                        .publish(PROGRESS)
                }

                async fn run(
                    attempt: Attempt,
                    input: CaptureIn,
                ) -> Result<Captured, AttemptStop<CaptureError>> {
                    capture_body(attempt, input).await
                }
            }

            pub struct Stream;
            #[perennial::task]
            impl Task for Stream {
                const NAME: &'static str = "tsk01_stream";
                type Input = HoldIn;
                type Output = Held;
                type Error = perennial::NoError;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new($execution, GATED_BODY_TIMEOUT)
                }

                async fn run(
                    attempt: Attempt,
                    input: HoldIn,
                ) -> Result<Held, AttemptStop<perennial::NoError>> {
                    attempt
                        .output()
                        .write(&chunk_text(attempt.number(), 1))
                        .await;
                    start_only("stream", &input.r#ref, &attempt).await;
                    wait_at_gate("stream", &input.r#ref, STREAM_GATE).await;
                    attempt
                        .output()
                        .write(&chunk_text(attempt.number(), 2))
                        .await;
                    Ok(Held { r#ref: input.r#ref })
                }
            }

            pub struct CaptureWide;
            #[perennial::task]
            impl Task for CaptureWide {
                const NAME: &'static str = "tsk01_capture_wide";
                type Input = CaptureIn;
                type Output = Captured;
                type Error = CaptureError;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new($execution, BODY_TIMEOUT_LONG)
                        .retry(wide_retry())
                        .publish(PROGRESS)
                }

                async fn run(
                    attempt: Attempt,
                    input: CaptureIn,
                ) -> Result<Captured, AttemptStop<CaptureError>> {
                    let first = attempt.fencing_token();
                    let second = attempt.fencing_token();
                    if first != second {
                        panic!("two reads of the fencing token in one attempt: {first}, {second}");
                    }
                    start_only("capture", &input.r#ref, &attempt).await;
                    for step in [1_u32, 2_u32] {
                        attempt
                            .output()
                            .write(&chunk_text(attempt.number(), step))
                            .await;
                    }
                    let earlier_text = match attempt.read_published(PROGRESS).await {
                        Ok(PublishedReadAnswer::Published(earlier)) => earlier,
                        Ok(PublishedReadAnswer::NotPublishedYet) | Err(_) => "none".to_owned(),
                    };
                    attempt
                        .publish(PROGRESS, progress_text(attempt.number(), &earlier_text))
                        .await;
                    if let Some(failure) = ending(&input, attempt.number()) {
                        return Err(failure.into());
                    }
                    apply("capture", &input.r#ref, &attempt).await;
                    Ok(Captured {
                        r#ref: input.r#ref,
                        attempt: attempt.number(),
                    })
                }
            }

            pub struct Hold;
            #[perennial::task]
            impl Task for Hold {
                const NAME: &'static str = "tsk01_hold";
                type Input = HoldIn;
                type Output = Held;
                type Error = perennial::NoError;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new($execution, GATED_BODY_TIMEOUT)
                }

                async fn run(
                    attempt: Attempt,
                    input: HoldIn,
                ) -> Result<Held, AttemptStop<perennial::NoError>> {
                    start_only("hold", &input.r#ref, &attempt).await;
                    wait_at_gate("hold", &input.r#ref, HOLD_GATE).await;
                    Ok(Held { r#ref: input.r#ref })
                }
            }

            pub struct SlowHold;
            #[perennial::task]
            impl Task for SlowHold {
                const NAME: &'static str = "tsk01_slow_hold";
                type Input = HoldIn;
                type Output = Held;
                type Error = perennial::NoError;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new($execution, BODY_TIMEOUT_LONG).queue(CAPPED)
                }

                async fn run(
                    attempt: Attempt,
                    input: HoldIn,
                ) -> Result<Held, AttemptStop<perennial::NoError>> {
                    start_only("slow_hold", &input.r#ref, &attempt).await;
                    tokio::time::sleep(SLOW_FOR).await;
                    Ok(Held { r#ref: input.r#ref })
                }
            }

            pub struct LateCapture;
            #[perennial::task]
            impl Task for LateCapture {
                const NAME: &'static str = "tsk01_late_capture";
                type Input = HoldIn;
                type Output = Held;
                type Error = perennial::NoError;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new($execution, BODY_TIMEOUT_LONG).queue(CAPPED)
                }

                async fn run(
                    attempt: Attempt,
                    input: HoldIn,
                ) -> Result<Held, AttemptStop<perennial::NoError>> {
                    start_only("late_capture", &input.r#ref, &attempt).await;
                    apply("late_capture", &input.r#ref, &attempt).await;
                    Ok(Held { r#ref: input.r#ref })
                }
            }

            pub fn definitions() -> Definitions {
                Definitions::new()
                    .task::<Capture>()
                    .task::<CaptureWide>()
                    .task::<Hold>()
                    .task::<SlowHold>()
                    .task::<LateCapture>()
                    .task::<CaptureJitter>()
                    .task::<CaptureCapped>()
                    .task::<CaptureCappedJitter>()
                    .task::<Stream>()
            }

            pub fn capture_call(input: CaptureIn) -> TaskCall<CaptureIn, Captured, CaptureError> {
                Capture::call(input)
            }
            pub fn capture_wide_call(
                input: CaptureIn,
            ) -> TaskCall<CaptureIn, Captured, CaptureError> {
                CaptureWide::call(input)
            }
            pub fn hold_call(input: HoldIn) -> TaskCall<HoldIn, Held, perennial::NoError> {
                Hold::call(input)
            }
            pub fn slow_hold_call(input: HoldIn) -> TaskCall<HoldIn, Held, perennial::NoError> {
                SlowHold::call(input)
            }
            pub fn late_capture_call(input: HoldIn) -> TaskCall<HoldIn, Held, perennial::NoError> {
                LateCapture::call(input)
            }
            pub fn capture_jitter_call(
                input: CaptureIn,
            ) -> TaskCall<CaptureIn, Captured, CaptureError> {
                CaptureJitter::call(input)
            }
            pub fn capture_capped_call(
                input: CaptureIn,
            ) -> TaskCall<CaptureIn, Captured, CaptureError> {
                CaptureCapped::call(input)
            }
            pub fn capture_capped_jitter_call(
                input: CaptureIn,
            ) -> TaskCall<CaptureIn, Captured, CaptureError> {
                CaptureCappedJitter::call(input)
            }
            pub fn stream_call(input: HoldIn) -> TaskCall<HoldIn, Held, perennial::NoError> {
                Stream::call(input)
            }
        }
    };
}

pub mod shared_thread {
    use super::*;

    pub struct Capture;
    #[perennial::task]
    impl BlockingTask for Capture {
        const NAME: &'static str = "tsk01_capture";
        type Input = CaptureIn;
        type Output = Captured;
        type Error = CaptureError;

        fn spec() -> BlockingTaskSpec<Self> {
            BlockingTaskSpec::new(Execution::Shared, BODY_TIMEOUT_LONG)
                .retry(capture_retry())
                .publish(PROGRESS)
        }

        fn run(
            attempt: blocking::Attempt,
            input: CaptureIn,
        ) -> Result<Captured, AttemptStop<CaptureError>> {
            let first = attempt.fencing_token();
            let second = attempt.fencing_token();
            if first != second {
                panic!("two reads of the fencing token in one attempt: {first}, {second}");
            }
            start_only_blocking("capture", &input.r#ref, &attempt);
            for step in [1_u32, 2_u32] {
                attempt.output().write(&chunk_text(attempt.number(), step));
            }
            let earlier_text = match attempt.read_published(PROGRESS) {
                Ok(PublishedReadAnswer::Published(earlier)) => earlier,
                Ok(PublishedReadAnswer::NotPublishedYet) | Err(_) => "none".to_owned(),
            };
            attempt.publish(PROGRESS, progress_text(attempt.number(), &earlier_text));
            if input.case == "outlives" {
                std::thread::sleep(OUTLIVES_FOR);
            }
            if let Some(failure) = ending(&input, attempt.number()) {
                return Err(failure.into());
            }
            apply_blocking("capture", &input.r#ref, &attempt);
            Ok(Captured {
                r#ref: input.r#ref,
                attempt: attempt.number(),
            })
        }
    }

    pub struct CaptureWide;
    #[perennial::task]
    impl BlockingTask for CaptureWide {
        const NAME: &'static str = "tsk01_capture_wide";
        type Input = CaptureIn;
        type Output = Captured;
        type Error = CaptureError;

        fn spec() -> BlockingTaskSpec<Self> {
            BlockingTaskSpec::new(Execution::Shared, BODY_TIMEOUT_LONG)
                .retry(wide_retry())
                .publish(PROGRESS)
        }

        fn run(
            attempt: blocking::Attempt,
            input: CaptureIn,
        ) -> Result<Captured, AttemptStop<CaptureError>> {
            let first = attempt.fencing_token();
            let second = attempt.fencing_token();
            if first != second {
                panic!("two reads of the fencing token in one attempt: {first}, {second}");
            }
            start_only_blocking("capture", &input.r#ref, &attempt);
            for step in [1_u32, 2_u32] {
                attempt.output().write(&chunk_text(attempt.number(), step));
            }
            let earlier_text = match attempt.read_published(PROGRESS) {
                Ok(PublishedReadAnswer::Published(earlier)) => earlier,
                Ok(PublishedReadAnswer::NotPublishedYet) | Err(_) => "none".to_owned(),
            };
            attempt.publish(PROGRESS, progress_text(attempt.number(), &earlier_text));
            if let Some(failure) = ending(&input, attempt.number()) {
                return Err(failure.into());
            }
            apply_blocking("capture", &input.r#ref, &attempt);
            Ok(Captured {
                r#ref: input.r#ref,
                attempt: attempt.number(),
            })
        }
    }

    pub struct Hold;
    #[perennial::task]
    impl BlockingTask for Hold {
        const NAME: &'static str = "tsk01_hold";
        type Input = HoldIn;
        type Output = Held;
        type Error = perennial::NoError;

        fn spec() -> BlockingTaskSpec<Self> {
            BlockingTaskSpec::new(Execution::Shared, GATED_BODY_TIMEOUT)
        }

        fn run(
            attempt: blocking::Attempt,
            input: HoldIn,
        ) -> Result<Held, AttemptStop<perennial::NoError>> {
            start_only_blocking("hold", &input.r#ref, &attempt);
            wait_at_gate_blocking("hold", &input.r#ref, HOLD_GATE);
            Ok(Held { r#ref: input.r#ref })
        }
    }

    pub struct SlowHold;
    #[perennial::task]
    impl BlockingTask for SlowHold {
        const NAME: &'static str = "tsk01_slow_hold";
        type Input = HoldIn;
        type Output = Held;
        type Error = perennial::NoError;

        fn spec() -> BlockingTaskSpec<Self> {
            BlockingTaskSpec::new(Execution::Shared, BODY_TIMEOUT_LONG).queue(CAPPED)
        }

        fn run(
            attempt: blocking::Attempt,
            input: HoldIn,
        ) -> Result<Held, AttemptStop<perennial::NoError>> {
            start_only_blocking("slow_hold", &input.r#ref, &attempt);
            std::thread::sleep(SLOW_FOR);
            Ok(Held { r#ref: input.r#ref })
        }
    }

    pub struct LateCapture;
    #[perennial::task]
    impl BlockingTask for LateCapture {
        const NAME: &'static str = "tsk01_late_capture";
        type Input = HoldIn;
        type Output = Held;
        type Error = perennial::NoError;

        fn spec() -> BlockingTaskSpec<Self> {
            BlockingTaskSpec::new(Execution::Shared, BODY_TIMEOUT_LONG).queue(CAPPED)
        }

        fn run(
            attempt: blocking::Attempt,
            input: HoldIn,
        ) -> Result<Held, AttemptStop<perennial::NoError>> {
            start_only_blocking("late_capture", &input.r#ref, &attempt);
            apply_blocking("late_capture", &input.r#ref, &attempt);
            Ok(Held { r#ref: input.r#ref })
        }
    }

    pub struct Stream;
    #[perennial::task]
    impl BlockingTask for Stream {
        const NAME: &'static str = "tsk01_stream";
        type Input = HoldIn;
        type Output = Held;
        type Error = perennial::NoError;

        fn spec() -> BlockingTaskSpec<Self> {
            BlockingTaskSpec::new(Execution::Shared, GATED_BODY_TIMEOUT)
        }

        fn run(
            attempt: blocking::Attempt,
            input: HoldIn,
        ) -> Result<Held, AttemptStop<perennial::NoError>> {
            attempt.output().write(&chunk_text(attempt.number(), 1));
            start_only_blocking("stream", &input.r#ref, &attempt);
            wait_at_gate_blocking("stream", &input.r#ref, STREAM_GATE);
            attempt.output().write(&chunk_text(attempt.number(), 2));
            Ok(Held { r#ref: input.r#ref })
        }
    }

    pub fn definitions() -> Definitions {
        Definitions::new()
            .blocking_task::<Stream>()
            .blocking_task::<Capture>()
            .blocking_task::<CaptureWide>()
            .blocking_task::<Hold>()
            .blocking_task::<SlowHold>()
            .blocking_task::<LateCapture>()
    }

    pub fn capture_call(input: CaptureIn) -> TaskCall<CaptureIn, Captured, CaptureError> {
        Capture::call(input)
    }
    pub fn capture_wide_call(input: CaptureIn) -> TaskCall<CaptureIn, Captured, CaptureError> {
        CaptureWide::call(input)
    }
    pub fn hold_call(input: HoldIn) -> TaskCall<HoldIn, Held, perennial::NoError> {
        Hold::call(input)
    }
    pub fn slow_hold_call(input: HoldIn) -> TaskCall<HoldIn, Held, perennial::NoError> {
        SlowHold::call(input)
    }
    pub fn late_capture_call(input: HoldIn) -> TaskCall<HoldIn, Held, perennial::NoError> {
        LateCapture::call(input)
    }
    pub fn stream_call(input: HoldIn) -> TaskCall<HoldIn, Held, perennial::NoError> {
        Stream::call(input)
    }
}

async_program!(isolated, Execution::Isolated);
async_program!(shared_async, Execution::Shared);

pub fn definitions(mode: Mode) -> Definitions {
    match mode {
        Mode::Isolated => isolated::definitions(),
        Mode::SharedAsync => shared_async::definitions(),
        Mode::SharedThread => shared_thread::definitions(),
    }
}

pub fn worker(mode: Mode) -> Worker {
    mixed_worker_seats(
        &format!("tsk01-{}", mode.name()),
        ISOLATED_PROCESSES,
        SEATS_PER_SHARED_PROCESS,
    )
}

pub fn capture_call(mode: Mode, input: CaptureIn) -> TaskCall<CaptureIn, Captured, CaptureError> {
    match mode {
        Mode::Isolated => isolated::capture_call(input),
        Mode::SharedAsync => shared_async::capture_call(input),
        Mode::SharedThread => shared_thread::capture_call(input),
    }
}

pub fn capture_wide_call(
    mode: Mode,
    input: CaptureIn,
) -> TaskCall<CaptureIn, Captured, CaptureError> {
    match mode {
        Mode::Isolated => isolated::capture_wide_call(input),
        Mode::SharedAsync => shared_async::capture_wide_call(input),
        Mode::SharedThread => shared_thread::capture_wide_call(input),
    }
}

pub fn hold_call(mode: Mode, input: HoldIn) -> TaskCall<HoldIn, Held, perennial::NoError> {
    match mode {
        Mode::Isolated => isolated::hold_call(input),
        Mode::SharedAsync => shared_async::hold_call(input),
        Mode::SharedThread => shared_thread::hold_call(input),
    }
}

pub fn slow_hold_call(mode: Mode, input: HoldIn) -> TaskCall<HoldIn, Held, perennial::NoError> {
    match mode {
        Mode::Isolated => isolated::slow_hold_call(input),
        Mode::SharedAsync => shared_async::slow_hold_call(input),
        Mode::SharedThread => shared_thread::slow_hold_call(input),
    }
}

pub fn late_capture_call(mode: Mode, input: HoldIn) -> TaskCall<HoldIn, Held, perennial::NoError> {
    match mode {
        Mode::Isolated => isolated::late_capture_call(input),
        Mode::SharedAsync => shared_async::late_capture_call(input),
        Mode::SharedThread => shared_thread::late_capture_call(input),
    }
}

pub fn stream_call(mode: Mode, input: HoldIn) -> TaskCall<HoldIn, Held, perennial::NoError> {
    match mode {
        Mode::Isolated => isolated::stream_call(input),
        Mode::SharedAsync => shared_async::stream_call(input),
        Mode::SharedThread => shared_thread::stream_call(input),
    }
}

pub type CaptureRef = TaskRunRef<CaptureIn, Captured, CaptureError>;
pub type HoldRef = TaskRunRef<HoldIn, Held, perennial::NoError>;

pub fn capture_ref(id: perennial::TaskRunId) -> CaptureRef {
    isolated::Capture::ref_of(id)
}

pub fn capture_wide_ref(id: perennial::TaskRunId) -> CaptureRef {
    isolated::CaptureWide::ref_of(id)
}

pub fn hold_ref(id: perennial::TaskRunId) -> HoldRef {
    isolated::Hold::ref_of(id)
}

pub fn slow_hold_ref(id: perennial::TaskRunId) -> HoldRef {
    isolated::SlowHold::ref_of(id)
}

pub fn late_capture_ref(id: perennial::TaskRunId) -> HoldRef {
    isolated::LateCapture::ref_of(id)
}
