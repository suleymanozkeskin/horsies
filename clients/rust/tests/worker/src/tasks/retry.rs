//! Retry task definitions for the Rust E2E worker suite (v0.9.0).

use std::time::Duration;

use perennial::{
    Attempt, AttemptStop, Execution, PerennialError, Retention, Retry, Task, TaskSpec,
};
use serde::{Deserialize, Serialize};

use crate::instance::DEFAULT_QUEUE;
use crate::markers;
use crate::tasks::basic::TokenInput;

#[derive(Debug, Clone, PartialEq, Eq, PerennialError, Serialize, Deserialize)]
pub enum RetryCode {
    #[perennial(code = "TRANSIENT")]
    Transient { detail: String },
    #[perennial(code = "RETRYABLE_ERROR")]
    RetryableError { detail: String },
    #[perennial(code = "MARKER_FAILED")]
    MarkerFailed { detail: String },
}

pub struct RetryExhausted;
#[perennial::task]
impl Task for RetryExhausted {
    const NAME: &'static str = "e2e_retry_exhausted";
    type Input = ();
    type Output = String;
    type Error = RetryCode;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, Duration::from_secs(30))
            .queue(DEFAULT_QUEUE)
            .cancel_grace(Duration::from_secs(2))
            .retry(Retry::fixed(4, Duration::from_secs(1)).on(RetryCode::TRANSIENT))
            .retention(Retention::days(7))
    }
    async fn run(_attempt: Attempt, _input: ()) -> Result<String, AttemptStop<RetryCode>> {
        Err(RetryCode::Transient {
            detail: "always fails".to_owned(),
        }
        .into())
    }
}

pub struct RetrySuccess;
#[perennial::task]
impl Task for RetrySuccess {
    const NAME: &'static str = "e2e_retry_success";
    type Input = TokenInput;
    type Output = String;
    type Error = RetryCode;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, Duration::from_secs(30))
            .queue(DEFAULT_QUEUE)
            .cancel_grace(Duration::from_secs(2))
            .retry(Retry::fixed(4, Duration::from_secs(1)).on(RetryCode::TRANSIENT))
            .retention(Retention::days(7))
    }
    async fn run(_attempt: Attempt, input: TokenInput) -> Result<String, AttemptStop<RetryCode>> {
        let attempt = markers::next_attempt(&input.token).map_err(|e| RetryCode::MarkerFailed {
            detail: e.to_string(),
        })?;
        if attempt < 3 {
            Err(RetryCode::Transient {
                detail: format!("attempt {attempt}"),
            }
            .into())
        } else {
            Ok(format!("succeeded_on_attempt_{attempt}"))
        }
    }
}

pub struct Exponential;
#[perennial::task]
impl Task for Exponential {
    const NAME: &'static str = "e2e_exponential";
    type Input = ();
    type Output = String;
    type Error = RetryCode;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, Duration::from_secs(30))
            .queue(DEFAULT_QUEUE)
            .cancel_grace(Duration::from_secs(2))
            .retry(
                Retry::exponential(4, Duration::from_secs(1), Duration::from_secs(10))
                    .on(RetryCode::TRANSIENT),
            )
            .retention(Retention::days(7))
    }
    async fn run(_attempt: Attempt, _input: ()) -> Result<String, AttemptStop<RetryCode>> {
        Err(RetryCode::Transient {
            detail: "fail".to_owned(),
        }
        .into())
    }
}

pub struct RetryErrorCode;
#[perennial::task]
impl Task for RetryErrorCode {
    const NAME: &'static str = "e2e_retry_error_code";
    type Input = ();
    type Output = String;
    type Error = RetryCode;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, Duration::from_secs(30))
            .queue(DEFAULT_QUEUE)
            .cancel_grace(Duration::from_secs(2))
            .retry(Retry::fixed(2, Duration::from_secs(1)).on(RetryCode::RETRYABLE_ERROR))
            .retention(Retention::days(7))
    }
    async fn run(_attempt: Attempt, _input: ()) -> Result<String, AttemptStop<RetryCode>> {
        Err(RetryCode::RetryableError {
            detail: "Retryable error".to_owned(),
        }
        .into())
    }
}

pub struct RetryOtherCode;
#[perennial::task]
impl Task for RetryOtherCode {
    const NAME: &'static str = "e2e_retry_other_code";
    type Input = ();
    type Output = String;
    type Error = RetryCode;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, Duration::from_secs(30))
            .queue(DEFAULT_QUEUE)
            .cancel_grace(Duration::from_secs(2))
            .retry(Retry::fixed(3, Duration::from_secs(1)).on(RetryCode::TRANSIENT))
            .retention(Retention::days(7))
    }
    async fn run(_attempt: Attempt, _input: ()) -> Result<String, AttemptStop<RetryCode>> {
        Err(RetryCode::RetryableError {
            detail: "not in retry_for".to_owned(),
        }
        .into())
    }
}

pub struct RetryLongInterval;
#[perennial::task]
impl Task for RetryLongInterval {
    const NAME: &'static str = "e2e_retry_long_interval";
    type Input = ();
    type Output = String;
    type Error = RetryCode;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, Duration::from_secs(30))
            .queue(DEFAULT_QUEUE)
            .cancel_grace(Duration::from_secs(2))
            .retry(Retry::fixed(4, Duration::from_secs(60)).on(RetryCode::TRANSIENT))
            .retention(Retention::days(7))
    }
    async fn run(_attempt: Attempt, _input: ()) -> Result<String, AttemptStop<RetryCode>> {
        Err(RetryCode::Transient {
            detail: "always fails".to_owned(),
        }
        .into())
    }
}
