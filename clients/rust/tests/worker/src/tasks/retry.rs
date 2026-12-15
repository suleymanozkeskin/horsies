//! Retry task definitions for the Rust E2E worker suite (v0.9.0).

use std::time::Duration;

use horsies::{
    Attempt, Execution, HorsiesError, OnStopRequest, Retention, Retry, Task, TaskDefinitionSpec,
};
use serde::{Deserialize, Serialize};

use crate::instance::DEFAULT_QUEUE;
use crate::markers;
use crate::tasks::basic::TokenInput;

#[derive(Debug, Clone, PartialEq, Eq, HorsiesError, Serialize, Deserialize)]
pub enum RetryCode {
    #[horsies(code = "TRANSIENT")]
    Transient { detail: String },
    #[horsies(code = "RETRYABLE_ERROR")]
    RetryableError { detail: String },
    #[horsies(code = "MARKER_FAILED")]
    MarkerFailed { detail: String },
}

fn isolated_exec() -> Execution<horsies::AnyBody> {
    Execution::isolated(
        DEFAULT_QUEUE,
        Duration::from_secs(2),
        OnStopRequest::KillAfterGrace,
    )
}

pub struct RetryExhausted;
impl Task for RetryExhausted {
    const NAME: &'static str = "e2e_retry_exhausted";
    type Input = ();
    type Output = String;
    type Error = RetryCode;
    fn spec() -> TaskDefinitionSpec<Self> {
        TaskDefinitionSpec::new(
            isolated_exec(),
            Duration::from_secs(30),
            Retry::fixed(4, Duration::from_secs(1)).on_error(RetryCode::TRANSIENT),
            Retention::days(7),
        )
    }
    async fn run(_attempt: Attempt, _input: ()) -> Result<String, RetryCode> {
        Err(RetryCode::Transient {
            detail: "always fails".to_owned(),
        })
    }
}

pub struct RetrySuccess;
impl Task for RetrySuccess {
    const NAME: &'static str = "e2e_retry_success";
    type Input = TokenInput;
    type Output = String;
    type Error = RetryCode;
    fn spec() -> TaskDefinitionSpec<Self> {
        TaskDefinitionSpec::new(
            isolated_exec(),
            Duration::from_secs(30),
            Retry::fixed(4, Duration::from_secs(1)).on_error(RetryCode::TRANSIENT),
            Retention::days(7),
        )
    }
    async fn run(_attempt: Attempt, input: TokenInput) -> Result<String, RetryCode> {
        let attempt = markers::next_attempt(&input.token).map_err(|e| RetryCode::MarkerFailed {
            detail: e.to_string(),
        })?;
        if attempt < 3 {
            Err(RetryCode::Transient {
                detail: format!("attempt {attempt}"),
            })
        } else {
            Ok(format!("succeeded_on_attempt_{attempt}"))
        }
    }
}

pub struct Exponential;
impl Task for Exponential {
    const NAME: &'static str = "e2e_exponential";
    type Input = ();
    type Output = String;
    type Error = RetryCode;
    fn spec() -> TaskDefinitionSpec<Self> {
        TaskDefinitionSpec::new(
            isolated_exec(),
            Duration::from_secs(30),
            Retry::exponential(4, Duration::from_secs(1), Duration::from_secs(10), 0)
                .on_error(RetryCode::TRANSIENT),
            Retention::days(7),
        )
    }
    async fn run(_attempt: Attempt, _input: ()) -> Result<String, RetryCode> {
        Err(RetryCode::Transient {
            detail: "fail".to_owned(),
        })
    }
}

pub struct RetryErrorCode;
impl Task for RetryErrorCode {
    const NAME: &'static str = "e2e_retry_error_code";
    type Input = ();
    type Output = String;
    type Error = RetryCode;
    fn spec() -> TaskDefinitionSpec<Self> {
        TaskDefinitionSpec::new(
            isolated_exec(),
            Duration::from_secs(30),
            Retry::fixed(2, Duration::from_secs(1)).on_error(RetryCode::RETRYABLE_ERROR),
            Retention::days(7),
        )
    }
    async fn run(_attempt: Attempt, _input: ()) -> Result<String, RetryCode> {
        Err(RetryCode::RetryableError {
            detail: "Retryable error".to_owned(),
        })
    }
}

pub struct RetryOtherCode;
impl Task for RetryOtherCode {
    const NAME: &'static str = "e2e_retry_other_code";
    type Input = ();
    type Output = String;
    type Error = RetryCode;
    fn spec() -> TaskDefinitionSpec<Self> {
        TaskDefinitionSpec::new(
            isolated_exec(),
            Duration::from_secs(30),
            Retry::fixed(3, Duration::from_secs(1)).on_error(RetryCode::TRANSIENT),
            Retention::days(7),
        )
    }
    async fn run(_attempt: Attempt, _input: ()) -> Result<String, RetryCode> {
        Err(RetryCode::RetryableError {
            detail: "not in retry_for".to_owned(),
        })
    }
}

pub struct RetryLongInterval;
impl Task for RetryLongInterval {
    const NAME: &'static str = "e2e_retry_long_interval";
    type Input = ();
    type Output = String;
    type Error = RetryCode;
    fn spec() -> TaskDefinitionSpec<Self> {
        TaskDefinitionSpec::new(
            isolated_exec(),
            Duration::from_secs(30),
            Retry::fixed(4, Duration::from_secs(60)).on_error(RetryCode::TRANSIENT),
            Retention::days(7),
        )
    }
    async fn run(_attempt: Attempt, _input: ()) -> Result<String, RetryCode> {
        Err(RetryCode::Transient {
            detail: "always fails".to_owned(),
        })
    }
}
