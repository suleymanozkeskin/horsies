//! The facts that only the host can read and that the static rules of the core
//! need: what a task declares about its retry and its timeout, what the body
//! of a durable function calls, and the wake-up time limit of the config.
//!
//! Each client reads these facts from its own definitions and bodies. The core
//! never reads host code to find them.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use crate::broker::registries::WaitTarget;
use crate::catalog::BuiltInCode;

/// The most retry codes that one task names, and the most calls of one kind
/// that one durable body makes. It is the bound of the lists of a workflow
/// version (`WORKFLOW_DEFINITION_LIST_MAXIMUM`), from which the calls of a
/// body are derived.
pub const CHECK_INPUT_LIST_MAXIMUM: usize = 1_000;

/// The deepest nesting that a client follows when it walks the builders of
/// graphs that start child graphs (`CHILD_NESTING_CANNOT_END`). It equals the
/// nesting depth that a run can reach (`CHILD_DEPTH_LIMIT_REACHED`).
pub const CHILD_NESTING_WALK_DEPTH_MAXIMUM: u32 = 32;

/// The most bytes of source that the scan of one body reads. A client that
/// finds a longer source reports `BODY_SCAN_BOUND_REACHED` and does not scan
/// it. The bound limits the memory and the time of one scan.
pub const BODY_SCAN_SOURCE_MAXIMUM_BYTES: usize = 1_048_576;

/// The deepest nesting that the scan of one body follows. A client that
/// finds a deeper body reports `BODY_SCAN_BOUND_REACHED`. The bound limits
/// the depth of the walk over the syntax tree of the body.
pub const BODY_SCAN_DEPTH_MAXIMUM: u32 = 256;

/// One code that the retry policy of a task names. The client knows which of
/// the two it is, so the core does not guess it from the text.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum RetryCodeDeclaration {
    /// A built-in code.
    BuiltIn(BuiltInCode),
    /// An error code that the task declares.
    Declared(String),
}

/// What the retry policy of a task is.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RetryDeclaration {
    /// The first failed attempt ends the run.
    NoRetry,
    /// These failures start a new attempt, up to `max_attempts` attempts.
    RetryOn {
        codes: Vec<RetryCodeDeclaration>,
        /// The attempts as the client declares them (the first attempt and
        /// its retries), never coerced: the check refuses a count outside
        /// 2 to 32,767 (`VALUE_OUT_OF_BOUND`).
        max_attempts: i64,
    },
}

/// The facts of one task that the rules about retry, timeout and inline steps
/// read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskCheckDeclaration {
    pub task_name: String,
    pub timeout: Duration,
    /// The error codes that this task declares.
    pub declared_error_codes: Vec<String>,
    pub retry: RetryDeclaration,
}

/// The form of the body of a durable function.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BodyKind {
    Async,
    Blocking,
}

/// What the scan of the body of one durable function version found. Each list
/// holds each target once.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DurableBodyScan {
    pub workflow_name: String,
    pub version: i16,
    pub body_kind: BodyKind,
    /// The tasks and workflows that the body runs or starts as steps.
    pub step_calls: Vec<WaitTarget>,
    /// The runs that the body only observes.
    pub observed_calls: Vec<WaitTarget>,
    /// The runs that the body sends or starts without waiting.
    pub sent_calls: Vec<WaitTarget>,
    /// The tasks that the body runs as inline steps.
    pub inline_step_tasks: Vec<String>,
}

/// The wake-up time limit that rules compare with.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WakeUpTimeLimit {
    /// The config has a worker, with this wake-up time limit.
    OfWorker(Duration),
    /// The config has no worker: no time limit to compare with.
    NoWorker,
}
