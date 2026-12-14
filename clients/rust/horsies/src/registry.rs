//! What `Definitions` holds: the declarations of the app as plain data, with the typed adapters (bodies, key
//! functions) behind erased handles. `compile` turns it into the core's definitions and code.

use std::any::Any;
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use horsies_core::host::RegisteredTask;

use crate::definitions::{ExecutionKind, OnStopRequest, Queue, Retention, WhenFull};
use crate::runs::BuiltInCode;

/// A time bound as the call gave it: a length after now (or after the due time) or an instant.
#[derive(Debug, Clone, Copy)]
pub(crate) enum Bound {
    After(Duration),
    At(DateTime<Utc>),
}

/// The key of a keyed run limit, computed from the typed input of a call.
#[derive(Clone, Copy)]
pub(crate) enum KeyFn {
    Text(&'static (dyn Fn(&dyn Any) -> Option<String> + Send + Sync)),
    Int(&'static (dyn Fn(&dyn Any) -> Option<i64> + Send + Sync)),
}

/// What a run limit counts.
#[derive(Clone, Copy)]
pub(crate) enum ScopeData {
    WholeLimit,
    InputField { field: &'static str, key: KeyFn },
    CreatingRun,
}

/// A run limit of a definition.
#[derive(Clone, Copy)]
pub(crate) struct RunLimitData {
    pub(crate) name: &'static str,
    pub(crate) initial_max_open: u32,
    pub(crate) when_full: WhenFull,
    pub(crate) place_reuse_delay: Option<Duration>,
    pub(crate) scope: ScopeData,
}

impl std::fmt::Debug for RunLimitData {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RunLimitData").field("name", &self.name).finish()
    }
}

/// The retry rule of a task.
#[derive(Debug, Clone)]
pub(crate) enum RetryPolicy {
    NoRetry,
    Fixed { max_attempts: u32, delay: Duration },
    Exponential { max_attempts: u32, base: Duration, max_delay: Duration, jitter_pct: u32 },
}

/// The retry rule and the failures that it retries.
#[derive(Debug, Clone)]
pub(crate) struct RetryData {
    pub(crate) policy: RetryPolicy,
    pub(crate) on_errors: Vec<&'static str>,
    pub(crate) on_built_in: Vec<BuiltInCode>,
}

impl RetryData {
    /// Attempts a run of the task may make, the first one included.
    pub(crate) fn max_attempts(&self) -> u32 {
        match &self.policy {
            RetryPolicy::NoRetry => 1,
            RetryPolicy::Fixed { max_attempts, .. } | RetryPolicy::Exponential { max_attempts, .. } => *max_attempts,
        }
    }
}

/// Where and how a definition runs.
#[derive(Debug, Clone, Copy)]
pub(crate) struct ExecutionData {
    pub(crate) queue: Queue,
    pub(crate) kind: ExecutionKind,
    pub(crate) cancel_grace: Duration,
    pub(crate) on_stop_request: OnStopRequest,
}

/// The spec of a queued task.
#[derive(Debug, Clone)]
pub(crate) struct TaskSpecData {
    pub(crate) execution: ExecutionData,
    pub(crate) timeout: Duration,
    pub(crate) retry: RetryData,
    pub(crate) retention: Retention,
    pub(crate) published: Vec<&'static str>,
    pub(crate) run_limit: Option<RunLimitData>,
}

/// The spec of a database step task.
#[derive(Debug, Clone)]
pub(crate) struct DatabaseStepSpecData {
    pub(crate) timeout: Duration,
    pub(crate) retry: Option<RetryData>,
}

/// A queued task of the app.
pub(crate) struct TaskEntry {
    pub(crate) name: &'static str,
    pub(crate) blocking: bool,
    pub(crate) spec: TaskSpecData,
    pub(crate) error_codes: &'static [&'static str],
    /// The registered body, made once for each registry that is built from this entry.
    pub(crate) body: Arc<dyn Fn() -> RegisteredTask + Send + Sync>,
}

/// The definitions of the app, by kind.
pub(crate) struct Registry {
    pub(crate) tasks: Vec<TaskEntry>,
}

/// The options that a task call sets.
#[derive(Debug, Clone, Default)]
pub(crate) struct TaskCallOptions {
    pub(crate) deadline: Option<crate::definitions::Deadline>,
    pub(crate) delay: Option<Bound>,
    pub(crate) priority: Option<u8>,
    pub(crate) queue: Option<Queue>,
    pub(crate) retention: Option<Retention>,
}

/// The distinct retention periods of the definitions, in whole days.
pub(crate) struct RetentionPeriods(Vec<u32>);

impl RetentionPeriods {
    pub(crate) fn days(&self) -> &[u32] {
        &self.0
    }
}

impl Registry {
    pub(crate) fn new() -> Registry {
        Registry { tasks: Vec::new() }
    }

    /// The queues of the definitions, once each, in the order of their first use.
    pub(crate) fn queues(&self) -> Vec<Queue> {
        let mut queues: Vec<Queue> = Vec::new();
        for entry in &self.tasks {
            let queue = entry.spec.execution.queue;
            if !queues.iter().any(|seen| seen.name() == queue.name()) {
                queues.push(queue);
            }
        }
        queues
    }

    pub(crate) fn retention_periods(&self) -> RetentionPeriods {
        let mut days: Vec<u32> = self.tasks.iter().filter_map(|entry| entry.spec.retention.period_days()).collect();
        days.sort_unstable();
        days.dedup();
        RetentionPeriods(days)
    }

    pub(crate) fn task(&self, name: &str) -> Option<&TaskEntry> {
        self.tasks.iter().find(|entry| entry.name == name)
    }
}
