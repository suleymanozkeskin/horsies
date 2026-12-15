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
pub enum Bound {
    After(Duration),
    At(DateTime<Utc>),
}

/// The key of a keyed run limit, computed from the typed input of a call.
#[derive(Clone)]
pub(crate) enum KeyFn {
    Text(Arc<dyn Fn(&dyn Any) -> Option<String> + Send + Sync>),
    Int(Arc<dyn Fn(&dyn Any) -> Option<i64> + Send + Sync>),
}

/// What a run limit counts.
#[derive(Clone)]
pub(crate) enum ScopeData {
    WholeLimit,
    InputField { field: &'static str, key: KeyFn },
    CreatingRun,
}

/// A run limit of a definition.
#[derive(Clone)]
pub struct RunLimitData {
    pub(crate) name: &'static str,
    pub(crate) initial_max_open: u32,
    pub(crate) when_full: WhenFull,
    pub(crate) place_reuse_delay: Option<Duration>,
    pub(crate) scope: ScopeData,
}

impl std::fmt::Debug for RunLimitData {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RunLimitData")
            .field("name", &self.name)
            .finish()
    }
}

/// The retry rule of a task.
#[derive(Debug, Clone)]
pub(crate) enum RetryPolicy {
    NoRetry,
    Fixed {
        max_attempts: u32,
        delay: Duration,
    },
    Exponential {
        max_attempts: u32,
        base: Duration,
        max_delay: Duration,
        jitter_pct: u32,
    },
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
            RetryPolicy::Fixed { max_attempts, .. }
            | RetryPolicy::Exponential { max_attempts, .. } => *max_attempts,
        }
    }
}

/// Where and how a definition runs.
#[derive(Debug, Clone, Copy)]
pub(crate) struct ExecutionData {
    pub(crate) queue: Queue,
    pub(crate) kind: ExecutionKind,
    pub(crate) cancel_grace: Option<Duration>,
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
        let mut days: Vec<u32> = self
            .tasks
            .iter()
            .filter_map(|entry| entry.spec.retention.period_days())
            .collect();
        days.sort_unstable();
        days.dedup();
        RetentionPeriods(days)
    }

    pub(crate) fn task(&self, name: &str) -> Option<&TaskEntry> {
        self.tasks.iter().find(|entry| entry.name == name)
    }
}

/// The list that a `RunFilter` names.
#[derive(Debug, Clone)]
pub(crate) enum ListKind {
    TaskRuns,
    NotCompletedTaskRuns,
    LiveTaskRuns,
    WorkflowRuns,
    NotCompletedWorkflowRuns,
    Quarantined,
    ChildrenOf(crate::runs::WorkflowRunId),
    StepsOf(crate::runs::WorkflowRunId),
    RerunsOf(crate::results::RunId),
}

/// The options that a workflow call sets.
#[derive(Debug, Clone, Default)]
pub(crate) struct WorkflowCallOptions {
    pub(crate) deadline: Option<Duration>,
    pub(crate) delay: Option<Bound>,
    pub(crate) priority: Option<u8>,
    pub(crate) retention: Option<Retention>,
}

/// What a schedule fires, as a schedule target call gives it.
pub struct ScheduleTargetData {
    pub(crate) kind: ScheduleTargetKind,
    pub(crate) name: &'static str,
    pub(crate) workflow_version: Option<u16>,
    /// The input as the JSON the core stores, or the reason it does not encode.
    pub(crate) input: Result<Vec<u8>, String>,
}

#[derive(Debug, Clone, Copy)]
pub(crate) enum ScheduleTargetKind {
    Task,
    Workflow,
}

/// A schedule pattern as the core reads it: its document, or the reason that its values make no pattern.
#[derive(Debug, Clone)]
pub(crate) enum PatternData {
    /// A JSON document of the core's pattern, or a five-field cron text.
    Document(String),
    /// A pattern whose values the constructor could not place (an hour above 23, an empty list of days).
    Invalid(String),
}

fn time_of_day(hour: u8, minute: u8) -> Result<chrono::NaiveTime, String> {
    chrono::NaiveTime::from_hms_opt(u32::from(hour), u32::from(minute), 0)
        .ok_or_else(|| format!("the time of day {hour}:{minute} does not exist"))
}

impl PatternData {
    fn document(
        pattern: Result<horsies_core::definitions::SchedulePattern, String>,
    ) -> PatternData {
        match pattern
            .and_then(|pattern| serde_json::to_string(&pattern).map_err(|cause| cause.to_string()))
        {
            Ok(text) => PatternData::Document(text),
            Err(reason) => PatternData::Invalid(reason),
        }
    }

    pub(crate) fn daily(hour: u8, minute: u8) -> PatternData {
        PatternData::document(time_of_day(hour, minute).map(|time| {
            horsies_core::definitions::SchedulePattern::Daily(
                horsies_core::definitions::DailySchedule { time },
            )
        }))
    }

    pub(crate) fn interval(every: Duration) -> PatternData {
        PatternData::document(Ok(horsies_core::definitions::SchedulePattern::Interval(
            horsies_core::definitions::IntervalSchedule { every },
        )))
    }

    pub(crate) fn hourly(minute: u8, second: u8) -> PatternData {
        PatternData::document(Ok(horsies_core::definitions::SchedulePattern::Hourly(
            horsies_core::definitions::HourlySchedule {
                minute: u32::from(minute),
                second: u32::from(second),
            },
        )))
    }

    pub(crate) fn weekly(
        days: &[crate::definitions::Weekday],
        hour: u8,
        minute: u8,
    ) -> PatternData {
        use crate::definitions::Weekday as V9;
        use horsies_core::definitions::Weekday as Core;
        let weekdays = days
            .iter()
            .map(|day| match day {
                V9::Monday => Core::Monday,
                V9::Tuesday => Core::Tuesday,
                V9::Wednesday => Core::Wednesday,
                V9::Thursday => Core::Thursday,
                V9::Friday => Core::Friday,
                V9::Saturday => Core::Saturday,
                V9::Sunday => Core::Sunday,
            })
            .collect();
        PatternData::document(time_of_day(hour, minute).map(|time| {
            horsies_core::definitions::SchedulePattern::Weekly(
                horsies_core::definitions::WeeklySchedule { weekdays, time },
            )
        }))
    }

    pub(crate) fn monthly(day: u8, hour: u8, minute: u8) -> PatternData {
        PatternData::document(time_of_day(hour, minute).map(|time| {
            horsies_core::definitions::SchedulePattern::Monthly(
                horsies_core::definitions::MonthlySchedule {
                    day_of_month: u32::from(day),
                    time,
                },
            )
        }))
    }
}
