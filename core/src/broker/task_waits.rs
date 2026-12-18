//! 0.9.0 caller waits for task run completion over the shared process-wide
//! [`ProcessListener`].
//!
//! Operating invariants (`wait_task_run_published` also subscribes to `run_change`, which
//! every publish owes):
//! - Accepts any positive timeout duration (`> Duration::ZERO`) or unlimited
//!   wait (`None` / [`crate::WaitLimit::NoLimit`]) via [`WaitLimit::parse`].
//! - Subscribes to `TASK_DONE_CHANNEL` (`"task_done"`) filtered to the target
//!   `task_run_id` payload on the shared [`ProcessListener`] (one deduplicated
//!   `LISTEN` per process) and falls back cleanly to bounded internal repoll
//!   slices when no listener session URL is configured or the listener stops.
//! - Holds **zero pooled database connections** across awaits: pooled
//!   connections are checked out only for momentary point probes via
//!   [`crate::broker::history_reads::read_task_run_end`] and returned
//!   immediately before sleeping or awaiting a listener wake.

use std::time::Duration;

use tokio::time::Instant;
use uuid::Uuid;

use crate::broker::core_rows::StatementLog;
use crate::broker::history_reads::{
    read_task_run_end, read_task_run_end_checked, read_task_run_output_chunks,
    read_task_run_published_value, CheckedEndRead, ExpectedTaskName, TaskReadError,
};
use crate::broker::output_chunks::{OutputChunkRow, ReadOutputChunksRequest};
use crate::broker::process_listener::{
    fixed_channel, ProcessListener, RUN_CHANGE_CHANNEL, TASK_DONE_CHANNEL,
};
use crate::broker::published_values::TaskPublishedValue;
use crate::broker::wait_limit::WaitLimit;
use crate::catalog::TaskRunStateCode;
use crate::core::history::reads::{
    TaskAbsenceReason, TaskEndRead, TaskOutputRead, TaskPublishedValueRead, TaskReadOutcome,
    TaskRunEndRecord,
};
use crate::core::value_codec::{CodecRoot, ValueCodec};
use crate::db::{CorePool, PayloadFilter, WakeEvent, WakeSubscription};

/// Default bounded internal repoll slice while awaiting a listener wake.
pub const DEFAULT_TASK_WAIT_REPOLL_SLICE: Duration = Duration::from_secs(1);

/// Minimum internal repoll slice to prevent busy-spinning.
pub const MIN_TASK_WAIT_REPOLL_SLICE: Duration = Duration::from_millis(10);

/// Options governing [`wait_task_run_end`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskWaitOptions {
    /// Maximum wait duration (`None` = no timeout; `Some(Duration::ZERO)` is
    /// refused before any database probe).
    pub timeout: Option<Duration>,
    /// Optional known `retention_class_id` for O(1) single-leaf point probes.
    pub known_retention_class_id: Option<i16>,
    /// Optional explicit [`ValueCodec`] root override.
    pub codec_root_override: Option<CodecRoot>,
    /// Bounded internal repoll interval used alongside `ProcessListener` wakes
    /// (and as the sole cadence when no listener is available).
    pub repoll_slice: Duration,
    /// When `true`, keeps waiting if the run is currently classified as
    /// [`TaskAbsenceReason::RunNotFoundMayStillCommit`]; when `false` (default),
    /// returns [`TaskWaitOutcome::Absent`] immediately.
    pub wait_while_may_still_commit: bool,
    /// The name of the task that the run must be a run of; `None` accepts any
    /// task. A run of another task ends the wait at its first read.
    pub expected_task_name: Option<String>,
}

impl Default for TaskWaitOptions {
    fn default() -> Self {
        Self {
            timeout: None,
            known_retention_class_id: None,
            codec_root_override: None,
            repoll_slice: DEFAULT_TASK_WAIT_REPOLL_SLICE,
            wait_while_may_still_commit: false,
            expected_task_name: None,
        }
    }
}

impl TaskWaitOptions {
    pub fn with_timeout(mut self, timeout: Option<Duration>) -> Self {
        self.timeout = timeout;
        self
    }

    pub fn with_retention_class(mut self, retention_class_id: i16) -> Self {
        self.known_retention_class_id = Some(retention_class_id);
        self
    }

    pub fn with_repoll_slice(mut self, slice: Duration) -> Self {
        self.repoll_slice = slice;
        self
    }

    pub fn with_codec_root(mut self, codec_root: CodecRoot) -> Self {
        self.codec_root_override = Some(codec_root);
        self
    }

    pub fn with_expected_task_name(mut self, name: impl Into<String>) -> Self {
        self.expected_task_name = Some(name.into());
        self
    }

    pub fn with_wait_while_may_still_commit(mut self, wait: bool) -> Self {
        self.wait_while_may_still_commit = wait;
        self
    }

    fn effective_repoll_slice(&self) -> Duration {
        self.repoll_slice.max(MIN_TASK_WAIT_REPOLL_SLICE)
    }
}

/// Terminal or bounded-timeout outcome of [`wait_task_run_end`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TaskWaitOutcome {
    /// Task run reached a committed terminal end (`Completed`, `Failed`,
    /// `Cancelled`, or `DeadlinePassed`).
    Ended(Box<TaskRunEndRecord>),
    /// Wait limit expired before the task run reached a terminal end.
    TimedOut {
        task_run_id: Uuid,
        last_state: TaskRunStateCode,
    },
    /// Task run was absent (`RunNotFound`, `RunDroppedByRetention`, or
    /// `RunNotFoundMayStillCommit`).
    Absent {
        task_run_id: Uuid,
        reason: TaskAbsenceReason,
    },
    /// The run is a run of another task than the wait expected.
    OfAnotherDefinition {
        task_run_id: Uuid,
        found_name: String,
    },
}

/// Failure returned by [`wait_task_run_end`].
#[derive(Debug, thiserror::Error)]
pub enum TaskWaitError {
    #[error(transparent)]
    Read(#[from] TaskReadError),
}

/// What one read of the end of a run decided for a wait.
enum EndProbe {
    /// The wait is over with this outcome.
    Finished(TaskWaitOutcome),
    /// The run is open.
    Open {
        retention_class_id: i16,
        state: TaskRunStateCode,
    },
    /// The run is absent and may still commit, and the wait goes on.
    MayStillCommit,
}

/// One read of the end of `task_run_id`, as the options of the wait ask.
async fn probe_end(
    pool: &CorePool,
    log: StatementLog,
    task_run_id: Uuid,
    known_class: Option<i16>,
    options: &TaskWaitOptions,
    codec: Option<&dyn ValueCodec>,
) -> Result<EndProbe, TaskWaitError> {
    let expected = match options.expected_task_name.as_deref() {
        Some(name) => ExpectedTaskName::Named(name),
        None => ExpectedTaskName::Any,
    };
    let read = read_task_run_end_checked(
        pool,
        log,
        task_run_id,
        known_class,
        codec,
        options.codec_root_override,
        expected,
    )
    .await?;
    Ok(match read {
        TaskReadOutcome::Found(CheckedEndRead::Read(TaskEndRead::Ended(end))) => {
            EndProbe::Finished(TaskWaitOutcome::Ended(end))
        }
        TaskReadOutcome::Found(CheckedEndRead::Read(TaskEndRead::Pending {
            retention_class_id,
            state,
        })) => EndProbe::Open {
            retention_class_id,
            state: state.state_code,
        },
        TaskReadOutcome::Found(CheckedEndRead::OfAnotherDefinition { found_name }) => {
            EndProbe::Finished(TaskWaitOutcome::OfAnotherDefinition {
                task_run_id,
                found_name,
            })
        }
        TaskReadOutcome::Absent {
            task_run_id,
            reason,
        } => match reason == TaskAbsenceReason::RunNotFoundMayStillCommit
            && options.wait_while_may_still_commit
        {
            true => EndProbe::MayStillCommit,
            false => EndProbe::Finished(TaskWaitOutcome::Absent {
                task_run_id,
                reason,
            }),
        },
    })
}

/// What a wait knows of its run between two reads.
struct OpenRun {
    known_class: Option<i16>,
    last_state: TaskRunStateCode,
}

impl OpenRun {
    fn after(&mut self, probe: EndProbe) -> Option<TaskWaitOutcome> {
        match probe {
            EndProbe::Finished(outcome) => return Some(outcome),
            EndProbe::Open {
                retention_class_id,
                state,
            } => {
                self.known_class = Some(retention_class_id);
                self.last_state = state;
            }
            EndProbe::MayStillCommit => {}
        }
        None
    }
}

/// Waits for `task_run_id` to reach a terminal end using the shared
/// [`ProcessListener`] (`task_done` channel) and bounded internal repoll slices
/// without holding any pooled database connection across awaits.
///
/// A run of another definition than `options.expected_task_name` ends the wait
/// with [`TaskWaitOutcome::OfAnotherDefinition`] at the first read.
pub async fn wait_task_run_end(
    pool: &CorePool,
    listener: Option<&ProcessListener>,
    log: StatementLog,
    task_run_id: Uuid,
    options: &TaskWaitOptions,
    codec: Option<&dyn ValueCodec>,
) -> Result<TaskWaitOutcome, TaskWaitError> {
    let checked_limit = WaitLimit::parse(options.timeout);
    let start = Instant::now();
    let deadline = checked_limit.deadline_from(start);
    let mut run = OpenRun {
        known_class: options.known_retention_class_id,
        last_state: TaskRunStateCode::Waiting,
    };
    let timed_out = |run: &OpenRun| TaskWaitOutcome::TimedOut {
        task_run_id,
        last_state: run.last_state,
    };

    // 1. Initial momentary point probe (checks out and drops pooled conn).
    let first = probe_end(pool, log, task_run_id, run.known_class, options, codec).await?;
    if let Some(outcome) = run.after(first) {
        return Ok(outcome);
    }
    if deadline.is_some_and(|dl| Instant::now() >= dl) {
        return Ok(timed_out(&run));
    }

    // 2. Subscribe on shared ProcessListener (bounded by remaining wait deadline).
    let mut wake_sub =
        match subscribe_within(listener, TASK_DONE_CHANNEL, task_run_id, deadline).await {
            SubscribeWithin::Subscribed(sub) => sub,
            SubscribeWithin::LimitPassed => return Ok(timed_out(&run)),
        };

    // 3. Re-probe once immediately after LISTEN is established to close the
    //    probe-then-subscribe race window (still zero held pooled connection).
    if wake_sub.is_some() {
        let again = probe_end(pool, log, task_run_id, run.known_class, options, codec).await?;
        if let Some(outcome) = run.after(again) {
            return Ok(outcome);
        }
    }

    // 4. Bounded internal slice wait loop: zero pooled DB connection held across .await.
    let slice = options.effective_repoll_slice();
    loop {
        let wait_for = match deadline {
            Some(dl) => {
                let now = Instant::now();
                if now >= dl {
                    return Ok(timed_out(&run));
                }
                dl.saturating_duration_since(now).min(slice)
            }
            None => slice,
        };
        wake_sub = wait_one_slice(wake_sub, wait_for).await;
        let probe = probe_end(pool, log, task_run_id, run.known_class, options, codec).await?;
        if let Some(outcome) = run.after(probe) {
            return Ok(outcome);
        }
        if deadline.is_some_and(|dl| Instant::now() >= dl) {
            return Ok(timed_out(&run));
        }
    }
}

/// Waits one slice, or less when a wake of the subscription comes first.
/// A stopped subscription is dropped: the wait goes on by slices.
async fn wait_one_slice(
    subscription: Option<WakeSubscription>,
    wait_for: Duration,
) -> Option<WakeSubscription> {
    let Some(sub) = subscription else {
        tokio::time::sleep(wait_for).await;
        return None;
    };
    tokio::select! {
        event = sub.recv() => match event {
            WakeEvent::Notified | WakeEvent::Gap => Some(sub),
            WakeEvent::Stopped => None,
        },
        () = tokio::time::sleep(wait_for) => Some(sub),
    }
}

/// Outcome of [`wait_task_run_published`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TaskPublishedWaitOutcome {
    /// A published value strictly newer than `after_publish_count` was read.
    Published(TaskPublishedValue),
    /// No newer value came: the wait limit expired before a newer published value or run end
    /// appeared, or the task run ended without publishing a value newer than
    /// `after_publish_count` (`last_state` is then [`TaskRunStateCode::Ended`]).
    TimedOut {
        task_run_id: Uuid,
        last_state: TaskRunStateCode,
    },
    /// Task run was absent (`RunNotFound`, `RunDroppedByRetention`, or
    /// `RunNotFoundMayStillCommit`).
    Absent {
        task_run_id: Uuid,
        reason: TaskAbsenceReason,
    },
}

/// Outcome of [`wait_task_run_output`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TaskOutputWaitOutcome {
    /// One or more ordered output chunks (or an explicit end marker) arrived
    /// after `after_seq`, or the attempt ended with no more chunks.
    Chunks {
        chunks: Vec<OutputChunkRow>,
        has_more: bool,
        attempt_ended: bool,
    },
    /// The task run reached a terminal end with no additional chunks after
    /// `after_seq`.
    Ended(Box<TaskRunEndRecord>),
    /// Wait limit expired before any chunk or end arrived.
    TimedOut {
        task_run_id: Uuid,
        last_state: TaskRunStateCode,
    },
    /// Task run was absent (`RunNotFound`, `RunDroppedByRetention`, or
    /// `RunNotFoundMayStillCommit`).
    Absent {
        task_run_id: Uuid,
        reason: TaskAbsenceReason,
    },
}

/// What a subscription within a wait's limit gave.
enum SubscribeWithin {
    /// The subscription, or `None` when no listener was given or it refused (the wait repolls).
    Subscribed(Option<WakeSubscription>),
    /// The limit passed during the subscription.
    LimitPassed,
}

/// Subscribes to `channel` filtered to one run id, within the wait's deadline.
async fn subscribe_within(
    listener: Option<&ProcessListener>,
    channel_name: &str,
    run_id: Uuid,
    deadline: Option<Instant>,
) -> SubscribeWithin {
    let Some(proc_listener) = listener else {
        return SubscribeWithin::Subscribed(None);
    };
    let channel = fixed_channel(channel_name);
    let filter = PayloadFilter::Payload(run_id.to_string());
    let subscribe = proc_listener.subscribe_wake(channel, filter);
    let subscribed = match deadline {
        None => subscribe.await,
        Some(at) => match tokio::time::timeout_at(at, subscribe).await {
            Ok(subscribed) => subscribed,
            Err(_elapsed) => return SubscribeWithin::LimitPassed,
        },
    };
    SubscribeWithin::Subscribed(subscribed.ok())
}

/// Waits for an event of either subscription or the end of the slice. A stopped
/// subscription is dropped: the wait repolls at each slice.
async fn wait_for_task_wake(
    done_sub: &mut Option<WakeSubscription>,
    change_sub: &mut Option<WakeSubscription>,
    wait_for: Duration,
) {
    tokio::select! {
        event = recv_or_pending(done_sub.as_mut()) => {
            if event == WakeEvent::Stopped {
                *done_sub = None;
            }
        }
        event = recv_or_pending(change_sub.as_mut()) => {
            if event == WakeEvent::Stopped {
                *change_sub = None;
            }
        }
        () = tokio::time::sleep(wait_for) => {}
    }
}

/// The next event of a subscription; never ready when there is none.
async fn recv_or_pending(sub: Option<&mut WakeSubscription>) -> WakeEvent {
    match sub {
        Some(active) => active.recv().await,
        None => std::future::pending().await,
    }
}

#[allow(clippy::too_many_arguments)]
async fn probe_published_once(
    pool: &CorePool,
    log: StatementLog,
    task_run_id: Uuid,
    retention_class_id: i16,
    value_name_id: i32,
    after_publish_count: i32,
    options: &TaskWaitOptions,
    codec: Option<&dyn ValueCodec>,
    last_state: &mut TaskRunStateCode,
) -> Result<Option<TaskPublishedWaitOutcome>, TaskWaitError> {
    match read_task_run_published_value(
        pool,
        log,
        task_run_id,
        retention_class_id,
        value_name_id,
        codec,
        options.codec_root_override,
    )
    .await?
    {
        TaskReadOutcome::Found(TaskPublishedValueRead::Found(val))
            if val.publish_count > after_publish_count =>
        {
            return Ok(Some(TaskPublishedWaitOutcome::Published(val)));
        }
        TaskReadOutcome::Absent {
            task_run_id,
            reason,
        } => {
            if !(reason == TaskAbsenceReason::RunNotFoundMayStillCommit
                && options.wait_while_may_still_commit)
            {
                return Ok(Some(TaskPublishedWaitOutcome::Absent {
                    task_run_id,
                    reason,
                }));
            }
            return Ok(None);
        }
        TaskReadOutcome::Found(_) => {}
    }

    match read_task_run_end(
        pool,
        log,
        task_run_id,
        Some(retention_class_id),
        codec,
        options.codec_root_override,
    )
    .await?
    {
        TaskReadOutcome::Found(TaskEndRead::Ended(_)) => {
            // Re-probe published value once after observing terminal end so a
            // publish committed immediately before end is never missed.
            if let TaskReadOutcome::Found(TaskPublishedValueRead::Found(val)) =
                read_task_run_published_value(
                    pool,
                    log,
                    task_run_id,
                    retention_class_id,
                    value_name_id,
                    codec,
                    options.codec_root_override,
                )
                .await?
            {
                if val.publish_count > after_publish_count {
                    return Ok(Some(TaskPublishedWaitOutcome::Published(val)));
                }
            }
            Ok(Some(TaskPublishedWaitOutcome::TimedOut {
                task_run_id,
                last_state: TaskRunStateCode::Ended,
            }))
        }
        TaskReadOutcome::Found(TaskEndRead::Pending { state, .. }) => {
            *last_state = state.state_code;
            Ok(None)
        }
        TaskReadOutcome::Absent {
            task_run_id,
            reason,
        } => {
            if !(reason == TaskAbsenceReason::RunNotFoundMayStillCommit
                && options.wait_while_may_still_commit)
            {
                Ok(Some(TaskPublishedWaitOutcome::Absent {
                    task_run_id,
                    reason,
                }))
            } else {
                Ok(None)
            }
        }
    }
}

/// Waits for a task run's named published value (`value_name_id`) to reach a
/// `publish_count` strictly greater than `after_publish_count`, or for the run
/// to end, without holding any pooled database connection across awaits.
#[allow(clippy::too_many_arguments)]
pub async fn wait_task_run_published(
    pool: &CorePool,
    listener: Option<&ProcessListener>,
    log: StatementLog,
    task_run_id: Uuid,
    retention_class_id: i16,
    value_name_id: i32,
    after_publish_count: i32,
    options: &TaskWaitOptions,
    codec: Option<&dyn ValueCodec>,
) -> Result<TaskPublishedWaitOutcome, TaskWaitError> {
    let checked_limit = WaitLimit::parse(options.timeout);
    let start = Instant::now();
    let deadline = checked_limit.deadline_from(start);
    let mut last_state = TaskRunStateCode::Waiting;

    if let Some(outcome) = probe_published_once(
        pool,
        log,
        task_run_id,
        retention_class_id,
        value_name_id,
        after_publish_count,
        options,
        codec,
        &mut last_state,
    )
    .await?
    {
        return Ok(outcome);
    }

    if let Some(dl) = deadline {
        if Instant::now() >= dl {
            return Ok(TaskPublishedWaitOutcome::TimedOut {
                task_run_id,
                last_state,
            });
        }
    }

    // A publish owes `run_change` and an end owes `task_done`: the wait listens to both.
    let mut wake_sub =
        match subscribe_within(listener, TASK_DONE_CHANNEL, task_run_id, deadline).await {
            SubscribeWithin::Subscribed(sub) => sub,
            SubscribeWithin::LimitPassed => {
                return Ok(TaskPublishedWaitOutcome::TimedOut {
                    task_run_id,
                    last_state,
                });
            }
        };
    let mut change_sub =
        match subscribe_within(listener, RUN_CHANGE_CHANNEL, task_run_id, deadline).await {
            SubscribeWithin::Subscribed(sub) => sub,
            SubscribeWithin::LimitPassed => {
                return Ok(TaskPublishedWaitOutcome::TimedOut {
                    task_run_id,
                    last_state,
                });
            }
        };

    if wake_sub.is_some() || change_sub.is_some() {
        if let Some(outcome) = probe_published_once(
            pool,
            log,
            task_run_id,
            retention_class_id,
            value_name_id,
            after_publish_count,
            options,
            codec,
            &mut last_state,
        )
        .await?
        {
            return Ok(outcome);
        }
    }

    let slice = options.effective_repoll_slice();
    loop {
        let wait_for = match deadline {
            Some(dl) => {
                let now = Instant::now();
                if now >= dl {
                    return Ok(TaskPublishedWaitOutcome::TimedOut {
                        task_run_id,
                        last_state,
                    });
                }
                dl.saturating_duration_since(now).min(slice)
            }
            None => slice,
        };

        wait_for_task_wake(&mut wake_sub, &mut change_sub, wait_for).await;

        if let Some(outcome) = probe_published_once(
            pool,
            log,
            task_run_id,
            retention_class_id,
            value_name_id,
            after_publish_count,
            options,
            codec,
            &mut last_state,
        )
        .await?
        {
            return Ok(outcome);
        }

        if let Some(dl) = deadline {
            if Instant::now() >= dl {
                return Ok(TaskPublishedWaitOutcome::TimedOut {
                    task_run_id,
                    last_state,
                });
            }
        }
    }
}

async fn probe_output_once(
    pool: &CorePool,
    log: StatementLog,
    request: &ReadOutputChunksRequest,
    options: &TaskWaitOptions,
    codec: Option<&dyn ValueCodec>,
    last_state: &mut TaskRunStateCode,
) -> Result<Option<TaskOutputWaitOutcome>, TaskWaitError> {
    match read_task_run_output_chunks(pool, log, request, codec).await? {
        TaskReadOutcome::Found(TaskOutputRead {
            chunks,
            has_more,
            attempt_ended,
            ..
        }) => {
            if !chunks.is_empty() || attempt_ended {
                return Ok(Some(TaskOutputWaitOutcome::Chunks {
                    chunks,
                    has_more,
                    attempt_ended,
                }));
            }
        }
        TaskReadOutcome::Absent {
            task_run_id,
            reason,
        } => {
            if !(reason == TaskAbsenceReason::RunNotFoundMayStillCommit
                && options.wait_while_may_still_commit)
            {
                return Ok(Some(TaskOutputWaitOutcome::Absent {
                    task_run_id,
                    reason,
                }));
            }
            return Ok(None);
        }
    }

    match read_task_run_end(
        pool,
        log,
        request.task_run_id,
        Some(request.retention_class_id),
        codec,
        options.codec_root_override,
    )
    .await?
    {
        TaskReadOutcome::Found(TaskEndRead::Ended(end)) => {
            if let TaskReadOutcome::Found(TaskOutputRead {
                chunks,
                has_more,
                attempt_ended,
                ..
            }) = read_task_run_output_chunks(pool, log, request, codec).await?
            {
                if !chunks.is_empty() {
                    return Ok(Some(TaskOutputWaitOutcome::Chunks {
                        chunks,
                        has_more,
                        attempt_ended,
                    }));
                }
            }
            Ok(Some(TaskOutputWaitOutcome::Ended(end)))
        }
        TaskReadOutcome::Found(TaskEndRead::Pending { state, .. }) => {
            *last_state = state.state_code;
            Ok(None)
        }
        TaskReadOutcome::Absent {
            task_run_id,
            reason,
        } => {
            if !(reason == TaskAbsenceReason::RunNotFoundMayStillCommit
                && options.wait_while_may_still_commit)
            {
                Ok(Some(TaskOutputWaitOutcome::Absent {
                    task_run_id,
                    reason,
                }))
            } else {
                Ok(None)
            }
        }
    }
}

/// Waits for ordered live output chunks strictly after `request.after_seq` (or
/// attempt / run completion) without holding any pooled database connection
/// across awaits.
pub async fn wait_task_run_output(
    pool: &CorePool,
    listener: Option<&ProcessListener>,
    log: StatementLog,
    request: &ReadOutputChunksRequest,
    options: &TaskWaitOptions,
    codec: Option<&dyn ValueCodec>,
) -> Result<TaskOutputWaitOutcome, TaskWaitError> {
    let checked_limit = WaitLimit::parse(options.timeout);
    let start = Instant::now();
    let deadline = checked_limit.deadline_from(start);
    let task_run_id = request.task_run_id;
    let mut last_state = TaskRunStateCode::Waiting;

    if let Some(outcome) =
        probe_output_once(pool, log, request, options, codec, &mut last_state).await?
    {
        return Ok(outcome);
    }

    if let Some(dl) = deadline {
        if Instant::now() >= dl {
            return Ok(TaskOutputWaitOutcome::TimedOut {
                task_run_id,
                last_state,
            });
        }
    }

    let mut wake_sub = match listener {
        Some(proc_listener) => {
            let channel = fixed_channel(TASK_DONE_CHANNEL);
            let filter = PayloadFilter::Payload(task_run_id.to_string());
            match deadline {
                Some(dl) => {
                    let remaining = dl.saturating_duration_since(Instant::now());
                    if remaining.is_zero() {
                        return Ok(TaskOutputWaitOutcome::TimedOut {
                            task_run_id,
                            last_state,
                        });
                    }
                    match tokio::time::timeout(
                        remaining,
                        proc_listener.subscribe_wake(channel, filter),
                    )
                    .await
                    {
                        Ok(Ok(sub)) => Some(sub),
                        Ok(Err(_)) => None,
                        Err(_) => {
                            return Ok(TaskOutputWaitOutcome::TimedOut {
                                task_run_id,
                                last_state,
                            });
                        }
                    }
                }
                None => proc_listener.subscribe_wake(channel, filter).await.ok(),
            }
        }
        None => None,
    };

    if wake_sub.is_some() {
        if let Some(outcome) =
            probe_output_once(pool, log, request, options, codec, &mut last_state).await?
        {
            return Ok(outcome);
        }
    }

    let slice = options.effective_repoll_slice();
    loop {
        let wait_for = match deadline {
            Some(dl) => {
                let now = Instant::now();
                if now >= dl {
                    return Ok(TaskOutputWaitOutcome::TimedOut {
                        task_run_id,
                        last_state,
                    });
                }
                dl.saturating_duration_since(now).min(slice)
            }
            None => slice,
        };

        if let Some(sub) = wake_sub.as_mut() {
            tokio::select! {
                event = sub.recv() => {
                    match event {
                        WakeEvent::Notified | WakeEvent::Gap => {}
                        WakeEvent::Stopped => {
                            wake_sub = None;
                        }
                    }
                }
                () = tokio::time::sleep(wait_for) => {}
            }
        } else {
            tokio::time::sleep(wait_for).await;
        }

        if let Some(outcome) =
            probe_output_once(pool, log, request, options, codec, &mut last_state).await?
        {
            return Ok(outcome);
        }

        if let Some(dl) = deadline {
            if Instant::now() >= dl {
                return Ok(TaskOutputWaitOutcome::TimedOut {
                    task_run_id,
                    last_state,
                });
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use tokio::time::Instant;
    use uuid::Uuid;

    use super::*;
    use crate::broker::core_rows::checkout_batch;
    use crate::broker::enqueue_task::{send_task, NoticeDrain, SendItemOutcome, SendMode};
    use crate::broker::partition_maintenance::{close_eligible_ranges, drop_expired_ranges};
    use crate::broker::pools::session_core_pool_for_test_url;
    use crate::catalog::RunEndKind;
    use crate::core::history::commands::{CloseOptions, DropOptions};
    use crate::core::history::enqueue::{prepare_task_send, PrepareSendConfig, TaskSendItem};
    use crate::core::history::identity::uuid7::mint_task_id;
    use crate::core::history::reads::DecodedValue;
    use crate::db::{ConnectPurpose, TypedStatement, DEFAULT_SOCKET_SETTINGS};
    use crate::test_support::sql;
    use crate::test_support::task_send_fixture::TaskSendFixture;

    async fn send_waiting_task(fx: &TaskSendFixture) -> Uuid {
        let cfg = PrepareSendConfig::default();
        let item = TaskSendItem::new("plain_task", fx.period_14d_class, b"{\"w\":1}".to_vec());
        let prepared = prepare_task_send(&item, &cfg).unwrap();
        match send_task(
            &fx.core,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &prepared,
            SendMode::Fresh,
        )
        .await
        .unwrap()
        .item
        {
            SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
            other => panic!("expected Sent, got {other:?}"),
        }
    }

    /// Begins `task_run_id` on the worker of the fixture and ends it as
    /// completed. The end owes its `task_done` notice; nothing sends it.
    async fn complete_task_and_leave_its_notice_owed(fx: &TaskSendFixture, task_run_id: Uuid) {
        let gen: i64 = sql::query_scalar(
            "UPDATE horsies.horsies_attempt_queue \
             SET state = 3, \
                 worker_id = $2, \
                 claim_generation = nextval('horsies.horsies_claim_generation'), \
                 claimed_at = horsies.horsies_now(), \
                 begun_at = horsies.horsies_now(), \
                 lease_until = horsies.horsies_now() + interval '60 seconds', \
                 claims = 1 \
             WHERE task_run_id = $1 \
             RETURNING claim_generation",
        )
        .bind(task_run_id)
        .bind(fx.ids.worker_id)
        .fetch_one(&fx.pool)
        .await
        .unwrap();

        let status: String = sql::query_scalar(
            "SELECT write_status FROM horsies.horsies_end_task_run( \
                 p_task_run_id => $1, p_retention_class_id => $2, \
                 p_ended_by => 1::smallint, p_outcome => 1::smallint, \
                 p_worker_id => $3, p_claim_generation => $4, p_attempt => 1::smallint, \
                 p_ended_how => 19::smallint, p_result => $5 \
             )",
        )
        .bind(task_run_id)
        .bind(fx.period_14d_class)
        .bind(fx.ids.worker_id)
        .bind(gen)
        .bind(&b"\x00\"hello\""[..])
        .fetch_one(&fx.pool)
        .await
        .unwrap();
        assert_eq!(status, "APPLIED");
    }

    async fn complete_task_and_drain_notices(fx: &TaskSendFixture, task_run_id: Uuid) {
        complete_task_and_leave_its_notice_owed(fx, task_run_id).await;

        // Drain horsies_notice_outbox so NOTIFY task_done, '<task_run_id>' fires!
        let (notices_sent, _): (i32, i32) = sql::query_as(
            "SELECT notices_sent, gap_rows_taken FROM horsies.horsies_send_owed_notices(1000)",
        )
        .fetch_one(&fx.pool)
        .await
        .unwrap();
        assert!(
            notices_sent >= 1,
            "horsies_end_task_run must owe at least one task_done notice"
        );
    }

    #[tokio::test]
    async fn wait_of_zero_reads_once_and_accepts_unbounded_limits_above_one_hour() {
        let fx = TaskSendFixture::new().await;
        let run_id = send_waiting_task(&fx).await;

        // Duration::ZERO reads the answer once: the run is open.
        let zero = TaskWaitOptions::default().with_timeout(Some(Duration::ZERO));
        let open = wait_task_run_end(&fx.core, None, StatementLog::Off, run_id, &zero, None)
            .await
            .expect("a wait of zero answers");
        assert!(
            matches!(
                open,
                TaskWaitOutcome::TimedOut { task_run_id, last_state: TaskRunStateCode::Waiting }
                    if task_run_id == run_id
            ),
            "{open:?}"
        );

        // End task immediately, then verify WaitLimit > 1 hour (7200s) and NoLimit (None) both work!
        complete_task_and_drain_notices(&fx, run_id).await;

        let ended = wait_task_run_end(&fx.core, None, StatementLog::Off, run_id, &zero, None)
            .await
            .expect("a wait of zero answers");
        assert!(matches!(ended, TaskWaitOutcome::Ended(_)), "{ended:?}");

        let over_one_hour = wait_task_run_end(
            &fx.core,
            None,
            StatementLog::Off,
            run_id,
            &TaskWaitOptions::default().with_timeout(Some(Duration::from_secs(7_200))),
            None,
        )
        .await
        .unwrap();
        assert!(matches!(
            over_one_hour,
            TaskWaitOutcome::Ended(ref end)
                if end.outcome == RunEndKind::Completed
                    && end.result == Some(DecodedValue::Decoded(b"\"hello\"".to_vec()))
        ));

        let no_limit = wait_task_run_end(
            &fx.core,
            None,
            StatementLog::Off,
            run_id,
            &TaskWaitOptions::default().with_timeout(None),
            None,
        )
        .await
        .unwrap();
        assert!(matches!(no_limit, TaskWaitOutcome::Ended(_)));
    }

    #[tokio::test]
    async fn wait_wakes_immediately_on_process_listener_notify_and_holds_zero_pooled_connections() {
        let fx = TaskSendFixture::new().await;
        let run_id = send_waiting_task(&fx).await;

        // Build a SINGLE-connection CorePool (`size = 1, max_overflow = 0`) so that
        // if wait_task_run_end held ANY pooled connection across its wait, checking
        // out a connection from this exact same pool during the wait would deadlock!
        let one_conn_pool = Arc::new(session_core_pool_for_test_url(fx.pool.url(), 1));
        let listener = Arc::new(ProcessListener::on_session_url(
            fx.pool.url(),
            DEFAULT_SOCKET_SETTINGS,
            ConnectPurpose::Writes,
        ));

        // Long repoll slice (30s) proves wake came from ProcessListener NOTIFY, not repoll!
        let wait_pool = Arc::clone(&one_conn_pool);
        let wait_listener = Arc::clone(&listener);
        let start = Instant::now();
        let waiter = tokio::spawn(async move {
            wait_task_run_end(
                &wait_pool,
                Some(&wait_listener),
                StatementLog::Off,
                run_id,
                &TaskWaitOptions::default()
                    .with_timeout(Some(Duration::from_secs(10)))
                    .with_repoll_slice(Duration::from_secs(30)),
                None,
            )
            .await
        });

        // Give the waiter time to complete its initial probe + LISTEN subscribe + re-probe
        // and suspend in the wait loop.
        tokio::time::sleep(Duration::from_millis(150)).await;

        // Checkout from the EXACT SAME 1-connection pool while the wait is suspended!
        let probe_tag = TypedStatement::new("test_zero_held_conn_probe", "SELECT 1 AS ok", &[]);
        let deadline = one_conn_pool.caller_work_deadline();
        let mut conn = tokio::time::timeout(
            Duration::from_secs(2),
            checkout_batch(&one_conn_pool, &probe_tag, deadline),
        )
        .await
        .expect("pool_size=1 checkout must NOT block while wait_task_run_end is waiting")
        .expect("pool_size=1 checkout must succeed");
        let rows = conn
            .query(&probe_tag.bind().finish(), deadline)
            .await
            .unwrap();
        assert_eq!(rows.len(), 1);
        drop(conn);

        // Now complete the task and drain owed notices -> ProcessListener wakes waiter promptly!
        complete_task_and_drain_notices(&fx, run_id).await;

        let outcome = tokio::time::timeout(Duration::from_secs(5), waiter)
            .await
            .expect("waiter must wake promptly on task_done NOTIFY")
            .unwrap()
            .unwrap();
        let elapsed = start.elapsed();
        assert!(
            elapsed < Duration::from_secs(5),
            "expected prompt NOTIFY wake well below 30s repoll slice, took {elapsed:?}"
        );
        assert!(matches!(
            outcome,
            TaskWaitOutcome::Ended(ref end)
                if end.outcome == RunEndKind::Completed
                    && end.result == Some(DecodedValue::Decoded(b"\"hello\"".to_vec()))
        ));
    }

    #[tokio::test]
    async fn wait_handles_repoll_fallback_timeout_and_retention_drop() {
        let fx = TaskSendFixture::new().await;
        let run_id = send_waiting_task(&fx).await;

        // 1. Short wait timeout -> TimedOut with last_state = Waiting.
        let timed_out = wait_task_run_end(
            &fx.core,
            Some(&ProcessListener::without_session_url()),
            StatementLog::Off,
            run_id,
            &TaskWaitOptions::default()
                .with_timeout(Some(Duration::from_millis(80)))
                .with_repoll_slice(Duration::from_millis(25)),
            None,
        )
        .await
        .unwrap();
        assert_eq!(
            timed_out,
            TaskWaitOutcome::TimedOut {
                task_run_id: run_id,
                last_state: TaskRunStateCode::Waiting,
            }
        );

        // 2. Repoll fallback without listener wakes when task ends on another task.
        let pool_url = fx.pool.url().to_owned();
        let worker_id = fx.ids.worker_id;
        let class_id = fx.period_14d_class;
        let ender = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(60)).await;
            let (client, conn) = tokio_postgres::connect(&pool_url, tokio_postgres::NoTls)
                .await
                .unwrap();
            let conn_task = tokio::spawn(async move {
                let _ = conn.await;
            });
            let gen: i64 = client
                .query_one(
                    "UPDATE horsies.horsies_attempt_queue \
                     SET state = 3, worker_id = $2, \
                         claim_generation = nextval('horsies.horsies_claim_generation'), \
                         claimed_at = horsies.horsies_now(), begun_at = horsies.horsies_now(), \
                         lease_until = horsies.horsies_now() + interval '60 seconds', claims = 1 \
                     WHERE task_run_id = $1 RETURNING claim_generation",
                    &[&run_id, &worker_id],
                )
                .await
                .unwrap()
                .get(0);
            let payload: &[u8] = b"\x00\"repoll\"";
            let _: String = client
                .query_one(
                    "SELECT write_status FROM horsies.horsies_end_task_run( \
                         p_task_run_id => $1, p_retention_class_id => $2, \
                         p_ended_by => 1::smallint, p_outcome => 1::smallint, \
                         p_worker_id => $3, p_claim_generation => $4, p_attempt => 1::smallint, \
                         p_ended_how => 19::smallint, p_result => $5 \
                     )",
                    &[&run_id, &class_id, &worker_id, &gen, &payload],
                )
                .await
                .unwrap()
                .get(0);
            drop(client);
            let _ = conn_task.await;
        });

        let repolled = wait_task_run_end(
            &fx.core,
            None,
            StatementLog::Off,
            run_id,
            &TaskWaitOptions::default()
                .with_timeout(Some(Duration::from_secs(5)))
                .with_repoll_slice(Duration::from_millis(25)),
            None,
        )
        .await
        .unwrap();
        ender.await.unwrap();
        assert!(matches!(
            repolled,
            TaskWaitOutcome::Ended(ref end)
                if end.result == Some(DecodedValue::Decoded(b"\"repoll\"".to_vec()))
        ));

        // 3. Dropped by retention -> Absent { reason: RunDroppedByRetention }.
        fx.advance_clock(Duration::from_secs(2 * 86_400)).await;
        let _ = close_eligible_ranges(&fx.core, StatementLog::Off, &CloseOptions::default())
            .await
            .unwrap();
        fx.advance_clock(Duration::from_secs(15 * 86_400)).await;
        let _ = drop_expired_ranges(&fx.core, StatementLog::Off, &DropOptions::default())
            .await
            .unwrap();
        let dropped = wait_task_run_end(
            &fx.core,
            None,
            StatementLog::Off,
            run_id,
            &TaskWaitOptions::default().with_timeout(Some(Duration::from_secs(1))),
            None,
        )
        .await
        .unwrap();
        assert_eq!(
            dropped,
            TaskWaitOutcome::Absent {
                task_run_id: run_id,
                reason: TaskAbsenceReason::RunDroppedByRetention,
            }
        );

        // 4. Unknown non-UUIDv7 -> Absent { reason: RunNotFound }.
        let unknown_v4 = Uuid::new_v4();
        let absent = wait_task_run_end(
            &fx.core,
            None,
            StatementLog::Off,
            unknown_v4,
            &TaskWaitOptions::default().with_timeout(Some(Duration::from_secs(1))),
            None,
        )
        .await
        .unwrap();
        assert_eq!(
            absent,
            TaskWaitOutcome::Absent {
                task_run_id: unknown_v4,
                reason: TaskAbsenceReason::RunNotFound,
            }
        );

        // Ensure unused import warning cannot occur if mint_task_id used below.
        let _ = mint_task_id().unwrap();
    }

    /// The last statement of the listener's backend on `fx`: the backend
    /// whose last statement is a `LISTEN` or an `UNLISTEN`.
    async fn last_listen_statement(client: &tokio_postgres::Client) -> Option<String> {
        client
            .query_opt(
                "SELECT query FROM pg_stat_activity \
                 WHERE datname = current_database() AND (query LIKE 'LISTEN %' OR query LIKE 'UNLISTEN %') \
                 ORDER BY backend_start DESC LIMIT 1",
                &[],
            )
            .await
            .unwrap()
            .map(|row| row.get(0))
    }

    /// A wait whose listener loses its connection wakes at once when the
    /// listener reconnects (a gap: a notice may have been lost), and
    /// reads the task again, instead of sleeping on to its repoll slice.
    #[tokio::test]
    async fn a_listener_gap_ends_the_pause_at_once() {
        let fx = TaskSendFixture::new().await;
        let run_id = send_waiting_task(&fx).await;
        let observer = crate::test_support::connect(fx.pool.url()).await;
        let listener = ProcessListener::on_session_url(
            fx.pool.url(),
            DEFAULT_SOCKET_SETTINGS,
            ConnectPurpose::Writes,
        );
        let long_slice = Duration::from_secs(60);
        let options = TaskWaitOptions::default()
            .with_timeout(Some(Duration::from_secs(30)))
            .with_repoll_slice(long_slice);
        let waiting = wait_task_run_end(
            &fx.core,
            Some(&listener),
            StatementLog::Off,
            run_id,
            &options,
            None,
        );
        let disturbing = async {
            for _ in 0..200 {
                if last_listen_statement(&observer).await.is_some() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
            // Let the wait pass its re-probe after the LISTEN and go to sleep. The end then
            // owes its notice and nothing sends it: only the gap can wake the wait.
            tokio::time::sleep(Duration::from_millis(500)).await;
            complete_task_and_leave_its_notice_owed(&fx, run_id).await;
            observer
                .execute(
                    "SELECT pg_terminate_backend(pid) FROM pg_stat_activity \
                     WHERE datname = current_database() AND query LIKE 'LISTEN %'",
                    &[],
                )
                .await
                .unwrap();
            Instant::now()
        };

        let (outcome, cut_at) = tokio::join!(waiting, disturbing);

        assert!(matches!(
            outcome.unwrap(),
            TaskWaitOutcome::Ended(ref end) if end.outcome == RunEndKind::Completed
        ));
        assert!(
            cut_at.elapsed() < Duration::from_secs(10),
            "the wait ended on the gap, far below its repoll slice of {long_slice:?}"
        );
    }

    /// A pause that ends with no wake keeps the subscription of the wait:
    /// after two empty slices a notice still wakes the wait at once, not at
    /// the end of the next slice.
    #[tokio::test]
    async fn a_pause_without_a_wake_keeps_the_subscription() {
        let fx = TaskSendFixture::new().await;
        let run_id = send_waiting_task(&fx).await;
        let listener = ProcessListener::on_session_url(
            fx.pool.url(),
            DEFAULT_SOCKET_SETTINGS,
            ConnectPurpose::Writes,
        );
        let slice = Duration::from_secs(2);
        let options = TaskWaitOptions::default()
            .with_timeout(Some(Duration::from_secs(30)))
            .with_repoll_slice(slice);
        let waiting = wait_task_run_end(
            &fx.core,
            Some(&listener),
            StatementLog::Off,
            run_id,
            &options,
            None,
        );
        let notifying = async {
            // Two slices end with no wake; the notice comes one second after the second.
            tokio::time::sleep(slice * 2 + Duration::from_secs(1)).await;
            complete_task_and_drain_notices(&fx, run_id).await;
            Instant::now()
        };

        let (outcome, notified_at) = tokio::join!(waiting, notifying);
        let woke_after = notified_at.elapsed();

        assert!(matches!(outcome.unwrap(), TaskWaitOutcome::Ended(_)));
        assert!(
            woke_after < Duration::from_millis(600),
            "the wait woke on the notice, not on the next slice end one second later: {woke_after:?}"
        );
    }

    /// A wait dropped while it waits unlistens its channel: the listener
    /// runs the `UNLISTEN` once the last subscriber of the channel is gone.
    #[tokio::test]
    async fn a_result_wait_dropped_while_it_waits_unlistens_its_channel() {
        let fx = TaskSendFixture::new().await;
        let run_id = send_waiting_task(&fx).await;
        let observer = crate::test_support::connect(fx.pool.url()).await;
        let listener = ProcessListener::on_session_url(
            fx.pool.url(),
            DEFAULT_SOCKET_SETTINGS,
            ConnectPurpose::Writes,
        );
        let options = TaskWaitOptions::default()
            .with_timeout(Some(Duration::from_secs(60)))
            .with_repoll_slice(Duration::from_secs(30));
        let waiting = wait_task_run_end(
            &fx.core,
            Some(&listener),
            StatementLog::Off,
            run_id,
            &options,
            None,
        );
        let listen_seen = async {
            for _ in 0..200 {
                if last_listen_statement(&observer).await.as_deref() == Some("LISTEN \"task_done\"")
                {
                    return true;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
            false
        };

        // The wait runs until the listener has LISTENed; then its future is dropped.
        let dropped_while_waiting = tokio::select! {
            _ = waiting => false,
            listened = listen_seen => listened,
        };

        assert!(
            dropped_while_waiting,
            "the wait LISTENs on task_done while it waits"
        );
        let mut unlistened = false;
        for _ in 0..200 {
            if last_listen_statement(&observer).await.as_deref() == Some("UNLISTEN \"task_done\"") {
                unlistened = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert!(
            unlistened,
            "the listener UNLISTENs the channel of the dropped wait"
        );
    }
}
