//! The points of the feed and of the pinned ranges: what the feed sequencer
//! loop of the worker moved, and what it read of the pending groups and of
//! the ranges that open runs pin.
//!
//! | Point | Metrics |
//! |---|---|
//! | [`WorkerTelemetry::feed_moved`] | `perennial.feed.events{kind}`, `perennial.feed.sequencer.groups`, `perennial.runs.ended{family, end}`, `perennial.workflow.quarantines{reason}`, `perennial.workflow.hooks.started{family}`, `perennial.workflow.hooks.not_started{cause}`, `perennial.workflow.signals{outcome}` |
//! | [`WorkerTelemetry::feed_pending_read`] | `perennial.feed.pending.groups`, `perennial.feed.sequencer.stalled_for` |
//! | [`WorkerTelemetry::pinned_ranges_read`] | `perennial.retention.pinned.ranges`, `perennial.retention.pinned.oldest_open_age` |
//!
//! No point reads the payload of an event. The counts come from the fixed
//! head of a packed event (kind, code, detail) and, for a workflow state
//! change, the state byte of its fixed trailer (the last byte of its data).

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use chrono::{DateTime, Utc};

use super::{TelemetryOn, WorkerTelemetry};
use perennial_core_model::catalog::{
    QuarantineReason, RunEndKind, WorkflowEventKind, WorkflowOrigin, WorkflowRunState,
};
use perennial_core_model::core::task::TaskRunOrigin;
use perennial_core_model::core::width::u64_of_usize;
use perennial_core_model::events::feed_codes::FeedEventKind;
use perennial_core_model::events::feed_codes::HookNotStartedCause;
use perennial_core_store::feed::health::PendingGroups;
use perennial_core_store::history::identity::uuid7::uuid_time_birth_at;
use perennial_core_store::history::purge::PinnedRange;
use perennial_core_telemetry::telemetry::labels::{RunFamily, SignalOutcome};

/// How many events of each kind one sequencer pass moved: one entry per
/// kind that has one or more events, in the order of
/// [`FeedEventKind::ALL`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct FeedKindCounts(Vec<(FeedEventKind, u64)>);

impl FeedKindCounts {
    /// The counts of `counted`, a count for each kind that appears; a kind
    /// with a count of 0 is dropped and a kind given twice is summed. Pure.
    pub fn of(counted: impl IntoIterator<Item = (FeedEventKind, u64)>) -> Self {
        let mut sums = [0_u64; FeedEventKind::ALL.len()];
        for (kind, events) in counted {
            if let Some(index) = FeedEventKind::ALL.iter().position(|each| *each == kind) {
                sums[index] = sums[index].saturating_add(events);
            }
        }
        Self(
            FeedEventKind::ALL
                .into_iter()
                .zip(sums)
                .filter(|(_, events)| *events > 0)
                .collect(),
        )
    }

    /// The counts, in the order of [`FeedEventKind::ALL`].
    pub fn entries(&self) -> &[(FeedEventKind, u64)] {
        &self.0
    }
}

/// One group of events of one pass with the same head: what the sequencer
/// moved, read from the fixed head of each packed event.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FeedHeadRow {
    pub kind: FeedEventKind,
    /// The `code` field of the head. Read for the kinds that name a fact
    /// in it (the origin of a sent or started run, a task end kind, a workflow
    /// event kind); 0 for the others.
    pub code: i16,
    /// The `detail` field of the head. Read for the kinds that name a fact
    /// in it; 0 for the others.
    pub detail: i16,
    /// The state byte of the trailer of a workflow event; 0 when the event
    /// has none.
    pub state_after: i16,
    pub events: u64,
}

/// A head that names a code outside its closed set. A defect of a writer:
/// the event is in the feed and counted by kind; the typed counts miss it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct UnrecognisedHead {
    pub kind: FeedEventKind,
    pub code: i16,
    pub detail: i16,
    pub events: u64,
}

/// The counts of one pass that the head of the events gives: the kinds, the
/// ends of runs, the quarantines by reason, the end hooks that started a run
/// and that started none, and the signals by outcome.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct FeedHeaderCounts {
    pub kinds: FeedKindCounts,
    pub run_ends: Vec<(RunFamily, RunEndKind, u64)>,
    pub quarantines: Vec<(QuarantineReason, u64)>,
    pub hooks_started: Vec<(RunFamily, u64)>,
    pub hooks_not_started: Vec<(HookNotStartedCause, u64)>,
    pub signals: Vec<(SignalOutcome, u64)>,
    pub unrecognised: Vec<UnrecognisedHead>,
}

/// What one head counts as, besides its kind.
enum HeadFact {
    RunEnded(RunFamily, RunEndKind),
    Quarantined(QuarantineReason),
    HookStarted(RunFamily),
    HookNotStarted(HookNotStartedCause),
    Signal(SignalOutcome),
    /// A fact that no typed count holds (a state change that does not end
    /// the run, an event of another kind).
    NoTypedCount,
    Unrecognised,
}

/// The end kind that the state after a workflow state change names, when
/// the state is an end. Pure.
fn workflow_end_of(state_after: i16) -> Option<RunEndKind> {
    match WorkflowRunState::from_db_code(state_after)? {
        WorkflowRunState::Completed => Some(RunEndKind::Completed),
        WorkflowRunState::Failed => Some(RunEndKind::Failed),
        WorkflowRunState::Cancelled => Some(RunEndKind::Cancelled),
        WorkflowRunState::Expired => Some(RunEndKind::DeadlinePassed),
        WorkflowRunState::Active
        | WorkflowRunState::Paused
        | WorkflowRunState::Quarantined
        | WorkflowRunState::Ending
        | WorkflowRunState::QuarantinedWhileEnding
        | WorkflowRunState::QuarantinedWhilePaused => None,
    }
}

/// What a sent task run of the stored origin `code` counts as: an end hook
/// started it, or no typed count holds it. Pure.
fn task_sent_fact_of(code: i16) -> HeadFact {
    match TaskRunOrigin::from_db_code(code) {
        Some(TaskRunOrigin::StepHook | TaskRunOrigin::RunHook) => {
            HeadFact::HookStarted(RunFamily::Task)
        }
        Some(
            TaskRunOrigin::Send
            | TaskRunOrigin::ScheduleFire
            | TaskRunOrigin::Rerun
            | TaskRunOrigin::WorkflowStep
            | TaskRunOrigin::SentByDurableFunction
            | TaskRunOrigin::SentByTaskRun,
        ) => HeadFact::NoTypedCount,
        None => HeadFact::Unrecognised,
    }
}

/// What a started workflow run of the stored origin `code` counts as: an end
/// hook started it, or no typed count holds it. Pure.
fn workflow_started_fact_of(code: i16) -> HeadFact {
    match WorkflowOrigin::from_db_code(code) {
        Some(WorkflowOrigin::EndHook) => HeadFact::HookStarted(RunFamily::Workflow),
        Some(
            WorkflowOrigin::CallerStart
            | WorkflowOrigin::ScheduleFire
            | WorkflowOrigin::ChildStart
            | WorkflowOrigin::Rerun
            | WorkflowOrigin::DurableStart
            | WorkflowOrigin::StartedByTaskRun,
        ) => HeadFact::NoTypedCount,
        None => HeadFact::Unrecognised,
    }
}

/// What `row` counts as. Pure.
fn head_fact_of(row: &FeedHeadRow) -> HeadFact {
    match row.kind {
        FeedEventKind::TaskRunSent => task_sent_fact_of(row.code),
        FeedEventKind::WorkflowRunStarted => workflow_started_fact_of(row.code),
        FeedEventKind::TaskRunEnded => match RunEndKind::from_db_code(row.code) {
            Some(end) => HeadFact::RunEnded(RunFamily::Task, end),
            None => HeadFact::Unrecognised,
        },
        FeedEventKind::WorkflowRunEvent => workflow_fact_of(row),
        FeedEventKind::AttemptSuperseded
        | FeedEventKind::SignalReceived
        | FeedEventKind::WakeUpEnded
        | FeedEventKind::ChildProcessIncident
        | FeedEventKind::ScheduleFireRefused
        | FeedEventKind::HeldCallRefused
        | FeedEventKind::TaskPlacementChanged => HeadFact::NoTypedCount,
    }
}

fn workflow_fact_of(row: &FeedHeadRow) -> HeadFact {
    match WorkflowEventKind::from_db_code(row.code) {
        None => HeadFact::Unrecognised,
        Some(WorkflowEventKind::StateChange) => match workflow_end_of(row.state_after) {
            Some(end) => HeadFact::RunEnded(RunFamily::Workflow, end),
            None => HeadFact::NoTypedCount,
        },
        Some(WorkflowEventKind::Quarantined) => match QuarantineReason::from_db_code(row.detail) {
            Some(reason) => HeadFact::Quarantined(reason),
            None => HeadFact::Unrecognised,
        },
        Some(WorkflowEventKind::EndHookNotStarted) => {
            match HookNotStartedCause::from_db_code(row.detail) {
                Some(cause) => HeadFact::HookNotStarted(cause),
                None => HeadFact::Unrecognised,
            }
        }
        Some(WorkflowEventKind::SignalConsumed) => HeadFact::Signal(SignalOutcome::Consumed),
        Some(WorkflowEventKind::UnconsumedSignalAtEnd) => {
            HeadFact::Signal(SignalOutcome::NotConsumedAtEnd)
        }
        Some(
            WorkflowEventKind::NonTaskStepChange
            | WorkflowEventKind::DuplicateInboxDropped
            | WorkflowEventKind::ChildStepKeptRunning
            | WorkflowEventKind::NoStateChangeCommand
            | WorkflowEventKind::VersionMoveRefused
            | WorkflowEventKind::VersionMoved,
        ) => HeadFact::NoTypedCount,
    }
}

/// Adds `events` to the entry of `key`, or makes the entry.
fn add_count<K: PartialEq>(counts: &mut Vec<(K, u64)>, key: K, events: u64) {
    match counts.iter_mut().find(|(held, _)| *held == key) {
        Some((_, sum)) => *sum = sum.saturating_add(events),
        None => counts.push((key, events)),
    }
}

impl FeedHeaderCounts {
    /// The counts of `rows`. A row of 0 events counts nothing. Pure.
    pub fn of(rows: &[FeedHeadRow]) -> Self {
        let mut counts = Self {
            kinds: FeedKindCounts::of(rows.iter().map(|row| (row.kind, row.events))),
            ..Self::default()
        };
        let mut run_ends: Vec<((RunFamily, RunEndKind), u64)> = Vec::new();
        for row in rows.iter().filter(|row| row.events > 0) {
            match head_fact_of(row) {
                HeadFact::RunEnded(family, end) => {
                    add_count(&mut run_ends, (family, end), row.events);
                }
                HeadFact::Quarantined(reason) => {
                    add_count(&mut counts.quarantines, reason, row.events);
                }
                HeadFact::HookStarted(family) => {
                    add_count(&mut counts.hooks_started, family, row.events);
                }
                HeadFact::HookNotStarted(cause) => {
                    add_count(&mut counts.hooks_not_started, cause, row.events);
                }
                HeadFact::Signal(outcome) => {
                    add_count(&mut counts.signals, outcome, row.events);
                }
                HeadFact::NoTypedCount => {}
                HeadFact::Unrecognised => counts.unrecognised.push(UnrecognisedHead {
                    kind: row.kind,
                    code: row.code,
                    detail: row.detail,
                    events: row.events,
                }),
            }
        }
        counts.run_ends = run_ends
            .into_iter()
            .map(|((family, end), events)| (family, end, events))
            .collect();
        counts
    }
}

/// What one read of the pinned ranges gave. Pure form of the read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct PinnedReading {
    /// The ranges that a run keeps open past the period of their class.
    pub ranges: u64,
    /// The age of the oldest open run that pins a range, from the time in
    /// its id. `Duration::ZERO` when no pinned range has an open run, or
    /// the id of the run holds no time.
    pub oldest_open_age: Duration,
}

impl PinnedReading {
    /// The reading of `ranges` at `now`. Pure.
    pub fn of(ranges: &[PinnedRange], now: DateTime<Utc>) -> Self {
        let oldest_open_age = ranges
            .iter()
            .filter_map(|range| range.oldest_open_run)
            .filter_map(uuid_time_birth_at)
            .map(|born| age_since(born, now))
            .max()
            .unwrap_or(Duration::ZERO);
        Self {
            ranges: u64_of_usize(ranges.len()),
            oldest_open_age,
        }
    }
}

/// The age of a run born at `born`, read at `now`. A run id that a client
/// clock dated ahead of the database clock (within the allowed skew) has age
/// zero. Pure.
fn age_since(born: DateTime<Utc>, now: DateTime<Utc>) -> Duration {
    match (now - born).to_std() {
        Ok(age) => age,
        Err(_born_ahead_of_now) => Duration::ZERO,
    }
}

/// The pending count of a read, as the gauge holds it: a count that stopped
/// at its bound reads as the bound. Pure.
pub(crate) fn pending_gauge_of(pending: PendingGroups) -> u64 {
    match pending {
        PendingGroups::Exactly(groups) | PendingGroups::AtLeast(groups) => groups,
    }
}

impl WorkerTelemetry {
    /// The sequencer of this worker moved `groups` groups, with the events
    /// that `counts` holds.
    pub(crate) fn feed_moved(&self, groups: u64, counts: &FeedHeaderCounts) {
        match self {
            Self::Off => {}
            Self::On(on) => on.feed_moved(groups, counts),
        }
    }

    /// A read found `pending` groups waiting, and the oldest one has waited
    /// `stalled_for` without moving.
    pub(crate) fn feed_pending_read(&self, pending: PendingGroups, stalled_for: Duration) {
        match self {
            Self::Off => {}
            Self::On(on) => on.feed_pending_read(pending, stalled_for),
        }
    }

    /// A read of the pinned ranges gave `reading`.
    pub(crate) fn pinned_ranges_read(&self, reading: PinnedReading) {
        match self {
            Self::Off => {}
            Self::On(on) => on.pinned_ranges_read(reading),
        }
    }
}

impl TelemetryOn {
    fn feed_moved(&self, groups: u64, counts: &FeedHeaderCounts) {
        let _groups = self.metrics.feed_sequencer_groups.add((), groups);
        for (kind, events) in counts.kinds.entries() {
            let _events = self.metrics.feed_events.add((*kind,), *events);
        }
        for (family, end, events) in &counts.run_ends {
            let _ends = self.metrics.runs_ended.add((*family, *end), *events);
        }
        for (reason, events) in &counts.quarantines {
            let _quarantines = self.metrics.workflow_quarantines.add((*reason,), *events);
        }
        for (family, events) in &counts.hooks_started {
            let _hooks = self.metrics.hooks_started.add((*family,), *events);
        }
        for (cause, events) in &counts.hooks_not_started {
            let _hooks = self.metrics.hooks_not_started.add((*cause,), *events);
        }
        for (outcome, events) in &counts.signals {
            let _signals = self.metrics.workflow_signals.add((*outcome,), *events);
        }
        for head in &counts.unrecognised {
            tracing::error!(
                kind = head.kind.to_db_code(),
                code = head.code,
                detail = head.detail,
                events = head.events,
                "{} feed events of kind {} name code {} detail {}, which no catalog holds; the \
                 events are counted by kind only",
                head.events,
                head.kind.to_db_code(),
                head.code,
                head.detail,
            );
        }
    }

    fn feed_pending_read(&self, pending: PendingGroups, stalled_for: Duration) {
        // A gauge holds an `f64`: exact up to 2^53, above the pending bound.
        let _pending = self
            .metrics
            .feed_pending_groups
            .set((), pending_gauge_of(pending) as f64);
        let _stalled = self
            .metrics
            .feed_sequencer_stalled_for
            .set((), stalled_for.as_secs_f64());
    }

    fn pinned_ranges_read(&self, reading: PinnedReading) {
        let _ranges = self
            .metrics
            .retention_pinned_ranges
            .set((), reading.ranges as f64);
        let _age = self
            .metrics
            .retention_pinned_oldest_open_age
            .set((), reading.oldest_open_age.as_secs_f64());
    }
}
