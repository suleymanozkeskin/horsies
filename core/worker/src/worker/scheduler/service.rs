//! Scheduler tick and service loop.
//!
//! Scans due schedules from `perennial_schedule_state` in bounded keyset batches
//! and fires each due schedule via [`perennial_core_store::broker::schedules::fire_schedule_slot`].
//! Multiple scheduler processes may run concurrently against the same database:
//! each schedule locks `perennial_schedule_state FOR UPDATE` and derives
//! deterministic UUIDv7 fire IDs `(schedule_name, fire_time)`, guaranteeing at
//! most one task run per `(schedule, fire_time)` with zero duplicates.
//!
//! The scheduler goes over the due schedules in passes: each due schedule has
//! one turn in a pass, and a tick takes a bounded part of a pass. The loop
//! pauses when a pass ended and no schedule has more due fire times.

use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use tokio::sync::watch;

use crate::worker::scheduler::refusals::{count_not_fired, NotFired, NotFiredCause};
use crate::worker::scheduler::state::{
    read_due_schedules, DueScheduleCursor, DueScheduleEntry, DEFAULT_DUE_SCAN_BATCH,
    MAX_DUE_SCAN_BATCH,
};
use crate::worker::telemetry::WorkerTelemetry;
use perennial_core_db::db::CorePool;
use perennial_core_model::core::config::schedule::DEFAULT_SCHEDULE_CHECK_INTERVAL_SECONDS;
use perennial_core_model::core::fire_deferral::FireDeferralCause;
use perennial_core_model::core::value_codec::ValueCodec;
use perennial_core_model::scheduler_manifest::{
    MAX_CHECK_INTERVAL_SECONDS, MIN_CHECK_INTERVAL_SECONDS,
};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::error::BrokerError;
use perennial_core_store::broker::pools::OpenPools;
use perennial_core_store::broker::schedules::{
    fire_schedule_slot_with_codec, FireDeferral, FireScheduleSlotOutcome, FireSlotOutcome,
    ScheduleError, DEFAULT_SCHEDULE_FIRE_BATCH, MAX_SCHEDULE_FIRE_BATCH,
};

/// Default maximum due schedules read per scheduler tick.
pub const DEFAULT_MAX_SCHEDULES_PER_TICK: usize = 500;

/// Configuration validation error for [`SchedulerConfig`].
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum SchedulerConfigError {
    #[error(
        "check_interval_seconds must be within {MIN_CHECK_INTERVAL_SECONDS}..={MAX_CHECK_INTERVAL_SECONDS}, got {seconds}"
    )]
    CheckIntervalOutOfRange { seconds: u32 },
    #[error("due_scan_batch_size must be within 1..={MAX_DUE_SCAN_BATCH}, got {size}")]
    DueScanBatchOutOfRange { size: usize },
    #[error("fire_batch_size must be within 1..={MAX_SCHEDULE_FIRE_BATCH}, got {size}")]
    FireBatchOutOfRange { size: usize },
    #[error("max_schedules_per_tick must be >= 1, got {limit}")]
    MaxSchedulesPerTickZero { limit: usize },
}

/// Runtime settings for [`SchedulerService`] and [`run_scheduler_tick`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SchedulerConfig {
    /// Poll interval in seconds (`1..=60`).
    pub check_interval_seconds: u32,
    /// Number of due schedule rows read per keyset scan page (`1..=1,000`).
    pub due_scan_batch_size: usize,
    /// Maximum due slots fired per schedule in one transaction (`1..=100`).
    pub fire_batch_size: usize,
    /// Maximum due schedules read during one tick (`>= 1`).
    pub max_schedules_per_tick: usize,
}

impl Default for SchedulerConfig {
    fn default() -> Self {
        Self {
            check_interval_seconds: DEFAULT_SCHEDULE_CHECK_INTERVAL_SECONDS,
            due_scan_batch_size: DEFAULT_DUE_SCAN_BATCH,
            fire_batch_size: DEFAULT_SCHEDULE_FIRE_BATCH,
            max_schedules_per_tick: DEFAULT_MAX_SCHEDULES_PER_TICK,
        }
    }
}

impl SchedulerConfig {
    pub fn validate(&self) -> Result<(), SchedulerConfigError> {
        if !(MIN_CHECK_INTERVAL_SECONDS..=MAX_CHECK_INTERVAL_SECONDS)
            .contains(&self.check_interval_seconds)
        {
            return Err(SchedulerConfigError::CheckIntervalOutOfRange {
                seconds: self.check_interval_seconds,
            });
        }
        if self.due_scan_batch_size == 0 || self.due_scan_batch_size > MAX_DUE_SCAN_BATCH {
            return Err(SchedulerConfigError::DueScanBatchOutOfRange {
                size: self.due_scan_batch_size,
            });
        }
        if self.fire_batch_size == 0 || self.fire_batch_size > MAX_SCHEDULE_FIRE_BATCH {
            return Err(SchedulerConfigError::FireBatchOutOfRange {
                size: self.fire_batch_size,
            });
        }
        if self.max_schedules_per_tick == 0 {
            return Err(SchedulerConfigError::MaxSchedulesPerTickZero {
                limit: self.max_schedules_per_tick,
            });
        }
        Ok(())
    }

    pub const fn check_interval(&self) -> Duration {
        Duration::from_secs(self.check_interval_seconds as u64)
    }
}

/// Cooperative shutdown signal for [`SchedulerService::run`].
#[derive(Debug, Clone)]
pub struct SchedulerStop {
    tx: Arc<watch::Sender<bool>>,
    rx: watch::Receiver<bool>,
}

impl Default for SchedulerStop {
    fn default() -> Self {
        Self::new()
    }
}

impl SchedulerStop {
    pub fn new() -> Self {
        let (tx, rx) = watch::channel(false);
        Self {
            tx: Arc::new(tx),
            rx,
        }
    }

    pub fn stop(&self) {
        let _ = self.tx.send(true);
    }

    pub fn is_stopped(&self) -> bool {
        *self.rx.borrow()
    }

    pub async fn wait_stopped(&self) {
        let mut rx = self.rx.clone();
        if *rx.borrow() {
            return;
        }
        while rx.changed().await.is_ok() {
            if *rx.borrow() {
                return;
            }
        }
    }
}

/// Per-schedule error recorded during a tick without halting remaining schedules.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SchedulerTickFailure {
    pub schedule_name_id: i32,
    pub error: String,
}

/// Summary counters returned by [`run_scheduler_tick`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SchedulerTickReport {
    pub schedules_scanned: usize,
    pub slots_fired: usize,
    pub slots_already_fired: usize,
    pub slots_refused: usize,
    /// Fire times that wait, for example for their id range: their schedules stay due.
    pub slots_deferred: usize,
    /// Schedules that a pause reached between the scan and the fire.
    pub paused_races: usize,
    pub not_due_races: usize,
    pub removed_races: usize,
    /// The next tick has work that is due now: the pass has schedules left
    /// that had no turn, or a schedule of the pass has more due fire times.
    /// A schedule whose fire is deferred or failed has none before the pause.
    pub has_more_due: bool,
    pub failures: Vec<SchedulerTickFailure>,
}

/// One pass of the scheduler over the due schedules, the oldest next fire
/// time first. A tick reads a bounded part of the pass, and the next tick goes
/// on behind it.
///
/// Each due schedule has one turn in a pass: one fire transaction. So a
/// schedule that stays due (its fire is deferred, or fails) and a schedule
/// with a long backlog never take the turn of another schedule.
#[derive(Debug, Default)]
struct DuePass {
    /// The last due schedule that the pass read; none before its first page.
    read_to: Option<DueScheduleCursor>,
    /// The schedules that had their turn: at most one id for each schedule. A
    /// schedule with a backlog stays due at a later fire time, so the pass can
    /// read it again.
    had_turn: HashSet<i32>,
    /// A schedule that had its turn is due at a later fire time: the next pass
    /// starts with no pause. A schedule whose fire is deferred or failed stays
    /// due at the same fire time and does not count.
    left_due_fire_times: bool,
}

/// How a tick left its pass.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TickEnd {
    /// Each due schedule had its turn.
    PassEnded,
    /// The tick read as many schedules as one tick reads.
    AtItsBound,
    /// The stop of the scheduler came.
    Stopped,
}

/// What a scheduler tick works with.
struct TickWork<'a> {
    pool: &'a CorePool,
    log: StatementLog,
    notice_pump: Option<&'a Arc<OpenPools>>,
    config: &'a SchedulerConfig,
    codec: Option<&'a dyn ValueCodec>,
    stop: &'a SchedulerStop,
}

#[cfg(any(test, feature = "test-support"))]
/// Execute one bounded scheduler tick against `pool`: the start of a pass of
/// its own.
///
/// Per-schedule failures are isolated, logged, and collected in
/// [`SchedulerTickReport::failures`] so one failing or misconfigured schedule
/// never stalls other due schedules.
pub(crate) async fn run_scheduler_tick(
    pool: &CorePool,
    log: StatementLog,
    notice_pump: Option<&Arc<OpenPools>>,
    config: &SchedulerConfig,
) -> Result<SchedulerTickReport, BrokerError> {
    let work = TickWork {
        pool,
        log,
        notice_pump,
        config,
        codec: None,
        stop: &SchedulerStop::new(),
    };
    work.run(&mut DuePass::default(), &mut Vec::new()).await
}

impl TickWork<'_> {
    /// Runs the next tick of `pass` and adds each fire time that it refused or
    /// deferred to `not_fired`, in the order that the tick met them, also when the
    /// tick fails: a refused fire is committed.
    ///
    /// A pass that ended starts again from the oldest due schedule. A stop
    /// ends the tick between two fire transactions.
    ///
    /// Errors: the failed read of a page of due schedules. The next tick of
    /// the pass reads that page again.
    async fn run(
        &self,
        pass: &mut DuePass,
        not_fired: &mut Vec<NotFired>,
    ) -> Result<SchedulerTickReport, BrokerError> {
        let mut report = SchedulerTickReport::default();
        let tick_end = 'tick: loop {
            let unread = self
                .config
                .max_schedules_per_tick
                .saturating_sub(report.schedules_scanned);
            if unread == 0 {
                break TickEnd::AtItsBound;
            }
            let page_size = unread.min(self.config.due_scan_batch_size);
            let page = read_due_schedules(self.pool, self.log, pass.read_to, page_size).await?;
            for due in &page {
                if self.stop.is_stopped() {
                    break 'tick TickEnd::Stopped;
                }
                report.schedules_scanned += 1;
                self.give_turn(due, pass, &mut report, not_fired).await;
            }
            if page.len() < page_size {
                break TickEnd::PassEnded;
            }
        };
        report.has_more_due = match tick_end {
            TickEnd::PassEnded => std::mem::take(pass).left_due_fire_times,
            TickEnd::AtItsBound | TickEnd::Stopped => true,
        };
        Ok(report)
    }

    /// Gives the due schedule `due` its turn, unless it had one in `pass`.
    async fn give_turn(
        &self,
        due: &DueScheduleEntry,
        pass: &mut DuePass,
        report: &mut SchedulerTickReport,
        not_fired: &mut Vec<NotFired>,
    ) {
        pass.read_to = Some(due.cursor());
        if !pass.had_turn.insert(due.schedule_name_id) {
            pass.left_due_fire_times = true;
            return;
        }
        let fire = fire_schedule_slot_with_codec(
            self.pool,
            self.log,
            self.notice_pump,
            due.schedule_name_id,
            self.config.fire_batch_size,
            self.codec,
        );
        match fire_due_schedule_guarded(due, fire, report, not_fired).await {
            DueAfterTurn::MoreFireTimes => pass.left_due_fire_times = true,
            DueAfterTurn::NothingBeforeThePause => {}
        }
    }
}

/// Whether a schedule has more work right after its turn.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DueAfterTurn {
    /// More due fire times than the turn decided.
    MoreFireTimes,
    /// Nothing, or a fire time that waits (its fire is deferred or failed).
    NothingBeforeThePause,
}

/// Runs one schedule's fire future behind a panic boundary so a panic in one
/// schedule never halts the remaining due schedules in the tick or kills the
/// scheduler loop.
async fn fire_due_schedule_guarded<Fut>(
    due: &DueScheduleEntry,
    fire: Fut,
    report: &mut SchedulerTickReport,
    not_fired: &mut Vec<NotFired>,
) -> DueAfterTurn
where
    Fut: std::future::Future<Output = Result<FireScheduleSlotOutcome, ScheduleError>>,
{
    let schedule_name_id = due.schedule_name_id;
    let schedule = due.name.as_str();
    match perennial_core_model::caught_future::caught(fire).await {
        Ok(Ok(FireScheduleSlotOutcome::NotFoundOrRemoved)) => {
            report.removed_races += 1;
        }
        Ok(Ok(FireScheduleSlotOutcome::NotDueYet { .. })) => {
            report.not_due_races += 1;
        }
        Ok(Ok(FireScheduleSlotOutcome::Paused { .. })) => {
            report.paused_races += 1;
        }
        Ok(Ok(FireScheduleSlotOutcome::Processed {
            slots,
            has_more_due,
            ..
        })) => {
            for slot in slots {
                count_slot(due, slot, report, not_fired);
            }
            if has_more_due {
                return DueAfterTurn::MoreFireTimes;
            }
        }
        Ok(Err(error)) => {
            tracing::warn!(
                schedule_name_id,
                schedule,
                error = %error,
                "scheduler failed to process schedule {schedule}: {error}",
            );
            report.failures.push(SchedulerTickFailure {
                schedule_name_id,
                error: error.to_string(),
            });
        }
        Err(panicked) => {
            let cause = panicked.0;
            tracing::error!(
                schedule_name_id,
                schedule,
                cause = %cause,
                "panic in the fire of schedule {schedule}: {cause}; continuing with remaining schedules",
            );
            report.failures.push(SchedulerTickFailure {
                schedule_name_id,
                error: format!("panic: {cause}"),
            });
        }
    }
    DueAfterTurn::NothingBeforeThePause
}

/// Counts one fire time of `due` in `report`, by what the fire did with it. A
/// refused or a deferred one goes into `not_fired`, and a deferred one is logged.
fn count_slot(
    due: &DueScheduleEntry,
    slot: FireSlotOutcome,
    report: &mut SchedulerTickReport,
    not_fired: &mut Vec<NotFired>,
) {
    match slot {
        FireSlotOutcome::Fired { .. } => report.slots_fired += 1,
        FireSlotOutcome::AlreadyFired { .. } => report.slots_already_fired += 1,
        FireSlotOutcome::Refused { cause, .. } => {
            report.slots_refused += 1;
            not_fired.push(NotFired {
                schedule: due.refused_schedule(),
                cause: NotFiredCause::Refused(cause),
            });
        }
        FireSlotOutcome::Deferred {
            fire_time,
            cause,
            deferral,
        } => {
            report.slots_deferred += 1;
            log_deferred_fire(due, fire_time, cause, deferral);
            not_fired.push(NotFired {
                schedule: due.refused_schedule(),
                cause: NotFiredCause::Deferred(cause),
            });
        }
    }
}

/// Logs a deferred fire: one warning for the tick that deferred it first, and
/// a debug line for each later tick that deferred it again.
fn log_deferred_fire(
    due: &DueScheduleEntry,
    fire_time: DateTime<Utc>,
    cause: FireDeferralCause,
    deferral: FireDeferral,
) {
    let why = cause.in_words();
    let schedule = due.name.as_str();
    let schedule_name_id = due.schedule_name_id;
    match deferral {
        FireDeferral::Begun => tracing::warn!(
            schedule_name_id,
            schedule,
            fire_time = %fire_time,
            cause = cause.as_str(),
            "the fire of schedule {schedule} at {fire_time} is deferred: {why}; the schedule \
             stays due, and a later tick fires it",
        ),
        FireDeferral::Continued => tracing::debug!(
            schedule_name_id,
            schedule,
            fire_time = %fire_time,
            cause = cause.as_str(),
            "the fire of schedule {schedule} at {fire_time} is still deferred: {why}",
        ),
    }
}

/// Long-running scheduler loop over the ticks of its passes, and
/// code-owned schedule synchronization.
#[derive(Clone)]
pub struct SchedulerService {
    pool: Arc<CorePool>,
    log: StatementLog,
    notice_pump: Arc<OpenPools>,
    config: SchedulerConfig,
    stop: SchedulerStop,
    telemetry: WorkerTelemetry,
    codec: Option<Arc<dyn ValueCodec>>,
}

impl SchedulerService {
    pub fn new(
        pool: Arc<CorePool>,
        log: StatementLog,
        notice_pump: Arc<OpenPools>,
        config: SchedulerConfig,
        stop: SchedulerStop,
    ) -> Result<Self, SchedulerConfigError> {
        config.validate()?;
        Ok(Self {
            pool,
            log,
            notice_pump,
            config,
            stop,
            telemetry: WorkerTelemetry::Off,
            codec: None,
        })
    }

    /// The app codec that decodes a stored schedule input to compute an
    /// input-field run limit key.
    pub fn with_codec(mut self, codec: Option<Arc<dyn ValueCodec>>) -> Self {
        self.codec = codec;
        self
    }

    /// The service with `telemetry`: each fire that a tick refused or deferred
    /// counts under its schedule and cause.
    pub(crate) fn with_telemetry(mut self, telemetry: WorkerTelemetry) -> Self {
        self.telemetry = telemetry;
        self
    }

    pub fn stop_handle(&self) -> SchedulerStop {
        self.stop.clone()
    }

    /// Run one bounded scheduler tick: the start of a pass of its own.
    pub async fn tick(&self) -> Result<SchedulerTickReport, BrokerError> {
        self.tick_of(&mut DuePass::default()).await
    }

    /// Runs the next tick of `pass` and counts the fires that it refused or deferred.
    async fn tick_of(&self, pass: &mut DuePass) -> Result<SchedulerTickReport, BrokerError> {
        let work = TickWork {
            pool: &self.pool,
            log: self.log,
            notice_pump: Some(&self.notice_pump),
            config: &self.config,
            codec: self.codec.as_deref(),
            stop: &self.stop,
        };
        let mut not_fired = Vec::new();
        let ticked = work.run(pass, &mut not_fired).await;
        count_not_fired(&self.telemetry, &not_fired);
        ticked
    }

    /// Run the scheduler loop until [`SchedulerStop::stop`] is signaled. A
    /// tick under way at the stop ends after its fire transaction.
    pub async fn run(&self) {
        let interval = self.config.check_interval();
        let mut pass = DuePass::default();
        while !self.stop.is_stopped() {
            let sleep_after = match self.tick_of(&mut pass).await {
                Ok(report) => !report.has_more_due,
                Err(error) => {
                    tracing::warn!(
                        error = %error,
                        "scheduler tick due-scan failed: {error}",
                    );
                    true
                }
            };

            if self.stop.is_stopped() {
                break;
            }
            if sleep_after {
                tokio::select! {
                    () = self.stop.wait_stopped() => break,
                    () = tokio::time::sleep(interval) => {}
                }
            } else {
                tokio::task::yield_now().await;
            }
        }
    }
}

#[cfg(test)]
mod panic_boundary_tests {
    use super::*;
    use perennial_core_store::broker::schedules::ScheduleFiringState;

    fn due(schedule_name_id: i32) -> DueScheduleEntry {
        DueScheduleEntry {
            schedule_name_id,
            name: format!("schedule.{schedule_name_id}"),
            owner: crate::worker::scheduler::state::DueScheduleOwner::Known(
                perennial_core_store::broker::schedules::ScheduleOwner::Code,
            ),
            next_fire_at: DateTime::<Utc>::UNIX_EPOCH,
            firing_state: ScheduleFiringState::Firing,
        }
    }

    #[tokio::test]
    async fn a_panic_in_one_schedule_fire_is_reported_and_does_not_stop_the_remaining_schedules() {
        let mut report = SchedulerTickReport::default();
        let mut not_fired = Vec::new();

        let after_text_panic = fire_due_schedule_guarded(
            &due(101),
            async {
                if true {
                    panic!("boom from str");
                }
                Ok(FireScheduleSlotOutcome::NotFoundOrRemoved)
            },
            &mut report,
            &mut not_fired,
        )
        .await;

        let after_formatted_panic = fire_due_schedule_guarded(
            &due(102),
            async {
                if true {
                    panic!("boom {}", 42);
                }
                Ok(FireScheduleSlotOutcome::NotFoundOrRemoved)
            },
            &mut report,
            &mut not_fired,
        )
        .await;

        let after_fire = fire_due_schedule_guarded(
            &due(103),
            async {
                Ok(FireScheduleSlotOutcome::Processed {
                    slots: vec![FireSlotOutcome::Fired {
                        fire_time: Utc::now(),
                        run: perennial_core_store::broker::schedules::FiredRun::Task {
                            task_run_id: uuid::Uuid::nil(),
                        },
                        skipped_before: 0,
                        route_id: 1,
                    }],
                    skipped_without_fire: 0,
                    next_fire_at: Utc::now(),
                    has_more_due: false,
                })
            },
            &mut report,
            &mut not_fired,
        )
        .await;

        assert_eq!(
            [after_text_panic, after_formatted_panic, after_fire],
            [DueAfterTurn::NothingBeforeThePause; 3]
        );
        assert_eq!(report.slots_fired, 1);
        assert_eq!(report.failures.len(), 2);
        assert_eq!(report.failures[0].schedule_name_id, 101);
        assert!(
            report.failures[0].error.contains("boom from str"),
            "{:?}",
            report.failures[0]
        );
        assert_eq!(report.failures[1].schedule_name_id, 102);
        assert!(
            report.failures[1].error.contains("boom 42"),
            "{:?}",
            report.failures[1]
        );
        assert!(not_fired.is_empty());
    }
}
