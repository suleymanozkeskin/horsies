//! 0.9.0 scheduler tick and service loop.
//!
//! Scans due schedules from `horsies_schedule_state` in bounded keyset batches
//! and fires each due schedule via [`crate::broker::schedules::fire_schedule_slot`].
//! Multiple scheduler processes may run concurrently against the same database:
//! each schedule locks `horsies_schedule_state FOR UPDATE` and derives
//! deterministic UUIDv7 fire IDs `(schedule_name, fire_time)`, guaranteeing at
//! most one task run per `(schedule, fire_time)` with zero duplicates.

use std::sync::Arc;
use std::time::Duration;

use tokio::sync::watch;

use crate::broker::core_rows::StatementLog;
use crate::broker::error::BrokerError;
use crate::broker::pools::OpenPools;
use crate::broker::schedules::{
    fire_schedule_slot_with_codec, sync_code_schedules, CodeScheduleInput, FireScheduleSlotOutcome,
    FireSlotOutcome, ScheduleError, SyncCodeSchedulesOutcome, DEFAULT_SCHEDULE_FIRE_BATCH,
    MAX_SCHEDULE_FIRE_BATCH,
};
use crate::core::config::schedule::DEFAULT_SCHEDULE_CHECK_INTERVAL_SECONDS;
use crate::core::value_codec::ValueCodec;
use crate::db::CorePool;
use crate::telemetry::worker::WorkerTelemetry;
use crate::worker::scheduler::refusals::{count_refused_fires, RefusedFire};
use crate::worker::scheduler::state::{
    read_due_schedules, DueScheduleCursor, DEFAULT_DUE_SCAN_BATCH, MAX_DUE_SCAN_BATCH,
};

/// Minimum allowed scheduler poll interval in seconds.
pub const MIN_CHECK_INTERVAL_SECONDS: u32 = 1;

/// Maximum allowed scheduler poll interval in seconds.
pub const MAX_CHECK_INTERVAL_SECONDS: u32 = 60;

/// Default maximum schedules processed per scheduler tick.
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
    /// Maximum schedules processed during one tick (`>= 1`).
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
    /// Schedules that a pause reached between the scan and the fire.
    pub paused_races: usize,
    pub not_due_races: usize,
    pub removed_races: usize,
    pub has_more_due: bool,
    pub failures: Vec<SchedulerTickFailure>,
}

#[cfg(test)]
/// Execute one bounded scheduler tick against `pool`.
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
    run_scheduler_tick_with_refusals(pool, log, notice_pump, config, None)
        .await
        .map(|tick| tick.report)
}

/// What one scheduler tick did, with each fire that it refused.
pub(crate) struct TickWithRefusals {
    pub(crate) report: SchedulerTickReport,
    pub(crate) refused: Vec<RefusedFire>,
}

/// [`run_scheduler_tick`], and the refused fires of the tick in the order
/// that the tick met them.
pub(crate) async fn run_scheduler_tick_with_refusals(
    pool: &CorePool,
    log: StatementLog,
    notice_pump: Option<&Arc<OpenPools>>,
    config: &SchedulerConfig,
    codec: Option<Arc<dyn ValueCodec>>,
) -> Result<TickWithRefusals, BrokerError> {
    let mut refused = Vec::new();
    let mut report = SchedulerTickReport::default();
    let mut cursor: Option<DueScheduleCursor> = None;

    while report.schedules_scanned < config.max_schedules_per_tick {
        let remaining = config.max_schedules_per_tick - report.schedules_scanned;
        let page_limit = remaining.min(config.due_scan_batch_size);
        let due_entries = read_due_schedules(pool, log, cursor, page_limit).await?;
        if due_entries.is_empty() {
            break;
        }
        let fetched_full_page = due_entries.len() == page_limit;
        cursor = due_entries.last().map(|entry| entry.cursor());

        for entry in due_entries {
            report.schedules_scanned += 1;
            fire_due_schedule_guarded(
                entry.schedule_name_id,
                fire_schedule_slot_with_codec(
                    pool,
                    log,
                    notice_pump,
                    entry.schedule_name_id,
                    config.fire_batch_size,
                    codec.as_deref(),
                ),
                &mut report,
                &mut refused,
            )
            .await;
        }

        if !fetched_full_page {
            break;
        }
        if report.schedules_scanned >= config.max_schedules_per_tick {
            report.has_more_due = true;
            break;
        }
    }

    Ok(TickWithRefusals { report, refused })
}

/// Runs one schedule's fire future behind a panic boundary so a panic in one
/// schedule never halts the remaining due schedules in the tick or kills the
/// scheduler loop.
async fn fire_due_schedule_guarded<Fut>(
    schedule_name_id: i32,
    fire: Fut,
    report: &mut SchedulerTickReport,
    refused: &mut Vec<RefusedFire>,
) where
    Fut: std::future::Future<Output = Result<FireScheduleSlotOutcome, ScheduleError>>,
{
    match crate::caught_future::caught(fire).await {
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
            if has_more_due {
                report.has_more_due = true;
            }
            for slot in slots {
                match slot {
                    FireSlotOutcome::Fired { .. } => report.slots_fired += 1,
                    FireSlotOutcome::AlreadyFired { .. } => report.slots_already_fired += 1,
                    FireSlotOutcome::Refused { cause, .. } => {
                        report.slots_refused += 1;
                        refused.push(RefusedFire {
                            schedule_name_id,
                            cause,
                        });
                    }
                    FireSlotOutcome::Deferred { .. } => {}
                }
            }
        }
        Ok(Err(error)) => {
            tracing::warn!(
                schedule_name_id,
                error = %error,
                "scheduler failed to process schedule {schedule_name_id}: {error}",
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
                cause = %cause,
                "panic in the fire of schedule {schedule_name_id}: {cause}; continuing with remaining schedules",
            );
            report.failures.push(SchedulerTickFailure {
                schedule_name_id,
                error: format!("panic: {cause}"),
            });
        }
    }
}

/// Long-running 0.9.0 scheduler loop wrapping [`run_scheduler_tick`] and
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
    pub(crate) fn new(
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
    pub(crate) fn with_codec(mut self, codec: Option<Arc<dyn ValueCodec>>) -> Self {
        self.codec = codec;
        self
    }

    /// The service with `telemetry`: each fire that a tick refused counts
    /// under its schedule and cause.
    pub(crate) fn with_telemetry(mut self, telemetry: WorkerTelemetry) -> Self {
        self.telemetry = telemetry;
        self
    }

    pub const fn config(&self) -> &SchedulerConfig {
        &self.config
    }

    pub fn stop_handle(&self) -> SchedulerStop {
        self.stop.clone()
    }

    /// Synchronize code-owned schedules prior to entering the tick loop.
    pub async fn sync_code_schedules(
        &self,
        schedules: &[CodeScheduleInput],
        codec: Option<&dyn ValueCodec>,
    ) -> Result<SyncCodeSchedulesOutcome, ScheduleError> {
        sync_code_schedules(&self.pool, self.log, schedules, codec).await
    }

    /// Run one bounded scheduler tick.
    pub async fn tick(&self) -> Result<SchedulerTickReport, BrokerError> {
        let tick = run_scheduler_tick_with_refusals(
            &self.pool,
            self.log,
            Some(&self.notice_pump),
            &self.config,
            self.codec.clone(),
        )
        .await?;
        count_refused_fires(&self.pool, self.log, &self.telemetry, &tick.refused).await;
        Ok(tick.report)
    }

    /// Run the scheduler loop until [`SchedulerStop::stop`] is signaled.
    pub async fn run(&self) {
        let interval = self.config.check_interval();
        while !self.stop.is_stopped() {
            let sleep_after = match self.tick().await {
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
    use chrono::Utc;

    use super::*;

    #[tokio::test]
    async fn a_panic_in_one_schedule_fire_is_reported_and_does_not_stop_the_remaining_schedules() {
        let mut report = SchedulerTickReport::default();
        let mut refused = Vec::new();

        fire_due_schedule_guarded(
            101,
            async {
                if true {
                    panic!("boom from str");
                }
                Ok(FireScheduleSlotOutcome::NotFoundOrRemoved)
            },
            &mut report,
            &mut refused,
        )
        .await;

        fire_due_schedule_guarded(
            102,
            async {
                if true {
                    panic!("boom {}", 42);
                }
                Ok(FireScheduleSlotOutcome::NotFoundOrRemoved)
            },
            &mut report,
            &mut refused,
        )
        .await;

        fire_due_schedule_guarded(
            103,
            async {
                Ok(FireScheduleSlotOutcome::Processed {
                    slots: vec![FireSlotOutcome::Fired {
                        fire_time: Utc::now(),
                        run: crate::broker::schedules::FiredRun::Task {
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
            &mut refused,
        )
        .await;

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
        assert!(refused.is_empty());
    }
}
