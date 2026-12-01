//! The steps of one `horsies upgrade` run over an [`UpgradePort`]: the
//! database ([`super::database::DatabaseUpgrade`]), or a script in a test.
//! The module documentation of [`super`] lists the steps.

use std::time::Duration;

use tokio::time::{sleep, Instant};
use tokio_util::sync::CancellationToken;

use super::{
    advance_wait_bound, start_step, AdvanceRequester, BeginAnswer, DrainLedger, DrainVerdict,
    HolderTake, InterruptedAt, LinelessRead, RequestAnswer, StartRefusal, StartStep, UpgradeError,
    UpgradeOutcome, WaitedRead, START_DECISIONS,
};
use crate::broker::migrations::AdvanceSettle;
use crate::broker::release_line::boot::WithdrawAnswer;
use crate::broker::release_line::{LineReading, LineStage, ReleaseLine};
use crate::worker::liveness::LIVENESS_PROBE_INTERVAL;

/// The statements and the install of one run. Each method is one step on
/// the run's own session (the advance holder session), except
/// [`UpgradePort::install`], which takes the install lock on a session of
/// its own. Each statement is bounded by the caller work deadline.
pub(crate) trait UpgradePort {
    /// Try the advance holder lock, with no wait.
    async fn take_holder(&mut self) -> Result<HolderTake, UpgradeError>;

    /// Release the advance holder lock that this session holds.
    async fn release_holder(&mut self) -> Result<(), UpgradeError>;

    /// One read of the stored line.
    async fn read_line(&mut self) -> Result<LineReading, UpgradeError>;

    /// The live workers of a database with no release line.
    async fn lineless_workers(&mut self) -> Result<LinelessRead, UpgradeError>;

    /// `horsies_request_line_advance(from, to, run identity)`.
    async fn request_advance(
        &mut self,
        from: ReleaseLine,
        to: ReleaseLine,
    ) -> Result<RequestAnswer, UpgradeError>;

    /// `horsies_withdraw_line_advance(to)`.
    async fn withdraw(&mut self, to: ReleaseLine) -> Result<WithdrawAnswer, UpgradeError>;

    /// `horsies_live_workers_below_line(line, batch)`.
    async fn waited_workers(&mut self, line: ReleaseLine) -> Result<WaitedRead, UpgradeError>;

    /// `horsies_begin_line_migration(to)` in its own transaction with
    /// `lock_timeout` set.
    async fn begin_migration(&mut self, to: ReleaseLine) -> Result<BeginAnswer, UpgradeError>;

    /// The install under the install lock, with the upgrade's rule.
    async fn install(&mut self) -> Result<(), UpgradeError>;

    /// `horsies_settle_line_advance(to)` alone, in its own transaction with
    /// `lock_timeout` set.
    async fn settle_alone(&mut self, to: ReleaseLine) -> Result<AdvanceSettle, UpgradeError>;
}

/// The advance wait while no read returned a waited worker: two probe
/// intervals, so a worker that took its lock between the last read and the
/// step that writes `MIGRATING` (`WORKERS_LIVE`) is read once more and its
/// own bound joins the wait.
const EMPTY_DRAIN_WAIT: Duration = LIVENESS_PROBE_INTERVAL.saturating_mul(2);

/// One run of `horsies upgrade` for a build of line `own` over `port`, until
/// it settles, stops, or `cancel` is cancelled.
///
/// Errors: [`UpgradeError`]; each variant states what remains true.
pub(crate) async fn run_upgrade<P: UpgradePort>(
    port: &mut P,
    own: ReleaseLine,
    cancel: &CancellationToken,
) -> Result<UpgradeOutcome, UpgradeError> {
    interrupted_if(cancel, InterruptedAt::NothingWritten)?;
    match port.take_holder().await? {
        HolderTake::Taken | HolderTake::NoLineTable => {}
        HolderTake::HeldElsewhere { requested_by } => {
            return Err(UpgradeError::AdvanceInProgress { requested_by });
        }
    }
    for _decision in 0..START_DECISIONS {
        let reading = port.read_line().await?;
        match start_step(reading, own) {
            StartStep::FirstLine => return first_line(port, own, cancel).await,
            StartStep::SameLine => {
                interrupted_if(cancel, InterruptedAt::NothingWritten)?;
                port.install().await?;
                return Ok(UpgradeOutcome::AlreadySettled { line: own });
            }
            StartStep::Request { from } => {
                interrupted_if(cancel, InterruptedAt::NothingWritten)?;
                match port.request_advance(from, own).await? {
                    RequestAnswer::Requested | RequestAnswer::AlreadyRequested => {}
                    RequestAnswer::NotSettledAtFrom => return Err(UpgradeError::LineChanged),
                }
                return drain_then_migrate(port, from, own, cancel).await;
            }
            StartStep::Drain { from } => {
                return drain_then_migrate(port, from, own, cancel).await;
            }
            StartStep::Migrate { from } => return migrate(port, from, own, cancel).await,
            StartStep::Withdraw { stale_to } => {
                interrupted_if(cancel, InterruptedAt::NothingWritten)?;
                withdraw_stale(port, stale_to).await?;
            }
            StartStep::Stop(StartRefusal::Newer { stored }) => {
                return Err(UpgradeError::ReleaseLineNewer { stored, own });
            }
            StartStep::Stop(StartRefusal::Conflict { migrating_to }) => {
                return Err(UpgradeError::AdvanceConflict { migrating_to, own });
            }
        }
    }
    Err(UpgradeError::LineChanged)
}

/// `Err(Interrupted { at })` when `cancel` is cancelled. Pure.
fn interrupted_if(cancel: &CancellationToken, at: InterruptedAt) -> Result<(), UpgradeError> {
    match cancel.is_cancelled() {
        true => Err(UpgradeError::Interrupted { at }),
        false => Ok(()),
    }
}

/// The withdraw of an abandoned request to another line: release the
/// holder lock (the withdraw answers `HOLDER_LIVE` while any session holds
/// it), withdraw, take the holder lock again.
///
/// Errors: [`UpgradeError::AdvanceInProgress`] when another run took the
/// holder lock in between (the request may then be withdrawn or kept by
/// that run); [`UpgradeError::LineChanged`] when the withdraw answered
/// `HOLDER_LIVE` or `MIGRATION_STARTED` (another run took the advance);
/// the errors of the port.
async fn withdraw_stale<P: UpgradePort>(
    port: &mut P,
    stale_to: ReleaseLine,
) -> Result<(), UpgradeError> {
    port.release_holder().await?;
    let withdrawn = port.withdraw(stale_to).await?;
    match port.take_holder().await? {
        HolderTake::Taken => {}
        HolderTake::HeldElsewhere { requested_by } => {
            return Err(UpgradeError::AdvanceInProgress { requested_by });
        }
        HolderTake::NoLineTable => return Err(UpgradeError::LineChanged),
    }
    match withdrawn {
        WithdrawAnswer::Withdrawn | WithdrawAnswer::NotRequested => {
            tracing::warn!(
                withdrawn_target = %stale_to,
                "an abandoned advance request to release line {stale_to} was withdrawn",
            );
            Ok(())
        }
        WithdrawAnswer::HolderLive | WithdrawAnswer::MigrationStarted => {
            Err(UpgradeError::LineChanged)
        }
    }
}

/// The path of a database with no release line: no live worker, then the
/// install of the chain with the first line.
async fn first_line<P: UpgradePort>(
    port: &mut P,
    own: ReleaseLine,
    cancel: &CancellationToken,
) -> Result<UpgradeOutcome, UpgradeError> {
    let live = port.lineless_workers().await?;
    if !live.workers.is_empty() {
        return Err(UpgradeError::WorkersWithoutReleaseLine {
            workers: live.workers,
            reach: live.reach,
        });
    }
    interrupted_if(cancel, InterruptedAt::NothingWritten)?;
    port.install().await?;
    match port.read_line().await? {
        LineReading::Stored {
            stage: LineStage::Settled { line },
            ..
        } if line == own => Ok(UpgradeOutcome::FirstLineSettled { line }),
        LineReading::NoSchema
        | LineReading::SchemaBeforeLine
        | LineReading::NotSettled
        | LineReading::Stored { .. } => Err(UpgradeError::LineChanged),
    }
}

/// Step 3 and step 4: the drain of the workers below `own`, then
/// `MIGRATING`, then step 5.
async fn drain_then_migrate<P: UpgradePort>(
    port: &mut P,
    from: ReleaseLine,
    own: ReleaseLine,
    cancel: &CancellationToken,
) -> Result<UpgradeOutcome, UpgradeError> {
    let draining = InterruptedAt::Draining { from, to: own };
    let started = Instant::now();
    let mut ledger = DrainLedger::default();
    let mut bound = EMPTY_DRAIN_WAIT;
    loop {
        interrupted_if(cancel, draining)?;
        let read_started = Instant::now();
        let read = port.waited_workers(own).await?;
        let read_ended = Instant::now();
        bound = advance_wait_bound(bound, &read.workers);
        log_waited(&read);
        match ledger.judge(&read, read_started, read_ended) {
            DrainVerdict::WorkersWithoutLine { workers } => {
                return Err(UpgradeError::WorkersWithoutReleaseLine {
                    workers,
                    reach: read.reach,
                });
            }
            DrainVerdict::Drained => {
                interrupted_if(cancel, draining)?;
                match port.begin_migration(own).await? {
                    BeginAnswer::Migrating => return migrate(port, from, own, cancel).await,
                    BeginAnswer::WorkersLive | BeginAnswer::LockWaitMet => {}
                    BeginAnswer::NotRequested | BeginAnswer::OtherTarget => {
                        return Err(UpgradeError::LineChanged);
                    }
                }
            }
            DrainVerdict::Waiting => {}
        }
        let waited = started.elapsed();
        if waited.saturating_add(LIVENESS_PROBE_INTERVAL) > bound {
            return Err(UpgradeError::OlderLineWorkersLive {
                workers: read.workers,
                reach: read.reach,
                waited,
            });
        }
        tokio::select! {
            () = cancel.cancelled() => {
                return Err(UpgradeError::Interrupted { at: draining });
            }
            () = sleep(LIVENESS_PROBE_INTERVAL) => {}
        }
    }
}

/// Logs each waited worker of one read.
fn log_waited(read: &WaitedRead) {
    for worker in &read.workers {
        tracing::info!(
            worker_id = %worker.worker_id,
            lock = ?worker.lock,
            record = ?worker.record,
            "horsies upgrade waits for a worker of an older release line",
        );
    }
}

/// Step 5: the install of the rest of the chain, then the settle alone when
/// the install settled nothing (no pending migration).
async fn migrate<P: UpgradePort>(
    port: &mut P,
    from: ReleaseLine,
    own: ReleaseLine,
    cancel: &CancellationToken,
) -> Result<UpgradeOutcome, UpgradeError> {
    interrupted_if(cancel, InterruptedAt::Migrating { from, to: own })?;
    port.install().await?;
    let settled = UpgradeOutcome::Settled { from, to: own };
    match port.read_line().await? {
        LineReading::Stored {
            stage: LineStage::Settled { line },
            ..
        } if line == own => Ok(settled),
        LineReading::Stored {
            stage: LineStage::Migrating { to, .. },
            ..
        } if to == own => match port.settle_alone(own).await? {
            AdvanceSettle::Settled => Ok(settled),
            AdvanceSettle::NotMigrating | AdvanceSettle::OtherTarget => {
                Err(UpgradeError::LineChanged)
            }
        },
        LineReading::NoSchema
        | LineReading::SchemaBeforeLine
        | LineReading::NotSettled
        | LineReading::Stored { .. } => Err(UpgradeError::LineChanged),
    }
}

/// The requester of a held advance from the `requested_by` column of the
/// stored line. Pure.
pub(crate) fn requester_of(requested_by: Option<String>) -> AdvanceRequester {
    match requested_by {
        Some(run) => AdvanceRequester::Recorded(run),
        None => AdvanceRequester::NotRecorded,
    }
}
