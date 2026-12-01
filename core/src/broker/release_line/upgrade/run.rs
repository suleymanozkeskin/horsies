//! The steps of one `horsies upgrade` run over an [`UpgradePort`]: the
//! database ([`super::database::DatabaseUpgrade`]), or a script in a test.
//! The module documentation of [`super`] lists the steps.

use std::time::Duration;

use tokio::time::{sleep, Instant};
use tokio_util::sync::CancellationToken;

use super::{
    advance_wait_bound, start_step, AdvanceRequester, AdvanceState, BeginAnswer, DrainLedger,
    DrainVerdict, HolderTake, LinelessRead, RequestAnswer, StartRefusal, StartStep, UpgradeError,
    UpgradeOutcome, WaitedRead, MIGRATING_LOCK_WAIT_TRIES, START_DECISIONS,
};
use crate::broker::core_rows::RowDecodeError;
use crate::broker::migrations::{AdvanceSettle, InstallRan};
use crate::broker::release_line::boot::WithdrawAnswer;
use crate::broker::release_line::{LineReading, LineStage, ReleaseLine};
use crate::db::StatementFailure;
use crate::worker::liveness::LIVENESS_PROBE_INTERVAL;

/// How one step of the port failed.
#[derive(Debug)]
pub(crate) enum PortFailure {
    /// A statement failed.
    Statement(StatementFailure),
    /// A row did not decode.
    RowDecode(RowDecodeError),
    /// The install ended with this error, in its own terms.
    Install(UpgradeError),
}

/// The error of the run for `failure`, the failure of a step taken in
/// `state`. Pure.
fn failed(failure: PortFailure, state: AdvanceState) -> UpgradeError {
    match failure {
        PortFailure::Statement(cause) => UpgradeError::DatabaseUnavailable { cause, state },
        PortFailure::RowDecode(error) => UpgradeError::RowDecode(error),
        PortFailure::Install(error) => error,
    }
}

/// The statements and the install of one run. Each method is one step on
/// the run's own session (the advance holder session), except
/// [`UpgradePort::install`], which takes the install lock on a session of
/// its own. Each statement is bounded by the caller work deadline.
pub(crate) trait UpgradePort {
    /// Try the advance holder lock, with no wait.
    async fn take_holder(&mut self) -> Result<HolderTake, PortFailure>;

    /// Release the advance holder lock that this session holds.
    async fn release_holder(&mut self) -> Result<(), PortFailure>;

    /// One read of the stored line.
    async fn read_line(&mut self) -> Result<LineReading, PortFailure>;

    /// The live workers of a database with no release line, read as
    /// `reading`.
    async fn lineless_workers(&mut self, reading: LineReading)
        -> Result<LinelessRead, PortFailure>;

    /// `horsies_request_line_advance(from, to, run identity)`.
    async fn request_advance(
        &mut self,
        from: ReleaseLine,
        to: ReleaseLine,
    ) -> Result<RequestAnswer, PortFailure>;

    /// `horsies_withdraw_line_advance(to)`.
    async fn withdraw(&mut self, to: ReleaseLine) -> Result<WithdrawAnswer, PortFailure>;

    /// `horsies_live_workers_below_line(line, batch)`.
    async fn waited_workers(&mut self, line: ReleaseLine) -> Result<WaitedRead, PortFailure>;

    /// `horsies_begin_line_migration(to)` in its own transaction with
    /// `lock_timeout` set.
    async fn begin_migration(&mut self, to: ReleaseLine) -> Result<BeginAnswer, PortFailure>;

    /// The install under the install lock, with the upgrade's rule: whether
    /// it applied a migration.
    async fn install(&mut self) -> Result<InstallRan, PortFailure>;

    /// `horsies_settle_line_advance(to)` alone, in its own transaction with
    /// `lock_timeout` set.
    async fn settle_alone(&mut self, to: ReleaseLine) -> Result<AdvanceSettle, PortFailure>;
}

/// Whether the run holds the advance holder lock.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Holder {
    Held,
    /// Step 1 found no line table, so no key function and no request.
    NotTaken,
}

/// One run of `horsies upgrade` for a build of line `own` over `port`, until
/// it settles, stops, or `cancel` is cancelled. `slack` is the observation
/// slack of the advance wait ([`super::drain_observation_slack`]).
///
/// Errors: [`UpgradeError`]; each variant states what remains true.
///
/// # Panics
///
/// When the install applied migrations of the advance and the line is
/// still `MIGRATING` to `own`: the last migration's transaction did not
/// settle the advance (a defect of the install, not an outcome).
pub(crate) async fn run_upgrade<P: UpgradePort>(
    port: &mut P,
    own: ReleaseLine,
    slack: Duration,
    cancel: &CancellationToken,
) -> Result<UpgradeOutcome, UpgradeError> {
    let nothing = AdvanceState::NothingWritten;
    interrupted_if(cancel, nothing)?;
    let mut holder = match port.take_holder().await.map_err(|f| failed(f, nothing))? {
        HolderTake::Taken => Holder::Held,
        HolderTake::NoLineTable => Holder::NotTaken,
        HolderTake::HeldElsewhere { requested_by } => {
            return Err(UpgradeError::AdvanceInProgress { requested_by });
        }
    };
    for _decision in 0..START_DECISIONS {
        let reading = port.read_line().await.map_err(|f| failed(f, nothing))?;
        holder = hold_for(port, reading, holder).await?;
        match start_step(reading, own) {
            StartStep::FirstLine => return first_line(port, reading, own, cancel).await,
            StartStep::SameLine => {
                interrupted_if(cancel, nothing)?;
                let _ran: InstallRan = port.install().await.map_err(|f| failed(f, nothing))?;
                return Ok(UpgradeOutcome::AlreadySettled { line: own });
            }
            StartStep::Request { from } => {
                interrupted_if(cancel, nothing)?;
                let answer = port
                    .request_advance(from, own)
                    .await
                    .map_err(|f| failed(f, nothing))?;
                match answer {
                    RequestAnswer::Requested | RequestAnswer::AlreadyRequested => {}
                    RequestAnswer::NotSettledAtFrom => return Err(UpgradeError::LineChanged),
                }
                return drain_then_migrate(port, from, own, slack, cancel).await;
            }
            StartStep::Drain { from } => {
                return drain_then_migrate(port, from, own, slack, cancel).await;
            }
            StartStep::Migrate { from } => return migrate(port, from, own, cancel).await,
            StartStep::Withdraw { stale_to } => {
                interrupted_if(cancel, nothing)?;
                withdraw_stale(port, stale_to).await?;
            }
            StartStep::Stop(StartRefusal::Newer { stored }) => {
                return Err(UpgradeError::ReleaseLineNewer {
                    stored,
                    own_line: own,
                });
            }
            StartStep::Stop(StartRefusal::Conflict { migrating_to }) => {
                return Err(UpgradeError::AdvanceConflict {
                    migrating_to,
                    own_line: own,
                });
            }
        }
    }
    Err(UpgradeError::LineChanged)
}

/// The holder after a read of step 2: a run that found no line table at
/// step 1 and now reads a stored line (another build installed it in
/// between) takes the holder lock before any write.
///
/// Errors: [`UpgradeError::AdvanceInProgress`] when another session holds
/// it; [`UpgradeError::LineChanged`] when the key function is gone again;
/// the errors of the port. Nothing was written.
async fn hold_for<P: UpgradePort>(
    port: &mut P,
    reading: LineReading,
    holder: Holder,
) -> Result<Holder, UpgradeError> {
    match (holder, reading) {
        (Holder::Held, _)
        | (
            Holder::NotTaken,
            LineReading::NoSchema | LineReading::SchemaBeforeLine | LineReading::NotSettled,
        ) => Ok(holder),
        (Holder::NotTaken, LineReading::Stored { .. }) => {
            let nothing = AdvanceState::NothingWritten;
            match port.take_holder().await.map_err(|f| failed(f, nothing))? {
                HolderTake::Taken => Ok(Holder::Held),
                HolderTake::HeldElsewhere { requested_by } => {
                    Err(UpgradeError::AdvanceInProgress { requested_by })
                }
                HolderTake::NoLineTable => Err(UpgradeError::LineChanged),
            }
        }
    }
}

/// `Err(Interrupted { at })` when `cancel` is cancelled.
fn interrupted_if(cancel: &CancellationToken, at: AdvanceState) -> Result<(), UpgradeError> {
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
    let nothing = AdvanceState::NothingWritten;
    port.release_holder()
        .await
        .map_err(|f| failed(f, nothing))?;
    let withdrawn = port
        .withdraw(stale_to)
        .await
        .map_err(|f| failed(f, nothing))?;
    match port.take_holder().await.map_err(|f| failed(f, nothing))? {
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

/// The path of a database with no release line, read as `reading`: no
/// live worker, then the install of the chain with the first line.
async fn first_line<P: UpgradePort>(
    port: &mut P,
    reading: LineReading,
    own: ReleaseLine,
    cancel: &CancellationToken,
) -> Result<UpgradeOutcome, UpgradeError> {
    let nothing = AdvanceState::NothingWritten;
    let live = port
        .lineless_workers(reading)
        .await
        .map_err(|f| failed(f, nothing))?;
    if !live.workers.is_empty() {
        return Err(UpgradeError::WorkersWithoutReleaseLine {
            workers: live.workers,
            reach: live.reach,
            state: nothing,
        });
    }
    interrupted_if(cancel, nothing)?;
    let _ran: InstallRan = port.install().await.map_err(|f| failed(f, nothing))?;
    match port.read_line().await.map_err(|f| failed(f, nothing))? {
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
/// `MIGRATING` (at most [`MIGRATING_LOCK_WAIT_TRIES`] tries that meet the
/// lock wait), then step 5. The advance wait is the largest bound of every
/// waited worker seen, plus `slack`.
async fn drain_then_migrate<P: UpgradePort>(
    port: &mut P,
    from: ReleaseLine,
    own: ReleaseLine,
    slack: Duration,
    cancel: &CancellationToken,
) -> Result<UpgradeOutcome, UpgradeError> {
    let draining = AdvanceState::Draining { from, to: own };
    let started = Instant::now();
    let mut ledger = DrainLedger::default();
    let mut worker_bound = Duration::ZERO;
    let mut lock_waits_met: u32 = 0;
    loop {
        interrupted_if(cancel, draining)?;
        let read_started = Instant::now();
        let read = port
            .waited_workers(own)
            .await
            .map_err(|f| failed(f, draining))?;
        let read_ended = Instant::now();
        worker_bound = advance_wait_bound(worker_bound, &read.workers);
        log_waited(&read);
        match ledger.judge(&read, read_started, read_ended) {
            DrainVerdict::WorkersWithoutLine { workers } => {
                return Err(UpgradeError::WorkersWithoutReleaseLine {
                    workers,
                    reach: read.reach,
                    state: draining,
                });
            }
            DrainVerdict::Drained => {
                interrupted_if(cancel, draining)?;
                match port
                    .begin_migration(own)
                    .await
                    .map_err(|f| failed(f, draining))?
                {
                    BeginAnswer::Migrating => return migrate(port, from, own, cancel).await,
                    BeginAnswer::WorkersLive => {}
                    BeginAnswer::LockWaitMet { lock_wait } => {
                        lock_waits_met = lock_waits_met.saturating_add(1);
                        if lock_waits_met >= MIGRATING_LOCK_WAIT_TRIES {
                            return Err(UpgradeError::LineTableLockWaitExhausted {
                                attempts: lock_waits_met,
                                lock_wait,
                                from,
                                to: own,
                            });
                        }
                    }
                    BeginAnswer::NotRequested | BeginAnswer::OtherTarget => {
                        return Err(UpgradeError::LineChanged);
                    }
                }
            }
            DrainVerdict::Waiting => {}
        }
        let waited = started.elapsed();
        if waited.saturating_add(LIVENESS_PROBE_INTERVAL) > worker_bound.saturating_add(slack) {
            return Err(UpgradeError::OlderLineWorkersLive {
                workers: read.workers,
                reach: read.reach,
                waited,
                from,
                to: own,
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

/// Step 5: the install of the rest of the chain; the settle alone only when
/// the install applied no migration (the advance has none, or an earlier run
/// applied them all).
///
/// # Panics
///
/// When the install applied migrations and the line is still `MIGRATING`
/// to `own` (see [`run_upgrade`]).
async fn migrate<P: UpgradePort>(
    port: &mut P,
    from: ReleaseLine,
    own: ReleaseLine,
    cancel: &CancellationToken,
) -> Result<UpgradeOutcome, UpgradeError> {
    let migrating = AdvanceState::Migrating { from, to: own };
    interrupted_if(cancel, migrating)?;
    let ran = port.install().await.map_err(|f| failed(f, migrating))?;
    let settled = UpgradeOutcome::Settled { from, to: own };
    let reading = port.read_line().await.map_err(|f| failed(f, migrating))?;
    match (reading, ran) {
        (
            LineReading::Stored {
                stage: LineStage::Settled { line },
                ..
            },
            _,
        ) if line == own => Ok(settled),
        (
            LineReading::Stored {
                stage: LineStage::Migrating { to, .. },
                ..
            },
            InstallRan::NoMigration,
        ) if to == own => {
            match port
                .settle_alone(own)
                .await
                .map_err(|f| failed(f, migrating))?
            {
                AdvanceSettle::Settled => Ok(settled),
                AdvanceSettle::NotMigrating | AdvanceSettle::OtherTarget => {
                    Err(UpgradeError::LineChanged)
                }
            }
        }
        (
            LineReading::Stored {
                stage: LineStage::Migrating { to, .. },
                ..
            },
            InstallRan::Migrations,
        ) if to == own => panic!(
            "install defect: the install applied migrations of the advance to release line {own} \
             and the line is still MIGRATING: the transaction of the last migration did not \
             settle the advance"
        ),
        (
            LineReading::NoSchema
            | LineReading::SchemaBeforeLine
            | LineReading::NotSettled
            | LineReading::Stored { .. },
            _,
        ) => Err(UpgradeError::LineChanged),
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
