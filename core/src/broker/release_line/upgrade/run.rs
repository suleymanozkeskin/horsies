//! The steps of one `horsies upgrade` run over an [`UpgradePort`]: the
//! database ([`super::database::DatabaseUpgrade`]), or a script in a test.
//! The module documentation of [`super`] lists the steps.

use std::time::Duration;

use tokio::time::{sleep, Instant};
use tokio_util::sync::CancellationToken;

use super::{
    advance_wait_bound, start_step, AdvanceRequester, AdvanceState, AdvanceWithdrawn, BeginAnswer,
    DrainLedger, DrainVerdict, FinishEnd, HolderTake, LinelessRead, MigrationFailure,
    MigrationFailureRecord, RecordAnswer, RequestAnswer, StartRefusal, StartStep, UpgradeError,
    UpgradeOutcome, WaitedRead, WithdrawError, MIGRATING_LOCK_WAIT_TRIES, START_DECISIONS,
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
    /// The install ended with `error` because the server refused the text
    /// of an advance migration with a permanent SQLSTATE (`failure`): the
    /// same text meets the same refusal again.
    MigrationRefused {
        failure: MigrationFailure,
        error: UpgradeError,
    },
}

/// The error of the run for `failure`, the failure of a step taken in
/// `state`. Pure.
fn failed(failure: PortFailure, state: AdvanceState) -> UpgradeError {
    match failure {
        PortFailure::Statement(cause) => UpgradeError::DatabaseUnavailable { cause, state },
        PortFailure::RowDecode(error) => UpgradeError::RowDecode(error),
        PortFailure::Install(error) | PortFailure::MigrationRefused { error, .. } => error,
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

    /// The record of a refused advance migration that the stored line
    /// holds (`horsies_release_line_records()`).
    async fn read_migration_failure(&mut self) -> Result<MigrationFailureRecord, PortFailure>;

    /// `horsies_record_line_migration_failure(to, ...)`: record `failure`
    /// of the advance to `to`.
    async fn record_migration_failure(
        &mut self,
        to: ReleaseLine,
        failure: &MigrationFailure,
    ) -> Result<RecordAnswer, PortFailure>;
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
                // The request again: this run holds it, so the record of the
                // first read that found it with no holder is cleared, and the
                // abandonment grace of the older workers counts again.
                interrupted_if(cancel, nothing)?;
                let answer = port
                    .request_advance(from, own)
                    .await
                    .map_err(|f| failed(f, nothing))?;
                match answer {
                    RequestAnswer::AlreadyRequested | RequestAnswer::Requested => {}
                    RequestAnswer::NotSettledAtFrom => return Err(UpgradeError::LineChanged),
                }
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
/// applied them all). A migration that the server refused with a permanent
/// SQLSTATE is recorded on the stored line before the run ends
/// ([`record_refusal`]).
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
    let ran = match port.install().await {
        Ok(ran) => ran,
        Err(PortFailure::MigrationRefused { failure, error }) => {
            record_refusal(port, own, &failure).await;
            return Err(error);
        }
        Err(other) => return Err(failed(other, migrating)),
    };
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

/// Record `failure`, a refused migration of the advance to `own`, on the
/// stored line, so the workers of `own` stop trying the advance by
/// themselves. A record that fails or finds no `MIGRATING` to `own` is
/// logged: the error of the install stays the end of the run.
async fn record_refusal<P: UpgradePort>(
    port: &mut P,
    own: ReleaseLine,
    failure: &MigrationFailure,
) {
    match port.record_migration_failure(own, failure).await {
        Ok(RecordAnswer::Recorded) => tracing::error!(
            version = failure.version(),
            sqlstate = failure.sqlstate(),
            target_line = %own,
            "{failure}; the failure is recorded on the release line: workers of release line \
             {own} do not try the advance again; fix the cause, then run horsies upgrade",
        ),
        Ok(answer @ (RecordAnswer::NotMigrating | RecordAnswer::OtherTarget)) => tracing::warn!(
            version = failure.version(),
            target_line = %own,
            answer = ?answer,
            "{failure}; the stored line no longer migrates to release line {own}, so the failure \
             is not recorded",
        ),
        Err(record) => tracing::warn!(
            version = failure.version(),
            target_line = %own,
            record = ?record,
            "{failure}; the record of the failure on the release line failed; workers of release \
             line {own} may try the advance again",
        ),
    }
}

/// The finish of the advance from `from` to `own` by a worker of `own` that
/// found it `MIGRATING` with no holder: take the advance holder lock (no
/// wait), read the stored line and its failure record under it, then step 5
/// ([`migrate`]), which never ends early. The holder lock keeps a running
/// `horsies upgrade` and other workers out until the port ends.
///
/// - Another session holds the holder lock: [`FinishEnd::HolderLive`].
/// - Settled at `own` under the lock (another process finished it):
///   [`FinishEnd::Settled`].
/// - A refused migration recorded: [`FinishEnd::FailureRecorded`]; nothing
///   is written, so restarting workers run no DDL again.
/// - Else step 5: [`FinishEnd::Settled`], or its error.
///
/// Errors: [`UpgradeError::LineChanged`] when the line under the lock is
/// neither `MIGRATING` to `own` nor settled at `own`, or the line table is
/// gone; the errors of step 5 ([`UpgradeError::InstallFailed`],
/// [`UpgradeError::LockWaitExhausted`], [`UpgradeError::DatabaseUnavailable`],
/// [`UpgradeError::RowDecode`]).
///
/// # Panics
///
/// As [`migrate`].
pub(crate) async fn finish_advance<P: UpgradePort>(
    port: &mut P,
    own: ReleaseLine,
) -> Result<FinishEnd, UpgradeError> {
    let nothing = AdvanceState::NothingWritten;
    match port.take_holder().await.map_err(|f| failed(f, nothing))? {
        HolderTake::Taken => {}
        HolderTake::HeldElsewhere { .. } => return Ok(FinishEnd::HolderLive),
        HolderTake::NoLineTable => return Err(UpgradeError::LineChanged),
    }
    let from = match port.read_line().await.map_err(|f| failed(f, nothing))? {
        LineReading::Stored {
            stage: LineStage::Migrating { from, to },
            ..
        } if to == own => from,
        LineReading::Stored {
            stage: LineStage::Settled { line },
            ..
        } if line == own => return Ok(FinishEnd::Settled),
        LineReading::NoSchema
        | LineReading::SchemaBeforeLine
        | LineReading::NotSettled
        | LineReading::Stored { .. } => return Err(UpgradeError::LineChanged),
    };
    let migrating = AdvanceState::Migrating { from, to: own };
    match port
        .read_migration_failure()
        .await
        .map_err(|f| failed(f, migrating))?
    {
        MigrationFailureRecord::Recorded { failed_at, failure } => {
            return Ok(FinishEnd::FailureRecorded { failed_at, failure });
        }
        MigrationFailureRecord::NotRecorded => {}
    }
    let never_cancelled = CancellationToken::new();
    let _settled: UpgradeOutcome = migrate(port, from, own, &never_cancelled).await?;
    Ok(FinishEnd::Settled)
}

/// `horsies upgrade --withdraw` over `port`: one read of the stored line,
/// then, for a request, `horsies_withdraw_line_advance`, which withdraws it
/// only while no session holds the advance holder lock. The run takes no
/// holder lock, so it never withdraws a request that a running advance
/// holds, and a request with no holder is withdrawn at once (no grace).
///
/// Errors: [`WithdrawError`]: no request, a live holder, migrations that
/// started, a line that changed between the read and the withdraw, a
/// statement or a row.
pub(crate) async fn withdraw_advance<P: UpgradePort>(
    port: &mut P,
) -> Result<AdvanceWithdrawn, WithdrawError> {
    let (from, to) = match port.read_line().await.map_err(withdraw_failed)? {
        LineReading::Stored {
            stage: LineStage::AdvanceRequested { from, to },
            ..
        } => (from, to),
        LineReading::Stored {
            stage: LineStage::Migrating { from, to },
            ..
        } => return Err(WithdrawError::MigrationStarted { from, to }),
        reading @ (LineReading::NoSchema
        | LineReading::SchemaBeforeLine
        | LineReading::NotSettled
        | LineReading::Stored { .. }) => {
            return Err(WithdrawError::NotRequested {
                stored: reading.stored_line(),
            });
        }
    };
    match port.withdraw(to).await.map_err(withdraw_failed)? {
        WithdrawAnswer::Withdrawn => {
            tracing::warn!(
                from_line = %from,
                withdrawn_target = %to,
                "horsies upgrade --withdraw withdrew the advance request from release line {from} \
                 to {to}",
            );
            Ok(AdvanceWithdrawn { from, to })
        }
        WithdrawAnswer::HolderLive => match port.take_holder().await.map_err(withdraw_failed)? {
            HolderTake::HeldElsewhere { requested_by } => {
                Err(WithdrawError::AdvanceInProgress { requested_by })
            }
            // The holder ended between the withdraw and this try: this
            // session now holds the lock, and the port's end releases it.
            HolderTake::Taken | HolderTake::NoLineTable => Err(WithdrawError::LineChanged),
        },
        WithdrawAnswer::MigrationStarted => Err(WithdrawError::MigrationStarted { from, to }),
        WithdrawAnswer::NotRequested => Err(WithdrawError::LineChanged),
    }
}

/// The error of `horsies upgrade --withdraw` for a failed step. Pure.
fn withdraw_failed(failure: PortFailure) -> WithdrawError {
    match failure {
        PortFailure::Statement(cause) => WithdrawError::DatabaseUnavailable { cause },
        PortFailure::RowDecode(error) => WithdrawError::RowDecode(error),
        // The withdraw runs no install.
        PortFailure::Install(error) | PortFailure::MigrationRefused { error, .. } => {
            unreachable!("horsies upgrade --withdraw ran no install, and it failed: {error}")
        }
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
