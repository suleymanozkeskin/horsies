//! `<binary> upgrade`: advance the release line of the app's database to
//! the line of this build (Python `horsies upgrade`), through the core
//! operation `PostgresBroker::upgrade`.
//!
//! - Run it once per contract change, before the workers of the new build
//!   start (for example as a pre-upgrade job). Workers of the older line
//!   drain and exit with code 82; the command waits for them, runs the
//!   migrations and settles.
//! - `SIGTERM` and `SIGINT` cancel the run at its next safe point; the
//!   report names what stays, and a rerun continues.
//! - Exit status 0 with the report on stdout when the database is at this
//!   build's line; 1 with the report on stderr otherwise.
//! - `<binary> upgrade --withdraw` withdraws an advance request that no
//!   running `horsies upgrade` holds, at once (the core operation
//!   `PostgresBroker::withdraw_advance`): exit status 0 when it withdrew one,
//!   1 otherwise. It never withdraws a held request, nor one whose
//!   migrations started.

use horsies_core::handle::HandleClose;
use horsies_core::{
    upgrade_connect_failed_report, upgrade_report, UpgradeCancel, UpgradeError, UpgradeOutcome,
    UpgradeReport,
};

use crate::check::live_check_handle;
use crate::process_state::refuse_in_a_fork;
use crate::signals::stop_on_signals;
use crate::{withdraw_report, AdvanceWithdrawn, Horsies, ValidationReport, WithdrawError};

/// Why the run did not start.
#[derive(Debug)]
pub(super) enum UpgradeNotRun {
    /// The config does not build a handle.
    Config(ValidationReport),
    /// The handle did not connect.
    Connect(horsies_core::BrokerError),
}

/// Run `horsies upgrade` for the database of `app` on a handle of its own,
/// which it closes at the end. `SIGTERM` and `SIGINT` cancel the run.
///
/// Errors: [`UpgradeNotRun`].
///
/// # Panics
///
/// In a process that was forked without `exec` after the core's process
/// runtime started. Nothing connected.
pub(super) async fn upgrade(
    app: &Horsies,
) -> Result<Result<UpgradeOutcome, UpgradeError>, UpgradeNotRun> {
    refuse_in_a_fork(format_args!("upgrade"));
    let handle = live_check_handle(app.config()).map_err(UpgradeNotRun::Config)?;
    let cancel = UpgradeCancel::new();
    let on_signal = cancel.clone();
    let signals = tokio::spawn(stop_on_signals("upgrade", move || on_signal.cancel()));
    let ended = match handle.broker().await {
        Ok(broker) => Ok(broker.upgrade(&cancel).await),
        Err(error) => Err(UpgradeNotRun::Connect(error)),
    };
    signals.abort();
    let _closed: HandleClose = handle.close().await;
    ended
}

/// Run `horsies upgrade --withdraw` for the database of `app` on a handle
/// of its own, which it closes at the end. Two statements, each within the
/// caller work deadline; no signal handler.
///
/// Errors: [`UpgradeNotRun`].
///
/// # Panics
///
/// In a process that was forked without `exec` after the core's process
/// runtime started. Nothing connected.
pub(super) async fn withdraw(
    app: &Horsies,
) -> Result<Result<AdvanceWithdrawn, WithdrawError>, UpgradeNotRun> {
    refuse_in_a_fork(format_args!("upgrade --withdraw"));
    let handle = live_check_handle(app.config()).map_err(UpgradeNotRun::Config)?;
    let ended = match handle.broker().await {
        Ok(broker) => Ok(broker.withdraw_advance().await),
        Err(error) => Err(UpgradeNotRun::Connect(error)),
    };
    let _closed: HandleClose = handle.close().await;
    ended
}

/// The report of a run of `horsies upgrade --withdraw`. Pure.
pub(super) fn withdraw_report_of(
    ran: &Result<Result<AdvanceWithdrawn, WithdrawError>, UpgradeNotRun>,
) -> UpgradeReport {
    match ran {
        Ok(ended) => withdraw_report(ended),
        Err(not_run) => not_run_report(not_run),
    }
}

/// The report of a run that did not start. Pure.
pub(super) fn not_run_report(not_run: &UpgradeNotRun) -> UpgradeReport {
    match not_run {
        UpgradeNotRun::Config(report) => UpgradeReport::Refused {
            outcome: "CONFIG_REFUSED",
            text: format!(
                "horsies upgrade: CONFIG_REFUSED: invalid application configuration: {report}; \
                 nothing was written"
            ),
        },
        UpgradeNotRun::Connect(error) => upgrade_connect_failed_report(error),
    }
}

/// The report of a run. Pure.
pub(super) fn report_of(
    ran: &Result<Result<UpgradeOutcome, UpgradeError>, UpgradeNotRun>,
) -> UpgradeReport {
    match ran {
        Ok(ended) => upgrade_report(ended),
        Err(not_run) => not_run_report(not_run),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use horsies_core::AdvanceState;

    #[test]
    fn every_error_of_a_run_is_refused_with_its_name() {
        let interrupted = report_of(&Ok(Err(UpgradeError::Interrupted {
            at: AdvanceState::NothingWritten,
        })));
        assert!(
            matches!(&interrupted, UpgradeReport::Refused { outcome: "INTERRUPTED", text }
                if text.ends_with("nothing was written")),
            "{interrupted:?}"
        );
        let changed = report_of(&Ok(Err(UpgradeError::LineChanged)));
        assert!(
            matches!(
                &changed,
                UpgradeReport::Refused {
                    outcome: "LINE_CHANGED",
                    ..
                }
            ),
            "{changed:?}"
        );
    }

    #[test]
    fn a_withdraw_reports_its_end_and_a_withdraw_that_did_not_connect_wrote_nothing() {
        let line = horsies_core::RELEASE_LINE;
        let withdrawn = withdraw_report_of(&Ok(Ok(AdvanceWithdrawn {
            from: line,
            to: line,
        })));
        assert!(
            matches!(&withdrawn, UpgradeReport::Done { outcome: "WITHDRAWN", text }
                if text.starts_with("horsies upgrade --withdraw: WITHDRAWN: ")),
            "{withdrawn:?}"
        );
        let in_progress = withdraw_report_of(&Ok(Err(WithdrawError::AdvanceInProgress {
            requested_by: horsies_core::AdvanceRequester::NotRecorded,
        })));
        assert!(
            matches!(
                &in_progress,
                UpgradeReport::Refused {
                    outcome: "ADVANCE_IN_PROGRESS",
                    ..
                }
            ),
            "{in_progress:?}"
        );
        let not_connected = withdraw_report_of(&Err(UpgradeNotRun::Connect(
            horsies_core::BrokerError::ListenerClosed,
        )));
        assert!(
            matches!(&not_connected, UpgradeReport::Refused { outcome: "CONNECT_FAILED", text }
                if text.ends_with("nothing was written")),
            "{not_connected:?}"
        );
    }

    #[test]
    fn a_run_that_did_not_connect_is_refused_and_wrote_nothing() {
        let report = report_of(&Err(UpgradeNotRun::Connect(
            horsies_core::BrokerError::ListenerClosed,
        )));
        assert!(
            matches!(&report, UpgradeReport::Refused { outcome: "CONNECT_FAILED", text }
                if text.ends_with("nothing was written")),
            "{report:?}"
        );
    }
}
