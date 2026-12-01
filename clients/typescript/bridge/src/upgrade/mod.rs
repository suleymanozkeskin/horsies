//! `newUpgradeCancel`, `runUpgrade` and `UpgradeCancel.cancel`: the core
//! operation of `horsies upgrade` (`PostgresBroker::upgrade`) inside a Node
//! or Bun process (the model: the Rust client's `cli/upgrade.rs` and the
//! Python bridge's `CoreHandle.upgrade`).
//!
//! - `newUpgradeCancel()`: pure; starts no core. The cancel of one run. It
//!   holds the core's `UpgradeCancel`, so the run and the stop signal of
//!   JavaScript share one token across the two calls.
//! - `runUpgrade(handle, cancel)`: a service run on the core's process
//!   runtime. It connects the handle's broker (no schema install of the
//!   handle: the run does its own install) and runs the upgrade until it
//!   ends. Every wait of the run is bounded in the core. It takes no slot
//!   of the bound of calls in flight. It answers the core's report
//!   (`upgrade_report`, or `upgrade_connect_failed_report` when the broker
//!   did not connect): the outcome name and the text, the same text for
//!   every client. Before it answers, it writes the outcome name as the
//!   last record of the run to the logger `horsies.cli`.
//! - `withdrawUpgrade(handle)`: a service run as `runUpgrade`, for
//!   `horsies upgrade --withdraw` (`PostgresBroker::withdraw_advance`): one
//!   read of the stored line and, for an advance request that no run holds,
//!   its withdraw. It answers the core's report (`withdraw_report`, or
//!   `upgrade_connect_failed_report`) as the same record. It has no cancel:
//!   the core operation is one read and one statement.
//! - `UpgradeCancel.cancel()`: idempotent, returns at once, any thread. The
//!   run ends at its next safe point (before a write, during a wait) with
//!   `INTERRUPTED`; an install that started runs to its end. A cancel
//!   before the run ends the run at its first safe point.

use horsies_core::{
    upgrade_connect_failed_report, upgrade_report, withdraw_report, UpgradeReport,
};
use napi::bindgen_prelude::Object;
use napi::Env;
use napi_derive::napi;

use crate::call::guard::sync_call;
use crate::call::service_run::spawn_service_run;
use crate::call::thrown::Envelope;
use crate::handle::core_handle::{BrokerConnection, CoreHandle};

/// The subject of `newUpgradeCancel` in its refusals.
const CANCEL_NEW_SUBJECT: &str = "new_upgrade_cancel";

/// The subject of the run, in its refusals.
const RUN_SUBJECT: &str = "run_upgrade";

/// The subject of the withdraw, in its refusals.
const WITHDRAW_SUBJECT: &str = "withdraw_upgrade";

/// The subject of a cancel.
const CANCEL_SUBJECT: &str = "UpgradeCancel.cancel";

/// The logger of the last record of a run, as the Rust client's CLI writes
/// it.
const END_LOGGER: &str = "horsies.cli";

/// The cancel of one `horsies upgrade` run. JavaScript gets it from
/// `newUpgradeCancel`; it has no constructor.
#[napi]
#[derive(Debug)]
pub struct UpgradeCancel {
    cancel: horsies_core::UpgradeCancel,
}

impl UpgradeCancel {
    /// A cancel that no one has cancelled.
    fn new_cancel() -> Self {
        Self {
            cancel: horsies_core::UpgradeCancel::new(),
        }
    }

    /// The core cancel that a run reads: a clone of the same token.
    fn run_cancel(&self) -> horsies_core::UpgradeCancel {
        self.cancel.clone()
    }
}

#[napi]
impl UpgradeCancel {
    /// Cancel the run at its next safe point. Idempotent; any thread;
    /// returns at once.
    #[napi(ts_return_type = "NativeEnvelope<undefined>")]
    pub fn cancel(&self) -> Envelope<()> {
        sync_call(CANCEL_SUBJECT, || {
            self.cancel.cancel();
            Envelope::Value(())
        })
    }
}

/// A new cancel of one run. Pure: starts no core.
#[napi(ts_return_type = "NativeEnvelope<UpgradeCancel>")]
pub fn new_upgrade_cancel() -> Envelope<UpgradeCancel> {
    sync_call(CANCEL_NEW_SUBJECT, || {
        Envelope::Value(UpgradeCancel::new_cancel())
    })
}

/// How a run ended: the core's report.
#[napi(
    discriminant = "kind",
    discriminant_case = "camelCase",
    object_from_js = false
)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum UpgradeEnded {
    /// The database is at this build's release line: `SETTLED`,
    /// `FIRST_LINE_SETTLED` or `ALREADY_SETTLED`. The text is for stdout.
    Done { outcome: String, text: String },
    /// The run did not settle this build's line. The text names what stays
    /// and is for stderr.
    Refused { outcome: String, text: String },
}

/// Run `horsies upgrade` on the broker of `handle` until it ends, or until
/// `cancel` ends it at its next safe point. A stop of the core ends it with
/// `CORE_STOPPED` and an unknown outcome; a rerun continues from the stored
/// state.
#[napi(ts_return_type = "Promise<NativeEnvelope<UpgradeEnded>>")]
pub fn run_upgrade<'env>(
    env: &'env Env,
    handle: &CoreHandle,
    cancel: &UpgradeCancel,
) -> napi::Result<Object<'env>> {
    let connection = handle.connection();
    let cancel = cancel.run_cancel();
    spawn_service_run(env, RUN_SUBJECT, move |_core| {
        upgrade_run(connection, cancel)
    })
}

/// Run `horsies upgrade --withdraw` on the broker of `handle`: withdraw the
/// advance request of the stored line when no run holds it. The record is
/// the core's report: `WITHDRAWN` is done; every refusal names what stays.
#[napi(ts_return_type = "Promise<NativeEnvelope<UpgradeEnded>>")]
pub fn withdraw_upgrade<'env>(
    env: &'env Env,
    handle: &CoreHandle,
) -> napi::Result<Object<'env>> {
    let connection = handle.connection();
    spawn_service_run(env, WITHDRAW_SUBJECT, move |_core| {
        withdraw_run(connection)
    })
}

/// Connect the broker, withdraw the request, write the last record, and
/// give the record of the report.
async fn withdraw_run(connection: BrokerConnection) -> UpgradeEnded {
    let report = match connection.broker().await {
        Ok(broker) => withdraw_report(&broker.withdraw_advance().await),
        Err(error) => upgrade_connect_failed_report(&error),
    };
    log_end(&report);
    ended_record(report)
}

/// Connect the broker, run the upgrade, write the last record, and give
/// the record of the report.
async fn upgrade_run(
    connection: BrokerConnection,
    cancel: horsies_core::UpgradeCancel,
) -> UpgradeEnded {
    let report = match connection.broker().await {
        Ok(broker) => upgrade_report(&broker.upgrade(&cancel).await),
        Err(error) => upgrade_connect_failed_report(&error),
    };
    log_end(&report);
    ended_record(report)
}

/// The last record of a run: INFO for a done run, ERROR for a refused one,
/// with the outcome name.
fn log_end(report: &UpgradeReport) {
    match report {
        UpgradeReport::Done { outcome, .. } => {
            tracing::info!(target: END_LOGGER, outcome, "horsies upgrade ended: {outcome}");
        }
        UpgradeReport::Refused { outcome, .. } => {
            tracing::error!(target: END_LOGGER, outcome, "horsies upgrade ended: {outcome}");
        }
    }
}

/// The record of `report`. Pure.
fn ended_record(report: UpgradeReport) -> UpgradeEnded {
    match report {
        UpgradeReport::Done { outcome, text } => UpgradeEnded::Done {
            outcome: outcome.to_owned(),
            text,
        },
        UpgradeReport::Refused { outcome, text } => UpgradeEnded::Refused {
            outcome: outcome.to_owned(),
            text,
        },
    }
}

#[cfg(test)]
mod tests {
    use horsies_core::{AdvanceState, UpgradeError, WithdrawError};

    use super::*;

    #[test]
    fn a_cancel_reaches_the_run_cancel_and_a_second_cancel_changes_nothing() {
        let cancel = UpgradeCancel::new_cancel();
        let run = cancel.run_cancel();
        assert!(!run.is_cancelled());
        assert_eq!(cancel.cancel(), Envelope::Value(()));
        assert!(run.is_cancelled());
        assert_eq!(cancel.cancel(), Envelope::Value(()));
        assert!(run.is_cancelled());
    }

    #[test]
    fn a_run_cancel_taken_after_the_cancel_is_cancelled() {
        let cancel = UpgradeCancel::new_cancel();
        assert_eq!(cancel.cancel(), Envelope::Value(()));
        assert!(cancel.run_cancel().is_cancelled());
    }

    #[test]
    fn each_new_cancel_is_its_own_token() {
        let first = UpgradeCancel::new_cancel();
        let second = UpgradeCancel::new_cancel();
        assert_eq!(first.cancel(), Envelope::Value(()));
        assert!(!second.run_cancel().is_cancelled());
    }

    #[test]
    fn a_refused_run_keeps_the_name_and_the_text_of_the_core_report() {
        let report = upgrade_report(&Err(UpgradeError::Interrupted {
            at: AdvanceState::NothingWritten,
        }));
        let UpgradeReport::Refused { text, .. } = &report else {
            panic!("an interrupted run is refused: {report:?}");
        };
        let text = text.clone();
        assert_eq!(
            ended_record(report),
            UpgradeEnded::Refused {
                outcome: "INTERRUPTED".to_owned(),
                text,
            }
        );
    }

    #[test]
    fn a_done_report_is_the_done_record() {
        assert_eq!(
            ended_record(UpgradeReport::Done {
                outcome: "ALREADY_SETTLED",
                text: "horsies upgrade: ALREADY_SETTLED: settled".to_owned(),
            }),
            UpgradeEnded::Done {
                outcome: "ALREADY_SETTLED".to_owned(),
                text: "horsies upgrade: ALREADY_SETTLED: settled".to_owned(),
            }
        );
    }

    #[test]
    fn a_broker_that_did_not_connect_is_the_connect_failed_record() {
        let ended = ended_record(upgrade_connect_failed_report(
            &horsies_core::BrokerError::ListenerClosed,
        ));
        assert!(
            matches!(&ended, UpgradeEnded::Refused { outcome, text }
                if outcome == "CONNECT_FAILED" && text.ends_with("nothing was written")),
            "{ended:?}"
        );
    }

    /// The refused record of `error`: its outcome name and its text.
    fn refused_record(error: UpgradeError) -> (String, String) {
        match ended_record(upgrade_report(&Err(error))) {
            UpgradeEnded::Refused { outcome, text } => (outcome, text),
            UpgradeEnded::Done { outcome, .. } => panic!("an error is refused: {outcome}"),
        }
    }

    #[test]
    fn a_session_pool_that_is_too_small_is_a_refused_record_with_the_core_name() {
        let (outcome, text) = refused_record(UpgradeError::SessionPoolTooSmall {
            sessions: 1,
            required: 2,
        });
        assert_eq!(outcome, "SESSION_POOL_TOO_SMALL");
        assert!(
            text.starts_with("horsies upgrade: SESSION_POOL_TOO_SMALL: "),
            "{text}"
        );
        assert!(text.ends_with("nothing was written"), "{text}");
    }

    #[test]
    fn a_refused_withdraw_keeps_the_name_and_the_text_of_the_core_report() {
        let ended = ended_record(withdraw_report(&Err(WithdrawError::LineChanged)));
        assert!(
            matches!(&ended, UpgradeEnded::Refused { outcome, text }
                if outcome == "LINE_CHANGED"
                    && text.starts_with("horsies upgrade --withdraw: LINE_CHANGED: ")),
            "{ended:?}"
        );
    }
}
