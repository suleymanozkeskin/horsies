//! `horsies upgrade` through the core (`PostgresBroker::upgrade`), and
//! `horsies upgrade --withdraw` (`PostgresBroker::withdraw_advance`): the
//! report of the run as `UpgradeDone` (exit status 0) or `UpgradeRefused`
//! (exit status 1), with the outcome name and the text of the core's
//! report, which the Rust and TypeScript CLIs print too.

use horsies_core::{
    upgrade_connect_failed_report, upgrade_report, withdraw_report, UpgradeCancel, UpgradeReport,
};
use pyo3::prelude::*;
use pyo3::IntoPyObjectExt;

use crate::handle::BrokerConnection;

/// The database is at this build's release line: the text for stdout.
#[pyclass(module = "horsies._core", frozen, get_all)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UpgradeDone {
    pub outcome: String,
    pub text: String,
}

/// The run did not settle this build's line: the text, which names what
/// stays, for stderr.
#[pyclass(module = "horsies._core", frozen, get_all)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UpgradeRefused {
    pub outcome: String,
    pub text: String,
}

/// The record of one run.
#[derive(Debug, PartialEq, Eq)]
pub enum UpgradeEnd {
    Done(UpgradeDone),
    Refused(UpgradeRefused),
}

impl<'py> IntoPyObject<'py> for UpgradeEnd {
    type Target = PyAny;
    type Output = Bound<'py, PyAny>;
    type Error = PyErr;

    fn into_pyobject(self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        match self {
            Self::Done(record) => record.into_bound_py_any(py),
            Self::Refused(record) => record.into_bound_py_any(py),
        }
    }
}

/// The record of a report. Pure.
pub fn end_record(report: UpgradeReport) -> UpgradeEnd {
    match report {
        UpgradeReport::Done { outcome, text } => UpgradeEnd::Done(UpgradeDone {
            outcome: outcome.to_owned(),
            text,
        }),
        UpgradeReport::Refused { outcome, text } => UpgradeEnd::Refused(UpgradeRefused {
            outcome: outcome.to_owned(),
            text,
        }),
    }
}

/// Connect the handle's broker and run `horsies upgrade` until it ends or
/// `cancel` stops it at its next safe point.
pub async fn upgrade_operation(connection: BrokerConnection, cancel: UpgradeCancel) -> UpgradeEnd {
    match connection.broker().await {
        Ok(broker) => end_record(upgrade_report(&broker.upgrade(&cancel).await)),
        Err(error) => end_record(upgrade_connect_failed_report(&error)),
    }
}

/// Connect the handle's broker and run `horsies upgrade --withdraw`: one
/// read of the stored line and, for a request that no run holds, its
/// withdraw.
pub async fn withdraw_operation(connection: BrokerConnection) -> UpgradeEnd {
    match connection.broker().await {
        Ok(broker) => end_record(withdraw_report(&broker.withdraw_advance().await)),
        Err(error) => end_record(upgrade_connect_failed_report(&error)),
    }
}

#[cfg(test)]
mod tests {
    use horsies_core::{AdvanceState, UpgradeError, WithdrawError};

    use super::*;

    #[test]
    fn a_refused_run_keeps_the_name_and_the_text_of_the_core_report() {
        let record = end_record(upgrade_report(&Err(UpgradeError::Interrupted {
            at: AdvanceState::NothingWritten,
        })));
        assert_eq!(
            record,
            UpgradeEnd::Refused(UpgradeRefused {
                outcome: "INTERRUPTED".to_owned(),
                text: "horsies upgrade: INTERRUPTED: horsies upgrade was interrupted: nothing \
                       was written"
                    .to_owned(),
            })
        );
    }

    #[test]
    fn a_refused_withdraw_keeps_the_name_and_the_text_of_the_core_report() {
        let record = end_record(withdraw_report(&Err(WithdrawError::LineChanged)));
        assert_eq!(
            record,
            UpgradeEnd::Refused(UpgradeRefused {
                outcome: "LINE_CHANGED".to_owned(),
                text: format!(
                    "horsies upgrade --withdraw: LINE_CHANGED: {}",
                    WithdrawError::LineChanged
                ),
            })
        );
    }

    #[test]
    fn a_done_report_is_the_done_record() {
        let record = end_record(UpgradeReport::Done {
            outcome: "ALREADY_SETTLED",
            text: "settled".to_owned(),
        });
        assert_eq!(
            record,
            UpgradeEnd::Done(UpgradeDone {
                outcome: "ALREADY_SETTLED".to_owned(),
                text: "settled".to_owned(),
            })
        );
    }
}
