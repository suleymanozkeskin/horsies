//! `<binary> installation reset --current <ID>`: give the app's database a
//! new installation id (Python `horsies installation reset`).
//!
//! - Run it on a database restored from a dump of another horsies database,
//!   before any process of the copy starts: the two databases share the id
//!   until one of them is reset.
//! - `--current` names the id that the database stores now (`check --live`
//!   prints it). A database that stores another id is not changed, so a
//!   repeat of the same command changes nothing.
//! - The connection runs no schema step and opens no listener
//!   (`SchemaMode::ObserveOnly`). It writes only the installation row.
//! - A running process keeps the id it read until a send in a caller's
//!   transaction finds the new id (the handle then reads its id again), or
//!   until it restarts.

use horsies_core::handle::HandleClose;
use horsies_core::{
    InstallationId, InstallationQueryFailure, InstallationReset, ResetAfterFailure,
};

use crate::check::live_check_handle;
use crate::process_state::refuse_in_a_fork;
use crate::{Horsies, ValidationReport};

/// The end of one reset command: the text for stdout and exit status 0, or
/// the text for stderr and exit status 1.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum ResetReport {
    /// The database now stores a new id.
    Done(String),
    /// Nothing was changed, or the outcome is not known.
    Refused(String),
}

/// Why the reset had no answer.
#[derive(Debug)]
pub(super) enum ResetFailed {
    /// The config does not build a handle.
    Config(ValidationReport),
    /// The handle did not connect.
    Connect(horsies_core::BrokerError),
    /// The reset statement had no answer.
    Query(InstallationQueryFailure),
}

/// Parse the `--current` value: a UUID in any form that `uuid` reads (the
/// hyphenated form of `check --live` among them). Pure.
///
/// Errors: the text is not a UUID.
pub(super) fn parse_installation_id(text: &str) -> Result<InstallationId, String> {
    uuid::Uuid::parse_str(text)
        .map(InstallationId::from_uuid)
        .map_err(|error| format!("{text:?} is not an installation id: {error}"))
}

/// Reset the installation id of the database of `app` from `current`, on a
/// handle of its own that it closes at the end.
///
/// Errors: [`ResetFailed`].
///
/// # Panics
///
/// In a process that was forked without `exec` after the core's process
/// runtime started. Nothing connected.
pub(super) async fn reset(
    app: &Horsies,
    current: InstallationId,
) -> Result<InstallationReset, ResetFailed> {
    refuse_in_a_fork(format_args!("installation reset"));
    let handle = live_check_handle(app.config()).map_err(ResetFailed::Config)?;
    let outcome = match handle.broker().await {
        Ok(broker) => broker
            .reset_installation(current)
            .await
            .map_err(ResetFailed::Query),
        Err(error) => Err(ResetFailed::Connect(error)),
    };
    let _closed: HandleClose = handle.close().await;
    outcome
}

/// The line after a reset of `current` whose outcome is not known. Pure.
fn read_again_line(current: InstallationId) -> String {
    format!(
        "  the reset may have been written; run check --live: if it prints an id other than \
         {current}, the reset happened"
    )
}

/// The report of a reset of `current`. Pure.
pub(super) fn reset_report(
    current: InstallationId,
    outcome: &Result<InstallationReset, ResetFailed>,
) -> ResetReport {
    match outcome {
        Ok(InstallationReset::Reset { previous, current }) => ResetReport::Done(format!(
            "installation id reset: {previous} -> {current}\n  a process that read the \
             installation id keeps it until a send in a caller's transaction finds the new id"
        )),
        Ok(InstallationReset::CurrentDiffers { stored }) => ResetReport::Refused(format!(
            "error: the database stores the installation id {stored}, not {current}; nothing \
             was changed"
        )),
        Ok(InstallationReset::NotRecorded) => ResetReport::Refused(
            "error: horsies_installation holds no row; nothing was changed".to_owned(),
        ),
        Ok(InstallationReset::NoInstallationTable) => ResetReport::Refused(
            "error: no horsies_installation table: the schema is not installed, or it is older \
             than this build; nothing was changed"
                .to_owned(),
        ),
        Err(ResetFailed::Config(report)) => ResetReport::Refused(format!(
            "error: invalid application configuration: {report}"
        )),
        Err(ResetFailed::Connect(error)) => ResetReport::Refused(format!(
            "error: the installation id reset failed: {error}; nothing was changed"
        )),
        Err(ResetFailed::Query(failure)) => match failure.reset_state() {
            ResetAfterFailure::NothingChanged => ResetReport::Refused(format!(
                "error: the installation id reset failed: {failure}; nothing was changed"
            )),
            ResetAfterFailure::MayHaveCommitted => ResetReport::Refused(format!(
                "error: the installation id reset has an unknown outcome: {failure}\n{}",
                read_again_line(current)
            )),
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const CURRENT: &str = "0193c3f2-7a3b-4c1d-8e9f-0a1b2c3d4e5f";
    const OTHER: &str = "11111111-2222-4333-8444-555555555555";

    fn id(text: &str) -> InstallationId {
        parse_installation_id(text).expect("a UUID")
    }

    #[test]
    fn the_current_id_parses_from_the_text_of_check_live() {
        assert_eq!(id(CURRENT).to_string(), CURRENT);
        assert_eq!(id(&CURRENT.to_uppercase()), id(CURRENT));
        for refused in ["", "not-a-uuid", "0193c3f2-7a3b-4c1d-8e9f"] {
            let error = parse_installation_id(refused).expect_err("not a UUID");
            assert!(error.contains("is not an installation id"), "{error}");
        }
    }

    #[test]
    fn a_reset_is_done_with_both_ids() {
        let report = reset_report(
            id(CURRENT),
            &Ok(InstallationReset::Reset {
                previous: id(CURRENT),
                current: id(OTHER),
            }),
        );
        assert_eq!(
            report,
            ResetReport::Done(format!(
                "installation id reset: {CURRENT} -> {OTHER}\n  a process that read the \
                 installation id keeps it until a send in a caller's transaction finds the \
                 new id"
            ))
        );
    }

    #[test]
    fn each_answer_that_writes_nothing_is_refused_and_says_so() {
        for (outcome, expected) in [
            (
                InstallationReset::CurrentDiffers { stored: id(OTHER) },
                format!(
                    "error: the database stores the installation id {OTHER}, not {CURRENT}; \
                     nothing was changed"
                ),
            ),
            (
                InstallationReset::NotRecorded,
                "error: horsies_installation holds no row; nothing was changed".to_owned(),
            ),
            (
                InstallationReset::NoInstallationTable,
                "error: no horsies_installation table: the schema is not installed, or it is \
                 older than this build; nothing was changed"
                    .to_owned(),
            ),
        ] {
            assert_eq!(
                reset_report(id(CURRENT), &Ok(outcome)),
                ResetReport::Refused(expected)
            );
        }
    }

    #[test]
    fn a_statement_that_was_not_sent_says_nothing_was_changed() {
        let failure =
            InstallationQueryFailure::Statement(horsies_core::db::StatementFailure::NotSent {
                statement: "reset_installation",
                cause: horsies_core::db::NotSentCause::ConnectionClosed,
            });
        let ResetReport::Refused(text) =
            reset_report(id(CURRENT), &Err(ResetFailed::Query(failure)))
        else {
            panic!("a failure is refused");
        };
        assert!(
            text.starts_with("error: the installation id reset failed: "),
            "{text}"
        );
        assert!(text.ends_with("; nothing was changed"), "{text}");
    }

    #[test]
    fn a_lost_answer_says_the_reset_may_have_been_written() {
        let failure =
            InstallationQueryFailure::RowUndecodable(horsies_core::RowDecodeError::NoRow {
                statement: "reset_installation",
            });
        let ResetReport::Refused(text) =
            reset_report(id(CURRENT), &Err(ResetFailed::Query(failure)))
        else {
            panic!("a failure is refused");
        };
        assert!(
            text.starts_with("error: the installation id reset has an unknown outcome: "),
            "{text}"
        );
        assert!(
            text.ends_with(&format!(
                "run check --live: if it prints an id other than {CURRENT}, the reset happened"
            )),
            "{text}"
        );
        assert!(!text.contains("nothing was changed"), "{text}");
    }
}
