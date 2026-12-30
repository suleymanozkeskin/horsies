//! The checks of a call before it runs, for a call of the app and for a call of an attempt.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::client_calls::connect_stage::StageCell;
use crate::client_calls::creating::{run_creation_of, RunCreation};
use crate::operations::CallName;
use perennial_core_model::catalog::DeployCode;
use perennial_core_model::client_settings::app_settings::SendsAndStarts;
use perennial_core_model::refusal::{
    DefectCause, DefectSubject, PerennialDefect, Refusal, RefusalDetail, RefusalKind,
    RefusalSubject,
};

/// Checks that the client at `stage` is open. A call after its close raises
/// the defect `ClientUsedAfterClose`.
pub(crate) fn check_open(stage: &StageCell, call: CallName) {
    if stage.is_closed() {
        raise_defect(DefectSubject::Call(call), DefectCause::ClientUsedAfterClose);
    }
}

/// The subject of the call, after the check of turned-off sends and starts.
/// Pure.
///
/// Errors: the refusal `SENDS_AND_STARTS_TURNED_OFF` of a creating call.
pub(crate) fn admitted_subject(
    sends_and_starts: SendsAndStarts,
    call: CallName,
    target: perennial_core_model::refusal::SubjectTarget,
) -> Result<RefusalSubject, Refusal> {
    let subject = RefusalSubject { call, target };
    match (sends_and_starts, run_creation_of(call)) {
        (SendsAndStarts::TurnedOff, RunCreation::CreatesRuns) => Err(Refusal::new(
            RefusalKind::Deploy(DeployCode::SendsAndStartsTurnedOff),
            subject,
            RefusalDetail::new("this client turned off sends and starts"),
        )),
        (SendsAndStarts::Allowed, _) | (SendsAndStarts::TurnedOff, RunCreation::CreatesNoRuns) => {
            Ok(subject)
        }
    }
}

/// Raises the defect `cause` at `subject`.
pub(crate) fn raise_defect(subject: DefectSubject, cause: DefectCause) -> ! {
    PerennialDefect { subject, cause }.raise()
}
