//! The conversion of the failures of a live signal-or-start.
//!
//! The union of `signal_or_start` has no refusal that needs the facts of
//! another run: a signal that the key's run refuses as ended or as the run of
//! another definition cannot reach the call (the key row names an open run),
//! so those two are defects here.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::client_calls::refusal_of::database::defect;
use crate::client_calls::refusal_of::RefusalOf;
use crate::operations::sends::signals::convert::{invalid, refusal_failure, send_failure};
use crate::operations::CallSite;
use perennial_core_model::catalog::{InvalidCallCode, TransientCode};
use perennial_core_model::refusal::{
    CallField, CoreComponent, DefectCause, Failure, RefusalKind, StoredWhat, WorkflowRunId,
};
use perennial_core_store::broker::pools::PoolSettingsError;
use perennial_core_store::workflow_engine::signals::{SignalOrStartError, SignalOrStartRefusal};

/// Why a live signal-or-start did not answer.
#[derive(Debug, thiserror::Error)]
pub enum SignalOrStartCallError {
    /// The pools of the client cannot open.
    #[error(transparent)]
    Pools(PoolSettingsError),
    /// The call failed or was refused.
    #[error(transparent)]
    Call(SignalOrStartError),
}

fn stored_corrupt() -> Failure {
    defect(
        DefectCause::StoredValueCorrupt {
            what: StoredWhat::RowShape,
        },
        CoreComponent::Conversion,
    )
}

/// The failure of a refusal that the key's run (or the new run) gave.
fn refusal_of_call(refusal: SignalOrStartRefusal, detail: &str) -> Failure {
    match refusal {
        SignalOrStartRefusal::KeyRunEnding { workflow_run_id } => Failure::refused(
            RefusalKind::KeyRunEnding {
                run: WorkflowRunId::new(workflow_run_id),
            },
            detail,
        ),
        SignalOrStartRefusal::KeyRunEndedInsideWindow {
            workflow_run_id,
            window_ends_at: Some(window_ends_at),
        } => Failure::refused(
            RefusalKind::KeyRunEndedInsideWindow {
                ended_run: WorkflowRunId::new(workflow_run_id),
                window_ends_at,
            },
            detail,
        ),
        SignalOrStartRefusal::KeyRunEndedInsideWindow {
            workflow_run_id,
            window_ends_at: None,
        } => Failure::refused(
            RefusalKind::KeyRunEndedKeyKeptForever {
                ended_run: WorkflowRunId::new(workflow_run_id),
            },
            detail,
        ),
        SignalOrStartRefusal::Signal { refusal, .. } => refusal_failure(&refusal, detail),
    }
}

impl RefusalOf for SignalOrStartError {
    fn failure(self, site: &CallSite) -> Failure {
        let detail = self.to_string();
        match self {
            SignalOrStartError::Refused(refusal) => refusal_of_call(refusal, &detail),
            SignalOrStartError::KeyRequired => {
                invalid(InvalidCallCode::TextSizeOutOfRange, CallField::Key, &detail)
            }
            SignalOrStartError::Validation(error) => error.failure(site),
            SignalOrStartError::KeyMovedDuringCall { .. } => Failure::refused(
                RefusalKind::Transient(TransientCode::KeyMovedDuringCall),
                &detail,
            ),
            SignalOrStartError::Start(error) => error.failure(site),
            SignalOrStartError::Signal(error) => send_failure(error, site),
            SignalOrStartError::KeyRunHasNoRow { .. } => stored_corrupt(),
            SignalOrStartError::Broker(error) => error.failure(site),
        }
    }
}

impl RefusalOf for SignalOrStartCallError {
    fn failure(self, site: &CallSite) -> Failure {
        match self {
            SignalOrStartCallError::Pools(error) => error.failure(site),
            SignalOrStartCallError::Call(error) => error.failure(site),
        }
    }
}
