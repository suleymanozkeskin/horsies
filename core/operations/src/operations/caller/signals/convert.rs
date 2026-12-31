//! The conversion of the failures of a signal in the caller's transaction.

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
use crate::operations::caller::signals::held::SignalCallerError;
use crate::operations::CallSite;
use perennial_core_model::catalog::InvalidCallCode;
use perennial_core_model::refusal::{
    CallField, CoreComponent, DefectCause, Failure, RefusalKind, StoredWhat,
};

impl RefusalOf for SignalCallerError {
    fn failure(self, site: &CallSite) -> Failure {
        let detail = self.to_string();
        match self {
            SignalCallerError::Held(error) => error.failure(site),
            SignalCallerError::PayloadTooLarge(_) => Failure::refused(
                RefusalKind::InvalidCall {
                    code: InvalidCallCode::ValueTooLarge,
                    field: CallField::Payload,
                },
                &detail,
            ),
            SignalCallerError::Tx(error) => error.failure(site),
            SignalCallerError::RangeListUnreadable { .. } | SignalCallerError::RangeListMissing => {
                defect(
                    DefectCause::StoredValueCorrupt {
                        what: StoredWhat::RowShape,
                    },
                    CoreComponent::Conversion,
                )
            }
        }
    }
}
