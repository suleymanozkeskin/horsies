//! The conversion of the feed errors into [`Failure`]s.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::catalog::InvalidCallCode;
use crate::feed::reader::{FeedFactsError, FeedReadError, FeedRegisterError};
use crate::operations::commands::support::invalid_call;
use crate::operations::CallSite;
use crate::refusal::convert::database::{database_failure, defect};
use crate::refusal::{
    CallField, CoreComponent, DefectCause, Failure, RefusalKind, RefusalOf, StoredWhat,
};

/// The defect of a stored feed value that does not read back.
fn stored_corrupt(what: StoredWhat) -> Failure {
    defect(
        DefectCause::StoredValueCorrupt { what },
        CoreComponent::Conversion,
    )
}

impl RefusalOf for FeedRegisterError {
    fn failure(self, site: &CallSite) -> Failure {
        let detail = self.to_string();
        match self {
            FeedRegisterError::StartPositionOutOfRange { .. } => invalid_call(
                InvalidCallCode::FeedStartPositionOutOfRange,
                CallField::Start,
                &detail,
            ),
            FeedRegisterError::NotCommitted(failure)
            | FeedRegisterError::OutcomeUnknown(failure) => database_failure(&failure, site),
            FeedRegisterError::Unreadable(error) => error.failure(site),
            FeedRegisterError::StoredPositionNegative(_) => stored_corrupt(StoredWhat::RowShape),
        }
    }
}

impl RefusalOf for FeedFactsError {
    fn failure(self, site: &CallSite) -> Failure {
        match self {
            FeedFactsError::Statement(failure) => database_failure(&failure, site),
            FeedFactsError::Unreadable(error) => error.failure(site),
            FeedFactsError::StoredPositionNegative(_) => stored_corrupt(StoredWhat::RowShape),
        }
    }
}

impl RefusalOf for FeedReadError {
    fn failure(self, site: &CallSite) -> Failure {
        let detail = self.to_string();
        match self {
            FeedReadError::ReaderNotRegistered { .. } => {
                Failure::refused(RefusalKind::FeedReaderNotRegistered, &detail)
            }
            FeedReadError::PositionAheadOfFeed { .. } => {
                Failure::refused(RefusalKind::FeedPositionAheadOfReader, &detail)
            }
            FeedReadError::PositionPastGroupEnd { .. } => invalid_call(
                InvalidCallCode::TextFormMalformed,
                CallField::After,
                &detail,
            ),
            FeedReadError::Gap { resume_after, .. } => Failure::refused(
                RefusalKind::FeedGap {
                    lowest_position: resume_after.to_form(),
                },
                &detail,
            ),
            FeedReadError::GroupUndecodable { .. } => stored_corrupt(StoredWhat::FeedGroup),
            FeedReadError::Statement(failure) => database_failure(&failure, site),
            FeedReadError::Unreadable(error) => error.failure(site),
            FeedReadError::StoredPositionNegative(_) => stored_corrupt(StoredWhat::RowShape),
        }
    }
}
