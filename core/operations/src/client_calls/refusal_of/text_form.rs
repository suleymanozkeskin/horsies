//! The conversion of a text form error into a [`Failure`].
//!
//! A text that fails its checks is `InvalidCall` with the argument of the call
//! that took the text: `parse(text)` names `text`, `repeat(lost)` names `lost`
//! and `call_answer(call)` names `call`. Every other call that takes a text
//! form takes it as a field of a bigger value (an id, a cursor, a token) and
//! names `text`.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::client_calls::refusal_of::RefusalOf;
use crate::operations::{CallName, CallSite};
use perennial_core_model::catalog::InvalidCallCode;
use perennial_core_model::core::id_texts::TextFormError;
use perennial_core_model::refusal::{CallField, Failure, RefusalKind};

/// The code of the refusal of a text form error.
const fn code_of(error: &TextFormError) -> InvalidCallCode {
    match error {
        TextFormError::TooLarge { .. } => InvalidCallCode::TextSizeOutOfRange,
        TextFormError::WrongKind { .. } => InvalidCallCode::TextOfAnotherKind,
        TextFormError::NewerFormat { .. } => InvalidCallCode::TextFromNewerFormat,
        TextFormError::Malformed { .. } => InvalidCallCode::TextFormMalformed,
    }
}

/// The argument that carries the text, for the call `call`.
const fn field_of(call: CallName) -> CallField {
    match call {
        CallName::Repeat => CallField::Lost,
        CallName::HeldAnswer => CallField::Call,
        CallName::Parse
        | CallName::Send
        | CallName::SendBatch
        | CallName::Start
        | CallName::StartBatch
        | CallName::Signal
        | CallName::SignalOrStart
        | CallName::Rerun
        | CallName::RunForKey
        | CallName::Wait
        | CallName::WaitChange
        | CallName::WaitPublished
        | CallName::WaitReply
        | CallName::WaitOutput
        | CallName::State
        | CallName::Input
        | CallName::Published
        | CallName::Attempts
        | CallName::Steps
        | CallName::Step
        | CallName::EndHooks
        | CallName::History
        | CallName::CancelRun
        | CallName::PauseWorkflowRun
        | CallName::ResumeWorkflowRun
        | CallName::UnblockWorkflowRun
        | CallName::FailWorkflowRun
        | CallName::RequestWorkflowEnd
        | CallName::MoveWorkflowToVersion
        | CallName::Publish
        | CallName::ReadPublished
        | CallName::WriteOutput
        | CallName::Reply
        | CallName::CreateSchedule
        | CallName::ChangeSchedule
        | CallName::RemoveSchedule
        | CallName::PauseSchedule
        | CallName::ResumeSchedule
        | CallName::FireSchedule
        | CallName::ScheduleState
        | CallName::ScheduleFires
        | CallName::QueueState
        | CallName::PauseQueue
        | CallName::ResumeQueue
        | CallName::TaskState
        | CallName::RunTaskAlone
        | CallName::ShareTaskAgain
        | CallName::SetMaxOpen
        | CallName::LimitState
        | CallName::LimitRuns
        | CallName::RegisterFeedReader
        | CallName::UnregisterFeedReader
        | CallName::ReadFeed
        | CallName::FeedPosition
        | CallName::ListRuns
        | CallName::Health
        | CallName::DrainWorker
        | CallName::RegisteredWorkflow
        | CallName::DatabaseTime
        | CallName::CheckLive
        | CallName::ReplayTest
        | CallName::InstallOutbox
        | CallName::Serve
        | CallName::TestRuntime => CallField::Text,
    }
}

impl RefusalOf for TextFormError {
    fn failure(self, site: &CallSite) -> Failure {
        Failure::refused(
            RefusalKind::InvalidCall {
                code: code_of(&self),
                field: field_of(site.call),
            },
            &self.to_string(),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::operations::{LostReplyRepair, StatementAccess};
    use perennial_core_model::core::id_texts::TextFormKind;

    fn site(call: CallName) -> CallSite {
        CallSite {
            call,
            access: StatementAccess::ReadOnly,
            lost_reply: LostReplyRepair::ReadOnly,
        }
    }

    fn refusal_of(error: TextFormError, call: CallName) -> (InvalidCallCode, CallField) {
        match error.failure(&site(call)) {
            Failure::Refused {
                kind: RefusalKind::InvalidCall { code, field },
                ..
            } => (code, field),
            Failure::Refused { kind, .. } => panic!("an invalid call was expected, not {kind:?}"),
            Failure::Defect(defect) => panic!("an invalid call was expected, not {defect:?}"),
        }
    }

    #[test]
    fn each_text_form_error_has_its_code() {
        let kind = TextFormKind::OutcomeUnknown;
        let cases = [
            (
                TextFormError::TooLarge {
                    kind,
                    actual_bytes: 2,
                    limit_bytes: 1,
                },
                InvalidCallCode::TextSizeOutOfRange,
            ),
            (
                TextFormError::WrongKind {
                    expected: kind,
                    actual: TextFormKind::HeldCall,
                },
                InvalidCallCode::TextOfAnotherKind,
            ),
            (
                TextFormError::NewerFormat {
                    expected: kind,
                    version: 9,
                },
                InvalidCallCode::TextFromNewerFormat,
            ),
            (
                TextFormError::Malformed {
                    expected: kind,
                    reason: "bad",
                },
                InvalidCallCode::TextFormMalformed,
            ),
        ];
        for (error, expected) in cases {
            assert_eq!(refusal_of(error, CallName::Parse).0, expected);
        }
    }

    #[test]
    fn the_field_is_the_argument_that_took_the_text() {
        let error = || TextFormError::Malformed {
            expected: TextFormKind::OutcomeUnknown,
            reason: "bad",
        };
        assert_eq!(refusal_of(error(), CallName::Parse).1, CallField::Text);
        assert_eq!(refusal_of(error(), CallName::Repeat).1, CallField::Lost);
        assert_eq!(refusal_of(error(), CallName::HeldAnswer).1, CallField::Call);
    }
}
