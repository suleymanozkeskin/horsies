//! Helpers of the tests of `workflow_engine::quarantine::detail`.
#![cfg_attr(
    not(test),
    allow(
        clippy::unwrap_used,
        clippy::wildcard_enum_match_arm,
        clippy::large_futures,
        clippy::large_stack_frames,
        unused_macros,
        reason = "test helpers, open to the tests of another crate"
    )
)]

use crate::workflow_engine::quarantine::detail::{
    CodePlace, DetailProblem, DetailTarget, DetailText, NextCall, QuarantineDetail, ReturnFault,
    SentCall, StepCallKind, StepDefinitionMiss, UnreadableRecord,
};
use crate::workflow_engine::quarantine::live_call::{CodeAtStep, LiveCallNames};
use crate::workflow_engine::stored_run::DurableStepKind;
use perennial_core_model::catalog::{DeployCode, QuarantineReason};
use perennial_core_model::core::sql_state::SqlStateCode;
use perennial_core_model::core::value_codec::{
    CodecOperation, CodecRole, CodecRoot, ValueCodecError,
};

/// A detail of each reason, with facts that differ per field.
pub(crate) fn sample_detail(reason: QuarantineReason) -> QuarantineDetail {
    match reason {
        QuarantineReason::WorkflowCodeRaised => {
            QuarantineDetail::code_raised(CodePlace::DurableFunctionBody, "ValueError: boom")
        }
        QuarantineReason::JournalMismatch => QuarantineDetail::journal_mismatch(
            3,
            "recorded run_step, live sleep",
            CodeAtStep::makes(DurableStepKind::Sleep, LiveCallNames::Nothing),
        ),
        QuarantineReason::StepInputChanged => QuarantineDetail::step_input_changed(
            4,
            "input digest changed",
            CodeAtStep::makes(DurableStepKind::QueuedTask, LiveCallNames::name("t.charge")),
        ),
        QuarantineReason::WakeUpCrashLimitReached => QuarantineDetail::WakeUpCrashLimitReached {
            crash_count: 3,
            crash_limit: 3,
        },
        QuarantineReason::StepNotInDefinitions => QuarantineDetail::StepNotInDefinitions {
            step_seq: 5,
            target: DetailTarget::task("t.unlisted"),
            miss: StepDefinitionMiss::NotListed,
        },
        QuarantineReason::SegmentFull => QuarantineDetail::SegmentFull {
            step_seq: 101,
            segment: 2,
            step_limit: 100,
        },
        QuarantineReason::RecordUnreadable => {
            QuarantineDetail::record_unreadable(UnreadableRecord::StepOutcome, "bad codec header")
        }
        QuarantineReason::WakeUpEndNotRecorded => QuarantineDetail::WakeUpEndNotRecorded {
            wake_up_generation: 77,
        },
        QuarantineReason::NewSegmentVersionNotRegistered => {
            QuarantineDetail::NewSegmentVersionNotRegistered {
                requested_version: 9,
            }
        }
        QuarantineReason::GraphBuildRefused
        | QuarantineReason::DurableSuspendSwallowed
        | QuarantineReason::EndHookTargetNotInDefinitions
        | QuarantineReason::StepStartDeploymentProblem
        | QuarantineReason::ObservedRunNotInDefinitions
        | QuarantineReason::SentRunNotInDefinitions
        | QuarantineReason::DatabaseStatementRefused
        | QuarantineReason::NewSegmentDropsBufferedSignal
        | QuarantineReason::NewSegmentChangesRunLimit
        | QuarantineReason::ReturnTypeMismatch
        | QuarantineReason::ReturnNotATaskResult
        | QuarantineReason::ReturnValueNotStorable
        | QuarantineReason::ReturnTextNotJson
        | QuarantineReason::ResultDoesNotReadBack
        | QuarantineReason::ResultRefusedByValueCodec => later_sample_detail(reason),
    }
}

/// A detail of a refused return with the fault `fault`.
pub(crate) fn refused_return(fault: ReturnFault) -> QuarantineDetail {
    let message = match fault {
        ReturnFault::TypeMismatch => "expected int, got str",
        ReturnFault::NotAResult => "the body returned int",
        ReturnFault::ValueNotStorable => "price is not finite",
        ReturnFault::TextNotJson => "the text is no JSON",
        ReturnFault::ReadsBackAsAnother => "size reads back as another value",
    };
    QuarantineDetail::return_refused(fault, message)
}

/// A detail of an end that the value codec of the app did not encode.
pub(crate) fn refused_end() -> QuarantineDetail {
    QuarantineDetail::end_not_encoded(&ValueCodecError::CodecReturnedFailure {
        role: CodecRole::Output,
        root: CodecRoot::workflow_run(uuid::Uuid::nil()),
        operation: CodecOperation::Encode,
        message: "the key service is away".to_owned(),
    })
}

/// A detail of each of the reasons 11 to 23, and of 25.
///
/// Panics (a defect of the test): a reason 1 to 10.
pub(crate) fn later_sample_detail(reason: QuarantineReason) -> QuarantineDetail {
    match reason {
        QuarantineReason::GraphBuildRefused => QuarantineDetail::graph_build_refused(
            [DetailProblem::new(
                "GRAPH_CYCLE_DETECTED",
                "GraphCycleDetected",
            )]
            .into_iter(),
        ),
        QuarantineReason::DurableSuspendSwallowed => QuarantineDetail::DurableSuspendSwallowed {
            suspended_step: 6,
            next_call: NextCall::ContextCall { step_seq: 7 },
        },
        QuarantineReason::EndHookTargetNotInDefinitions => {
            QuarantineDetail::EndHookTargetNotInDefinitions {
                step_seq: 8,
                target: DetailTarget::workflow_version("wf.audit", 3),
            }
        }
        QuarantineReason::StepStartDeploymentProblem => {
            QuarantineDetail::StepStartDeploymentProblem {
                step_seq: 9,
                call: StepCallKind::RunStep,
                deploy_code: DeployCode::EndHookTargetMaximumReached,
            }
        }
        QuarantineReason::ObservedRunNotInDefinitions => {
            QuarantineDetail::ObservedRunNotInDefinitions {
                step_seq: 10,
                target: DetailTarget::workflow("wf.peer"),
            }
        }
        QuarantineReason::SentRunNotInDefinitions => QuarantineDetail::SentRunNotInDefinitions {
            step_seq: 11,
            call: SentCall::Send,
            target: DetailTarget::task("t.gone"),
        },
        QuarantineReason::DatabaseStatementRefused => QuarantineDetail::statement_refused(
            "durable_insert_step",
            SqlStateCode::parse("23514").expect("a SQLSTATE"),
            "new row violates a check constraint",
        ),
        QuarantineReason::NewSegmentDropsBufferedSignal => {
            QuarantineDetail::NewSegmentDropsBufferedSignal {
                requested_version: 9,
                signal: DetailText::cut("approve"),
            }
        }
        QuarantineReason::NewSegmentChangesRunLimit => {
            QuarantineDetail::NewSegmentChangesRunLimit {
                requested_version: 9,
            }
        }
        QuarantineReason::ReturnTypeMismatch => refused_return(ReturnFault::TypeMismatch),
        QuarantineReason::ReturnNotATaskResult => refused_return(ReturnFault::NotAResult),
        QuarantineReason::ReturnValueNotStorable => refused_return(ReturnFault::ValueNotStorable),
        QuarantineReason::ReturnTextNotJson => refused_return(ReturnFault::TextNotJson),
        QuarantineReason::ResultDoesNotReadBack => refused_return(ReturnFault::ReadsBackAsAnother),
        QuarantineReason::ResultRefusedByValueCodec => refused_end(),
        earlier @ (QuarantineReason::WorkflowCodeRaised
        | QuarantineReason::JournalMismatch
        | QuarantineReason::StepInputChanged
        | QuarantineReason::WakeUpCrashLimitReached
        | QuarantineReason::StepNotInDefinitions
        | QuarantineReason::SegmentFull
        | QuarantineReason::RecordUnreadable
        | QuarantineReason::WakeUpEndNotRecorded
        | QuarantineReason::NewSegmentVersionNotRegistered) => {
            panic!("{earlier:?} is one of the reasons 1 to 10")
        }
    }
}
