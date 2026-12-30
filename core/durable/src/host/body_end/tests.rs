//! The twelve cells of the rule of a body end, over each seal.

use std::panic::{catch_unwind, AssertUnwindSafe};

use super::*;
use crate::durable::{DeferredCallCause, DurableSuspendReason, InvalidDurableCall};
use perennial_core_model::catalog::{InvalidCallCode, QuarantineReason};
use perennial_core_model::refusal::{CallField, DefectCause};
use perennial_core_store::broker::error::{BrokerError, InstallLockFailure};
use perennial_core_store::workflow_engine::quarantine::UnreadableRecord;
use perennial_core_store::workflow_engine::signals::SignalValidationError;

fn signal() -> DurableSuspendSignal {
    DurableSuspendSignal {
        step_seq: 4,
        wake_up_generation: Some(9),
        reason: DurableSuspendReason::WaitingOnStep,
        next_due_at: None,
    }
}

fn completed() -> DurableBodyResult {
    DurableBodyResult::Completed(b"1".to_vec())
}

fn raised() -> HostBodyEnd {
    HostBodyEnd::Raised {
        error_type: BoundedText::new("ValueError"),
        message: BoundedText::new("the input is odd"),
    }
}

fn place() -> RecordUnreadablePlace {
    RecordUnreadablePlace {
        workflow_run_id: uuid::Uuid::from_u128(7),
        step_seq: 2,
    }
}

fn record_unreadable() -> HostBodyEnd {
    HostBodyEnd::RecordUnreadable {
        record: UnreadableRecord::StepOutcome,
        declared_type: BoundedText::new("ChangedDone"),
        cause: BoundedText::new("missing required member 'extra'"),
    }
}

fn armed() -> BodySeal {
    BodySeal::Suspended {
        signal: signal(),
        swallowed: None,
    }
}

fn swallowed_by_return_detail() -> QuarantineDetail {
    QuarantineDetail::DurableSuspendSwallowed {
        suspended_step: 4,
        next_call: NextCall::BodyReturned,
    }
}

/// Returned, open cursor: the result, for the engine to check unconsumed steps.
#[test]
fn a_returned_body_over_an_open_cursor_gives_its_result() {
    assert_eq!(
        settle_by_seal(HostBodyEnd::Returned(completed()), BodySeal::Open, place()).ok(),
        Some(completed())
    );
}

/// A refused return, open cursor: a quarantine that names the fault of the
/// return, so the operator sees what to correct before the unblock.
#[test]
fn a_refused_return_quarantines_with_the_reason_of_its_fault() {
    for (fault, reason) in [
        (
            ReturnFault::TypeMismatch,
            QuarantineReason::ReturnTypeMismatch,
        ),
        (
            ReturnFault::NotAResult,
            QuarantineReason::ReturnNotATaskResult,
        ),
        (
            ReturnFault::ValueNotStorable,
            QuarantineReason::ReturnValueNotStorable,
        ),
        (
            ReturnFault::TextNotJson,
            QuarantineReason::ReturnTextNotJson,
        ),
        (
            ReturnFault::ReadsBackAsAnother,
            QuarantineReason::ResultDoesNotReadBack,
        ),
    ] {
        let end = HostBodyEnd::ReturnRefused {
            fault,
            message: BoundedText::new("why"),
        };
        match settle_by_seal(end, BodySeal::Open, place()) {
            Err(DurableBodyError::Quarantine(detail)) => assert_eq!(detail.reason(), reason),
            other => panic!("{fault:?}: {other:?}"),
        }
    }
}

/// Returned, armed with a suspend: the quarantine of a swallowed suspend,
/// with the body's return as the next call.
#[test]
fn a_returned_body_over_an_armed_suspend_quarantines_as_swallowed() {
    match settle_by_seal(HostBodyEnd::Returned(completed()), armed(), place()) {
        Err(DurableBodyError::Quarantine(detail)) => {
            assert_eq!(detail, swallowed_by_return_detail());
            assert_eq!(detail.reason(), QuarantineReason::DurableSuspendSwallowed);
        }
        other => panic!("a swallowed suspend quarantines: {other:?}"),
    }
}

/// Returned, sealed by a stop: the stop path of the engine.
#[test]
fn a_returned_body_over_a_stop_takes_the_stop_path() {
    assert!(matches!(
        settle_by_seal(
            HostBodyEnd::Returned(completed()),
            BodySeal::Stopped { step_seq: 6 },
            place(),
        ),
        Err(DurableBodyError::WakeUpTimeLimit { step_seq: 6 })
    ));
}

/// Suspended, armed, no call after it: the suspend of the cursor.
#[test]
fn a_suspended_body_over_an_armed_suspend_suspends() {
    match settle_by_seal(HostBodyEnd::Suspended, armed(), place()) {
        Err(DurableBodyError::Suspend(given)) => assert_eq!(given, signal()),
        other => panic!("the body suspends: {other:?}"),
    }
}

/// Suspended, armed, and the body made a call after the suspend: the
/// quarantine of that call.
#[test]
fn a_suspended_body_that_called_after_its_suspend_quarantines_as_swallowed() {
    let after = QuarantineDetail::DurableSuspendSwallowed {
        suspended_step: 4,
        next_call: NextCall::ContextCall { step_seq: 5 },
    };
    let seal = BodySeal::Suspended {
        signal: signal(),
        swallowed: Some(after.clone()),
    };
    match settle_by_seal(HostBodyEnd::Suspended, seal, place()) {
        Err(DurableBodyError::Quarantine(detail)) => assert_eq!(detail, after),
        other => panic!("a call after the suspend quarantines: {other:?}"),
    }
}

/// Suspended, sealed by a stop: the stop path of the engine.
#[test]
fn a_suspended_body_over_a_stop_takes_the_stop_path() {
    assert!(matches!(
        settle_by_seal(
            HostBodyEnd::Suspended,
            BodySeal::Stopped { step_seq: 2 },
            place()
        ),
        Err(DurableBodyError::WakeUpTimeLimit { step_seq: 2 })
    ));
}

/// Suspended with no suspend armed: the token is private to the client
/// library, so this is the defect `SuspendTokenWithoutSuspend`, raised.
#[test]
fn a_suspended_body_with_no_suspend_armed_raises_the_defect() {
    let unwound = catch_unwind(AssertUnwindSafe(|| {
        settle_by_seal(HostBodyEnd::Suspended, BodySeal::Open, place())
    }));
    let defect = unwound
        .expect_err("the rule raises")
        .downcast::<PerennialDefect>()
        .expect("the payload is the defect");
    assert_eq!(defect.cause, DefectCause::SuspendTokenWithoutSuspend);
}

/// Raised, armed with a suspend: the body caught the suspend and raised
/// another error; the quarantine is a swallowed suspend, not a raised error.
#[test]
fn a_raised_error_over_an_armed_suspend_quarantines_as_swallowed() {
    match settle_by_seal(raised(), armed(), place()) {
        Err(DurableBodyError::Quarantine(detail)) => {
            assert_eq!(detail, swallowed_by_return_detail());
        }
        other => panic!("a swallowed suspend quarantines: {other:?}"),
    }
}

/// Raised, sealed by a stop: the stop path of the engine.
#[test]
fn a_raised_error_over_a_stop_takes_the_stop_path() {
    assert!(matches!(
        settle_by_seal(raised(), BodySeal::Stopped { step_seq: 3 }, place()),
        Err(DurableBodyError::WakeUpTimeLimit { step_seq: 3 })
    ));
}

/// Raised, open cursor: the quarantine of code raised in the durable body,
/// with the type and the message of the host's error.
#[test]
fn a_raised_error_over_an_open_cursor_quarantines_as_code_raised() {
    match settle_by_seal(raised(), BodySeal::Open, place()) {
        Err(DurableBodyError::Quarantine(detail)) => {
            assert_eq!(detail.reason(), QuarantineReason::WorkflowCodeRaised);
            let text = perennial_core_store::workflow_engine::quarantine::render_quarantine_detail(
                &detail,
            );
            assert!(text.contains("ValueError: the input is odd"), "{text}");
        }
        other => panic!("a raised error quarantines: {other:?}"),
    }
}

/// An unreadable record report of the host quarantines the run with
/// `RECORD_UNREADABLE`, naming the run, the step, the declared type and the
/// cause; it is never the code raise of the body.
#[test]
fn a_record_unreadable_end_quarantines_with_the_run_step_type_and_cause() {
    match settle_by_seal(record_unreadable(), BodySeal::Open, place()) {
        Err(DurableBodyError::Quarantine(detail)) => {
            assert_eq!(detail.reason(), QuarantineReason::RecordUnreadable);
            let text = perennial_core_store::workflow_engine::quarantine::render_quarantine_detail(
                &detail,
            );
            assert!(text.contains("7"), "{text}");
            assert!(text.contains("step 2"), "{text}");
            assert!(text.contains("ChangedDone"), "{text}");
            assert!(text.contains("missing required member 'extra'"), "{text}");
        }
        other => panic!("an unreadable record quarantines: {other:?}"),
    }
}

/// The stored input of the run is no step's record: the detail names the run
/// and the input, and no step.
#[test]
fn an_unreadable_run_input_names_the_run_and_no_step() {
    let end = HostBodyEnd::RecordUnreadable {
        record: UnreadableRecord::RunInput,
        declared_type: BoundedText::new("OrderInput"),
        cause: BoundedText::new("expected int, got str"),
    };
    match settle_by_seal(end, BodySeal::Open, place()) {
        Err(DurableBodyError::Quarantine(detail)) => {
            assert_eq!(detail.reason(), QuarantineReason::RecordUnreadable);
            let text = perennial_core_store::workflow_engine::quarantine::render_quarantine_detail(
                &detail,
            );
            assert!(
                text.contains(
                    "the stored input does not decode into its declared type OrderInput: \
                     expected int, got str"
                ),
                "{text}"
            );
            assert!(!text.contains("step"), "{text}");
        }
        other => panic!("an unreadable run input quarantines: {other:?}"),
    }
}

fn every_end() -> Vec<HostBodyEnd> {
    vec![
        HostBodyEnd::Returned(completed()),
        HostBodyEnd::Suspended,
        raised(),
        record_unreadable(),
    ]
}

fn ending_failures() -> Vec<EndingFailure> {
    vec![
        EndingFailure::LostClaim,
        EndingFailure::RunAbsent,
        EndingFailure::CallDeferred {
            step_seq: 3,
            cause: DeferredCallCause::KeyMovedDuringCall { tries: 2 },
        },
        EndingFailure::CallDeferred {
            step_seq: 3,
            cause: DeferredCallCause::ValueCodecRefused,
        },
        EndingFailure::Quarantine(QuarantineDetail::code_raised(
            CodePlace::DurableFunctionBody,
            "the body raised",
        )),
        EndingFailure::VersionMoveSuperseded,
        EndingFailure::Broker(BrokerError::ListenerClosed),
    ]
}

/// A failure that ends the wake-up gives that failure for each end of the
/// body: a lost claim is never read as a completed run, a suspend or a
/// raised error.
#[test]
fn each_end_of_a_body_over_a_failure_that_ends_the_wake_up_gives_that_failure() {
    for index in 0..ending_failures().len() {
        for end in every_end() {
            let failure = ending_failures().remove(index);
            let expected = format!("{:?}", failure.reply_for_body());
            let settled = settle_by_seal(end.clone(), BodySeal::Failed(failure), place());
            let Err(error) = settled else {
                panic!("failure {index} over {end:?} must fail");
            };
            let Keeping::Kept(kept) = EndingFailure::keep(ContextCallName::Now, error) else {
                panic!(
                    "the error of failure {index} over {end:?} is a failure that ends the wake-up"
                );
            };
            assert_eq!(format!("{:?}", kept.reply_for_body()), expected);
        }
    }
}

#[test]
fn the_errors_that_end_a_wake_up_are_kept_by_the_seal_and_the_others_are_not() {
    let keep = |error| EndingFailure::keep(ContextCallName::Now, error);
    assert!(matches!(
        keep(DurableBodyError::LostClaim),
        Keeping::Kept(EndingFailure::LostClaim)
    ));
    assert!(matches!(
        keep(DurableBodyError::RunAbsent),
        Keeping::Kept(EndingFailure::RunAbsent)
    ));
    assert!(
        matches!(
            keep(DurableBodyError::Quarantine(swallowed_by_return_detail())),
            Keeping::NotKept(DurableBodyError::Quarantine(_))
        ),
        "a swallowed suspend is kept as a swallow, not as a failure"
    );
    assert!(matches!(
        keep(DurableBodyError::WakeUpTimeLimit { step_seq: 1 }),
        Keeping::NotKept(DurableBodyError::WakeUpTimeLimit { step_seq: 1 })
    ));
    assert!(
        matches!(
            keep(DurableBodyError::DatabaseFailureOfCall {
                detail: BoundedText::new("the database failed")
            }),
            Keeping::NotKept(DurableBodyError::DatabaseFailureOfCall { .. })
        ),
        "the reply that the body saw is not kept a second time"
    );
}

/// The quarantine that the seal keeps for the call `call` that `cause`
/// refused, or `None` when the refusal stays with the body.
fn kept_quarantine_of(
    call: ContextCallName,
    cause: InvalidDurableCall,
) -> Option<QuarantineDetail> {
    match EndingFailure::keep(call, DurableBodyError::InvalidCall(cause)) {
        Keeping::Kept(EndingFailure::Quarantine(detail)) => Some(detail),
        Keeping::NotKept(DurableBodyError::InvalidCall(_)) => None,
        other @ (Keeping::Kept(_) | Keeping::NotKept(_)) => {
            panic!("a refused call is kept as a quarantine or not at all: {other:?}")
        }
    }
}

/// The type of such a call has no outcome for a refusal, so each cause is a
/// defect of the code. The quarantine names the call and the code of the cause.
#[test]
fn a_refused_call_with_no_outcome_for_it_quarantines_the_run_as_code_that_raised() {
    for (call, cause, text) in [
        (
            ContextCallName::Reply,
            InvalidDurableCall::ReplyValueTooLarge {
                actual: 9,
                limit: 4,
            },
            "ctx.reply is refused: the reply value of 9 bytes is above the limit of 4 bytes \
             (VALUE_TOO_LARGE)",
        ),
        (
            ContextCallName::Sleep,
            InvalidDurableCall::SleepNotAboveZero,
            "ctx.sleep is refused: a durable sleep needs a duration above zero \
             (DURATION_OUT_OF_RANGE)",
        ),
        (
            ContextCallName::Publish,
            InvalidDurableCall::PublishedValueNotDeclared {
                name: "status".to_owned(),
                workflow: "order".to_owned(),
            },
            "ctx.publish is refused: published value name \"status\" is not registered for \
             workflow \"order\" (PUBLISHED_VALUE_NOT_DECLARED)",
        ),
        (
            ContextCallName::RunStep,
            InvalidDurableCall::WireValueRefused {
                code: InvalidCallCode::TextSizeOutOfRange,
                field: CallField::Task,
                detail: "meta.task_name: 256 bytes".to_owned(),
            },
            "ctx.run_step is refused: meta.task_name: 256 bytes (TEXT_SIZE_OUT_OF_RANGE)",
        ),
    ] {
        let expected = QuarantineDetail::code_raised(CodePlace::DurableFunctionBody, text);
        assert_eq!(kept_quarantine_of(call, cause), Some(expected));
    }
}

/// The type of such a call has the outcome `InvalidCall`: the body gets the
/// refusal as the answer of the call and goes on.
#[test]
fn a_refusal_that_is_an_answer_of_its_call_does_not_end_the_wake_up() {
    for (call, cause) in [
        (
            ContextCallName::ReadOtherRun,
            InvalidDurableCall::PublishedValueNotDeclared {
                name: "status".to_owned(),
                workflow: "order".to_owned(),
            },
        ),
        (
            ContextCallName::Signal,
            InvalidDurableCall::SignalRefused(SignalValidationError::MatchKeyLength { bytes: 256 }),
        ),
    ] {
        assert_eq!(kept_quarantine_of(call, cause), None);
    }
}

/// The wake-up ends with the broker error that failed the call, in its own
/// variant and with its own text, whatever the end of the body. The engine
/// reads its retry fact from that error.
fn broker_error_of_settled(failure: BrokerError, end: HostBodyEnd) -> BrokerError {
    let kept = EndingFailure::keep(ContextCallName::Now, DurableBodyError::Broker(failure));
    let Keeping::Kept(kept) = kept else {
        panic!("a broker failure ends the wake-up");
    };
    match settle_by_seal(end, BodySeal::Failed(kept), place()) {
        Err(DurableBodyError::Broker(error)) => error,
        other => panic!("the wake-up ends with the broker failure: {other:?}"),
    }
}

/// A failure that can clear, and is not a lost connection, ends the wake-up as
/// itself, and the engine retries the wake-up.
#[test]
fn a_retryable_broker_failure_that_is_not_a_lost_connection_ends_the_wake_up_as_itself() {
    let ended = broker_error_of_settled(
        BrokerError::InstallLock(InstallLockFailure::OwnershipLost),
        HostBodyEnd::Suspended,
    );
    assert!(
        matches!(
            ended,
            BrokerError::InstallLock(InstallLockFailure::OwnershipLost)
        ),
        "{ended:?}"
    );
    assert!(ended.to_string().contains("ownership was lost"), "{ended}");
    assert!(ended.is_retryable());
}

/// A failure that the same call meets again ends the wake-up as itself, not as
/// a history read contract break, and the engine does not retry the wake-up.
#[test]
fn a_broker_failure_that_is_not_retryable_ends_the_wake_up_as_itself() {
    let ended = broker_error_of_settled(
        BrokerError::InvalidStatus("a status outside the closed set".to_owned()),
        raised(),
    );
    assert!(matches!(ended, BrokerError::InvalidStatus(_)), "{ended:?}");
    assert!(
        ended
            .to_string()
            .contains("a status outside the closed set"),
        "{ended}"
    );
    assert!(!ended.is_retryable());
}

/// The body sees the text of the database failure, written from the error
/// before the seal takes the error.
#[test]
fn the_body_sees_the_text_of_a_broker_failure_and_the_seal_keeps_the_error() {
    let failure = EndingFailure::Broker(BrokerError::ConnectionFailed("the line ended".to_owned()));
    let DurableBodyError::DatabaseFailureOfCall { detail } = failure.reply_for_body() else {
        panic!("the body sees the database failure of its call");
    };
    assert!(
        detail.as_str().contains("the line ended"),
        "{}",
        detail.as_str()
    );
    assert!(matches!(
        failure.into_error(),
        DurableBodyError::Broker(BrokerError::ConnectionFailed(_))
    ));
}
