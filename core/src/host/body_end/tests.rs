//! The twelve cells of the rule of a body end, over each seal.

use std::panic::{catch_unwind, AssertUnwindSafe};

use super::*;
use crate::broker::error::BrokerError;
use crate::catalog::QuarantineReason;
use crate::refusal::DefectCause;
use crate::workflow_engine::durable::{
    DeferredCallCause, DurableSuspendReason, InvalidDurableCall,
};

fn signal() -> DurableSuspendSignal {
    DurableSuspendSignal {
        step_seq: 4,
        wake_up_generation: 9,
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
        settle_by_seal(HostBodyEnd::Returned(completed()), BodySeal::Open).ok(),
        Some(completed())
    );
}

/// Returned, armed with a suspend: the quarantine of a swallowed suspend,
/// with the body's return as the next call.
#[test]
fn a_returned_body_over_an_armed_suspend_quarantines_as_swallowed() {
    match settle_by_seal(HostBodyEnd::Returned(completed()), armed()) {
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
            BodySeal::Stopped { step_seq: 6 }
        ),
        Err(DurableBodyError::WakeUpTimeLimit { step_seq: 6 })
    ));
}

/// Suspended, armed, no call after it: the suspend of the cursor.
#[test]
fn a_suspended_body_over_an_armed_suspend_suspends() {
    match settle_by_seal(HostBodyEnd::Suspended, armed()) {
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
    match settle_by_seal(HostBodyEnd::Suspended, seal) {
        Err(DurableBodyError::Quarantine(detail)) => assert_eq!(detail, after),
        other => panic!("a call after the suspend quarantines: {other:?}"),
    }
}

/// Suspended, sealed by a stop: the stop path of the engine.
#[test]
fn a_suspended_body_over_a_stop_takes_the_stop_path() {
    assert!(matches!(
        settle_by_seal(HostBodyEnd::Suspended, BodySeal::Stopped { step_seq: 2 }),
        Err(DurableBodyError::WakeUpTimeLimit { step_seq: 2 })
    ));
}

/// Suspended with no suspend armed: the token is private to the client
/// library, so this is the defect `SuspendTokenWithoutSuspend`, raised.
#[test]
fn a_suspended_body_with_no_suspend_armed_raises_the_defect() {
    let unwound = catch_unwind(AssertUnwindSafe(|| {
        settle_by_seal(HostBodyEnd::Suspended, BodySeal::Open)
    }));
    let defect = unwound
        .expect_err("the rule raises")
        .downcast::<HorsiesDefect>()
        .expect("the payload is the defect");
    assert_eq!(defect.cause, DefectCause::SuspendTokenWithoutSuspend);
}

/// Raised, armed with a suspend: the body caught the suspend and raised
/// another error; the quarantine is a swallowed suspend, not a raised error.
#[test]
fn a_raised_error_over_an_armed_suspend_quarantines_as_swallowed() {
    match settle_by_seal(raised(), armed()) {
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
        settle_by_seal(raised(), BodySeal::Stopped { step_seq: 3 }),
        Err(DurableBodyError::WakeUpTimeLimit { step_seq: 3 })
    ));
}

/// Raised, open cursor: the quarantine of code raised in the durable body,
/// with the type and the message of the host's error.
#[test]
fn a_raised_error_over_an_open_cursor_quarantines_as_code_raised() {
    match settle_by_seal(raised(), BodySeal::Open) {
        Err(DurableBodyError::Quarantine(detail)) => {
            assert_eq!(detail.reason(), QuarantineReason::WorkflowCodeRaised);
            let text = crate::workflow_engine::quarantine::render_quarantine_detail(&detail);
            assert!(text.contains("ValueError: the input is odd"), "{text}");
        }
        other => panic!("a raised error quarantines: {other:?}"),
    }
}

fn every_end() -> Vec<HostBodyEnd> {
    vec![
        HostBodyEnd::Returned(completed()),
        HostBodyEnd::Suspended,
        raised(),
    ]
}

/// A failure that ends the wake-up gives that failure for each end of the
/// body: a lost claim is never read as a completed run, a suspend or a
/// raised error.
#[test]
fn each_end_of_a_body_over_a_failure_that_ends_the_wake_up_gives_that_failure() {
    let failures = [
        EndingFailure::LostClaim,
        EndingFailure::RunAbsent,
        EndingFailure::CallDeferred {
            step_seq: 3,
            cause: DeferredCallCause::KeyMovedDuringCall { tries: 2 },
        },
        EndingFailure::Quarantine(QuarantineDetail::code_raised(
            CodePlace::DurableFunctionBody,
            "the body raised",
        )),
        EndingFailure::VersionMoveSuperseded,
    ];
    for failure in failures {
        for end in every_end() {
            let settled = settle_by_seal(end.clone(), BodySeal::Failed(failure.clone()));
            let Err(error) = settled else {
                panic!("{failure:?} over {end:?} must fail");
            };
            assert_eq!(EndingFailure::of_error(&error), Some(failure.clone()));
        }
    }
}

#[test]
fn the_errors_that_end_a_wake_up_are_kept_by_the_seal_and_the_others_are_not() {
    assert_eq!(
        EndingFailure::of_error(&DurableBodyError::LostClaim),
        Some(EndingFailure::LostClaim)
    );
    assert_eq!(
        EndingFailure::of_error(&DurableBodyError::RunAbsent),
        Some(EndingFailure::RunAbsent)
    );
    assert_eq!(
        EndingFailure::of_error(&DurableBodyError::Quarantine(swallowed_by_return_detail())),
        None,
        "a swallowed suspend is kept as a swallow, not as a failure"
    );
    assert_eq!(
        EndingFailure::of_error(&DurableBodyError::InvalidCall(
            InvalidDurableCall::SleepNotAboveZero
        )),
        None
    );
    assert_eq!(
        EndingFailure::of_error(&DurableBodyError::WakeUpTimeLimit { step_seq: 1 }),
        None
    );
}

/// The seal keeps the fact that the engine branches on: a failure that can
/// clear stays one that the engine retries, and one that cannot clear stays
/// one that it ends in a defect, each with the text of the failure.
#[test]
fn a_broker_failure_keeps_its_retry_fact_and_its_text_in_the_seal() {
    let retryable = BrokerError::ConnectionFailed("the connection ended".to_owned());
    let kept = EndingFailure::of_error(&DurableBodyError::Broker(retryable))
        .expect("a broker failure ends the wake-up");
    let Err(DurableBodyError::Broker(rebuilt)) =
        settle_by_seal(HostBodyEnd::Suspended, BodySeal::Failed(kept))
    else {
        panic!("the wake-up ends with the broker failure");
    };
    assert!(rebuilt.is_retryable());
    assert!(
        rebuilt.to_string().contains("the connection ended"),
        "{rebuilt}"
    );

    let repeating = BrokerError::HistoryReadContract("a row broke its contract".to_owned());
    let kept = EndingFailure::of_error(&DurableBodyError::Broker(repeating))
        .expect("a broker failure ends the wake-up");
    let Err(DurableBodyError::Broker(rebuilt)) = settle_by_seal(raised(), BodySeal::Failed(kept))
    else {
        panic!("the wake-up ends with the broker failure");
    };
    assert!(!rebuilt.is_retryable());
    assert!(
        rebuilt.to_string().contains("a row broke its contract"),
        "{rebuilt}"
    );
}
