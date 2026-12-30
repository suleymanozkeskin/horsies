//! The rule for a value codec that fails on a value of a durable run: nothing is
//! recorded, the wake-up ends, and the run is due again later. The failure is a
//! fact about the codec of this worker (its key service is down, or the app has
//! no codec), and not about the value.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use super::{DeferredCallCause, DurableBodyError};
use perennial_core_model::core::value_codec::ValueCodecError;
use perennial_core_store::workflow_engine::quarantine::{QuarantineDetail, UnreadableRecord};

/// The end of the call at `step_seq` whose value `what` met the failed codec.
/// Writes one log line with the cause; the end of the wake-up names the run.
pub(super) fn deferred_by_codec(
    step_seq: i32,
    what: &str,
    cause: &ValueCodecError,
) -> DurableBodyError {
    tracing::warn!(
        step_seq,
        error = %cause,
        "the value codec of this worker failed on {what} at step {step_seq} of a durable run \
         ({cause})"
    );
    DurableBodyError::CallDeferred {
        step_seq,
        cause: DeferredCallCause::ValueCodecRefused,
    }
}

/// The end of the call at `step_seq` whose value `what` was not encoded or not
/// decoded for `cause`: deferred when the codec failed, else the quarantine of
/// the run with the record `record`. Writes a log line only for a failed codec.
pub(super) fn end_of_codec_refusal(
    step_seq: i32,
    record: UnreadableRecord,
    what: &str,
    cause: &ValueCodecError,
) -> DurableBodyError {
    match cause.is_failure_of_the_codec() {
        true => deferred_by_codec(step_seq, what, cause),
        false => DurableBodyError::Quarantine(QuarantineDetail::record_unreadable(
            record,
            &format!("{what} at step {step_seq}: {cause}"),
        )),
    }
}

#[cfg(test)]
mod tests {
    use uuid::Uuid;

    use super::*;
    use perennial_core_model::core::value_codec::{
        CodecCrash, CodecOperation, CodecRole, CodecRoot,
    };

    #[test]
    fn a_failed_codec_defers_the_call_and_a_broken_record_quarantines_the_run() {
        let failed = ValueCodecError::CodecPanicked {
            role: CodecRole::Output,
            root: CodecRoot::workflow_run(Uuid::from_u128(1)),
            operation: CodecOperation::Decode,
            crash: CodecCrash::Panicked,
        };
        let deferred =
            end_of_codec_refusal(4, UnreadableRecord::StepOutcome, "the outcome", &failed);
        assert!(
            matches!(
                deferred,
                DurableBodyError::CallDeferred {
                    step_seq: 4,
                    cause: DeferredCallCause::ValueCodecRefused,
                }
            ),
            "{deferred:?}"
        );

        let broken = ValueCodecError::MalformedHeader { header: Some(9) };
        let quarantined =
            end_of_codec_refusal(4, UnreadableRecord::StepOutcome, "the outcome", &broken);
        let DurableBodyError::Quarantine(QuarantineDetail::RecordUnreadable { record, cause }) =
            quarantined
        else {
            panic!("a broken record quarantines the run: {quarantined:?}");
        };
        assert_eq!(record, UnreadableRecord::StepOutcome);
        assert!(
            cause.as_str().contains("the outcome at step 4"),
            "{cause:?}"
        );
    }
}
