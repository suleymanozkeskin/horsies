//! Why a wake-up of a graph run cannot use a value of its run
//! ([`ValueRefusal`]): the value is broken, and the run is quarantined, or the
//! value codec of this worker failed, and the run is due again later. The second
//! says something about the codec and not about the value (its key service is
//! down, or the app has no codec), so nobody has to unblock the run.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use chrono::{DateTime, Utc};

use crate::workflow_engine::quarantine::QuarantineDetail;
use crate::workflow_engine::unbegun_wake_up::BegunWakeUp;
use perennial_core_model::core::value_codec::ValueCodecError;
use perennial_core_model::core::worker_bounds::UNHOSTED_OR_CODEC_RELEASE_DELAY;

/// How long a graph run waits after a failed codec: the delay of every release
/// whose cause can still hold at the next claim.
const CODEC_FAILURE_DELAY: Duration = UNHOSTED_OR_CODEC_RELEASE_DELAY;

/// Why a value of a graph run cannot be used.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ValueRefusal {
    /// Each wake-up meets it again: the run is quarantined with this detail.
    Quarantine(QuarantineDetail),
    /// The value codec of this worker failed: a later wake-up, or another worker,
    /// can use the value.
    CodecFailed(CodecFailure),
}

/// A failure of the value codec on a value of a graph run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CodecFailure {
    /// The value, for the log.
    pub(crate) what: String,
    pub(crate) cause: ValueCodecError,
}

impl ValueRefusal {
    /// The refusal that `cause` makes of the value `what`: the failure of the
    /// codec, or the quarantine that `quarantine` gives for a broken value. Pure.
    pub(crate) fn of_codec(
        cause: ValueCodecError,
        what: String,
        quarantine: impl FnOnce(&ValueCodecError) -> QuarantineDetail,
    ) -> Self {
        match cause.is_failure_of_the_codec() {
            true => Self::CodecFailed(CodecFailure { what, cause }),
            false => Self::Quarantine(quarantine(&cause)),
        }
    }
}

impl CodecFailure {
    /// When the run of `begun` is due again, from the engine time `now`. Writes one
    /// log line that names the value and the setting.
    pub(crate) fn due_again(&self, begun: &BegunWakeUp, now: DateTime<Utc>) -> DateTime<Utc> {
        let Self { what, cause } = self;
        tracing::warn!(
            workflow_run_id = %begun.workflow_run_id,
            wake_up_generation = begun.claim_generation,
            delay_seconds = CODEC_FAILURE_DELAY.as_secs(),
            error = %cause,
            "the value codec of this worker failed on {what} of a graph run ({cause}); the run is \
             due again after {} s; check the value_codec setting of the app of this worker",
            CODEC_FAILURE_DELAY.as_secs()
        );
        now + CODEC_FAILURE_DELAY
    }
}

#[cfg(test)]
mod tests {
    use uuid::Uuid;

    use super::*;
    use crate::workflow_engine::quarantine::UnreadableRecord;
    use perennial_core_model::core::value_codec::{
        CodecCrash, CodecOperation, CodecRole, CodecRoot,
    };

    #[test]
    fn a_failed_codec_and_a_broken_value_are_two_refusals() {
        let broken = |cause: &ValueCodecError| {
            QuarantineDetail::record_unreadable(UnreadableRecord::StepInput, &cause.to_string())
        };
        let failed = ValueCodecError::CodecPanicked {
            role: CodecRole::Input,
            root: CodecRoot::workflow_run(Uuid::nil()),
            operation: CodecOperation::Encode,
            crash: CodecCrash::Panicked,
        };
        assert_eq!(
            ValueRefusal::of_codec(failed.clone(), "the input".to_owned(), broken),
            ValueRefusal::CodecFailed(CodecFailure {
                what: "the input".to_owned(),
                cause: failed,
            })
        );
        let malformed = ValueCodecError::MalformedHeader { header: Some(9) };
        assert_eq!(
            ValueRefusal::of_codec(malformed.clone(), "the input".to_owned(), broken),
            ValueRefusal::Quarantine(broken(&malformed))
        );
    }
}
