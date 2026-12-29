//! The input of the next segment, encoded at the end of the body.
//!
//! `new_segment` itself calls no codec: a codec of a client can need the thread
//! that makes the call. So the end of the body encodes the input. An input above
//! the stored value limit is a refusal of the call: it is recorded at the step of
//! the call, as a refusal for open steps is, and the body runs again at once. In
//! that replay `new_segment` finds the record and gives the refusal.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use super::*;

/// The last answer of `new_segment` in a wake-up.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::workflow_engine::durable) enum SegmentCall {
    /// The body did not call it, or the call was refused.
    NotAccepted,
    /// It gave a segment. The call took no step; `step_seq` is the step that the
    /// next call of the body takes.
    AcceptedAt { step_seq: i32 },
}

/// The input of the segment that the end of a body starts.
pub(super) enum SegmentInput {
    /// The end starts no segment.
    NoSegment,
    /// The stored form of the input.
    Stored(Vec<u8>),
}

impl SegmentInput {
    /// The stored input of an end that starts a segment. Pure.
    ///
    /// Panics (a defect): [`DurableContext::check_segment_input`] encodes the input
    /// of each such end.
    pub(super) fn of_a_new_segment(self) -> Vec<u8> {
        match self {
            Self::Stored(stored) => stored,
            Self::NoSegment => {
                panic!("the end of a body starts a segment whose input is not encoded")
            }
        }
    }
}

/// The end of a body after the look at the input of its new segment.
pub(super) enum CheckedEnd {
    /// The end to write.
    ToWrite(Result<DurableBodyResult, DurableBodyError>, SegmentInput),
    /// The refusal of `new_segment` is recorded. The run is due again at once.
    BodyRunsAgain,
}

impl DurableContext {
    /// Encodes the input of the segment that `ended` starts. Another end stays as
    /// it is.
    ///
    /// Writes, for an input above the limit: the refusal, at the step of the
    /// `new_segment` call. A body that made another call of the context after it
    /// left no step for the record: that end is the error of the code.
    ///
    /// The end is an error when the codec failed or the refusal was not written.
    pub(super) async fn check_segment_input(
        &mut self,
        ended: Result<DurableBodyResult, DurableBodyError>,
    ) -> CheckedEnd {
        let Ok(DurableBodyResult::NewSegment { carry_bytes, .. }) = &ended else {
            return CheckedEnd::ToWrite(ended, SegmentInput::NoSegment);
        };
        let refusal = match self.stored_segment_input(carry_bytes) {
            Ok(stored) => return CheckedEnd::ToWrite(ended, SegmentInput::Stored(stored)),
            Err(ValueCodecError::StoredSizeExceeded { actual, limit, .. }) => {
                SegmentRefusal::InputTooLarge {
                    stored_bytes: actual,
                    limit_bytes: limit,
                }
            }
            Err(failed) => {
                let failed = DurableBodyError::NewSegment(NewSegmentError::Codec(failed));
                return CheckedEnd::ToWrite(Err(failed), SegmentInput::NoSegment);
            }
        };
        match self.record_refusal_of_the_last_call(refusal).await {
            Ok(()) => CheckedEnd::BodyRunsAgain,
            Err(failed) => CheckedEnd::ToWrite(Err(failed), SegmentInput::NoSegment),
        }
    }

    /// The input `carry` in its stored form. Pure but for the codec.
    fn stored_segment_input(&self, carry: &[u8]) -> Result<Vec<u8>, ValueCodecError> {
        encode_stored_bytes(
            Some(self.codec.as_ref()),
            carry,
            &CodecContext {
                root: CodecRoot::workflow_run(self.root_workflow_run_id),
                role: CodecRole::Input,
            },
            Some(self.stored_value_limit),
        )
    }

    /// Records `refusal` at the step of the accepted `new_segment` call.
    ///
    /// Errors: another call took that step (the refusal itself); a full segment, and
    /// those of [`Self::write_staged_segment_refusals`].
    async fn record_refusal_of_the_last_call(
        &mut self,
        refusal: SegmentRefusal,
    ) -> Result<(), DurableBodyError> {
        let next_seq = self.cursor.next_seq();
        match self.segment_call {
            SegmentCall::AcceptedAt { step_seq } if step_seq == next_seq => {
                self.stage_segment_refusal(refusal)?;
                self.write_staged_segment_refusals().await
            }
            SegmentCall::AcceptedAt { .. } | SegmentCall::NotAccepted => {
                Err(segment_refusal_of(refusal))
            }
        }
    }
}
