//! Tests of the facts of an attempt write: each bound, and the refusal that a
//! user fact makes.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::catalog::InvalidCallCode;
use crate::core::value_codec::{CodecRole, STORED_VALUE_MAXIMUM, VALUE_CODEC_HEADER_LENGTH};
use crate::operations::attempts::{
    OutputChunk, OutputChunkRefused, OutputSeq, PublishedBytes, PublishedBytesRefused,
    PublishedValueName, PublishedValueNameRefused, RetentionClassId,
    OUTPUT_CHUNK_PLAIN_BYTES_MAXIMUM, PUBLISHED_VALUE_PLAIN_BYTES_MAXIMUM,
};
use crate::operations::{CallName, CallSite, LostReplyRepair, StatementAccess};
use crate::refusal::{CallField, Failure, RefusalKind, RefusalOf};

const SITE: CallSite = CallSite {
    call: CallName::WriteOutput,
    access: StatementAccess::Writes,
    lost_reply: LostReplyRepair::CallAgain,
};

fn invalid_call(failure: Failure) -> (InvalidCallCode, CallField) {
    match failure {
        Failure::Refused {
            kind: RefusalKind::InvalidCall { code, field },
            ..
        } => (code, field),
        Failure::Refused { kind, .. } => panic!("expected an InvalidCall refusal, got {kind:?}"),
        Failure::Defect(defect) => panic!("expected a refusal, got {defect:?}"),
    }
}

#[test]
fn the_plain_bound_of_a_chunk_leaves_room_for_the_codec_header_in_the_stored_bound() {
    assert_eq!(OUTPUT_CHUNK_PLAIN_BYTES_MAXIMUM, 65_536);
    assert_eq!(
        OUTPUT_CHUNK_PLAIN_BYTES_MAXIMUM + VALUE_CODEC_HEADER_LENGTH,
        CodecRole::OutputChunk.max_stored_bytes()
    );
    assert_eq!(CodecRole::OutputChunk.max_stored_bytes(), 65_537);
}

#[test]
fn the_plain_bound_of_a_published_value_leaves_room_for_the_codec_header_in_the_stored_bound() {
    assert_eq!(
        PUBLISHED_VALUE_PLAIN_BYTES_MAXIMUM + VALUE_CODEC_HEADER_LENGTH,
        STORED_VALUE_MAXIMUM
    );
    assert_eq!(
        CodecRole::PublishedValue.max_stored_bytes(),
        STORED_VALUE_MAXIMUM
    );
}

#[test]
fn a_chunk_of_one_byte_and_a_chunk_of_the_maximum_are_chunks() {
    assert!(OutputChunk::new(vec![0]).is_ok());
    let largest =
        OutputChunk::new(vec![0xFF; OUTPUT_CHUNK_PLAIN_BYTES_MAXIMUM]).expect("the largest chunk");
    assert_eq!(largest.as_bytes().len(), OUTPUT_CHUNK_PLAIN_BYTES_MAXIMUM);
}

#[test]
fn an_empty_chunk_is_refused_as_a_byte_size_out_of_range_of_the_chunk() {
    let refused = OutputChunk::new(Vec::new()).expect_err("no byte");
    assert_eq!(refused, OutputChunkRefused::Empty);
    assert_eq!(
        invalid_call(refused.failure(&SITE)),
        (InvalidCallCode::ByteSizeOutOfRange, CallField::Chunk)
    );
}

#[test]
fn a_chunk_above_the_maximum_is_refused_as_a_byte_size_out_of_range_of_the_chunk() {
    let refused = OutputChunk::new(vec![1; OUTPUT_CHUNK_PLAIN_BYTES_MAXIMUM + 1])
        .expect_err("one byte too many");
    assert_eq!(
        refused,
        OutputChunkRefused::AboveMaximum {
            given: OUTPUT_CHUNK_PLAIN_BYTES_MAXIMUM + 1
        }
    );
    assert_eq!(
        invalid_call(refused.failure(&SITE)),
        (InvalidCallCode::ByteSizeOutOfRange, CallField::Chunk)
    );
}

#[test]
fn a_chunk_number_is_at_least_one() {
    assert_eq!(OutputSeq::new(1).expect("one").get(), 1);
    assert_eq!(
        OutputSeq::new(i32::MAX).expect("the largest").get(),
        i32::MAX
    );
    assert_eq!(OutputSeq::new(0).expect_err("zero").given, 0);
    assert_eq!(OutputSeq::new(-4).expect_err("negative").given, -4);
}

#[test]
fn a_retention_class_id_is_at_least_one() {
    assert_eq!(RetentionClassId::new(1).expect("one").get(), 1);
    assert_eq!(RetentionClassId::new(0).expect_err("zero").given, 0);
}

#[test]
fn an_empty_value_name_is_refused_as_an_invalid_name_of_the_published_value() {
    let refused = PublishedValueName::new(String::new()).expect_err("no byte");
    assert_eq!(refused, PublishedValueNameRefused::Empty);
    assert_eq!(
        invalid_call(refused.failure(&SITE)),
        (InvalidCallCode::NameInvalid, CallField::Published)
    );
}

#[test]
fn a_value_name_above_the_maximum_is_refused_and_one_at_the_maximum_is_a_name() {
    assert!(PublishedValueName::new("n".repeat(255)).is_ok());
    let refused = PublishedValueName::new("n".repeat(256)).expect_err("one byte too many");
    assert_eq!(
        refused,
        PublishedValueNameRefused::AboveMaximum { given: 256 }
    );
    assert_eq!(
        invalid_call(refused.failure(&SITE)),
        (InvalidCallCode::NameInvalid, CallField::Published)
    );
}

#[test]
fn a_value_name_with_a_nul_character_is_refused_with_its_own_code() {
    let refused = PublishedValueName::new("a\0b".to_owned()).expect_err("a NUL character");
    assert_eq!(
        invalid_call(refused.failure(&SITE)),
        (InvalidCallCode::TextHasNul, CallField::Published)
    );
}

#[test]
fn a_published_value_above_the_maximum_is_refused_as_a_value_too_large() {
    let refused = PublishedBytesRefused {
        given: PUBLISHED_VALUE_PLAIN_BYTES_MAXIMUM + 1,
    };
    assert_eq!(
        invalid_call(refused.failure(&SITE)),
        (InvalidCallCode::ValueTooLarge, CallField::Value)
    );
}

#[test]
fn an_empty_published_value_and_a_small_one_are_values() {
    assert_eq!(
        PublishedBytes::new(Vec::new()).expect("empty").as_bytes(),
        b""
    );
    assert_eq!(
        PublishedBytes::new(b"\"x\"".to_vec())
            .expect("small")
            .into_bytes(),
        b"\"x\"".to_vec()
    );
}
