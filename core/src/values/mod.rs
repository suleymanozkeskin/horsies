//! The stored values of an app: the codec boundary and the value bounds.
//!
//! The types live in the core; this module is the one public path.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

pub use perennial_core_model::core::codec::type_plan::{
    ByteCheckStepper, CheckFailure, CheckFailureCode, CheckMode, CheckOk, CompiledTypePlan,
    HazardPathSeg, IntRange, JsonParseHazard, JsonParseHazardKind, LiteralToken, NodeId,
    OpaqueIdKind, PackedCheckOk, PackedCheckStep, ParseRanges, RecordFieldDesc,
    RecordUnionMemberDesc, TypeNodeDesc, TypePlanDesc, TypePlanError, UnionLiteralFieldDesc,
    UnionMemberDesc,
};
pub use perennial_core_model::core::codec::{
    format_stored_float, BoundedTextRefused, FloatNotFinite, JsonConstant, JsonText,
    JsonTextRefused, StrictJsonError, SyntaxReason, TextRule, UserValueRefused, WriteBound,
    MAX_JSON_DEPTH, MAX_VALUE_JSON_DEPTH, STORED_FLOAT_TEXT_MAXIMUM,
};
pub use perennial_core_model::core::defaults::GIVE_UP_AFTER_MAXIMUM_MICROSECONDS;
pub use perennial_core_model::core::defaults::STORED_VALUE_MAXIMUM;
pub use perennial_core_model::core::value_codec::{
    decode_stored_bytes, digest_plain_bytes, encode_stored_bytes, CodecContext, CodecCrash,
    CodecOperation, CodecRaised, CodecReturnedFailure, CodecRole, CodecRoot, NoValueCodec,
    ValueCodec, ValueCodecError, ValueErased, KEY_TEXT_PLAIN_MAXIMUM, KEY_TEXT_STORED_MAXIMUM,
    MATCH_KEY_PLAIN_MAXIMUM, MATCH_KEY_STORED_MAXIMUM, OUTPUT_CHUNK_BYTES_MAXIMUM,
    RECORDED_VALUE_MAXIMUM, STORED_VALUE_WRAPPER_MARGIN, STORED_WRAPPER_MAXIMUM,
};
pub use perennial_core_store::history::identity::keys::{
    creating_run_limit_key_digest, input_field_limit_key_digest, no_creating_run_limit_key_digest,
    whole_limit_key_digest,
};
