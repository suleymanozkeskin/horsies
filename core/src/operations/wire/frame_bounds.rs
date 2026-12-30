//! The bounds of a call that travels in a frame between a child and its worker.

use super::WIRE_META_MAXIMUM;
use perennial_core_model::core::bounded_values::MAX_BODY_BYTES;

/// The largest metadata of one frame: the widest legal call of the operation
/// list ([`WIRE_META_MAXIMUM`]), so a call that the operation schema admits
/// travels in one frame. It follows the batch bound: a batch of
/// `BATCH_ITEM_MAXIMUM` items at their widest is about 7.2 MiB. The metadata is
/// read into a buffer only after its header passed this bound.
pub const MAX_META_BYTES: u32 = {
    assert!(
        WIRE_META_MAXIMUM <= u32::MAX as usize,
        "the widest call fits the 32-bit metadata length of the header"
    );
    #[expect(
        clippy::cast_possible_truncation,
        reason = "the assert above bounds the value by u32::MAX"
    )]
    let bound = WIRE_META_MAXIMUM as u32;
    bound
};

/// The most bytes of the metadata of one relayed call or reply: the bound of
/// the metadata of a frame.
pub const ATTEMPT_CALL_META_MAXIMUM: usize = MAX_META_BYTES as usize;

/// The most bytes of the metadata and the values of one relayed call together:
/// the bound of the body of a frame.
pub const ATTEMPT_CALL_BODY_MAXIMUM: usize = MAX_BODY_BYTES as usize;
