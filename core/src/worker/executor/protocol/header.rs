//! The frame header and the encoded form of a frame.

use std::io::{self, IoSlice, Write};

use serde::Serialize;

use crate::core::codec::to_json_bytes;
use crate::operations::wire::WIRE_META_MAXIMUM;

use super::values::{ReportedResult, ReportedValue};

/// The header: the metadata length (`u32`) and the body length (`u64`),
/// big-endian (Python `struct.Struct('>IQ')`).
pub const HEADER_BYTES: usize = 12;
/// Metadata is a JSON object, so `{}` is the smallest valid value.
pub const MIN_META_BYTES: u32 = 2;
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
/// PostgreSQL cannot store a field of 1 GiB or more, so a larger input or
/// result could never be saved. This bound changes no outcome: it only fails
/// earlier.
pub const MAX_BODY_BYTES: u64 = (1 << 30) - 1;

/// The body of a frame that carries none.
pub(super) const NO_BODY: &[u8] = &[];

/// The sizes of a header that is inside the bounds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FrameSizes {
    meta_bytes: usize,
    body_bytes: usize,
}

impl FrameSizes {
    pub fn meta_bytes(self) -> usize {
        self.meta_bytes
    }

    pub fn body_bytes(self) -> usize {
        self.body_bytes
    }
}

/// A header declared more than [`MAX_META_BYTES`] or [`MAX_BODY_BYTES`], or
/// less than [`MIN_META_BYTES`]. Nothing is allocated for its frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error(
    "frame header declares {meta_bytes} bytes of metadata and {body_bytes} bytes of body; \
     the bounds are {MIN_META_BYTES} to {MAX_META_BYTES} and at most {MAX_BODY_BYTES}"
)]
pub struct FrameOverBound {
    pub meta_bytes: u32,
    pub body_bytes: u64,
}

/// Check a header against the bounds, before any buffer is allocated.
pub fn parse_header(header: [u8; HEADER_BYTES]) -> Result<FrameSizes, FrameOverBound> {
    let meta_bytes = u32::from_be_bytes([header[0], header[1], header[2], header[3]]);
    let body_bytes = u64::from_be_bytes([
        header[4], header[5], header[6], header[7], header[8], header[9], header[10], header[11],
    ]);
    let meta_in_bounds = (MIN_META_BYTES..=MAX_META_BYTES).contains(&meta_bytes);
    let body_in_bounds = body_bytes <= MAX_BODY_BYTES;
    match (meta_in_bounds, body_in_bounds) {
        // Both bounds are below 2^30, so both sizes fit a usize on every
        // supported target.
        (true, true) => Ok(FrameSizes {
            meta_bytes: meta_bytes as usize,
            body_bytes: body_bytes as usize,
        }),
        _ => Err(FrameOverBound {
            meta_bytes,
            body_bytes,
        }),
    }
}

/// A frame that cannot be sent: it is over a bound of the header.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum FrameEncodeError {
    #[error("frame metadata has {bytes} bytes; the bound is {MAX_META_BYTES}")]
    MetadataOverBound { bytes: usize },
    #[error("frame body has {bytes} bytes; the bound is {MAX_BODY_BYTES}")]
    BodyOverBound { bytes: usize },
}

/// The body of a frame, borrowed from where it lives. A body is one slice
/// of bytes, or the blocks of a value; no body is copied into a
/// buffer of its own.
#[derive(Debug, Clone, Copy)]
pub enum FrameBody<'body> {
    Bytes(&'body [u8]),
    Value(&'body ReportedValue),
}

impl<'body> From<&'body [u8]> for FrameBody<'body> {
    fn from(bytes: &'body [u8]) -> Self {
        Self::Bytes(bytes)
    }
}

impl<'body> From<&'body ReportedResult> for FrameBody<'body> {
    fn from(result: &'body ReportedResult) -> Self {
        match result {
            ReportedResult::Value(value) => Self::Value(value),
            ReportedResult::Error(error) => Self::Bytes(error.envelope().as_bytes()),
        }
    }
}

/// The slices of a frame body, in order. A body of no byte gives none.
pub struct BodySlices<'body> {
    body: FrameBody<'body>,
    next: usize,
}

impl<'body> Iterator for BodySlices<'body> {
    type Item = &'body [u8];

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            let slice = match self.body {
                FrameBody::Bytes(bytes) => (self.next == 0).then_some(bytes),
                FrameBody::Value(value) => value.block(self.next),
            }?;
            self.next += 1;
            if !slice.is_empty() {
                return Some(slice);
            }
        }
    }
}

impl<'body> FrameBody<'body> {
    /// The length of the body in bytes.
    pub fn len(&self) -> usize {
        match self {
            Self::Bytes(bytes) => bytes.len(),
            Self::Value(value) => value.byte_len(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// The slices of the body, in order.
    pub fn slices(&self) -> BodySlices<'body> {
        BodySlices {
            body: *self,
            next: 0,
        }
    }
}

impl PartialEq for FrameBody<'_> {
    fn eq(&self, other: &Self) -> bool {
        self.len() == other.len()
            && self
                .slices()
                .flatten()
                .zip(other.slices().flatten())
                .all(|(left, right)| left == right)
    }
}

impl Eq for FrameBody<'_> {}

/// The header and the metadata of a frame, and its body apart from them, so
/// a large body is not copied.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EncodedFrame<'body> {
    head: Vec<u8>,
    body: FrameBody<'body>,
}

impl<'body> EncodedFrame<'body> {
    /// The header and the metadata.
    pub fn head(&self) -> &[u8] {
        &self.head
    }

    /// The length of the body in bytes.
    pub fn body_len(&self) -> usize {
        self.body.len()
    }

    /// The slices of the body, in order.
    pub fn body_slices(&self) -> BodySlices<'body> {
        self.body.slices()
    }

    /// The whole frame in one buffer: a copy of the body.
    pub fn to_bytes(&self) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(self.head.len() + self.body.len());
        bytes.extend_from_slice(&self.head);
        for slice in self.body.slices() {
            bytes.extend_from_slice(slice);
        }
        bytes
    }

    /// Write the head and then every slice of the body to `sink`, with
    /// vectored writes: a frame goes out in as few writes as the sink takes,
    /// and no byte of the body is copied. A partial write continues where it
    /// stopped. Bounded by the byte count of the frame: each pass writes at
    /// least one byte or ends.
    ///
    /// Errors are those of the sink; a sink that takes no byte gives
    /// `WriteZero`. After an error, part of the frame may have been written.
    pub fn write_to(&self, mut sink: impl Write) -> io::Result<()> {
        let mut parts: Vec<IoSlice<'_>> = Vec::with_capacity(1 + self.body.slices().count());
        parts.push(IoSlice::new(&self.head));
        parts.extend(self.body.slices().map(IoSlice::new));
        let mut remaining: &mut [IoSlice<'_>] = &mut parts;
        IoSlice::advance_slices(&mut remaining, 0);
        while !remaining.is_empty() {
            match sink.write_vectored(remaining) {
                Ok(0) => return Err(io::ErrorKind::WriteZero.into()),
                Ok(written) => IoSlice::advance_slices(&mut remaining, written),
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }
}

/// Encode `meta` as compact JSON and frame it with `body`.
///
/// The metadata types of this module hold only text, whole numbers, flags
/// and finite numbers, so the JSON encoding cannot fail; a failure is a
/// defect of this module and panics with its cause.
pub(super) fn pack<'body, M: Serialize>(
    meta: &M,
    body: impl Into<FrameBody<'body>>,
) -> Result<EncodedFrame<'body>, FrameEncodeError> {
    let body: FrameBody<'body> = body.into();
    let meta_bytes = to_json_bytes(meta)
        .expect("frame metadata holds only JSON-native values, so its encoding cannot fail");
    let meta_len = match u32::try_from(meta_bytes.len()) {
        Ok(len) if len <= MAX_META_BYTES => len,
        _ => {
            return Err(FrameEncodeError::MetadataOverBound {
                bytes: meta_bytes.len(),
            })
        }
    };
    let body_len = match u64::try_from(body.len()) {
        Ok(len) if len <= MAX_BODY_BYTES => len,
        _ => return Err(FrameEncodeError::BodyOverBound { bytes: body.len() }),
    };
    let mut head = Vec::with_capacity(HEADER_BYTES + meta_bytes.len());
    head.extend_from_slice(&meta_len.to_be_bytes());
    head.extend_from_slice(&body_len.to_be_bytes());
    head.extend_from_slice(&meta_bytes);
    Ok(EncodedFrame { head, body })
}
