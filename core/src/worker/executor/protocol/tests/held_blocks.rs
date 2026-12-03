//! A result envelope that a holder keeps in blocks: the frame carries the
//! bytes of every block, in order, with no join.

use std::io::{self, IoSlice, Write};
use std::sync::Arc;

use super::*;

/// A holder of blocks, as the Python encoder keeps them.
struct Blocks(Vec<Vec<u8>>);

impl HeldEnvelope for Blocks {
    fn block_count(&self) -> usize {
        self.0.len()
    }

    fn block(&self, index: usize) -> Option<&[u8]> {
        self.0.get(index).map(Vec::as_slice)
    }
}

/// The text of an envelope with a character of two bytes (`é`), cut so that
/// a block ends inside it.
const TEXT: &str = r#"{"__h_task_result__":true,"ok":"aé","err":null}"#;

fn held(parts: Vec<Vec<u8>>) -> ResultEnvelopeText {
    ResultEnvelopeText::held(Arc::new(Blocks(parts)))
}

/// `TEXT` in blocks of `size` bytes: a block can end inside `é`.
fn blocks_of(size: usize) -> Vec<Vec<u8>> {
    TEXT.as_bytes().chunks(size).map(<[u8]>::to_vec).collect()
}

fn result_frame(envelope: ResultEnvelopeText) -> ChildFrame {
    ChildFrame::Result(ResultFrame {
        task_id: task_id(T5),
        end: RunEnd::Result(envelope),
        started_at: reported(),
        rss: rss(30.5),
        task_loop: NoLeftWork::NoTaskLoop,
        child: ChildAfterFrame::ServesOn,
    })
}

#[test]
fn a_frame_from_blocks_has_the_bytes_of_the_frame_from_one_text() {
    let one_text = encode_child_frame(&result_frame(envelope(TEXT)))
        .unwrap()
        .to_bytes();

    for size in [1, 5, 7, TEXT.len() - 1, TEXT.len(), TEXT.len() + 10] {
        let from_blocks = encode_child_frame(&result_frame(held(blocks_of(size))))
            .unwrap()
            .to_bytes();

        assert_eq!(from_blocks, one_text, "blocks of {size} bytes");
    }
}

#[test]
fn the_header_counts_the_bytes_of_every_block() {
    let frame = result_frame(held(blocks_of(7)));
    let bytes = encode_child_frame(&frame).unwrap().to_bytes();

    let (_meta, body) = split(&bytes);

    assert_eq!(body, TEXT.as_bytes());
    assert_eq!(
        encode_child_frame(&frame).unwrap().body_len(),
        TEXT.len(),
        "the body length of the frame is the sum of the blocks"
    );
}

#[test]
fn a_frame_from_blocks_decodes_to_the_envelope_text() {
    let bytes = encode_child_frame(&result_frame(held(blocks_of(3))))
        .unwrap()
        .to_bytes();

    let decoded = decode_child_bytes(&bytes).unwrap();

    assert_eq!(decoded, result_frame(envelope(TEXT)));
}

#[test]
fn the_body_slices_are_the_blocks_in_order_and_skip_an_empty_block() {
    let mut parts = blocks_of(10);
    parts.insert(1, Vec::new());
    parts.push(Vec::new());
    let frame = result_frame(held(parts));
    let encoded = encode_child_frame(&frame).unwrap();

    let slices: Vec<&[u8]> = encoded.body_slices().collect();

    assert!(slices.iter().all(|slice| !slice.is_empty()));
    assert_eq!(slices.concat(), TEXT.as_bytes());
    assert_eq!(slices.len(), blocks_of(10).len());
}

/// A sink that takes at most `limit` bytes in one call, from the first
/// non-empty buffer only: it forces partial writes across block edges.
struct Trickle {
    taken: Vec<u8>,
    limit: usize,
    calls: usize,
}

impl Write for Trickle {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        self.calls += 1;
        let count = buffer.len().min(self.limit);
        self.taken.extend_from_slice(&buffer[..count]);
        Ok(count)
    }

    fn write_vectored(&mut self, buffers: &[IoSlice<'_>]) -> io::Result<usize> {
        match buffers.iter().find(|buffer| !buffer.is_empty()) {
            Some(buffer) => self.write(buffer),
            None => Ok(0),
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[test]
fn a_write_of_blocks_continues_after_each_partial_write() {
    let frame = result_frame(held(blocks_of(6)));
    let encoded = encode_child_frame(&frame).unwrap();

    for limit in [1, 4, 11, 1000] {
        let mut sink = Trickle {
            taken: Vec::new(),
            limit,
            calls: 0,
        };

        encoded.write_to(&mut sink).unwrap();

        assert_eq!(sink.taken, encoded.to_bytes(), "{limit} bytes per write");
    }
}

#[test]
fn a_write_of_blocks_gives_the_whole_frame_to_a_sink_that_takes_all_at_once() {
    let frame = result_frame(held(blocks_of(6)));
    let encoded = encode_child_frame(&frame).unwrap();
    let mut sink: Vec<u8> = Vec::new();

    encoded.write_to(&mut sink).unwrap();

    assert_eq!(sink, encoded.to_bytes());
}

/// A sink that takes no byte.
struct Closed;

impl Write for Closed {
    fn write(&mut self, _buffer: &[u8]) -> io::Result<usize> {
        Ok(0)
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[test]
fn a_sink_that_takes_no_byte_ends_the_write_with_write_zero() {
    let frame = result_frame(held(blocks_of(6)));
    let encoded = encode_child_frame(&frame).unwrap();

    let error = encoded.write_to(Closed).unwrap_err();

    assert_eq!(error.kind(), io::ErrorKind::WriteZero);
}

#[test]
fn a_held_envelope_has_no_str_form_and_a_copy_is_the_text() {
    let envelope = held(blocks_of(4));

    assert_eq!(envelope.block_count(), blocks_of(4).len());
    assert_eq!(envelope.byte_len(), TEXT.len());
    assert_eq!(envelope.to_text(), TEXT);
    assert_eq!(envelope.clone().into_string(), TEXT);
    assert_eq!(envelope, self::envelope(TEXT));
}

/// A holder that gives the same block `times` times: a large body with no
/// large memory.
struct Repeated {
    block: Vec<u8>,
    times: usize,
}

impl HeldEnvelope for Repeated {
    fn block_count(&self) -> usize {
        self.times
    }

    fn block(&self, index: usize) -> Option<&[u8]> {
        (index < self.times).then_some(self.block.as_slice())
    }
}

#[test]
fn a_body_over_the_bound_is_refused_by_the_sum_of_its_blocks() {
    let block = vec![b'a'; 1 << 20];
    let times = usize::try_from(MAX_BODY_BYTES >> 20).unwrap() + 1;
    let envelope = ResultEnvelopeText::held(Arc::new(Repeated { block, times }));

    let refused = encode_child_frame(&result_frame(envelope)).unwrap_err();

    assert_eq!(
        refused,
        FrameEncodeError::BodyOverBound { bytes: times << 20 }
    );
}
