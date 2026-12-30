//! A value that a holder keeps in blocks: the frame carries the
//! bytes of every block, in order, with no join.

use std::io::{self, IoSlice, Write};
use std::sync::Arc;

use super::*;
use perennial_core_model::core::codec::user_value::MAX_VALUE_JSON_DEPTH;
use perennial_core_model::core::value_codec::PlainStoredValue;

/// A holder of blocks, as the Python encoder keeps them.
struct Blocks(Vec<Vec<u8>>);

impl HeldValue for Blocks {
    fn block_count(&self) -> usize {
        self.0.len()
    }

    fn block(&self, index: usize) -> Option<&[u8]> {
        self.0.get(index).map(Vec::as_slice)
    }
}

/// The stored form of a value with a character of two bytes (`é`), cut so that
/// a block ends inside it.
const TEXT: &str = "\0{\"name\":\"aé\",\"numbers\":[1,2,3,4,5,6,7,8,9]}";

fn held_value(holder: Arc<dyn HeldValue>) -> ReportedResult {
    ReportedResult::Value(ReportedValue::Held(holder))
}

/// The value whose stored form is `text`, as a frame reader gives it.
fn stored(text: &str) -> ReportedResult {
    ReportedResult::Value(ReportedValue::Owned(
        PlainStoredValue::of_stored(text.as_bytes().to_vec()).expect("a plain header byte"),
    ))
}

fn held(parts: Vec<Vec<u8>>) -> ReportedResult {
    held_value(Arc::new(Blocks(parts)))
}

/// `TEXT` in blocks of `size` bytes: a block can end inside `é`.
fn blocks_of(size: usize) -> Vec<Vec<u8>> {
    TEXT.as_bytes().chunks(size).map(<[u8]>::to_vec).collect()
}

fn result_frame(envelope: ReportedResult) -> ChildFrame {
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
    let one_text = encode_child_frame(&result_frame(stored(TEXT)))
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

    assert_eq!(decoded, result_frame(stored(TEXT)));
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
fn a_held_value_equals_the_owned_one_and_joins_to_it() {
    let ReportedResult::Value(value) = held(blocks_of(4)) else {
        panic!("a holder keeps a value");
    };

    assert_eq!(value.block_count(), blocks_of(4).len());
    assert_eq!(value.byte_len(), TEXT.len());
    assert_eq!(ReportedResult::Value(value.clone()), stored(TEXT));
    let joined = value.into_stored();
    assert_eq!(joined.stored(), TEXT.as_bytes());
}

/// A value frame whose body has no plain header byte is malformed, and so is
/// one with no body.
#[test]
fn a_value_frame_needs_the_header_byte_of_a_stored_form() {
    let meta = split(
        &encode_child_frame(&result_frame(stored(TEXT)))
            .unwrap()
            .to_bytes(),
    )
    .0;
    let meta = String::from_utf8(meta).expect("metadata is JSON text");
    for body in [b"".as_slice(), b"1", b"\x011"] {
        let _refused = malformed_child(&framed(&meta, body));
    }
}

/// A holder that gives the same block `times` times: a large body with no
/// large memory.
struct Repeated {
    block: Vec<u8>,
    times: usize,
}

impl HeldValue for Repeated {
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
    let envelope = held_value(Arc::new(Repeated { block, times }));

    let refused = encode_child_frame(&result_frame(envelope)).unwrap_err();

    assert_eq!(
        refused,
        FrameEncodeError::BodyOverBound { bytes: times << 20 }
    );
}

fn bytes_of(frame: &ChildFrame) -> Vec<u8> {
    encode_child_frame(frame).unwrap().to_bytes()
}

/// The parent judges the text of a value itself, by the rule of a user value: a
/// child that sends another text than its host judged sends a malformed frame.
#[test]
fn a_value_that_is_no_user_value_makes_its_frame_malformed() {
    let nested = |levels: usize| format!("{}{}", "[".repeat(levels), "]".repeat(levels));
    let too_deep = nested(MAX_VALUE_JSON_DEPTH + 1);
    let refused: [&[u8]; 6] = [
        b"",
        b"not json",
        b"1 2",
        b"\"\xff\"",
        br#"{"__h_x":1}"#,
        too_deep.as_bytes(),
    ];
    for plain in refused {
        let frame = bytes_of(&result_frame(ReportedResult::value(plain)));
        assert!(
            matches!(malformed_child(&frame), MalformedFrame::ValueRefused(_)),
            "{plain:?}"
        );
    }
    let deepest = result_frame(ReportedResult::value(
        nested(MAX_VALUE_JSON_DEPTH).as_bytes(),
    ));
    assert_eq!(decode_child_bytes(&bytes_of(&deepest)).unwrap(), deepest);
}

/// The body of an error end is the result envelope of an error: a text that is
/// no envelope, and the envelope of a value, make the frame malformed.
#[test]
fn an_error_whose_envelope_does_not_read_makes_its_frame_malformed() {
    const ERROR: &str = r#"{"__h_task_result__":true,"ok":null,"err":{"exception":null,"error_code":"CUSTOM_ERR","data":null,"message":null}}"#;
    let error = result_frame(ReportedResult::of_envelope_text(ERROR));
    let bytes = bytes_of(&error);
    assert_eq!(decode_child_bytes(&bytes).unwrap(), error);

    let meta = String::from_utf8(split(&bytes).0).expect("metadata is JSON text");
    let with_code = |code: &str| ERROR.replace("CUSTOM_ERR", code);
    for body in [
        "not json".to_owned(),
        "[1]".to_owned(),
        r#"{"ok":1}"#.to_owned(),
        r#"{"__h_task_result__":true,"ok":1,"err":null}"#.to_owned(),
        with_code(""),
        with_code(&"C".repeat(65)),
        with_code("rate_limited"),
        with_code("RATE-LIMITED"),
    ] {
        let refused = malformed_child(&framed(&meta, body.as_bytes()));
        assert!(
            matches!(refused, MalformedFrame::ErrorNotReadable { .. }),
            "{body}: {refused:?}"
        );
    }
}
