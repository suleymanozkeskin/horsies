//! Each reader of an opaque text names a newer format before it checks the size bound of the
//! present format.

use perennial_core_model::catalog::InvalidCallCode;
use perennial_core_model::core::id_texts::{
    encode_base64url_nopad, FeedPositionText, TextFormKind, WorkerIdText,
};
use perennial_core_model::wire::read::{ReadFailure, ReadWire, Reader, ValueArea};
use perennial_core_store::broker::ops::list_runs::RunListCursor;
use perennial_core_store::broker::outbox::DeferredCallRecord;
use serde_json::{json, Value};

use crate::operations::wire::families::commands::{FiresArgs, LimitRunsArgs};
use crate::operations::wire::families::reads::arguments::{ChangeTokenWire, PageCursorWire};
use crate::operations::wire::families::sends::requests::CallAnswerRequest;

/// Gives the code with which one reader refuses a text.
type CodeOfText = fn(&str) -> InvalidCallCode;

/// A text above the bound of `kind`, with a header that names `version`.
fn above_the_bound(kind: TextFormKind, version: u8) -> String {
    let header = encode_base64url_nopad(&[version, kind.kind_byte(), 0]);
    format!("{}{header}{}", kind.prefix(), "A".repeat(kind.max_bytes()))
}

/// The code with which the reader of `T` refuses `value`.
fn code_of<T: ReadWire>(value: &Value) -> InvalidCallCode {
    match T::read(&Reader::root(value, ValueArea::new(&[]))) {
        Err(ReadFailure::Value(refused)) => refused.code,
        Err(ReadFailure::Shape(shape)) => panic!("a refusal of the shape: {shape:?}"),
        Ok(_) => panic!("the reader accepts {value}"),
    }
}

fn code_of_fires(text: &str) -> InvalidCallCode {
    code_of::<FiresArgs>(&json!({
        "name": "sched", "page_size": 10, "after": text, "from_at": null, "to_at": null,
    }))
}

fn code_of_limit_runs(text: &str) -> InvalidCallCode {
    code_of::<LimitRunsArgs>(&json!({
        "name": "lim", "key": { "kind": "every_key" }, "role": null, "page_size": 10, "after": text,
    }))
}

/// `call_answer` reads the text as it is, and the parse of the held call refuses it.
fn code_of_call_answer(text: &str) -> InvalidCallCode {
    let value = json!({ "call": text });
    match CallAnswerRequest::read(&Reader::root(&value, ValueArea::new(&[]))) {
        Ok(request) => DeferredCallRecord::parse(&request.call.0)
            .expect_err("the text is no held call")
            .invalid_call_code(),
        Err(_) => panic!("the reader leaves the text to the parse"),
    }
}

#[test]
fn a_reader_names_a_newer_format_before_the_size_bound_of_the_present_format() {
    let readers: [(TextFormKind, CodeOfText); 8] = [
        (TextFormKind::FeedPosition, |text| {
            code_of::<FeedPositionText>(&json!(text))
        }),
        (TextFormKind::WorkerId, |text| {
            code_of::<WorkerIdText>(&json!(text))
        }),
        (TextFormKind::PageCursor, |text| {
            code_of::<RunListCursor>(&json!(text))
        }),
        (TextFormKind::PageCursor, |text| {
            code_of::<PageCursorWire>(&json!(text))
        }),
        (TextFormKind::ChangeToken, |text| {
            code_of::<ChangeTokenWire>(&json!(text))
        }),
        (TextFormKind::PageCursor, code_of_fires),
        (TextFormKind::PageCursor, code_of_limit_runs),
        (TextFormKind::HeldCall, code_of_call_answer),
    ];
    for (row, (kind, code_of_text)) in readers.into_iter().enumerate() {
        let present = kind.format_version();
        assert_eq!(
            code_of_text(&above_the_bound(kind, present + 1)),
            InvalidCallCode::TextFromNewerFormat,
            "reader {row}, {kind:?}"
        );
        assert_eq!(
            code_of_text(&above_the_bound(kind, present)),
            InvalidCallCode::TextSizeOutOfRange,
            "reader {row}, {kind:?}"
        );
    }
}
