//! The content that version 22 adds: the child frame `feed_written`, which
//! has no member and no body.

use super::*;

#[test]
fn a_feed_written_frame_keeps_its_form_and_has_nothing_but_its_kind() {
    assert_child_bytes(
        &ChildFrame::FeedWritten,
        &framed(r#"{"kind":"feed_written"}"#, b""),
    );
    let _member = malformed_child(&framed(r#"{"kind":"feed_written","count":1}"#, b""));
    let _body = malformed_child(&framed(r#"{"kind":"feed_written"}"#, b"x"));
}
