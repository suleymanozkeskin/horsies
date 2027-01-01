//! The reader of the metadata of a frame: what it allocates, and the place that
//! its errors name.

use perennial_core_model::model_test_support::allocator::alloc_count_of_this_thread;

use super::version_eighteen::{in_workflow, meta_text, shared_run_frame};
use super::*;
use crate::worker::executor::protocol::metadata::{parse_metadata, Fields};

/// One list for each of the 8 objects, and two more when the list of the 19
/// fields grows. No name and no text is copied.
#[test]
fn the_metadata_of_a_run_is_read_without_a_copy_of_a_text() {
    let meta = meta_text(&shared_run_frame(in_workflow()));
    let before = alloc_count_of_this_thread();
    let metadata = parse_metadata(meta.as_bytes()).unwrap();
    let made = alloc_count_of_this_thread() - before;
    assert_eq!(metadata.names().count(), 19, "{meta}");
    assert_eq!(made, 10, "{meta}");
}

/// A field is found and read with no allocation, also in an inner object.
#[test]
fn a_good_field_is_read_without_an_allocation() {
    let meta = meta_text(&shared_run_frame(in_workflow()));
    let metadata = parse_metadata(meta.as_bytes()).unwrap();
    let before = alloc_count_of_this_thread();
    let fields = Fields::root(&metadata);
    let workflow = fields.object("workflow").unwrap();
    assert_eq!(fields.text("task_name"), Ok("app.tasks.fetch"));
    assert_eq!(workflow.whole("step_seq"), Ok(3));
    assert_eq!(alloc_count_of_this_thread() - before, 0);
}

#[test]
fn an_error_names_the_place_of_its_field() {
    let metadata =
        parse_metadata(br#"{"a":{"b":{"c":1}},"list":[{"d":{"e":2}},{"d":{}}]}"#).unwrap();
    let root = Fields::root(&metadata);
    let text_at = |field: &str| MalformedFrame::WrongType {
        field: field.to_owned(),
        expected: ExpectedType::Text,
    };
    assert_eq!(root.text("a"), Err(text_at("a")));
    let outer = root.object("a").unwrap();
    assert_eq!(outer.object("b").unwrap().text("c"), Err(text_at("a.b.c")));
    let items = root.objects("list").unwrap();
    let inner = items[0].object("d").unwrap();
    assert_eq!(inner.text("e"), Err(text_at("list[0].d.e")));
    assert_eq!(
        items[1].object("d").unwrap().text("e"),
        Err(MalformedFrame::MissingField {
            field: "list[1].d.e".to_owned(),
        }),
    );
}
