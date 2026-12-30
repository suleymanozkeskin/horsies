//! The pages of the lists of steps and events.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::operations::reads::paging::{
    cursor_at, history_cursor_at, history_position_of, page_of, position_of, ListKind, PageAsked,
};
use crate::operations::wire::families::reads::PageSize;
use perennial_core_model::catalog::InvalidCallCode;
use perennial_core_model::core::id_texts::PageCursorText;
use perennial_core_model::refusal::{CallField, Failure, RefusalKind};
use perennial_core_store::broker::workflow_history::{HistoryPosition, HistorySource};

fn asked(size: usize, after: Option<PageCursorText>) -> PageAsked {
    PageAsked {
        size: PageSize::new(size).expect("a page size inside its bound"),
        after,
    }
}

fn numbers(count: i64) -> Vec<i64> {
    (1..=count).collect()
}

fn refused(failure: Failure) -> RefusalKind {
    match failure {
        Failure::Refused { kind, .. } => kind,
        Failure::Defect(defect) => panic!("a refusal was expected, got {defect:?}"),
    }
}

fn invalid(code: InvalidCallCode, field: CallField) -> RefusalKind {
    RefusalKind::InvalidCall { code, field }
}

#[test]
fn the_first_page_holds_the_first_items_and_a_cursor_of_its_last() {
    let page = page_of(ListKind::Steps, numbers(5), |n| *n, &asked(2, None)).expect("a page");
    assert_eq!(page.items, vec![1, 2]);
    let next = page.next.expect("more items follow");
    assert_eq!(position_of(ListKind::Steps, &next).expect("a cursor"), 2);
}

#[test]
fn a_page_after_a_cursor_starts_past_its_position() {
    let after = cursor_at(ListKind::Steps, 2);
    let page = page_of(ListKind::Steps, numbers(5), |n| *n, &asked(2, Some(after))).expect("page");
    assert_eq!(page.items, vec![3, 4]);
    assert!(page.next.is_some());
}

#[test]
fn the_last_page_has_no_cursor_and_an_exact_fit_has_none_either() {
    let after = cursor_at(ListKind::Steps, 4);
    let last = page_of(ListKind::Steps, numbers(5), |n| *n, &asked(3, Some(after))).expect("page");
    assert_eq!(last.items, vec![5]);
    assert_eq!(last.next, None);
    let exact = page_of(ListKind::Steps, numbers(4), |n| *n, &asked(4, None)).expect("page");
    assert_eq!(exact.items.len(), 4);
    assert_eq!(exact.next, None);
}

#[test]
fn a_list_with_no_item_gives_an_empty_page() {
    let page = page_of(ListKind::Steps, Vec::<i64>::new(), |n| *n, &asked(10, None)).expect("page");
    assert!(page.items.is_empty());
    assert_eq!(page.next, None);
}

/// A page size outside 1 to 1,000 is refused at its constructor with the
/// code that the reader of the wire gives it, so no page ask holds one.
#[test]
fn a_page_size_outside_one_to_one_thousand_is_refused_at_its_constructor() {
    for size in [0, 1_001] {
        let refused = PageSize::new(size).expect_err("a size outside the bound");
        assert_eq!(refused.invalid_call(), InvalidCallCode::CountOutOfRange);
        assert_eq!(refused.to_string(), format!("{size} is outside 1..=1000"));
    }
    assert!(page_of(ListKind::Steps, numbers(3), |n| *n, &asked(1_000, None)).is_ok());
    assert!(page_of(ListKind::Steps, numbers(3), |n| *n, &asked(1, None)).is_ok());
}

#[test]
fn a_cursor_of_another_list_is_refused() {
    let events = history_cursor_at(HistoryPosition {
        at_micros: 1,
        source: HistorySource::StoredEvent,
        id: 1,
    });
    let refusal = page_of(ListKind::Steps, numbers(3), |n| *n, &asked(1, Some(events)))
        .expect_err("another list");
    assert_eq!(
        refused(refusal),
        invalid(InvalidCallCode::CursorOfAnotherList, CallField::After)
    );
}

#[test]
fn a_cursor_that_does_not_read_is_malformed_or_from_a_newer_format() {
    let steps_tag = cursor_at(ListKind::Steps, 1).0[1];
    let cases = [
        (vec![], InvalidCallCode::TextFormMalformed),
        (
            vec![0, steps_tag, 0, 0, 0, 0, 0, 0, 0, 1],
            InvalidCallCode::TextFormMalformed,
        ),
        (
            vec![9, steps_tag, 0, 0, 0, 0, 0, 0, 0, 1],
            InvalidCallCode::TextFromNewerFormat,
        ),
        (vec![1, steps_tag, 0, 0], InvalidCallCode::TextFormMalformed),
        (
            vec![1, steps_tag, 0, 0, 0, 0, 0, 0, 0, 1, 7],
            InvalidCallCode::TextFormMalformed,
        ),
    ];
    for (payload, code) in cases {
        let refusal = position_of(ListKind::Steps, &PageCursorText(payload.clone()))
            .expect_err("a cursor that does not read");
        assert_eq!(
            refused(refusal),
            invalid(code, CallField::After),
            "{payload:?}"
        );
    }
}

#[test]
fn the_cursors_of_the_two_lists_name_different_tags() {
    assert_ne!(
        cursor_at(ListKind::Steps, 1).0[1],
        history_cursor_at(HistoryPosition {
            at_micros: 1,
            source: HistorySource::StoredEvent,
            id: 1,
        })
        .0[1]
    );
}

#[test]
fn a_history_cursor_names_its_time_its_source_and_its_row() {
    let position = HistoryPosition {
        at_micros: 1_700_000_000_123_456,
        source: HistorySource::Signal,
        id: 42,
    };
    let cursor = history_cursor_at(position);
    assert_eq!(history_position_of(&cursor).expect("a cursor"), position);
}

#[test]
fn a_history_cursor_of_the_steps_list_is_a_cursor_of_another_list() {
    let steps = cursor_at(ListKind::Steps, 1);
    let refusal = history_position_of(&steps).expect_err("another list");
    assert_eq!(
        refused(refusal),
        invalid(InvalidCallCode::CursorOfAnotherList, CallField::After)
    );
}

#[test]
fn a_history_cursor_with_an_unknown_source_is_malformed() {
    let mut cursor = history_cursor_at(HistoryPosition {
        at_micros: 1,
        source: HistorySource::RunRow,
        id: 0,
    });
    cursor.0[10] = 9;
    let refusal = history_position_of(&cursor).expect_err("an unknown source");
    assert_eq!(
        refused(refusal),
        invalid(InvalidCallCode::TextFormMalformed, CallField::After)
    );
}

#[test]
fn a_history_cursor_with_a_time_outside_the_calendar_is_malformed() {
    let cursor = history_cursor_at(HistoryPosition {
        at_micros: i64::MAX,
        source: HistorySource::StoredEvent,
        id: 1,
    });
    let refusal = history_position_of(&cursor).expect_err("a time outside the calendar");
    assert_eq!(
        refused(refusal),
        invalid(InvalidCallCode::TextFormMalformed, CallField::After)
    );
}
