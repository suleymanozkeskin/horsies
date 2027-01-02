use chrono::Utc;
use uuid::Uuid;

use super::detail::{
    classify_covering_ranges, LiveAttemptFacts, RangeAbsenceObservation, TaskAbsenceReason,
};
use super::pages::{validate_page_size, PageRequestError, TaskListCursor, TaskListPageRequest};
use crate::history::identity::uuid7::mint_task_id;
use perennial_core_model::catalog::{InvalidCallCode, LimitPlace};
use perennial_core_model::core::defaults::PAGE_MAXIMUM;
use perennial_core_model::core::id_texts::{PageCursorText, TextFormError, TextFormKind};
use perennial_core_model::core::lifecycle::AttemptQueueState;

#[test]
fn absence_classification_is_monotonic_for_dropped_pinned_purged_and_42p01() {
    assert_eq!(
        classify_covering_ranges(&[]),
        TaskAbsenceReason::RunNotFound
    );

    // Closed unpurged -> RunNotFound
    assert_eq!(
        classify_covering_ranges(&[RangeAbsenceObservation {
            retention_class_id: 1,
            state: 2,
            purged_at: None,
            loss_reaches_the_run: false,
            leaf_missing_42p01: false,
        }]),
        TaskAbsenceReason::RunNotFound
    );

    // Open only -> RunNotFoundMayStillCommit
    assert_eq!(
        classify_covering_ranges(&[RangeAbsenceObservation {
            retention_class_id: 1,
            state: 1,
            purged_at: None,
            loss_reaches_the_run: false,
            leaf_missing_42p01: false,
        }]),
        TaskAbsenceReason::RunNotFoundMayStillCommit
    );

    // Open + closed unpurged -> RunNotFoundMayStillCommit
    assert_eq!(
        classify_covering_ranges(&[
            RangeAbsenceObservation {
                retention_class_id: 1,
                state: 2,
                purged_at: None,
                loss_reaches_the_run: false,
                leaf_missing_42p01: false,
            },
            RangeAbsenceObservation {
                retention_class_id: 2,
                state: 1,
                purged_at: None,
                loss_reaches_the_run: false,
                leaf_missing_42p01: false,
            },
        ]),
        TaskAbsenceReason::RunNotFoundMayStillCommit
    );

    // Detaching (3), Dropped (4), Pinned (5) beat Open (1)
    for loss_state in [3_i16, 4, 5] {
        assert_eq!(
            classify_covering_ranges(&[
                RangeAbsenceObservation {
                    retention_class_id: 2,
                    state: 1,
                    purged_at: None,
                    loss_reaches_the_run: false,
                    leaf_missing_42p01: false,
                },
                RangeAbsenceObservation {
                    retention_class_id: 1,
                    state: loss_state,
                    purged_at: None,
                    loss_reaches_the_run: false,
                    leaf_missing_42p01: false,
                },
            ]),
            TaskAbsenceReason::RunDroppedByRetention
        );
    }

    // Closed-after-purge (state = 2 with purged_at IS NOT NULL) -> RunDroppedByRetention
    assert_eq!(
        classify_covering_ranges(&[RangeAbsenceObservation {
            retention_class_id: 1,
            state: 2,
            purged_at: Some(Utc::now()),
            loss_reaches_the_run: false,
            leaf_missing_42p01: false,
        }]),
        TaskAbsenceReason::RunDroppedByRetention
    );

    // 42P01 missing leaf on a covering range with no state of retention -> RunDroppedOutsideRetention
    assert_eq!(
        classify_covering_ranges(&[RangeAbsenceObservation {
            retention_class_id: 1,
            state: 2,
            purged_at: None,
            loss_reaches_the_run: false,
            leaf_missing_42p01: true,
        }]),
        TaskAbsenceReason::RunDroppedOutsideRetention
    );

    // A recorded loss stands before retention, also when the leaf is there again; a
    // missing leaf of a range that retention reached is no loss.
    let range = |state: i16, loss_reaches_the_run: bool, leaf_missing_42p01: bool| {
        classify_covering_ranges(&[RangeAbsenceObservation {
            retention_class_id: 1,
            state,
            purged_at: None,
            loss_reaches_the_run,
            leaf_missing_42p01,
        }])
    };
    for state in 1..=4 {
        assert_eq!(
            range(state, true, false),
            TaskAbsenceReason::RunDroppedOutsideRetention,
            "state {state}"
        );
    }
    for state in 3..=5 {
        assert_eq!(
            range(state, false, true),
            TaskAbsenceReason::RunDroppedByRetention,
            "state {state}"
        );
    }
}

#[test]
fn task_absence_reason_round_trips_wire_text() {
    for reason in [
        TaskAbsenceReason::RunNotFound,
        TaskAbsenceReason::RunDroppedByRetention,
        TaskAbsenceReason::RunDroppedOutsideRetention,
        TaskAbsenceReason::RunNotFoundMayStillCommit,
    ] {
        assert_eq!(TaskAbsenceReason::parse(reason.as_str()), Some(reason));
        assert_eq!(reason.to_string(), reason.as_str());
    }
    assert_eq!(TaskAbsenceReason::parse("UNKNOWN"), None);
}

#[test]
fn page_size_enforces_1_to_page_maximum() {
    assert_eq!(
        validate_page_size(0),
        Err(PageRequestError::SizeOutOfRange { size: 0 })
    );
    assert_eq!(
        validate_page_size(0).unwrap_err().invalid_call_code(),
        InvalidCallCode::CountOutOfRange
    );
    assert!(validate_page_size(1).is_ok());
    assert!(validate_page_size(PAGE_MAXIMUM).is_ok());
    assert_eq!(
        validate_page_size(PAGE_MAXIMUM + 1),
        Err(PageRequestError::SizeOutOfRange {
            size: PAGE_MAXIMUM + 1
        })
    );
    assert!(TaskListPageRequest::first(0).is_err());
    assert!(TaskListPageRequest::first(1001).is_err());
    assert!(TaskListPageRequest::first(1000).is_ok());
}

#[test]
fn task_list_cursor_round_trips_and_rejects_other_list_and_wrong_kind() {
    let cursor = TaskListCursor {
        task_run_id: mint_task_id().unwrap(),
        retention_class_id: 7,
    };
    let text = cursor.to_text().unwrap();
    assert!(text.starts_with("pc_"));
    assert_eq!(TaskListCursor::parse(&text).unwrap(), cursor);

    // Another list tag inside a valid PageCursorText -> CursorOfAnotherList
    let mut other_list = Vec::new();
    other_list.push(1);
    other_list.push(99);
    other_list.extend_from_slice(Uuid::nil().as_bytes());
    other_list.extend_from_slice(&1_i16.to_be_bytes());
    let other_text = PageCursorText(other_list).to_text().unwrap();
    assert_eq!(
        TaskListCursor::parse(&other_text),
        Err(PageRequestError::CursorOfAnotherList)
    );
    assert_eq!(
        TaskListCursor::parse(&other_text)
            .unwrap_err()
            .invalid_call_code(),
        InvalidCallCode::CursorOfAnotherList
    );

    // Wrong text-form prefix -> WrongKind
    let err = TaskListCursor::parse("tr_abc").unwrap_err();
    assert!(matches!(
        err,
        PageRequestError::InvalidCursor(TextFormError::WrongKind {
            expected: TextFormKind::PageCursor,
            actual: TextFormKind::TaskRunId,
        })
    ));
}

#[test]
fn limit_place_derivation_matches_queue_state_rules() {
    assert_eq!(
        LiveAttemptFacts::derive_limit_place(None, AttemptQueueState::Waiting),
        LimitPlace::NoRunLimit
    );
    assert_eq!(
        LiveAttemptFacts::derive_limit_place(Some(1), AttemptQueueState::Waiting),
        LimitPlace::HoldsPlace
    );
    assert_eq!(
        LiveAttemptFacts::derive_limit_place(Some(1), AttemptQueueState::Begun),
        LimitPlace::HoldsPlace
    );
    assert_eq!(
        LiveAttemptFacts::derive_limit_place(Some(1), AttemptQueueState::WaitsForLimitPlace),
        LimitPlace::WaitsForPlace
    );
    assert_eq!(
        LiveAttemptFacts::derive_limit_place(Some(1), AttemptQueueState::ArrivesWhenDue),
        LimitPlace::ArrivesWhenDue
    );
}
