//! The signal wait of a graph step read from the two signal columns of its
//! row: none, a name without a match key, a name with a match key, and
//! columns that hold no single signal wait.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use uuid::Uuid;

use super::StepSignalWait;
use crate::broker::error::BrokerError;

const STEP: i32 = 7;
const NAME: i32 = 41;
const KEY: Uuid = Uuid::from_u128(0x5e7_0003);

/// The two signal columns of a step row: the name ids and the match keys.
type SignalColumns = (Option<Vec<i32>>, Option<Vec<Option<Uuid>>>);

#[test]
fn a_row_with_no_signal_column_holds_no_signal_wait() {
    let wait = StepSignalWait::from_columns(STEP, None, None).expect("no signal columns");
    assert_eq!(wait, None);
}

#[test]
fn a_row_with_one_name_and_no_key_list_waits_for_the_name_with_no_match_key() {
    let wait = StepSignalWait::from_columns(STEP, Some(&[NAME]), None).expect("one name");
    let expected = StepSignalWait {
        signal_name_id: NAME,
        match_key_digest: None,
    };
    assert_eq!(wait, Some(expected));
    let null_key = StepSignalWait::from_columns(STEP, Some(&[NAME]), Some(&[None]))
        .expect("one name and a NULL key");
    assert_eq!(null_key, Some(expected));
}

#[test]
fn a_row_with_one_name_and_one_key_waits_for_the_name_with_the_match_key() {
    let wait = StepSignalWait::from_columns(STEP, Some(&[NAME]), Some(&[Some(KEY)]))
        .expect("one name and one key");
    let expected = StepSignalWait {
        signal_name_id: NAME,
        match_key_digest: Some(KEY),
    };
    assert_eq!(wait, Some(expected));
}

#[test]
fn columns_that_hold_no_single_signal_wait_are_refused_with_the_step() {
    let malformed: [SignalColumns; 5] = [
        (Some(vec![]), None),
        (Some(vec![NAME, NAME + 1]), None),
        (None, Some(vec![Some(KEY)])),
        (Some(vec![NAME]), Some(vec![])),
        (Some(vec![NAME]), Some(vec![Some(KEY), None])),
    ];
    for (names, keys) in malformed {
        let shown = format!("{names:?} {keys:?}");
        let refused = StepSignalWait::from_columns(STEP, names.as_deref(), keys.as_deref())
            .expect_err("columns that hold no single signal wait");
        let BrokerError::HistoryReadContract(detail) = &refused else {
            panic!("{shown}: expected a read contract error, got {refused:?}");
        };
        assert!(
            detail.contains(&format!("graph step {STEP}")),
            "{shown}: {detail}"
        );
    }
}
