//! Helpers of the tests of `workflow_engine::signals::wait_rule_tests`.

use std::sync::{Arc, Mutex};

pub(crate) const SECOND_APPROVAL: &[u8] = b"\"second\"";

/// The answer of a wait, as the code of a wake-up leaves it for the test.
pub(crate) type Slot<T> = Arc<Mutex<Option<T>>>;

pub(crate) fn keep<T>(slot: &Slot<T>, answer: T) {
    *slot.lock().expect("the slot") = Some(answer);
}

pub(crate) fn kept<T: Clone>(slot: &Slot<T>) -> Option<T> {
    slot.lock().expect("the slot").clone()
}
