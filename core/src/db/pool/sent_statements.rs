//! How often each statement was sent, over all pools of a test process.

use std::collections::BTreeMap;
use std::sync::{Mutex, MutexGuard, PoisonError};

static SENT: Mutex<BTreeMap<&'static str, u32>> = Mutex::new(BTreeMap::new());

/// A panic of another test leaves the counts whole: each change is one step.
fn counts() -> MutexGuard<'static, BTreeMap<&'static str, u32>> {
    SENT.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Counts one round trip of `statement`.
pub(super) fn record(statement: &'static str) {
    *counts().entry(statement).or_insert(0) += 1;
}

/// Takes the counts since the last call, and begins again at zero.
pub(crate) fn take() -> BTreeMap<&'static str, u32> {
    std::mem::take(&mut *counts())
}
