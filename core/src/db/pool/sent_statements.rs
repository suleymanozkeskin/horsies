//! How often each statement was sent, over all pools of a test process and by
//! one pool.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

/// How often one pool sent each statement, by the name of the statement.
#[derive(Debug, Clone, Default)]
pub(crate) struct SentOfPool(Arc<Mutex<BTreeMap<&'static str, u64>>>);

impl SentOfPool {
    /// Counts `statement` once: the pool sends it to the server now. A statement and its
    /// follower that go in one round trip count once each.
    pub(super) fn record(&self, statement: &'static str) {
        *self.counts().entry(statement).or_insert(0) += 1;
    }

    /// The counts so far.
    pub(crate) fn so_far(&self) -> BTreeMap<&'static str, u64> {
        self.counts().clone()
    }

    /// The statements sent since `before`, an earlier [`Self::so_far`].
    pub(crate) fn since(
        &self,
        before: &BTreeMap<&'static str, u64>,
    ) -> BTreeMap<&'static str, u64> {
        self.so_far()
            .into_iter()
            .map(|(statement, count)| (statement, count - before.get(statement).unwrap_or(&0)))
            .filter(|(_, count)| *count > 0)
            .collect()
    }

    /// A panic of another test leaves the counts whole: each change is one step.
    fn counts(&self) -> MutexGuard<'_, BTreeMap<&'static str, u64>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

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
