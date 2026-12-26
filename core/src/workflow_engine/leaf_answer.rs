//! The answer of a statement that names one leaf of a workflow run
//! ([`LeafAnswer`]). The durable engine and the graph engine give the same one.
//!
//! Retention drops a leaf as a whole. A statement on a leaf that is gone fails
//! with SQLSTATE 42P01, and PostgreSQL aborts its transaction: the pool refuses
//! every later statement of that transaction and its commit. So a leaf that is
//! gone is not the same as a leaf with no row: the caller of the first must
//! leave the transaction, and the caller of the second can go on in it. A read
//! in autocommit has no transaction to leave: a leaf that is gone says there
//! only that the run is absent.

/// What work on the leaves of a run gave.
#[derive(Debug)]
#[must_use]
pub(crate) enum LeafAnswer<T> {
    /// Every statement ran. The transaction, if there is one, can go on.
    Answered(T),
    /// A leaf that a statement names is gone, so the run is absent. A
    /// transaction of that statement is aborted: its owner sends nothing more
    /// on it and rolls it back, and nothing of it is written.
    LeafGone,
}
