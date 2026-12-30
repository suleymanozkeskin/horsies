//! When a pool closes the connections that no call takes.

use std::time::Duration;

/// When a pool closes a connection that no checkout took.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IdleClose {
    /// An idle connection stays open.
    Never,
    /// A connection that waited this long since its return (or since it opened, when no
    /// checkout had it) is closed, down to the connections that the pool keeps open.
    After(Duration),
}
