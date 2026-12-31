//! The start hooks of a child: the code of an app that each child runs once
//! before it reports ready, and the facts that it gets.

use std::future::Future;
use std::num::NonZeroU64;
use std::pin::Pin;

use crate::core::bounded_values::BoundedCount;

/// The most seats of one shared async child.
pub const MAX_SEATS_PER_SHARED_ASYNC_CHILD: u64 = 1000;

/// The most seats of one shared thread child.
pub const MAX_SEATS_PER_SHARED_THREAD_CHILD: u64 = 256;

/// The seats of a shared async child.
pub type AsyncSeats = BoundedCount<1, MAX_SEATS_PER_SHARED_ASYNC_CHILD>;

/// The seats of a shared thread child.
pub type ThreadSeats = BoundedCount<1, MAX_SEATS_PER_SHARED_THREAD_CHILD>;

/// Recycle a child when its reported RSS reaches this many bytes. An
/// unreadable RSS never recycles. `Off` is no limit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MemoryLimit {
    Off,
    AtBytes(NonZeroU64),
}

/// Why a start hook failed, as the hook names it. The child logs it.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{cause}")]
pub struct ChildHookFailure {
    pub cause: String,
}

/// The future of a start hook.
pub type ChildStartFuture = Pin<Box<dyn Future<Output = Result<(), ChildHookFailure>> + Send>>;

/// The start hooks of a child (Python `on_child_start`,
/// `on_shared_async_child_start`). They run once in every child, a
/// replacement child included, on the child's runtime: after the child
/// connected its pool, before it reports ready, one after the other in
/// registration order, each with the child's [`ChildStartFacts`] and for at
/// most the start hook time limit of the init frame of a task child
/// ([`CHILD_START_HOOK_BOUND`](perennial_core_durable::host::CHILD_START_HOOK_BOUND) in a handler child). A hook that returns an error, panics or
/// runs longer ends the child with exit code 173 and runs no later hook,
/// and the worker stops with `ChildHookFailed`. The child logs the hook and
/// its cause and reports them to the worker. Work that a hook starts and
/// leaves running is not the work of any task. `Run` with an empty list runs
/// nothing, as `NoHook`.
pub enum ChildStartHook {
    NoHook,
    Run(Vec<NamedChildStartHook>),
}

/// One start hook of a child and the name that its failure cause gives
/// (Python logs the hook's `__qualname__`). The hook is `Sync` because the
/// child shares its [`ChildApp`](perennial_core_durable::host::ChildApp) between threads; the child takes it out
/// and calls it once, with the facts of the child ([`ChildStartFacts`]).
pub struct NamedChildStartHook {
    pub name: String,
    pub start: Box<dyn FnOnce(ChildStartFacts) -> ChildStartFuture + Send + Sync>,
}

/// The kind of the child that a start hook runs in, read from its init
/// frame before the first hook: a host that starts its own seats in a hook
/// (for example one isolate per seat of a shared thread child) reads the
/// seat count here, and for a shared thread child the resident-memory limit
/// of the child too.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChildStartFacts {
    /// An isolated child: one run at a time.
    Isolated,
    /// A shared async child with `seats` runs at once.
    SharedAsync { seats: AsyncSeats },
    /// A shared thread child with `seats` runs at once. `recycle_above`
    /// is the resident-memory limit of the child (`recycle.above` of the
    /// profile): [`MemoryLimit::Off`] is no limit.
    SharedThread {
        seats: ThreadSeats,
        recycle_above: MemoryLimit,
    },
    /// The handler child: it runs the app's event handlers and no task.
    Handler,
}
