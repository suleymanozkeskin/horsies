//! A future that is built in a stack frame of its own, and the future of an entry of
//! the core.
//!
//! A debug build keeps a place on the stack of a function for each value that
//! the function builds, also for a future that it moves into a `Box` at once.
//! A function that awaits many large futures then has a frame of hundreds of
//! kilobytes, and it stays there while each of them is polled.

use std::future::Future;
use std::pin::Pin;

/// The future of an entry that a client library awaits.
///
/// The compiler makes the body of an `async fn` again in each crate that awaits it
/// by its type. Behind `dyn`, the body and all that it awaits stand once, in the core.
/// So such an entry is a plain function that builds this box from an `async fn`.
pub type EntryFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// The future of `make`, on the heap. It is built in the frame of this
/// function, which ends before the caller polls it, so the frame of the caller
/// holds one pointer. This function does not poll it. `inline(never)` keeps the
/// place of the future out of the caller in an optimised build too.
///
/// It costs one allocation, and one copy of the future, for each call. Use it for
/// a future of several kilobytes; a future that is boxed already gains nothing.
#[inline(never)]
pub(crate) fn in_own_frame<F: Future>(make: impl FnOnce() -> F) -> Pin<Box<F>> {
    Box::pin(make())
}
