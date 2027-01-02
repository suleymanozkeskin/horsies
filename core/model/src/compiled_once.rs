//! A future whose body is compiled in the crate that made it, and nowhere else.
//!
//! rustc compiles the body of an `async fn` again in each crate that awaits it, with the bodies
//! of all that it awaits. An attribute on the function does not change that
//! (`cross_crate_inlinable` of rustc 1.95 answers for the body before it looks at attributes).
//! Between the crates of the core that would put the same code into a client module several times.
//!
//! [`CompiledOnce`] keeps the future in place and calls its body through two pointers. The crate
//! that makes the value makes the pointers, so it compiles the body. A crate that awaits the value
//! needs the size of the future and calls the pointers.
//!
//! The attribute [`compiled_once`] on an `async fn` writes that form. It keeps the two
//! rules without which the copies are back: the function that makes the value is not inlined
//! into the crates above, and it is not generic.
//!
//! It allocates nothing. It costs two pointers in each future that holds it, and one call through
//! a pointer for each poll. A body of a few lines stays a plain `async fn`: the compiler can
//! inline it, and its copies are small.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::future::Future;
use std::mem::ManuallyDrop;
use std::pin::Pin;
use std::task::{Context, Poll};

pub use perennial_core_derive::compiled_once;

#[cfg(test)]
mod tests;

/// The future `F`, polled and dropped by code of the crate that made this value.
///
/// It is [`Send`] exactly when `F` is.
#[must_use = "a future does nothing until it is awaited"]
pub struct CompiledOnce<F: Future> {
    /// Pinned with this value. `drop` drops it, once.
    future: ManuallyDrop<F>,
    /// The `poll` of `F`.
    poll_body: fn(Pin<&mut F>, &mut Context<'_>) -> Poll<F::Output>,
    /// Drops the `F` behind the pointer in place.
    ///
    /// # Safety
    ///
    /// The pointer is valid for reads and writes, nothing else uses the `F` during the call, and
    /// nothing uses it after the call.
    drop_body: unsafe fn(*mut F),
}

impl<F: Future> CompiledOnce<F> {
    /// `future`, with the pointers to its code. The crate that calls this function compiles the
    /// body of `future`.
    pub fn new(future: F) -> Self {
        Self {
            future: ManuallyDrop::new(future),
            poll_body: F::poll,
            drop_body: std::ptr::drop_in_place::<F>,
        }
    }
}

impl<F: Future> Future for CompiledOnce<F> {
    type Output = F::Output;

    fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<F::Output> {
        let poll_body = self.poll_body;
        // SAFETY: the future is pinned with this value: nothing moves it out or gives out a
        // `&mut F` that is not pinned, and `drop` drops it in its place.
        let future = unsafe { self.map_unchecked_mut(|this| &mut *this.future) };
        poll_body(future, context)
    }
}

impl<F: Future> Drop for CompiledOnce<F> {
    fn drop(&mut self) {
        let future: *mut F = &mut *self.future;
        // SAFETY: the pointer comes from an exclusive reference. `drop` runs once and is the only
        // place that drops the future, because `ManuallyDrop` does not. Nothing uses it after.
        unsafe { (self.drop_body)(future) }
    }
}
