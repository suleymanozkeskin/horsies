//! The parts of an operation that name no database: its future and the seal of its traits.

use std::future::Future;
use std::pin::Pin;

use crate::refusal::Failure;

/// The future of an operation: its answer, or the failure that ended it.
pub type OperationFuture<'a, A> = Pin<Box<dyn Future<Output = Result<A, Failure>> + Send + 'a>>;

/// The seal of the operation traits: only the core implements them.
pub mod sealed {
    /// A type that the core made into an operation.
    pub trait Sealed {}
}
