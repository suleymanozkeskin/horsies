//! The surface of the Rust client in programs that only the compiler runs.
//!
//! - The control: `fixtures` holds definitions, and the `*_calls` modules call every surface and match every outcome and
//!   reason set with no wildcard. With no feature, the crate must compile with no error and no warning.
//! - The negative cases: each case is a module behind its own feature in `negative.rs`, and it must be refused.
//!   `tests/negative_cases.rs` checks the control and then each case alone.

/// Reads a reason through the variants of its set, with no wildcard: a new variant of the set fails the build.
macro_rules! reasons {
    ($reason:expr, $set:ident::{ $($variant:ident),+ $(,)? }) => {
        match $reason {
            $($set::$variant(reason) => $crate::read_reason(&reason),)+
        }
    };
}

/// Takes a fact that a call gave, so that the field is read and no binding is unused.
pub(crate) fn read<T>(_fact: T) {}

/// Reads what every reason has.
pub(crate) fn read_reason<R: perennial::Reason>(reason: &R) {
    let _facts = (
        reason.code(),
        reason.retry(),
        reason.subject(),
        reason.detail(),
    );
}

pub mod app_calls;
pub mod blocking_calls;
pub mod context_calls;
pub mod definition_calls;
pub mod fixtures;
pub mod keyed_repeat_calls;
pub mod negative;
pub mod testing_calls;
