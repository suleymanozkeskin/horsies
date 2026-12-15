//! Mechanism tests of the horsies v9 Rust client. Each public call has a function that calls it and matches every
//! answer variant and every refusal with no `_` arm, so a variant that a call gains or loses is a compile error (E0004).
//! The blocking calls have the same results as the async calls; their tests check each signature by type. The functions
//! are compiled, not run: the crate under test is a design stub. The negative cases are in `negative.rs`, one cargo
//! feature each; each must fail to compile when its feature is on.

// The mechanism functions keep values only to show their types.
#![allow(
    unused_variables,
    dead_code,
    unreachable_code,
    unused_must_use,
    clippy::type_complexity
)]

/// Matches every variant of an all-refusal enum, with no `_` arm, and reads its retry condition.
macro_rules! refusals {
    ($value:expr, $ty:ident :: { $($variant:ident),+ $(,)? }) => {
        match $value {
            $( $ty::$variant(refusal) => { let _ = horsies::Refusal::retry(&refusal); } )+
        }
    };
}

pub mod app_calls;
pub mod blocking_calls;
pub mod context_calls;
pub mod definition_calls;
pub mod fixtures;
pub mod negative;
pub mod testing_calls;
