//! A signal held in the caller's transaction: the write is in
//! [`held_signal`](crate::broker::caller_transaction::held_signal), and the
//! tests of the calls that use it are here.

pub use crate::broker::caller_transaction::held_signal::{
    hold_signal_in_outbox, hold_signal_on_perennial, HeldSignal, SignalCallerError,
};

#[cfg(test)]
mod tests;
