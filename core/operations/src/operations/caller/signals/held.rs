//! A signal held in the caller's transaction: the write is in
//! [`held_signal`](perennial_core_store::broker::caller_transaction::held_signal), and the
//! tests of the calls that use it are here.

pub use perennial_core_store::broker::caller_transaction::held_signal::{
    hold_signal_in_outbox, hold_signal_on_perennial, HeldSignal, SignalCallerError,
};
