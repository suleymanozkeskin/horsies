//! Rerun of a retained terminal task in a transaction of the app's handle.
//!
//! - `rerunTask` ([`app`]): one operation on the core runtime. It runs the
//!   source read and, for an eligible source, the write in one transaction
//!   of the handle's broker, and commits it (`PostgresBroker::rerun_task`).
//! - [`arguments`], [`caller_values`] and [`records`]: the command, the
//!   policy, the statements and rows of a transaction that the caller owns,
//!   and the outcome records. The rerun in the caller's transaction
//!   (`sends::rerun_in`) and the send in it (`sends::send_in`) use them.
//!
//! Every outcome but `enqueued` writes nothing. An expected failure is a
//! value ([`records`]); only a value that the package should have refused
//! first is thrown (`CLIENT_DEFECT`).
//!
//! The new task stores the trace carrier that the package passes: the
//! carrier of the caller's active context. A rerun opens no span.

pub mod app;
pub mod arguments;
pub mod caller_values;
pub mod records;
