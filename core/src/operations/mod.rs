//! The calls of the public API as typed operations.
//!
//! - [`CallName`]: the 62 call names of v9.
//! - [`CoreOperation`], [`NoWaitOperation`], [`CallerOperation`](caller::CallerOperation):
//!   the sealed operation traits.
//! - [`dispatch`]: the shared steps of every call.
//! - [`CallSite`], [`CallMode`], [`LostReplyRepair`]: what a call carries to
//!   its refusal.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

pub mod attempts;
pub(crate) mod call_list;
pub use crate::core::call_name;
pub mod caller;
pub mod commands;
pub mod dispatch;
pub mod feed;
pub use crate::client::operation_list as list;
pub mod operation;
pub mod ops;
pub(crate) mod prepare;
pub mod reads;
pub mod refusal_sets;
pub(crate) mod repair;
pub mod repeat;
pub mod sends;
pub use crate::core::call_site as site;
pub mod wire;

pub use crate::core::call_name::CallName;
use crate::core::operation_form::sealed;
pub use crate::core::operation_form::OperationFuture;
pub(crate) use caller::dispatch_caller;
pub use caller::CallerOperation;
pub(crate) use dispatch::dispatch;
pub use operation::{
    AttemptOwnOperation, CoreOperation, NoWaitOperation, RelayAnswerReader, RelayedCall,
};
// The fences of the origins of a call.
pub use crate::core::call_site::{
    CallCopy, CallMode, CallOrigin, CallSite, InlineStepFence, LostCallKeying, LostCallRecord,
    LostCallText, LostCallTextRefused, LostReplyRepair, QueuedAttempt, StatementAccess,
};
pub use crate::core::lifecycle::attempt::{AttemptFence, AttemptFenceError};
pub use crate::core::wake_up_fence::WakeUpFence;

#[cfg(test)]
pub(crate) mod code_set_pins;
#[cfg(test)]
mod list_tests;
#[cfg(test)]
mod tests;
