//! The families of operations on the wire. One file for each family; each
//! states its operations once with `wire_family!`.

pub mod attempts;
pub mod caller;
pub mod commands;
pub mod feed_ops;
pub(crate) mod outbox;
pub mod reads;
pub mod repeat;
pub mod sends;
