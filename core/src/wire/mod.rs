//! The codec of the wire: how a value is read, written and described.

pub mod code;
pub(crate) mod forms;
pub mod read;
pub mod record;
pub mod scalars;
pub mod shape;
pub mod write;
