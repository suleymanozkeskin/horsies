//! What a dispatched operation runs on. The types are in
//! [`broker::connected`](crate::broker::connected).

pub use crate::broker::connected::Connected;
#[cfg(test)]
pub(crate) use crate::broker::connected::SCHEMA_CHECK_INTERVAL;
pub(crate) use crate::broker::connected::{
    ConnectedScope, ListenerAccess, OwnPoolsClosed, SchemaCheckRefused,
};
