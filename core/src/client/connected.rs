//! What a dispatched operation runs on. The types are in
//! [`broker::connected`](crate::broker::connected).

#[cfg(test)]
pub(crate) use crate::broker::connected::SCHEMA_CHECK_INTERVAL;
pub use crate::broker::connected::{Connected, RegisteredNameCache, RegistryId, Remembered};
pub(crate) use crate::broker::connected::{
    ConnectedScope, ListenerAccess, OwnPoolsClosed, SchemaCheckRefused,
};
