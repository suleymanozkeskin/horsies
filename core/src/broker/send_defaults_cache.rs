//! What a pool remembers of the registry for its sends and its starts. The cache belongs to the pool:
//! `db::send_defaults_cache`.

pub(crate) use crate::db::send_defaults_cache::{
    ComparedFacts, SendDefaultsCache, TaskSendDefaults,
};
