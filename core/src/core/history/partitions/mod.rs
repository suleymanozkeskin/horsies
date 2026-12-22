//! Partition catalog, coverage creation, range close, concurrent detach/drop,
//! and open-leaf analysis.

pub mod catalog;
pub(crate) mod ddl_lock;
pub(crate) mod forever;
pub mod manager;
mod reopen;
pub mod retirement;
pub(crate) mod session_timeouts;
