//! Partition catalog, coverage creation, range close, concurrent detach/drop,
//! and open-leaf analysis.

pub mod catalog;
pub(crate) mod ddl_lock;
pub mod manager;
pub mod retirement;
