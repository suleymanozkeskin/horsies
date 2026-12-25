//! Partition catalog, coverage creation, range close, concurrent detach/drop,
//! and open-leaf analysis.

pub(crate) mod call_ranges;
pub mod catalog;
pub(crate) mod ddl_lock;
pub(crate) mod drop_order;
pub(crate) mod forever;
pub(crate) mod lost_rows;
pub mod manager;
pub(crate) mod range_of_id;
mod reopen;
pub mod retirement;
pub(crate) mod session_timeouts;
mod standing;
