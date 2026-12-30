//! The operator reads and commands of `app.ops`: the health report, the
//! worker facts and load, the worker drain, the registered workflows, the database
//! time, the live check, and the run lists.
//!
//! Every read writes nothing. The one command, [`drain`], writes one worker
//! row and one command row.

pub mod check_live;
pub mod child_exits;
pub mod database_time;
pub mod drain;
pub(crate) mod due_work;
pub mod health;
pub mod health_facts;
pub(crate) mod limit_keys;
pub(crate) mod limit_list;
pub(crate) mod limit_load;
pub mod limits;
pub mod list_runs;
pub mod refused_calls;
pub mod registered;
pub(crate) mod server_settings;
pub(crate) mod step_times;
pub mod value_compression;
pub(crate) mod worker_configuration;
pub mod worker_facts;
pub(crate) mod worker_load;
pub(crate) mod workflow_view;

/// The database clock (`perennial_now()`): the bound that a repair loop reads
/// and gives to a list as its time bound. A time written by the engine and
/// this time come from one clock.
pub use database_time::read_database_time as database_time;

#[cfg(test)]
pub(crate) mod child_exits_tests;
#[cfg(test)]
mod drain_tests;
#[cfg(test)]
mod due_work_tests;
#[cfg(test)]
mod health_tests;
#[cfg(test)]
mod limits_tests;
#[cfg(test)]
mod registered_tests;
#[cfg(test)]
mod worker_configuration_tests;
#[cfg(test)]
mod worker_load_tests;
#[cfg(test)]
mod workflow_view_tests;
