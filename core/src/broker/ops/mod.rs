//! The operator reads and commands of `app.ops`: the health report, the
//! worker facts, the worker drain, the registered workflows, the database
//! time, the live check, and the run lists.
//!
//! Every read writes nothing. The one command, [`drain`], writes one worker
//! row and one command row.

pub mod check_live;
pub mod child_exits;
pub mod drain;
pub mod health;
pub mod health_facts;
pub mod limits;
pub mod list_runs;
pub mod registered;
pub mod worker_facts;

/// The database clock (`horsies_now()`): the bound that a repair loop reads
/// and gives to a list as its time bound. A time written by the engine and
/// this time come from one clock.
pub use crate::workflow_engine::quarantine::list::read_database_time as database_time;

#[cfg(test)]
mod child_exits_tests;
#[cfg(test)]
mod drain_tests;
#[cfg(test)]
mod health_tests;
#[cfg(test)]
mod limits_tests;
#[cfg(test)]
mod registered_tests;
