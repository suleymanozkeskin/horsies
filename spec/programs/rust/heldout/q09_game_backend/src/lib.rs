//! Held-out program q09: game rewards and anti-cheat scans; a pull-request check with no database, and a worker
//! that refuses to start on a bad profile.

pub mod ci_check;
pub mod clients;
pub mod domain;
pub mod tasks;
pub mod worker;
