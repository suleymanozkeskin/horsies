//! Partition management, retention periods, and archive identity contracts.

#![allow(dead_code)]

pub mod commands;
pub mod ddl;
pub mod enqueue;
pub mod errors;
pub mod identity;
pub mod maintenance;
pub mod names;
pub mod outcomes;
pub mod partitions;
pub mod periods;
pub mod purge;
pub mod reads;
pub mod rerun;
pub mod retention_clock;
