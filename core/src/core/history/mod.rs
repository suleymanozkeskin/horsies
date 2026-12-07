//! Internal task-history vocabulary and immutable archive contracts.
//!
//! This module is intentionally dark until the broker and worker integration
//! phases wire it into production paths.

#![allow(dead_code)]

pub mod commands;
pub mod ddl;
pub mod enqueue;
pub mod errors;
pub mod identity;
// Deferred to schema-install phase
// pub mod maintenance;
pub mod names;
// Deferred to task-path phase
// pub mod outcomes;
// Deferred to schema-install phase
// pub mod partitions;
pub mod periods;
// Deferred to task-path phase
// pub mod reads;
pub mod rerun;
