//! Logistics routing on perennial: a durable route of a shipment in two versions (a patched v1 for the open runs, a
//! clean v2 for new and moved runs), a pre-deploy gate, a bulk unblock of quarantined runs, and version moves.

pub mod app;
pub mod clients;
pub mod deploy_ops;
pub mod domain;
pub mod migration_ops;
pub mod tasks;
pub mod workflow;
