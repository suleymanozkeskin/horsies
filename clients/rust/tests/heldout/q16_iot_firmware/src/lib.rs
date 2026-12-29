//! q16: IoT firmware fleet. Fast telemetry on shared async seats, native signing in isolated child processes, a
//! task moved from shared to isolated execution, and the operator calls: attempt crash inspection, a remote drain,
//! and fleet health with the live check.

pub mod app;
pub mod clients;
pub mod domain;
pub mod ops;
pub mod tasks;
pub mod workers;
