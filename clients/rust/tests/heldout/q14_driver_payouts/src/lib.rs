//! Held-out program q14: weekly driver payouts from a Monday 06:00 schedule on three scheduler nodes, one keyed
//! payout per driver and week, and an audit pause with an explicit backfill rule.

#![recursion_limit = "512"]

pub mod app;
pub mod clients;
pub mod domain;
pub mod ops;
pub mod schedules;
pub mod tasks;
pub mod zones;
