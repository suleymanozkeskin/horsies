//! Scratch databases and live worker processes of the program tests.
//!
//! A program test that runs a live worker needs three things: a database of its own, a worker process that serves
//! that database, and a wait until the worker is visible. Each one has its own module.

pub mod database;
pub mod error;
pub mod live;
pub mod worker;
