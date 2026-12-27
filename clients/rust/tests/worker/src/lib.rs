//! The app of the Rust end-to-end worker tests (v0.9.0).
//!
//! The same crate is the test binary's library and the tests' harness:
//! - [`instance`]: the app instances and the worker profiles;
//! - [`tasks`]: the task, durable function, and graph definitions;
//! - [`handlers`]: the notice handlers of [`instance::Instance::Handlers`];
//! - [`markers`]: marker files between a task in a child and its test;
//! - [`harness`]: the database, client, and worker/scheduler processes of one test.

use perennial::{Client, InvalidConfig};

pub mod handlers;
pub mod harness;
pub mod instance;
pub mod markers;
pub mod tasks;

use instance::{Connection, Instance, Profile};

/// Build a sender-only client for `instance` on `connection`.
pub fn build_sender_client(
    instance: Instance,
    connection: &Connection,
) -> Result<Client, InvalidConfig> {
    Client::create(
        tasks::definitions(instance),
        instance.sender_config(connection),
    )
}

/// Build a worker client for `instance` and `profile` on `connection`,
/// registering notice handlers when `instance == Instance::Handlers`.
pub fn build_worker_client(
    instance: Instance,
    profile: Profile,
    connection: &Connection,
) -> Result<Client, InvalidConfig> {
    let client = Client::create(
        tasks::definitions(instance),
        instance.worker_config(profile, connection),
    )?;
    handlers::register(&client, instance);
    Ok(client)
}

/// Build a scheduler client for `instance` on `connection`.
pub fn build_scheduler_client(
    instance: Instance,
    connection: &Connection,
) -> Result<Client, InvalidConfig> {
    let client = Client::create(
        tasks::definitions(instance),
        instance.scheduler_config(connection),
    )?;
    handlers::register(&client, instance);
    Ok(client)
}
