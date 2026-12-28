//! The same app on the test runtime: its client sends and starts, the
//! runtime runs the work in its process, and the waits read the ends.

use perennial_core::client::ClientFamily;
use perennial_core::definitions::WorkflowForm;
use perennial_core::testing::{TestRuntime, TestRuntimeInputs};
use perennial_outside_client::{app_code_parts, definitions, ECHO_FLOW};

use super::operations::{send_echo, start, wait_completed, wait_echo, INPUT};
use super::LifeFailure;

/// The most steps of one `run_until_idle`.
const IDLE_STEPS: u32 = 1_000;

/// The life on the test runtime of the database `url`: create, the
/// operations, close.
///
/// Errors: the first failure; the runtime is closed first.
pub async fn runtime_life(url: &str) -> Result<(), LifeFailure> {
    let inputs = TestRuntimeInputs::new(ClientFamily::Rust, definitions(), app_code_parts()?);
    let runtime = TestRuntime::create(inputs, url)
        .await
        .map_err(|cause| LifeFailure::runtime("the create", &cause))?;
    let ran = runtime_operations(&runtime).await;
    let closed = runtime.close().await;
    ran?;
    closed.map_err(|cause| LifeFailure::runtime("the close", &cause))
}

/// Runs the work that is due until the runtime is idle.
async fn until_idle(runtime: &TestRuntime) -> Result<(), LifeFailure> {
    match runtime.run_until_idle(IDLE_STEPS).await {
        Ok(_steps) => Ok(()),
        Err(cause) => Err(LifeFailure::TestRuntime {
            step: "run until idle",
            cause: cause.to_string(),
        }),
    }
}

/// A send and a durable start through `TestRuntime.app`; each ends after
/// the runtime ran its work.
async fn runtime_operations(runtime: &TestRuntime) -> Result<(), LifeFailure> {
    let client = runtime.app();
    let task_run = send_echo(client).await?;
    until_idle(runtime).await?;
    wait_echo(client, task_run).await?;
    let flow_run = start(client, ECHO_FLOW, WorkflowForm::DurableFunction, INPUT).await?;
    until_idle(runtime).await?;
    let output = wait_completed(client, ECHO_FLOW, flow_run).await?;
    match output.as_slice() == INPUT.as_bytes() {
        true => Ok(()),
        false => Err(LifeFailure::unexpected("the durable output", &output)),
    }
}
