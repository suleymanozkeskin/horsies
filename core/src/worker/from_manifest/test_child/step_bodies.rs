//! The database step of the core test child, for the tests of the connections
//! that the steps of a child hold.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::BTreeMap;
use std::sync::Arc;

use serde_json::Value;

use super::{input_value, register_test_durable, succeeded, FLOW_OUTPUT};
use perennial_core_db::db::ParameterType;
use perennial_core_durable::host::{
    DatabaseStepBody, DatabaseStepBodyError, DatabaseStepCall, DatabaseStepConfig,
    DatabaseStepFuture, DatabaseStepTx, DurableBody, DurableBodyFuture, DurableBodyResult,
    DurableContextHandle, WorkflowCode,
};
use perennial_core_model::refusal::RegisteredName;

/// The database step that waits for the advisory lock that its input names
/// (`{"lock": n}`) in one statement with no time bound of the server, then
/// returns its input. It holds its connection until its transaction ends.
pub(in crate::worker::from_manifest) const LOCK_STEP: &str = "app.steps.wait_for_the_lock";

/// The durable function that runs one [`LOCK_STEP`] with its own input and
/// returns [`FLOW_OUTPUT`].
pub(in crate::worker::from_manifest) const LOCK_STEP_FLOW: &str = "app.flows.lock_step";

/// Registers the database step and the function of this module in the app of
/// the core test child.
///
/// # Panics
///
/// When a name is registered twice, or is no registered name: a defect of the
/// test app.
pub(super) fn register(
    database_steps: &mut BTreeMap<RegisteredName, Arc<dyn DatabaseStepBody>>,
    workflows: &mut WorkflowCode,
) {
    let name = RegisteredName::new(LOCK_STEP.to_owned()).expect("a short step name");
    let before = database_steps.insert(name, Arc::new(WaitForTheLock));
    assert!(before.is_none(), "{LOCK_STEP} is registered once");
    register_test_durable(workflows, LOCK_STEP_FLOW, lock_step_flow());
}

/// The database step of [`LOCK_STEP`].
struct WaitForTheLock;

impl DatabaseStepBody for WaitForTheLock {
    fn run<'a, 'tx>(
        &self,
        mut tx: DatabaseStepTx<'a, 'tx>,
        plain_input: Vec<u8>,
    ) -> DatabaseStepFuture<'a> {
        Box::pin(async move {
            let Some(lock) = input_value(&plain_input)
                .get("lock")
                .and_then(Value::as_i64)
            else {
                return Err(DatabaseStepBodyError::Unhandled(
                    "the input names no lock".to_owned(),
                ));
            };
            for bound in ["statement_timeout", "lock_timeout"] {
                tx.execute_sql("unbound", &format!("SET LOCAL {bound} = 0"), &[], &[])
                    .await?;
            }
            tx.execute_sql(
                "wait",
                "SELECT pg_advisory_xact_lock($1)",
                &[ParameterType::Int8],
                &[&lock],
            )
            .await?;
            Ok(plain_input)
        })
    }
}

/// The durable function of [`LOCK_STEP_FLOW`].
fn lock_step_flow() -> Arc<dyn DurableBody> {
    Arc::new(|ctx: DurableContextHandle| -> DurableBodyFuture {
        Box::pin(async move {
            let step = DatabaseStepCall {
                task_name: LOCK_STEP.to_owned(),
                plain_input: ctx.facts().input.clone().into(),
                config: DatabaseStepConfig::default(),
                end_hooks: Vec::new(),
            };
            let _input = succeeded("the lock step", ctx.run_database_step(step).await?)?;
            Ok(DurableBodyResult::Completed(FLOW_OUTPUT.to_vec()))
        })
    })
}
