//! The child graph builders and their tasks (Python
//! `clients/python/tests/e2e/tasks/workflows.py`, the `E2ESub...` definitions).
//!
//! Every process of an instance registers the builders, so the worker
//! builds the child of each child graph node from the app's registry. The
//! tasks have the code type [`WfCode`], so a child reads the failure of a
//! parent's node with its code.

use std::time::Duration;

use horsies::{
    blocking_task, graph_workflow_builder, task, GraphContext, GraphWorkflowSpec,
    GraphWorkflowSpecBuilder, HorsiesError, NodeKey, TaskError, TaskOutcome,
};
use serde::{Deserialize, Serialize};

use super::workflow::{slow_mark, WfCode};

/// The minimum run of a node (Python `time.sleep(0.05)`).
const NODE_RUN: Duration = Duration::from_millis(50);

/// The value of the node of [`sub_ok()`] (Python `e2e_sub_int_ok` default).
pub const SUB_OK_VALUE: i64 = 11;

/// The code of the node of [`sub_fail()`].
pub const SUB_CHILD_FAIL: &str = "E2E_SUB_CHILD_FAIL";

/// The node ids that the probe tasks read from their context.
pub const SUCCESS_CTX_CHILD: &str = "e2e_sub_success_ctx_child";
pub const FAILURE_PROBE_CHILD: &str = "e2e_sub_failure_probe_child";

fn node_run() {
    std::thread::sleep(NODE_RUN);
}

// ---------------------------------------------------------------------------
// Tasks
// ---------------------------------------------------------------------------

/// Python `e2e_sub_int_ok`: returns `value`.
#[blocking_task("e2e_sub_int_ok")]
pub fn sub_int_ok(value: i64) -> Result<i64, TaskError<WfCode>> {
    node_run();
    Ok(value)
}

/// Python `e2e_sub_int_fail`: fails with the code named `error_code`.
#[blocking_task("e2e_sub_int_fail")]
#[expect(
    clippy::needless_pass_by_value,
    reason = "the parameters of a task are its wire contract: the task attribute decodes each \
              input as an owned value"
)]
pub fn sub_int_fail(error_code: String) -> Result<i64, TaskError<WfCode>> {
    node_run();
    Err(TaskError::custom(
        WfCode::of_text(&error_code),
        format!("Subworkflow failed: {error_code}"),
    ))
}

/// Python `e2e_sub_report_input`: what the build saw of its input.
#[blocking_task("e2e_sub_report_input")]
#[expect(
    clippy::needless_pass_by_value,
    reason = "the parameters of a task are its wire contract: the task attribute decodes each \
              input as an owned value"
)]
pub fn sub_report_input(
    input_is_err: bool,
    input_error_code: Option<String>,
    input_value: Option<i64>,
) -> Result<serde_json::Value, TaskError<WfCode>> {
    node_run();
    Ok(serde_json::json!({
        "input_is_err": input_is_err,
        "input_error_code": input_error_code,
        "input_value": input_value,
    }))
}

/// Python `e2e_sub_pet_report`: what the build saw of its typed param.
#[blocking_task("e2e_sub_pet_report")]
#[expect(
    clippy::needless_pass_by_value,
    reason = "the parameters of a task are its wire contract: the task attribute decodes each \
              input as an owned value"
)]
pub fn sub_pet_report(
    saw_dog_at_build: bool,
    type_name_at_build: String,
    kind_at_build: Option<String>,
    bark_volume_at_build: Option<i64>,
) -> Result<serde_json::Value, TaskError<WfCode>> {
    node_run();
    Ok(serde_json::json!({
        "saw_dog_at_build": saw_dog_at_build,
        "type_name_at_build": type_name_at_build,
        "kind_at_build": kind_at_build,
        "bark_volume_at_build": bark_volume_at_build,
    }))
}

/// The code text of a failed outcome, or `None` for a success.
fn failed_code<T>(outcome: &TaskOutcome<T, WfCode>) -> Option<String> {
    match outcome {
        TaskOutcome::Succeeded(_) => None,
        TaskOutcome::Failed(error) => Some(error.code().as_str().to_owned()),
    }
}

/// The child run id of a sub-workflow failure, or `None` for any other
/// outcome.
fn failed_child_id<T>(outcome: &TaskOutcome<T, WfCode>) -> Option<String> {
    match outcome {
        TaskOutcome::Succeeded(_) => None,
        TaskOutcome::Failed(error) => error
            .sub_workflow()
            .map(|failure| failure.sub_workflow_id.to_string()),
    }
}

/// Python `e2e_sub_probe_failed_child`: what the node saw of a failed child,
/// through `args_from` and through its context.
#[task("e2e_sub_probe_failed_child", workflow_context)]
pub async fn sub_probe_failed_child(
    child_result: TaskOutcome<i64, WfCode>,
    workflow_context: Option<GraphContext>,
) -> Result<serde_json::Value, TaskError<WfCode>> {
    let context = workflow_context
        .ok_or_else(|| TaskError::custom(WfCode::NoCtx, "GraphContext not provided"))?;
    let key = NodeKey::<i64>::new(FAILURE_PROBE_CHILD);
    let args_child = failed_child_id(&child_result);
    let ctx_child = match context.result_for::<i64, WfCode>(&key) {
        Ok(outcome) => failed_child_id(&outcome),
        Err(missing) => return Err(TaskError::custom(WfCode::NotInContext, missing.to_string())),
    };
    let summary = context
        .summary_for(&key)
        .map_err(|missing| TaskError::custom(WfCode::NotInContext, missing.to_string()))?;
    Ok(serde_json::json!({
        "args_is_subworkflow_error": args_child.is_some(),
        "args_error_code": failed_code(&child_result),
        "ctx_is_subworkflow_error": ctx_child.is_some(),
        "ids_match": args_child.is_some() && args_child == ctx_child,
        "summary_status": summary.status,
        "summary_failed_tasks": summary.failed_nodes,
    }))
}

/// Python `e2e_sub_probe_success_ctx`: what the node saw of a completed
/// child through its context.
#[task("e2e_sub_probe_success_ctx", workflow_context)]
pub async fn sub_probe_success_ctx(
    workflow_context: Option<GraphContext>,
) -> Result<serde_json::Value, TaskError<WfCode>> {
    let context = workflow_context
        .ok_or_else(|| TaskError::custom(WfCode::NoCtx, "GraphContext not provided"))?;
    let key = NodeKey::<i64>::new(SUCCESS_CTX_CHILD);
    let result = context
        .result_for::<i64, WfCode>(&key)
        .map_err(|missing| TaskError::custom(WfCode::NotInContext, missing.to_string()))?;
    let summary = context
        .summary_for(&key)
        .map_err(|missing| TaskError::custom(WfCode::NotInContext, missing.to_string()))?;
    let output = context
        .output_for(&key)
        .map_err(|unreadable| TaskError::custom(WfCode::NotInContext, unreadable.to_string()))?;
    let result_value = match &result {
        TaskOutcome::Succeeded(value) => Some(*value),
        TaskOutcome::Failed(_) => None,
    };
    Ok(serde_json::json!({
        "result_ok": result_value.is_some(),
        "result_value": result_value,
        "result_error_code": failed_code(&result),
        "summary_status": summary.status,
        "summary_output": output,
        "summary_completed_tasks": summary.completed_nodes,
    }))
}

// ---------------------------------------------------------------------------
// Builders
// ---------------------------------------------------------------------------

/// Python `E2ESubOkWorkflow`: one node that returns [`SUB_OK_VALUE`].
#[graph_workflow_builder("e2e_sub_ok_workflow")]
pub fn sub_ok(mut g: GraphWorkflowSpecBuilder) -> Result<GraphWorkflowSpec<i64>, HorsiesError> {
    let child = g.task(
        sub_int_ok::node()
            .node_id("child")
            .set(sub_int_ok::fields::value(), SUB_OK_VALUE)?,
    )?;
    g.finish(child)
}

/// Python `E2ESubFailWorkflow`: one node that fails with
/// [`SUB_CHILD_FAIL`].
#[graph_workflow_builder("e2e_sub_fail_workflow")]
pub fn sub_fail(mut g: GraphWorkflowSpecBuilder) -> Result<GraphWorkflowSpec<i64>, HorsiesError> {
    let child = g.task(sub_int_fail::node().node_id("child").set(
        sub_int_fail::fields::error_code(),
        SUB_CHILD_FAIL.to_owned(),
    )?)?;
    g.finish(child)
}

/// Python `E2ESubNestedOkMiddleWorkflow`: one child graph node of
/// [`sub_ok()`].
#[graph_workflow_builder("e2e_sub_nested_ok_middle_workflow")]
pub fn sub_nested_ok_middle(
    mut g: GraphWorkflowSpecBuilder,
) -> Result<GraphWorkflowSpec<i64>, HorsiesError> {
    let child = g.graph_workflow(sub_ok::node().node_id("child"));
    g.finish(child)
}

/// Python `E2ESubNestedFailMiddleWorkflow`: one child graph node of
/// [`sub_fail()`].
#[graph_workflow_builder("e2e_sub_nested_fail_middle_workflow")]
pub fn sub_nested_fail_middle(
    mut g: GraphWorkflowSpecBuilder,
) -> Result<GraphWorkflowSpec<i64>, HorsiesError> {
    let child = g.graph_workflow(sub_fail::node().node_id("child"));
    g.finish(child)
}

/// Python `E2ESubParamWorkflow`: one node that returns the upstream value,
/// or -1 for an upstream failure. The input `value` is the result of an
/// upstream node.
#[graph_workflow_builder("e2e_sub_param_workflow")]
pub fn sub_param(
    mut g: GraphWorkflowSpecBuilder,
    value: TaskOutcome<i64, WfCode>,
) -> Result<GraphWorkflowSpec<i64>, HorsiesError> {
    let value = match value {
        TaskOutcome::Succeeded(value) => value,
        TaskOutcome::Failed(error) => {
            let _ignored = error;
            -1
        }
    };
    let child = g.task(
        sub_int_ok::node()
            .node_id("child")
            .set(sub_int_ok::fields::value(), value)?,
    )?;
    g.finish(child)
}

/// Python `E2ESubFailedInputWorkflow`: one node that reports the upstream
/// outcome that the build received as `value`.
#[graph_workflow_builder("e2e_sub_failed_input_workflow")]
pub fn sub_failed_input(
    mut g: GraphWorkflowSpecBuilder,
    value: TaskOutcome<i64, WfCode>,
) -> Result<GraphWorkflowSpec<serde_json::Value>, HorsiesError> {
    let (input_is_err, input_error_code, input_value) = match value {
        TaskOutcome::Succeeded(value) => (false, None, Some(value)),
        TaskOutcome::Failed(error) => (true, Some(error.code().as_str().to_owned()), None),
    };
    let child = g.task(
        sub_report_input::node()
            .node_id("child")
            .set(sub_report_input::fields::input_is_err(), input_is_err)?
            .set(
                sub_report_input::fields::input_error_code(),
                input_error_code,
            )?
            .set(sub_report_input::fields::input_value(), input_value)?,
    )?;
    g.finish(child)
}

/// One node that returns `<label>=<value>`: the static input `label` and the
/// `args_from` input `value` that the build received.
#[graph_workflow_builder("e2e_sub_label_workflow")]
pub fn sub_label(
    mut g: GraphWorkflowSpecBuilder,
    label: String,
    value: TaskOutcome<i64, WfCode>,
) -> Result<GraphWorkflowSpec<String>, HorsiesError> {
    let value = match value {
        TaskOutcome::Succeeded(value) => value.to_string(),
        TaskOutcome::Failed(error) => error.code().as_str().to_owned(),
    };
    let mut text = label;
    text.push('=');
    text.push_str(&value);
    let child = g.task(
        super::workflow::mark::node()
            .node_id("child")
            .set(super::workflow::mark::fields::value(), text)?,
    )?;
    g.finish(child)
}

/// Python `E2ESubPet`: an input whose variant the stored form keeps.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "lowercase")]
pub enum Pet {
    Cat { name: String },
    Dog { name: String, bark_volume: i64 },
}

/// Python `E2ESubTypedKwargWorkflow`: one node that reports the variant of
/// the static input `pet` that the build received.
#[graph_workflow_builder("e2e_sub_typed_kwarg_workflow")]
#[expect(
    clippy::needless_pass_by_value,
    reason = "the parameters of a builder are its input members: the attribute decodes each \
              input as an owned value"
)]
pub fn sub_typed_kwarg(
    mut g: GraphWorkflowSpecBuilder,
    pet: Pet,
) -> Result<GraphWorkflowSpec<serde_json::Value>, HorsiesError> {
    let (saw_dog, type_name, kind, bark_volume) = match &pet {
        Pet::Cat { name: _ } => (false, "Cat", "cat", None),
        Pet::Dog {
            name: _,
            bark_volume,
        } => (true, "Dog", "dog", Some(*bark_volume)),
    };
    let child = g.task(
        sub_pet_report::node()
            .node_id("child")
            .set(sub_pet_report::fields::saw_dog_at_build(), saw_dog)?
            .set(
                sub_pet_report::fields::type_name_at_build(),
                type_name.to_owned(),
            )?
            .set(
                sub_pet_report::fields::kind_at_build(),
                Some(kind.to_owned()),
            )?
            .set(sub_pet_report::fields::bark_volume_at_build(), bark_volume)?,
    )?;
    g.finish(child)
}

/// Python `E2ESubSlowWorkflow`: one node that returns `value` after
/// `delay_ms`.
#[graph_workflow_builder("e2e_sub_slow_workflow")]
pub fn sub_slow(
    mut g: GraphWorkflowSpecBuilder,
    value: String,
    delay_ms: u64,
) -> Result<GraphWorkflowSpec<String>, HorsiesError> {
    let child = g.task(
        slow_mark::node()
            .node_id("child")
            .set(slow_mark::fields::value(), value)?
            .set(slow_mark::fields::delay_ms(), delay_ms)?,
    )?;
    g.finish(child)
}

/// A failed upstream result for the check cases of the builders that take
/// one (Python `Failed(TaskError(code='E2E_CHECK', ...))`).
fn failed_check_value() -> TaskOutcome<i64, WfCode> {
    TaskOutcome::Failed(TaskError::custom(WfCode::E2eUpstreamFail, "check case"))
}

/// Register the child graph tasks, then the builders: a builder without
/// input builds its spec when it registers, from the nodes of registered
/// tasks. A builder with input registers with check cases (Python
/// `add_check_case`), so the check at the worker start builds it.
pub fn register(app: &mut horsies::Horsies) -> Result<(), HorsiesError> {
    let _int_ok = sub_int_ok::register(app)?;
    let _int_fail = sub_int_fail::register(app)?;
    let _report_input = sub_report_input::register(app)?;
    let _pet_report = sub_pet_report::register(app)?;
    let _probe_failed = sub_probe_failed_child::register(app)?;
    let _probe_success = sub_probe_success_ctx::register(app)?;
    let _ok = sub_ok::register(app)?;
    let _fail = sub_fail::register(app)?;
    let _nested_ok = sub_nested_ok_middle::register(app)?;
    let _nested_fail = sub_nested_fail_middle::register(app)?;
    let _param = sub_param::registration()
        .add_check_case(sub_param::Input {
            value: TaskOutcome::Succeeded(1),
        })
        .add_check_case(sub_param::Input {
            value: failed_check_value(),
        })
        .register(app)?;
    let _failed_input = sub_failed_input::registration()
        .add_check_case(sub_failed_input::Input {
            value: TaskOutcome::Succeeded(1),
        })
        .add_check_case(sub_failed_input::Input {
            value: failed_check_value(),
        })
        .register(app)?;
    let _label = sub_label::registration()
        .add_check_case(sub_label::Input {
            label: "check".to_owned(),
            value: TaskOutcome::Succeeded(1),
        })
        .register(app)?;
    let _typed_kwarg = sub_typed_kwarg::registration()
        .add_check_case(sub_typed_kwarg::Input {
            pet: Pet::Dog {
                name: "Ada".to_owned(),
                bark_volume: 7,
            },
        })
        .register(app)?;
    let _slow = sub_slow::registration()
        .add_check_case(sub_slow::Input {
            value: "slow_child".to_owned(),
            delay_ms: 1_000,
        })
        .register(app)?;
    Ok(())
}
