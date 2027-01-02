//! The run limit keys of graph steps.
//!
//! A graph node whose target (a task, a child workflow version) names a run
//! limit keyed by an input field takes the key that a send of the node's input
//! takes: the digest of the limit name, the key field that the limit stores
//! and the plain canonical JSON of the key value that the client's key
//! function gives. The key field of such a node is never bound to another node
//! (`RUN_LIMIT_FIELD_IS_NODE_REFERENCE`), so the client knows the key value at
//! the build and gives it with the node (`limit_key_json`). The build makes the
//! key digest once and stores it on the step row; every slice that starts the
//! step reads it from there. A whole limit and a creating-run limit need no
//! stored key: each slice makes it from the limit name or the run.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::HashMap;

use uuid::Uuid;

use super::RegistryLookup;
use perennial_core_model::catalog::{DeployCode, InvalidCallCode};
use perennial_core_model::core::keys::key_text::canonical_key_text;
use perennial_core_store::broker::error::BrokerError;
use perennial_core_store::history::identity::keys::input_field_limit_key_digest;
use perennial_core_store::workflow_engine::args_merge::whole_value_source;
use perennial_core_store::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphNodeKind, GraphNodeSpec,
};
use perennial_core_store::workflow_engine::limit_keying::{LimitKeying, ScopeKey, TargetRunLimit};
use perennial_core_store::workflow_engine::quarantine::{DetailProblem, QuarantineDetail};

/// The key of a step's run under its run limit, as a slice can make it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum StepLimitKey<'a> {
    /// The key digest of the step's run.
    Known(Uuid),
    /// The limit `limit_name` is keyed by the input field `key_field` and the
    /// step row holds no key: the target that the slice resolves is not the
    /// one that the build resolved (a child node that names no version, whose
    /// newest version changed after the build).
    InputFieldKeyNotStored {
        limit_name: &'a str,
        key_field: &'a str,
    },
}

/// The key of a step's run under `limit` for the run `owner_workflow_run_id`,
/// with the key that the build stored on the step row. Pure.
pub(super) fn step_limit_key<'a>(
    limit: TargetRunLimit<'a>,
    stored_input_key: Option<Uuid>,
    owner_workflow_run_id: Uuid,
) -> StepLimitKey<'a> {
    match (limit.scope_key(owner_workflow_run_id), stored_input_key) {
        (ScopeKey::Known(digest), _) | (ScopeKey::FromKeyValue { .. }, Some(digest)) => {
            StepLimitKey::Known(digest)
        }
        (
            ScopeKey::FromKeyValue {
                limit_name,
                key_field,
            },
            None,
        ) => StepLimitKey::InputFieldKeyNotStored {
            limit_name,
            key_field,
        },
    }
}

/// What the build makes of the run limit key of one node.
#[derive(Debug, Clone, PartialEq, Eq)]
enum NodeKey {
    /// The target names no limit keyed by an input field, and the node gives
    /// no key: nothing to store.
    NoInputFieldKey,
    /// The node's whole input is one upstream value: its key comes from that
    /// value when the node starts, so the build stores none.
    WholeValueKeyed,
    /// The key digest that the step row stores.
    Stored(Uuid),
    /// The node cannot start under its limit: the problem of the build.
    Refused(DetailProblem),
}

/// The key digest of every node of `blueprint` whose target names a run limit
/// keyed by an input field and gives its key value, by step number: the facts
/// that the build writes into the step rows. A whole-value node stores none at
/// the build: its key comes from the real upstream value when the node starts.
/// A node whose target `reg` does not hold is skipped (the registry check of
/// the build refuses it first).
///
/// Errors: `Ok(Err(detail))` the build refusal (`GRAPH_BUILD_REFUSED`) that
/// names every node whose limit facts do not fit the registry: a key field
/// that differs from the one the limit stores, or a key that a keyed node
/// does not give (`RUN_LIMIT_OF_DEFINITION_DIFFERS`, `RUN_LIMIT_KEY_MISSING`),
/// or a key value that is not a canonical key text
/// (`INPUT_REFUSED`); `Err` the registry contract errors of
/// [`TargetRunLimit::of_columns`].
pub(super) fn input_field_keys_of(
    blueprint: &GraphBlueprint,
    reg: &RegistryLookup,
) -> Result<Result<HashMap<i32, Uuid>, QuarantineDetail>, BrokerError> {
    let mut keys = HashMap::new();
    let mut problems = Vec::new();
    for node in &blueprint.nodes {
        match node_key(node, reg)? {
            NodeKey::NoInputFieldKey | NodeKey::WholeValueKeyed => {}
            NodeKey::Stored(digest) => {
                let _ = keys.insert(node.step_seq, digest);
            }
            NodeKey::Refused(problem) => problems.push(problem),
        }
    }
    if problems.is_empty() {
        return Ok(Ok(keys));
    }
    Ok(Err(QuarantineDetail::graph_build_refused(
        problems.into_iter(),
    )))
}

/// The key of one node from the limit that its target names in `reg` and the
/// key field and key value that the node gives. Pure.
fn node_key(node: &GraphNodeSpec, reg: &RegistryLookup) -> Result<NodeKey, BrokerError> {
    let (limit, node_field, key_json) = match &node.kind {
        GraphNodeKind::Task(spec) => match reg.tasks.get(&spec.task_name) {
            Some(meta) => (
                meta.run_limit(&spec.task_name)?,
                spec.run_limit_key_field.as_deref(),
                spec.limit_key_json.as_deref(),
            ),
            None => return Ok(NodeKey::NoInputFieldKey),
        },
        GraphNodeKind::ChildWorkflow(spec) => {
            match reg.resolve_child_version(&spec.workflow_name, spec.version) {
                Some(meta) => (
                    meta.run_limit(&spec.workflow_name)?,
                    spec.run_limit_key_field.as_deref(),
                    spec.limit_key_json.as_deref(),
                ),
                None => return Ok(NodeKey::NoInputFieldKey),
            }
        }
        GraphNodeKind::Sleep(_) | GraphNodeKind::SignalWait(_) | GraphNodeKind::Join => {
            return Ok(NodeKey::NoInputFieldKey)
        }
    };
    let whole_value = whole_value_source(node.kind.static_input(), node.kind.input_bindings());
    Ok(key_of_node(node, limit, node_field, key_json, whole_value))
}

/// The key of `node` under the limit `limit` of its target, with the key
/// field `node_field`, the key value `key_json` and the whole-value source
/// step `whole_value` that the node gives. Pure.
fn key_of_node(
    node: &GraphNodeSpec,
    limit: Option<TargetRunLimit<'_>>,
    node_field: Option<&str>,
    key_json: Option<&[u8]>,
    whole_value: Option<i32>,
) -> NodeKey {
    let differs = |what: &str| {
        NodeKey::Refused(DetailProblem::new(
            DeployCode::RunLimitOfDefinitionDiffers.as_str(),
            &format!("step {} ({}) {what}", node.step_seq, node.node_id),
        ))
    };
    match limit.map(|limit| (limit.limit_name, limit.keying)) {
        Some((limit_name, LimitKeying::InputField { key_field })) => match (node_field, key_json) {
            (Some(field), Some(_)) if field == key_field && whole_value.is_some() => {
                NodeKey::Refused(DetailProblem::new(
                    InvalidCallCode::InputRefused.as_str(),
                    &format!(
                        "step {} ({}) has a whole-value input from step {whole_value:?} and gives \
                         a key value at the build; the key of a whole-value node comes from its \
                         upstream value",
                        node.step_seq, node.node_id
                    ),
                ))
            }
            (Some(field), Some(key_json)) if field == key_field => {
                match canonical_key_text(key_json) {
                    Ok(key) => NodeKey::Stored(input_field_limit_key_digest(
                        limit_name,
                        key_field,
                        key.as_bytes(),
                    )),
                    Err(refused) => NodeKey::Refused(DetailProblem::new(
                        InvalidCallCode::InputRefused.as_str(),
                        &format!(
                            "step {} ({}) run limit {limit_name:?}: the key value: {refused}",
                            node.step_seq, node.node_id
                        ),
                    )),
                }
            }
            (Some(field), None) if field == key_field && whole_value.is_some() => {
                NodeKey::WholeValueKeyed
            }
            (Some(field), None) if field == key_field => NodeKey::Refused(DetailProblem::new(
                InvalidCallCode::RunLimitKeyMissing.as_str(),
                &format!(
                    "step {} ({}) names run limit {limit_name:?}, keyed by the input field \
                     {key_field:?}, and the graph gives no key value for the step",
                    node.step_seq, node.node_id
                ),
            )),
            (field, _) => differs(&format!(
                "declares the key field {field:?}; its run limit {limit_name:?} is keyed by \
                 {key_field:?}"
            )),
        },
        Some((_, LimitKeying::WholeLimit | LimitKeying::CreatingRun)) | None => {
            match (node_field, key_json) {
                (None, None) => NodeKey::NoInputFieldKey,
                (Some(_), _) | (None, Some(_)) => differs(
                    "declares a run limit keyed by an input field; its target names no such limit",
                ),
            }
        }
    }
}

#[cfg(test)]
#[path = "limit_keys_tests.rs"]
mod tests;
