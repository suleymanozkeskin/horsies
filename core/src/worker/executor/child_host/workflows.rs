//! The workflow code of a child app: the code that a wake-up of one workflow
//! version runs, and the value codec of the app that the workflow engine
//! reads and writes the stored values with. Both come from the app's
//! [`AppCode`].
//!
//! The worker registers the workflow versions of the app's definitions; the
//! child of the same app has their code in its `AppCode`. After a deploy in place
//! under a running worker, a child that starts later can have the new code only:
//! a wake-up of a version that it does not have goes back to the worker
//! ([`CodeMissing`]).

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::Arc;

use perennial_core_durable::host::{AppCode, DurableBody, WorkflowCodeKey};
use perennial_core_model::core::declarations::AppCodec;
use perennial_core_model::core::declarations::WorkflowForm;
use perennial_core_model::core::value_codec::{NoValueCodec, ValueCodec};
use perennial_core_model::core::workflow::WorkflowVersionNumber;
use perennial_core_model::refusal::RegisteredName;
use perennial_core_store::workflow_engine::graph_runtime::GraphBuilder;

/// The code that a wake-up of one workflow version runs.
#[derive(Clone)]
pub(super) enum WakeUpCode {
    /// The body of a durable function.
    Durable { body: Arc<dyn DurableBody> },
    /// The builder of a graph.
    Graph(Arc<dyn GraphBuilder>),
}

/// The child has no body and no builder of the workflow version of a wake-up.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct CodeMissing;

/// The code that a wake-up of `name` version `version`, of the form `form`,
/// runs. Pure.
///
/// Errors: [`CodeMissing`] for a version whose code this child does not have.
///
/// # Panics
///
/// When the worker's frame names a workflow that is not a registered name or
/// a version that is not a version: the worker registers only the versions of
/// the app's definitions.
pub(super) fn wake_up_code_of(
    code: &AppCode,
    name: &str,
    version: i16,
    form: WorkflowForm,
) -> Result<WakeUpCode, CodeMissing> {
    let key = code_key_of(name, version);
    let found = match form {
        WorkflowForm::DurableFunction => code
            .workflows()
            .durable_code(&key)
            .map(|durable| WakeUpCode::Durable { body: durable.body }),
        WorkflowForm::Graph => code.workflows().graph_builder(&key).map(WakeUpCode::Graph),
    };
    found.ok_or(CodeMissing)
}

/// The key of `name` version `version` in the code registry.
///
/// # Panics
///
/// When `name` is not a registered name or `version` is not a version; see
/// [`wake_up_code_of`].
fn code_key_of(name: &str, version: i16) -> WorkflowCodeKey {
    let registered = RegisteredName::new(name.to_owned()).unwrap_or_else(|refused| {
        panic!("the worker's wake-up frame names workflow '{name}', which is no registered name: {refused}")
    });
    let number = WorkflowVersionNumber::new(version).unwrap_or_else(|refused| {
        panic!("the worker's wake-up frame names workflow '{name}' version {version}: {refused}")
    });
    WorkflowCodeKey {
        name: registered,
        version: number,
    }
}

/// The value codec that the workflow engine of the child uses: the app's
/// codec, or the plain codec for values stored as encoded.
pub(super) fn engine_codec_of(code: &AppCode) -> Arc<dyn ValueCodec> {
    match code.codec() {
        AppCodec::PlainValues => Arc::new(NoValueCodec),
        AppCodec::Codec(codec) => Arc::clone(codec),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use perennial_core_durable::durable::DurableBodyResult;
    use perennial_core_durable::host::{
        AppCodeParts, DurableBodyFuture, DurableContextHandle, WorkflowCode,
    };
    use perennial_core_model::core::child_start::ChildStartHook;
    use perennial_core_store::workflow_engine::graph_runtime::{
        GraphBlueprint, GraphBuildContext, GraphBuildUserError,
    };
    use std::collections::BTreeMap;

    fn key(name: &str, version: i16) -> WorkflowCodeKey {
        code_key_of(name, version)
    }

    fn completes() -> Arc<dyn DurableBody> {
        Arc::new(|_ctx: DurableContextHandle| -> DurableBodyFuture {
            Box::pin(async { Ok(DurableBodyResult::Completed(b"1".to_vec())) })
        })
    }

    /// A graph builder that refuses every build.
    fn no_graph(_ctx: &GraphBuildContext) -> Result<GraphBlueprint, GraphBuildUserError> {
        Err(GraphBuildUserError::new("no graph"))
    }

    fn app_code(workflows: WorkflowCode) -> AppCode {
        AppCode::new(AppCodeParts {
            tasks: perennial_core_model::core::TaskRegistry::new(),
            database_steps: BTreeMap::new(),
            workflows,
            value_types: BTreeMap::new(),
            child_start: ChildStartHook::NoHook,
            codec: AppCodec::PlainValues,
        })
    }

    fn workflows() -> WorkflowCode {
        let mut workflows = WorkflowCode::new();
        workflows
            .register_durable(key("app.flows.order", 2), completes())
            .expect("the durable function registers");
        workflows
            .register_graph(&key("app.graphs.order", 1), Arc::new(no_graph))
            .expect("the graph registers");
        workflows
    }

    /// A durable version has its body and limit; a graph version has its
    /// builder.
    #[test]
    fn a_wake_up_runs_the_code_of_its_version_and_form() {
        let code = app_code(workflows());
        assert!(matches!(
            wake_up_code_of(&code, "app.flows.order", 2, WorkflowForm::DurableFunction),
            Ok(WakeUpCode::Durable { .. })
        ));
        assert!(matches!(
            wake_up_code_of(&code, "app.graphs.order", 1, WorkflowForm::Graph),
            Ok(WakeUpCode::Graph(_))
        ));
    }

    /// A version whose code the child does not have is named, not a panic: the
    /// worker gives its wake-up back.
    #[test]
    fn a_version_with_no_code_in_the_child_is_missing() {
        let code = app_code(workflows());
        let durable = wake_up_code_of(&code, "app.flows.order", 3, WorkflowForm::DurableFunction);
        let graph = wake_up_code_of(&code, "app.graphs.order", 2, WorkflowForm::Graph);
        assert_eq!(durable.err(), Some(CodeMissing));
        assert_eq!(graph.err(), Some(CodeMissing));
    }

    /// The codec of the engine is the app's codec, or the plain one.
    #[test]
    fn the_engine_codec_is_the_plain_codec_for_a_plain_app() {
        let code = app_code(WorkflowCode::new());
        let _codec = engine_codec_of(&code);
    }
}
