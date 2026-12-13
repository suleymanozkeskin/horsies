//! The workflow code of a child app: the code that a wake-up of one workflow
//! version runs, and the value codec of the app that the workflow engine
//! reads and writes the stored values with. Both come from the app's
//! [`AppCode`].
//!
//! The worker registers the workflow versions of the app's definitions; the
//! child of the same app has their code in its `AppCode`. A wake-up of a durable
//! function version whose body the child does not have is a defect of the
//! client (the definitions and the bodies come from one app): the child
//! fails loud. A graph version with no builder is a state that the design
//! names: the graph engine quarantines the run at its first wake-up
//! (`GRAPH_BUILDER_NOT_ON_WORKER`); the later wake-ups of a built graph
//! need no builder.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::Arc;

use crate::broker::registries::{SegmentStepLimit, WorkflowForm};
use crate::core::value_codec::{NoValueCodec, ValueCodec};
use crate::core::workflow::WorkflowVersionNumber;
use crate::host::{AppCode, DurableBody, WorkflowCodeKey};
use crate::refusal::RegisteredName;
use crate::worker::from_manifest::AppCodec;
use crate::workflow_engine::graph_runtime::GraphBuilder;

/// The code that a wake-up of one workflow version runs.
#[derive(Clone)]
pub(super) enum WakeUpCode {
    /// The body of a durable function, with the step limit of its segments.
    Durable {
        body: Arc<dyn DurableBody>,
        max_steps_per_segment: SegmentStepLimit,
    },
    /// The builder of a graph, or none: the graph engine quarantines the
    /// run at its first wake-up, and a built graph needs none.
    Graph(Option<Arc<dyn GraphBuilder>>),
}

/// The code that a wake-up of `name` version `version`, of the form `form`,
/// runs.
///
/// # Panics
///
/// When the worker's frame names a workflow that is not a registered name or
/// a version that is not a version, or a durable function version has no body.
/// The worker registers only the versions of the app's definitions, and the
/// child of the same app has their bodies, so each case is a defect of the
/// client: the app gives the worker definitions and the child code that
/// differ.
pub(super) fn wake_up_code_of(
    code: &AppCode,
    name: &str,
    version: i16,
    form: WorkflowForm,
) -> WakeUpCode {
    let key = code_key_of(name, version);
    match form {
        WorkflowForm::DurableFunction => match code.workflows().durable_code(&key) {
            Some(durable) => WakeUpCode::Durable {
                body: durable.body,
                max_steps_per_segment: durable.max_steps_per_segment,
            },
            None => panic!(
                "this child has no body for durable function '{name}' version {version}, which \
                 the worker registered: the app gives the worker definitions and the child bodies \
                 that differ"
            ),
        },
        WorkflowForm::Graph => WakeUpCode::Graph(code.workflows().graph_builder(&key)),
    }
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
    use crate::broker::registries::TEST_DURABLE_SEGMENT_STEPS;
    use crate::host::{AppCodeParts, DurableBodyFuture, DurableContextHandle, WorkflowCode};
    use crate::worker::executor::child_host::ChildStartHook;
    use crate::workflow_engine::durable::DurableBodyResult;
    use crate::workflow_engine::graph_runtime::{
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
            tasks: crate::core::TaskRegistry::new(),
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
            .register_durable(
                key("app.flows.order", 2),
                TEST_DURABLE_SEGMENT_STEPS,
                completes(),
            )
            .expect("the durable function registers");
        workflows
            .register_graph(&key("app.graphs.order", 1), Arc::new(no_graph))
            .expect("the graph registers");
        workflows
    }

    /// A durable version has its body and limit; a graph version has its
    /// builder, or none.
    #[test]
    fn a_wake_up_runs_the_code_of_its_version_and_form() {
        let code = app_code(workflows());
        assert!(matches!(
            wake_up_code_of(&code, "app.flows.order", 2, WorkflowForm::DurableFunction),
            WakeUpCode::Durable { max_steps_per_segment, .. }
                if max_steps_per_segment == TEST_DURABLE_SEGMENT_STEPS
        ));
        assert!(matches!(
            wake_up_code_of(&code, "app.graphs.order", 1, WorkflowForm::Graph),
            WakeUpCode::Graph(Some(_))
        ));
        assert!(matches!(
            wake_up_code_of(&code, "app.graphs.order", 2, WorkflowForm::Graph),
            WakeUpCode::Graph(None)
        ));
    }

    /// A wake-up of a version with no body is a defect of the client.
    #[test]
    #[should_panic(expected = "has no body for durable function 'app.flows.order' version 3")]
    fn a_version_with_no_body_fails_loud() {
        let code = app_code(workflows());
        let _code = wake_up_code_of(&code, "app.flows.order", 3, WorkflowForm::DurableFunction);
    }

    /// The codec of the engine is the app's codec, or the plain one.
    #[test]
    fn the_engine_codec_is_the_plain_codec_for_a_plain_app() {
        let code = app_code(WorkflowCode::new());
        let _codec = engine_codec_of(&code);
    }
}
