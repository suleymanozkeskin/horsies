//! The workflow code of a child app: the durable function bodies and the
//! graph builders that its wake-ups run, by workflow name and version, and
//! the value codec of the app that the workflow engine reads and writes the
//! stored values with.
//!
//! The worker registers the workflow versions of the app's definitions; the
//! child of the same app registers their code here. A wake-up of a durable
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

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use crate::broker::registries::{SegmentStepLimit, WorkflowForm};
use crate::core::value_codec::{NoValueCodec, ValueCodec};
use crate::worker::from_manifest::AppCodec;
use crate::workflow_engine::durable::{DurableBodyError, DurableBodyResult, DurableContext};
use crate::workflow_engine::graph_runtime::GraphBuilder;

/// The future of one run of a durable function body.
pub type DurableBodyFuture<'a> =
    Pin<Box<dyn Future<Output = Result<DurableBodyResult, DurableBodyError>> + Send + 'a>>;

/// A durable function body: called once per wake-up of its run, with the
/// context of that wake-up. Each call replays the body from its first line.
pub type DurableBody =
    Arc<dyn for<'a> Fn(&'a mut DurableContext) -> DurableBodyFuture<'a> + Send + Sync>;

/// Why the code of a workflow version was not registered.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum WorkflowCodeRefused {
    #[error("workflow '{name}' version {version} has its code already")]
    Duplicate { name: String, version: i16 },
    #[error("workflow '{name}' version {version} is not a version (versions start at 1)")]
    VersionNotPositive { name: String, version: i16 },
}

/// The code that a wake-up of one workflow version runs.
#[derive(Clone)]
pub(super) enum WorkflowCode {
    /// The body of a durable function, with the step limit of its segments.
    Durable {
        body: DurableBody,
        max_steps_per_segment: SegmentStepLimit,
    },
    /// The builder of a graph, or none: the graph engine quarantines the
    /// run at its first wake-up, and a built graph needs none.
    Graph(Option<Arc<dyn GraphBuilder>>),
}

/// The code of one durable function version: its body and the step limit of
/// its segments, as its declaration gives it.
#[derive(Clone)]
struct DurableCode {
    body: DurableBody,
    max_steps_per_segment: SegmentStepLimit,
}

/// The workflow code of a child app. A name and version has one form of
/// code.
pub struct ChildWorkflows {
    codec: AppCodec,
    durable: HashMap<(String, i16), DurableCode>,
    graphs: HashMap<(String, i16), Arc<dyn GraphBuilder>>,
}

impl ChildWorkflows {
    /// No workflow code, with the codec `codec`.
    pub fn new(codec: AppCodec) -> Self {
        Self {
            codec,
            durable: HashMap::new(),
            graphs: HashMap::new(),
        }
    }

    /// The code of an app with no workflows: its values are stored as the
    /// client encoded them.
    pub fn none() -> Self {
        Self::new(AppCodec::PlainValues)
    }

    /// Registers `body` as the durable function `name` version `version`,
    /// whose segments record at most `max_steps_per_segment` steps (the limit
    /// of the version's declaration; the engine reads it from here).
    ///
    /// Errors: [`WorkflowCodeRefused::Duplicate`] when that version has its
    /// code already (a body or a builder);
    /// [`WorkflowCodeRefused::VersionNotPositive`] for a version below 1.
    /// Nothing is registered then.
    pub fn register_durable(
        &mut self,
        name: &str,
        version: i16,
        max_steps_per_segment: SegmentStepLimit,
        body: DurableBody,
    ) -> Result<(), WorkflowCodeRefused> {
        let key = self.free_key(name, version)?;
        let _absent = self.durable.insert(
            key,
            DurableCode {
                body,
                max_steps_per_segment,
            },
        );
        Ok(())
    }

    /// Registers `builder` as the graph builder of `name` version `version`.
    ///
    /// Errors: as [`ChildWorkflows::register_durable`]; nothing is
    /// registered then.
    pub fn register_graph(
        &mut self,
        name: &str,
        version: i16,
        builder: Arc<dyn GraphBuilder>,
    ) -> Result<(), WorkflowCodeRefused> {
        let key = self.free_key(name, version)?;
        let _absent = self.graphs.insert(key, builder);
        Ok(())
    }

    /// The key of `name` version `version`, when the version is a version
    /// and has no code yet.
    fn free_key(&self, name: &str, version: i16) -> Result<(String, i16), WorkflowCodeRefused> {
        if version < 1 {
            return Err(WorkflowCodeRefused::VersionNotPositive {
                name: name.to_owned(),
                version,
            });
        }
        let key = (name.to_owned(), version);
        match self.durable.contains_key(&key) || self.graphs.contains_key(&key) {
            true => Err(WorkflowCodeRefused::Duplicate {
                name: name.to_owned(),
                version,
            }),
            false => Ok(key),
        }
    }

    /// The code that a wake-up of `name` version `version`, of the form
    /// `form`, runs.
    ///
    /// # Panics
    ///
    /// When a durable function version has no body ([`Self::durable_code`]).
    pub(super) fn code_of(&self, name: &str, version: i16, form: WorkflowForm) -> WorkflowCode {
        match form {
            WorkflowForm::DurableFunction => {
                let code = self.durable_code(name, version);
                WorkflowCode::Durable {
                    body: code.body,
                    max_steps_per_segment: code.max_steps_per_segment,
                }
            }
            WorkflowForm::Graph => {
                WorkflowCode::Graph(self.graphs.get(&(name.to_owned(), version)).cloned())
            }
        }
    }

    /// The code of durable function `name` version `version`.
    ///
    /// # Panics
    ///
    /// When the child has no body for it: the worker registers only the
    /// versions of the app's definitions, and the child of the same app
    /// registers their bodies, so a missing body is a defect of the client.
    fn durable_code(&self, name: &str, version: i16) -> DurableCode {
        match self.durable.get(&(name.to_owned(), version)) {
            Some(code) => code.clone(),
            None => panic!(
                "this child has no body for durable function '{name}' version {version}, which \
                 the worker registered: the app gives the worker definitions and the child bodies \
                 that differ"
            ),
        }
    }

    /// The value codec that the workflow engine of the child uses: the
    /// app's codec, or the plain codec for values stored as encoded.
    pub(super) fn engine_codec(&self) -> Arc<dyn ValueCodec> {
        match &self.codec {
            AppCodec::PlainValues => Arc::new(NoValueCodec),
            AppCodec::Codec(codec) => Arc::clone(codec),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn limit() -> SegmentStepLimit {
        SegmentStepLimit::new(7).expect("7 is a segment step limit")
    }

    fn completes() -> DurableBody {
        Arc::new(|_ctx: &mut DurableContext| -> DurableBodyFuture<'_> {
            Box::pin(async { Ok(DurableBodyResult::Completed(b"1".to_vec())) })
        })
    }

    /// A body is registered once per name and version; a second body of
    /// the same version and a version below 1 are refused.
    #[test]
    fn a_durable_body_is_registered_once_per_name_and_version() {
        let mut workflows = ChildWorkflows::none();
        assert_eq!(
            workflows.register_durable("app.flows.order", 1, limit(), completes()),
            Ok(())
        );
        assert_eq!(
            workflows.register_durable("app.flows.order", 2, limit(), completes()),
            Ok(())
        );
        assert_eq!(
            workflows.register_durable("app.flows.order", 1, limit(), completes()),
            Err(WorkflowCodeRefused::Duplicate {
                name: "app.flows.order".to_owned(),
                version: 1,
            })
        );
        assert_eq!(
            workflows.register_durable("app.flows.order", 0, limit(), completes()),
            Err(WorkflowCodeRefused::VersionNotPositive {
                name: "app.flows.order".to_owned(),
                version: 0,
            })
        );
        let _code = workflows.durable_code("app.flows.order", 2);
        let builder: Arc<dyn GraphBuilder> = Arc::new(no_graph);
        assert_eq!(
            workflows.register_graph("app.flows.order", 2, Arc::clone(&builder)),
            Err(WorkflowCodeRefused::Duplicate {
                name: "app.flows.order".to_owned(),
                version: 2,
            }),
            "a version has one form of code"
        );
        assert_eq!(
            workflows.register_graph("app.graphs.order", 1, builder),
            Ok(())
        );
        assert!(matches!(
            workflows.code_of("app.flows.order", 2, WorkflowForm::DurableFunction),
            WorkflowCode::Durable { max_steps_per_segment, .. } if max_steps_per_segment == limit()
        ));
        assert!(matches!(
            workflows.code_of("app.graphs.order", 1, WorkflowForm::Graph),
            WorkflowCode::Graph(Some(_))
        ));
        assert!(matches!(
            workflows.code_of("app.graphs.order", 2, WorkflowForm::Graph),
            WorkflowCode::Graph(None)
        ));
    }

    /// A graph builder that refuses every build.
    fn no_graph(
        _ctx: &crate::workflow_engine::graph_runtime::GraphBuildContext,
    ) -> Result<
        crate::workflow_engine::graph_runtime::GraphBlueprint,
        crate::workflow_engine::graph_runtime::GraphBuildUserError,
    > {
        Err(crate::workflow_engine::graph_runtime::GraphBuildUserError::new("no graph"))
    }

    /// A wake-up of a version with no body is a defect of the client.
    #[test]
    #[should_panic(expected = "has no body for durable function 'app.flows.order' version 3")]
    fn a_version_with_no_body_fails_loud() {
        let mut workflows = ChildWorkflows::none();
        assert_eq!(
            workflows.register_durable("app.flows.order", 1, limit(), completes()),
            Ok(())
        );
        let _code = workflows.durable_code("app.flows.order", 3);
    }
}
