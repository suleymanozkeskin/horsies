//! Starting a graph run (Python `builder.start(...)`).
//!
//! A start, in order: the spec checked against the app's registered
//! builders and converted to the core's spec data, the connect of the
//! handle, then the core's start of the tree, whose child graph roots build
//! from the app's registry. The output type of the handle is the output
//! type of the spec: the compiler checks it. With
//! `AppConfig.resend_on_transient_error` the core runs a retryable failure of
//! the start again, with the same workflow id and start time, up to 3
//! times. In a worker child the start goes through the child's producer
//! handle, as a send does. With the feature `otel`, the start runs inside
//! one span, and the core stores its trace carrier on every row of the
//! tree (`crate::telemetry`).

use std::sync::Arc;

use chrono::Utc;
use horsies_core::handle::CoreConnection;
use horsies_core::telemetry::trace_carrier::SendTrace;
use horsies_core::{
    child_producer, ChildProducer, ClientSpec, ClientStartError, ClientStartOutcome,
    StartRefusalCause, WorkflowError, WorkflowStartError,
};
use uuid::Uuid;

use super::handle::GraphWorkflowHandle;
use super::registry::WorkflowRegistry;
use super::spec::BuiltSpec;
use crate::process_state::refuse_in_a_fork;
use crate::telemetry::{CallEnd, WorkflowStartSpan, WorkflowStartSubject};
use crate::{Horsies, HorsiesError};

/// What a start sends with: the app's handle, its workflow registry and
/// its resend setting. Clones share one app.
#[derive(Clone)]
pub(crate) struct WorkflowStarter {
    handle: Arc<CoreConnection>,
    workflows: Arc<WorkflowRegistry>,
}

impl std::fmt::Debug for WorkflowStarter {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("WorkflowStarter")
            .finish_non_exhaustive()
    }
}

impl WorkflowStarter {
    /// The starter of `app`. No I/O.
    pub(crate) fn of(app: &Horsies) -> Self {
        Self {
            handle: Arc::clone(app.handle()),
            workflows: Arc::clone(app.workflows()),
        }
    }

    /// The handle that a start and its reads go through: the child's
    /// producer handle in a worker child, else the app's.
    fn operation_handle(&self) -> Arc<CoreConnection> {
        match child_producer() {
            ChildProducer::InChild(handle) => handle,
            ChildProducer::NotInAChild => Arc::clone(&self.handle),
        }
    }

    /// The registry of the app.
    pub(crate) fn registry(&self) -> &Arc<WorkflowRegistry> {
        &self.workflows
    }

    /// The handle of `workflow_id` with the result type `T`. No I/O.
    pub(crate) fn handle_of<T>(&self, workflow_id: Uuid) -> GraphWorkflowHandle<T> {
        GraphWorkflowHandle::new(
            workflow_id,
            self.operation_handle(),
            Arc::clone(&self.workflows),
        )
    }

    /// Start `spec` as the workflow `workflow_id`, with the result type `T`.
    ///
    /// Outcomes: the handle of the new workflow, or of the workflow that
    /// already has this id and this start command (nothing written). A run
    /// that an earlier horsies version started has no stored start command:
    /// its handle comes back with no compare.
    ///
    /// Errors: `VALIDATION_FAILED` for a spec that the registry or the
    /// conversion refuses, before any I/O; `WORKFLOW_ID_CONFLICT` when the
    /// id belongs to another workflow name, and `WORKFLOW_COMMAND_CONFLICT`
    /// when it belongs to a run of this name with another start command or to
    /// a sub-workflow (nothing written; neither is retryable);
    /// `ENQUEUE_FAILED` with `retryable` for a connect, a schema install or
    /// a start that failed (nothing committed, or the commit reply was
    /// lost: a start again with the same id finds the workflow).
    ///
    /// # Panics
    ///
    /// After the checks before any I/O, in a process that was forked
    /// without `exec` after the core's process runtime started. Nothing
    /// was written.
    pub(crate) async fn start<T: 'static>(
        &self,
        spec: &BuiltSpec,
        workflow_id: Uuid,
    ) -> Result<GraphWorkflowHandle<T>, WorkflowStartError> {
        let validation = |error: HorsiesError| WorkflowStartError::ValidationFailed {
            message: error.to_string(),
            workflow_name: spec.name.clone(),
            workflow_id,
            cause: StartRefusalCause::Check,
        };
        let client = self.workflows.prepare(spec).map_err(validation)?;
        refuse_in_a_fork(format_args!("start of graph '{}'", spec.name));
        let span = WorkflowStartSpan::open(&WorkflowStartSubject {
            workflow_id,
            workflow_name: &spec.name,
        });
        let started = self
            .start_prepared(&spec.name, &client, workflow_id, span.trace())
            .await;
        span.end(match &started {
            Ok(_) => CallEnd::Succeeded,
            Err(error) => CallEnd::Failed(error.code()),
        });
        started
    }

    /// The database calls of a start of the prepared spec `client` of the
    /// workflow `workflow_name` as `workflow_id`, with the trace carrier
    /// `trace`: the connect of the handle, then the core's start of the
    /// tree. Outcomes and errors: those of [`Self::start`] after its checks.
    async fn start_prepared<T: 'static>(
        &self,
        workflow_name: &str,
        client: &ClientSpec,
        workflow_id: Uuid,
        trace: SendTrace,
    ) -> Result<GraphWorkflowHandle<T>, WorkflowStartError> {
        let handle = self.operation_handle();
        let broker = handle.initialized_broker().await.map_err(|error| {
            WorkflowStartError::start_failed(
                workflow_name,
                workflow_id,
                ClientStartError::SchemaInstall(error),
            )
        })?;
        let started = broker
            .start_client_workflow(
                client,
                workflow_id,
                Utc::now(),
                trace,
                self.workflows.config().resend_on_transient_error,
                &*self.workflows,
            )
            .await;
        match started {
            Ok(ClientStartOutcome::Started | ClientStartOutcome::Exists(_)) => Ok(
                GraphWorkflowHandle::new(workflow_id, handle, Arc::clone(&self.workflows)),
            ),
            Ok(ClientStartOutcome::IdHeld(holder)) => Err(WorkflowStartError::id_held(
                workflow_name,
                workflow_id,
                holder,
            )),
            Err(error) => Err(start_error(error, workflow_name, workflow_id)),
        }
    }
}

/// A new workflow id.
pub(crate) fn new_workflow_id() -> Uuid {
    Uuid::new_v4()
}

/// The start error of the failed start `workflow_id` of `workflow_name`: a
/// spec or a child spec that the core refuses is `VALIDATION_FAILED`; the
/// schema install, the database, the client family check and a child build
/// that raised are `ENQUEUE_FAILED`, with the retry rule of the cause. The
/// error is the typed cause of the class. Pure.
///
/// Panics: an error that a start never gives (a defect).
fn start_error(
    error: ClientStartError,
    workflow_name: &str,
    workflow_id: Uuid,
) -> WorkflowStartError {
    match error {
        ClientStartError::Start(
            refused @ (WorkflowError::Serialization(_) | WorkflowError::Validation(_)),
        ) => WorkflowStartError::ValidationFailed {
            message: refused.to_string(),
            workflow_name: workflow_name.to_owned(),
            workflow_id,
            cause: StartRefusalCause::Error(Box::new(refused)),
        },
        failed @ (ClientStartError::SchemaInstall(_)
        | ClientStartError::Start(
            WorkflowError::Broker(_)
            | WorkflowError::StepContract(_)
            | WorkflowError::ChildSpecSource(_),
        )) => WorkflowStartError::start_failed(workflow_name, workflow_id, failed),
        ClientStartError::Start(
            ref unexpected @ (WorkflowError::WorkflowNotFound { .. }
            | WorkflowError::InvalidStatus(_)),
        ) => panic!(
            "the start of workflow {workflow_id} returned an error outside the start catalog: \
             {unexpected}"
        ),
    }
}

#[cfg(test)]
mod tests {
    use horsies_core::{BrokerError, ChildSpecUnavailable, WorkflowStartErrorCode};

    use super::*;
    use crate::workflow::node::tests::{add, task_node, test_builder};
    use crate::workflow::{GraphWorkflowNode, GraphWorkflowSpecBuilder};
    use crate::{AppConfig, HorsiesError};

    /// The child of the starter test, registered after the starter is made.
    fn late_child(
        mut g: GraphWorkflowSpecBuilder,
        (): (),
    ) -> Result<crate::GraphWorkflowSpec<u32>, HorsiesError> {
        let tick = add(&mut g, task_node::<u32, ()>("tick"));
        g.finish(tick)
    }

    /// A starter, and each clone of it, reads the registry of its app as the
    /// registry grows: a spec whose child registers after the starter was
    /// made passes the check of the start. No I/O.
    #[test]
    fn a_starter_made_before_a_registration_checks_against_it() {
        let mut app = Horsies::new(AppConfig::from_database_url(
            "postgresql://localhost/horsies",
            crate::OutageTolerance::none(),
            crate::TEST_KEY_HORIZON,
        ))
        .unwrap();
        let starter = WorkflowStarter::of(&app);
        let clone = starter.clone();
        let mut builder = test_builder("late_parent");
        builder.graph_workflow(GraphWorkflowNode::<(), u32>::of_builder("late_child"));
        let spec = builder.finish_without_output().unwrap();
        let spec: &crate::workflow::spec::BuiltSpec = spec.built();
        assert!(
            starter.workflows.prepare(spec).is_err(),
            "the child is not registered yet"
        );
        let _child = app
            .register_graph_workflow_builder("late_child", late_child)
            .unwrap();
        assert!(starter.workflows.prepare(spec).is_ok());
        assert!(clone.workflows.prepare(spec).is_ok());
    }

    /// A failed start takes the code of its class: a spec that the core
    /// refuses, or a value of it that does not encode, is
    /// `VALIDATION_FAILED`; the schema install, a broker failure and a child
    /// build that raised are `ENQUEUE_FAILED`.
    #[test]
    fn a_failed_start_takes_the_code_of_its_class() {
        let not_json = serde_json::from_str::<u8>("not json").expect_err("the text is not JSON");
        let cases = [
            (
                ClientStartError::SchemaInstall(BrokerError::ListenerClosed),
                WorkflowStartErrorCode::EnqueueFailed,
            ),
            (
                ClientStartError::Start(WorkflowError::Validation("no queue".to_owned())),
                WorkflowStartErrorCode::ValidationFailed,
            ),
            (
                ClientStartError::Start(WorkflowError::Serialization(not_json)),
                WorkflowStartErrorCode::ValidationFailed,
            ),
            (
                ClientStartError::Start(WorkflowError::Broker(BrokerError::ListenerClosed)),
                WorkflowStartErrorCode::EnqueueFailed,
            ),
            (
                ClientStartError::Start(WorkflowError::ChildSpecSource(
                    ChildSpecUnavailable::Raised {
                        subject: "build of the child of parent:1".to_owned(),
                        cause: "refused".to_owned(),
                    },
                )),
                WorkflowStartErrorCode::EnqueueFailed,
            ),
        ];
        for (error, code) in cases {
            let text = error.to_string();
            let cause = error.failure_cause();
            let failed = start_error(error, "nightly", Uuid::nil());
            assert_eq!(failed.code(), code, "{text}");
            assert_eq!(failed.message(), text);
            assert_eq!(failed.workflow_name(), "nightly", "{text}");
            assert_eq!(failed.workflow_id(), Uuid::nil(), "{text}");
            assert_eq!(failed.failure_cause(), cause, "{text}");
        }
    }
}
