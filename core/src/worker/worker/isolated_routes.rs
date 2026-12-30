//! The look at the isolated routes of a worker with shared children only: the
//! claim loop starts one isolated child while work waits there.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use super::{WorkerCoordinator, WorkerCoordinatorError};
use perennial_core_model::core::task::execution::ExecutionMode;
use perennial_core_store::broker::claims::{waiting_isolated_route, IsolatedRoutes};

/// What waits on an isolated route.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WaitingOnRoute {
    TaskAttempt,
    WorkflowWakeUp,
}

impl WaitingOnRoute {
    /// The name in a log line. Pure.
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::TaskAttempt => "a task run",
            Self::WorkflowWakeUp => "a workflow run",
        }
    }
}

/// An isolated route on which work waits.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct WaitingIsolatedRoute {
    pub(crate) route_id: i32,
    pub(crate) queue_id: i16,
    pub(crate) work: WaitingOnRoute,
}

impl WorkerCoordinator {
    /// The first isolated route of the worker on which due work waits that this
    /// worker can run: a task that it has a body for, or a workflow version that
    /// it serves; none when no work waits. One read; it writes nothing.
    ///
    /// Errors: [`WorkerCoordinatorError::Broker`] when the read failed.
    pub(crate) async fn waiting_isolated_route(
        &self,
    ) -> Result<Option<WaitingIsolatedRoute>, WorkerCoordinatorError> {
        let isolated = ExecutionMode::Isolated;
        let routes = IsolatedRoutes {
            task_routes: self
                .routes
                .iter()
                .filter(|route| route.execution_mode == isolated)
                .map(|route| (route.route_id, route.queue_id))
                .collect(),
            wake_up_routes: self
                .wake_up_routes
                .iter()
                .filter(|route| route.execution_mode == isolated)
                .filter(|route| !self.withdrawn_versions.holds(route.workflow_version_id))
                .map(|route| (route.route_id, route.queue_id))
                .collect(),
            task_name_ids: self.registered_bodies.task_name_ids(),
        };
        let found = waiting_isolated_route(&self.main_pool, self.log, &routes).await?;
        let of = |of_kind: &[(i32, i16)], work: WaitingOnRoute| {
            of_kind
                .iter()
                .find(|(route_id, _)| Some(*route_id) == found)
                .map(|&(route_id, queue_id)| WaitingIsolatedRoute {
                    route_id,
                    queue_id,
                    work,
                })
        };
        Ok(of(&routes.task_routes, WaitingOnRoute::TaskAttempt)
            .or_else(|| of(&routes.wake_up_routes, WaitingOnRoute::WorkflowWakeUp)))
    }
}
