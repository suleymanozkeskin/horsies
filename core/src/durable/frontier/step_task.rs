//! The registry rows of the task that a new queued step starts: its name row
//! with its options and its run limit, its entry in the version's
//! `step_definitions`, its queue and its route.
//!
//! The start of a step reads them in its transaction before it locks the run,
//! because the ends of the other steps of the run wait for that lock. The rows
//! place the new step only: a registration that commits after the read places
//! the steps after it.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use super::*;
use perennial_core_db::db::Row;
use perennial_core_model::catalog::DeployCode;
use perennial_core_operations::operations::wire::families::sends::resolve::max_attempts_of_options;

static LOOKUP_TASK_DISPATCH_META: TypedStatement = TypedStatement::new(
    "durable_frontier_lookup_task_meta",
    "SELECT \
         tn.task_name_id, \
         tn.kind, \
         tn.queue_id, \
         tn.execution_mode, \
         tn.options_id, \
         o.options AS task_options, \
         tn.run_limit_id, \
         tn.run_limit_scope, \
         rl.name AS run_limit_name, \
         rl.key_field AS run_limit_key_field, \
         q.priority AS queue_priority \
     FROM perennial.perennial_task_names tn \
     JOIN perennial.perennial_task_options o ON o.options_id = tn.options_id \
     LEFT JOIN perennial.perennial_run_limits rl ON rl.run_limit_id = tn.run_limit_id \
     LEFT JOIN perennial.perennial_queues q ON q.queue_id = tn.queue_id \
     WHERE tn.name = $1",
    &[ParameterType::Text],
);

static LOOKUP_QUEUE_BY_NAME: TypedStatement = TypedStatement::new(
    "durable_frontier_lookup_queue_by_name",
    "SELECT queue_id, priority FROM perennial.perennial_queues WHERE name = $1",
    &[ParameterType::Text],
);

static LOOKUP_ATTEMPT_ROUTE: TypedStatement = TypedStatement::new(
    "durable_frontier_lookup_attempt_route",
    "SELECT route_id \
     FROM perennial.perennial_claim_routes \
     WHERE kind = 1 AND queue_id = $1 AND execution_mode = $2",
    &[ParameterType::Int2, ParameterType::Int2],
);

/// What the registry says about the task of a new queued step.
pub(super) struct RegisteredStepTask {
    pub(super) task_name_id: i32,
    pub(super) options_id: i32,
    pub(super) max_attempts: i16,
    pub(super) priority: i16,
    pub(super) route_id: i32,
    pub(super) run_limit_id: Option<i32>,
    run_limit_scope: Option<i16>,
    run_limit_name: Option<String>,
    run_limit_key_field: Option<String>,
}

impl RegisteredStepTask {
    /// The run limit columns of the task. Pure.
    pub(super) fn limit_columns(&self) -> RegisteredLimitColumns<'_> {
        RegisteredLimitColumns {
            run_limit_id: self.run_limit_id,
            scope: self.run_limit_scope,
            name: self.run_limit_name.as_deref(),
            key_field: self.run_limit_key_field.as_deref(),
        }
    }
}

/// The queue of a new step, with its priority.
struct StepQueue {
    queue_id: i16,
    priority: i16,
}

impl DurableContext {
    /// The registry row of the workflow version that the new child step `step_seq`
    /// starts ([`LOOKUP_CHILD_WORKFLOW_VERSION`]). It takes no lock and writes
    /// nothing.
    ///
    /// Errors: [`DurableBodyError::Quarantine`] when the workflow is no candidate of
    /// the call, is not registered, or is not in the version's `step_definitions`;
    /// a failed statement.
    pub(super) async fn child_version_row_in(
        &self,
        tx: &mut Transaction<'_>,
        step_seq: i32,
        req: &DurableChildRequest,
        deadline: WorkDeadline,
    ) -> Result<Row, DurableBodyError> {
        let name = &req.workflow_name;
        let target = DetailTarget::workflow(name);
        require_candidate(&req.candidates, step_seq, name, target)?;
        let lookup = &LOOKUP_CHILD_WORKFLOW_VERSION;
        let read = lookup.bind().value(name).value(&req.version).finish();
        let rows = query_in(tx, self.log, &read, deadline).await?;
        let Some(version) = rows.into_iter().next() else {
            return Err(DurableBodyError::Quarantine(
                QuarantineDetail::StepNotInDefinitions {
                    step_seq,
                    target: match req.version {
                        Some(version) => DetailTarget::workflow_version(name, version),
                        None => DetailTarget::workflow(name),
                    },
                    miss: StepDefinitionMiss::NotRegistered,
                },
            ));
        };
        let workflow_id: i32 = column(&version, lookup, "workflow_id")?;
        require_step_listed_in(
            tx,
            self.log,
            self.version_meta.workflow_version_id,
            step_seq,
            StepDefinition::Workflow { workflow_id, name },
            deadline,
        )
        .await?;
        Ok(version)
    }

    /// Reads the registry rows of the task of the new step `step_seq`. It takes
    /// no lock and writes nothing.
    ///
    /// Errors: [`DurableBodyError::Quarantine`] when the task is not registered,
    /// is no queued task or is not in the version's `step_definitions`, or its
    /// queue or its route is not registered. The caller gives such a refusal only
    /// after the fence. A failed statement, or stored options that do not read.
    pub(super) async fn registered_step_task_in(
        &self,
        tx: &mut Transaction<'_>,
        step_seq: i32,
        req: &DurableTaskRequest,
        deadline: WorkDeadline,
    ) -> Result<RegisteredStepTask, DurableBodyError> {
        let target = DetailTarget::task(&req.task_name);
        require_candidate(&req.candidates, step_seq, &req.task_name, target)?;
        let meta = &LOOKUP_TASK_DISPATCH_META;
        let lookup = meta.bind().value(&req.task_name).finish();
        let rows = query_in(tx, self.log, &lookup, deadline).await?;
        let Some(task) = rows.first() else {
            return Err(DurableBodyError::Quarantine(
                QuarantineDetail::StepNotInDefinitions {
                    step_seq,
                    target: DetailTarget::task(&req.task_name),
                    miss: StepDefinitionMiss::NotRegistered,
                },
            ));
        };
        let task_name_id: i32 = column(task, meta, "task_name_id")?;
        let task_options: Vec<u8> = column(task, meta, "task_options")?;
        let max_attempts = max_attempts_of_options(&task_options).map_err(|failure| {
            ContractBreach::does_not_decode(
                format!("the options row of task {:?}", req.task_name),
                format_args!("it does not give the attempts of the task: {failure:?}"),
            )
        })?;
        require_step_listed_in(
            tx,
            self.log,
            self.version_meta.workflow_version_id,
            step_seq,
            StepDefinition::Task {
                task_name_id,
                name: &req.task_name,
            },
            deadline,
        )
        .await?;
        // A database step task has no mode and no queue (a CHECK of its row).
        let execution_mode: Option<i16> = column(task, meta, "execution_mode")?;
        let execution_mode = execution_mode
            .ok_or_else(|| step_start_deployment_problem(step_seq, DeployCode::TaskNotQueued))?;
        let queue = self
            .queue_of_step_in(tx, step_seq, req, task, deadline)
            .await?;
        let route_id = self
            .route_of_step_in(tx, step_seq, (queue.queue_id, execution_mode), deadline)
            .await?;
        Ok(RegisteredStepTask {
            task_name_id,
            options_id: column(task, meta, "options_id")?,
            max_attempts,
            priority: req.priority_override.unwrap_or(queue.priority),
            route_id,
            run_limit_id: column(task, meta, "run_limit_id")?,
            run_limit_scope: column(task, meta, "run_limit_scope")?,
            run_limit_name: column(task, meta, "run_limit_name")?,
            run_limit_key_field: column(task, meta, "run_limit_key_field")?,
        })
    }

    /// The queue that the call names, else the queue of the task row `task`.
    async fn queue_of_step_in(
        &self,
        tx: &mut Transaction<'_>,
        step_seq: i32,
        req: &DurableTaskRequest,
        task: &Row,
        deadline: WorkDeadline,
    ) -> Result<StepQueue, DurableBodyError> {
        let not_registered =
            || step_start_deployment_problem(step_seq, DeployCode::QueueNotRegistered);
        if let Some(name) = &req.queue_override {
            let lookup = LOOKUP_QUEUE_BY_NAME.bind().value(name).finish();
            let rows = query_in(tx, self.log, &lookup, deadline).await?;
            let queue = rows.first().ok_or_else(not_registered)?;
            return Ok(StepQueue {
                queue_id: column(queue, &LOOKUP_QUEUE_BY_NAME, "queue_id")?,
                priority: column(queue, &LOOKUP_QUEUE_BY_NAME, "priority")?,
            });
        }
        let queue_id: Option<i16> = column(task, &LOOKUP_TASK_DISPATCH_META, "queue_id")?;
        let priority: Option<i16> = column(task, &LOOKUP_TASK_DISPATCH_META, "queue_priority")?;
        match (queue_id, priority) {
            (Some(queue_id), Some(priority)) => Ok(StepQueue { queue_id, priority }),
            (None, _) => Err(not_registered()),
            (Some(queue_id), None) => {
                let queue = format!("the queue {queue_id} of the task {:?}", req.task_name);
                Err(ContractBreach::row_missing(queue, "perennial_queues").into())
            }
        }
    }

    /// The route that serves the queue and the execution mode `place`.
    async fn route_of_step_in(
        &self,
        tx: &mut Transaction<'_>,
        step_seq: i32,
        place: (i16, i16),
        deadline: WorkDeadline,
    ) -> Result<i32, DurableBodyError> {
        let (queue_id, execution_mode) = place;
        let lookup = LOOKUP_ATTEMPT_ROUTE
            .bind()
            .value(&queue_id)
            .value(&execution_mode)
            .finish();
        let rows = query_in(tx, self.log, &lookup, deadline).await?;
        let route = rows.first().ok_or_else(|| {
            step_start_deployment_problem(step_seq, DeployCode::QueueNotServedForTaskMode)
        })?;
        Ok(column(route, &LOOKUP_ATTEMPT_ROUTE, "route_id")?)
    }
}

/// The quarantine of a task step whose start meets the deployment cause
/// `deploy_code`: no step is written, and the call is made again at the next
/// wake-up after an unblock. Pure.
fn step_start_deployment_problem(step_seq: i32, deploy_code: DeployCode) -> DurableBodyError {
    DurableBodyError::Quarantine(QuarantineDetail::StepStartDeploymentProblem {
        step_seq,
        call: StepCallKind::RunStep,
        deploy_code,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::durable_test_support::graph_harness::{
        GraphTestHarness, HarnessConfig, WorkflowSpecConfig,
    };
    use perennial_core_model::core::declarations::WorkflowForm;
    use perennial_core_store::test_support::LogCapture;

    const STARTER: &str = "dur.starts_a_step";

    async fn starts_one_step(
        ctx: &mut DurableContext,
    ) -> Result<DurableBodyResult, DurableBodyError> {
        let request = DurableTaskRequest::new("t.echo", b"\"x\"".to_vec());
        let _handle = ctx.start_task(request).await?;
        Ok(DurableBodyResult::Yield)
    }

    /// The names of the statements of a wake-up that starts one step, in their
    /// order.
    async fn statements_of_one_start() -> Vec<String> {
        let cfg = HarnessConfig::default().with_workflow(WorkflowSpecConfig {
            form: WorkflowForm::DurableFunction,
            ..WorkflowSpecConfig::graph(STARTER)
        });
        let h = GraphTestHarness::new(cfg).await;
        let _run = h.start_graph(STARTER, 1, b"{}").await;
        let begun = h.begin_next_wake_up_of(STARTER).await;
        let options = DurableRunOptions::for_test_url(h.db.url());
        let capture = LogCapture::new();
        let report = {
            let _capturing = capture.set_default();
            let pool = Arc::clone(&h.pool);
            Box::pin(run_durable_wake_up(
                pool,
                StatementLog::Info,
                &begun,
                &options,
                |ctx| Box::pin(starts_one_step(ctx)),
            ))
            .await
            .expect("the wake-up")
        };
        assert!(
            matches!(report.outcome, DurableTurnOutcome::Yield { .. }),
            "got {:?}",
            report.outcome
        );
        capture
            .events()
            .iter()
            .filter_map(|event| event.field("statement").map(str::to_owned))
            .collect()
    }

    #[tokio::test]
    async fn the_start_of_a_step_reads_the_registry_before_it_locks_the_run() {
        let statements = statements_of_one_start().await;
        let last_before = |end: usize, name: &str| {
            statements[..end]
                .iter()
                .rposition(|statement| statement == name)
                .unwrap_or_else(|| panic!("no {name} in {statements:?}"))
        };
        let insert = last_before(statements.len(), INSERT_STEP_TASK_RUN_WITH_FEED.name());
        let lock = last_before(insert, LOCK_WORKFLOW_RUN_EXCL.name());
        for lookup in [
            LOOKUP_TASK_DISPATCH_META.name(),
            LOOKUP_ATTEMPT_ROUTE.name(),
            "durable_step_definition_listed",
        ] {
            assert!(
                last_before(insert, lookup) < lock,
                "{lookup} runs while the start holds the lock of the run: {statements:?}"
            );
        }
    }
}
