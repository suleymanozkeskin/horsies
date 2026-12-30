//! The scenarios of the site walks: the definitions of a worker and the work
//! that it does.

use std::future::Future;
use std::pin::Pin;

use super::run::{Bench, TaskEnd};
use crate::worker::from_manifest::serve_tests::{operator_cancel, send_owed_notices};
use crate::worker::from_manifest::test_child::step_bodies::LOCK_STEP;
use crate::worker::from_manifest::test_child::walk_bodies::{
    EVERY_CALL_FLOW, EVERY_CALL_STATUS, UNTIL_STOPPED_TASK,
};
use crate::worker::from_manifest::test_child::{
    DURABLE_FLOW, ECHO_TASK, GRAPH_FLOW, LEAF_FLOW, PAUSE_TASK,
};
use crate::worker::from_manifest::wake_up_seat_tests::{app_definitions, Children, Workflow};
use perennial_core_db::db::statement_sites::outside_the_worker;
use perennial_core_model::core::declarations::AppDefinitions;
use perennial_core_model::core::declarations::{
    ClusterCapDeclaration, TaskDeclaration, TaskOptionsSpec, TaskPlacement, WaitTarget,
    WorkflowForm,
};
use perennial_core_model::core::task::execution::ExecutionMode;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::task_run_cancel::{cancel_task_run, CancelTaskRunOutcome};

/// The work of a scenario on a bench. It returns the rule that its ends
/// break.
type Work<'a> = Pin<Box<dyn Future<Output = Result<(), String>> + Send + 'a>>;

/// One piece of work of a worker.
pub(super) struct Scenario {
    pub(super) name: &'static str,
    pub(super) children: Children,
    pub(super) definitions: fn() -> AppDefinitions,
    /// Starts the work and waits for its ends. The walk bounds it.
    pub(super) drive: for<'a> fn(&'a Bench) -> Work<'a>,
}

/// A workflow that a scenario starts once, with its input.
pub(super) struct Flow {
    pub(super) workflow: &'static str,
    pub(super) input: fn(&Bench) -> Vec<u8>,
}

/// One isolated child and one shared async child of two seats.
const ONE_OF_EACH: Children = Children {
    isolated: 1,
    shared_async: 1,
    shared_thread: 0,
};
/// The child processes of [`ONE_OF_EACH`].
pub(super) const CHILD_PROCESSES: usize = 2;
/// The outcome codes of a task run end.
const COMPLETED: i16 = 1;
const CANCELLED: i16 = 3;
/// The state of a workflow run that completed.
const RUN_COMPLETED: i16 = 7;

/// The tasks of every scenario: the echo task on the isolated child, the pause
/// task and the task that runs until its stop on the shared child.
const TASKS: [(&str, ExecutionMode); 3] = [
    (ECHO_TASK, ExecutionMode::Isolated),
    (PAUSE_TASK, ExecutionMode::SharedAsync),
    (UNTIL_STOPPED_TASK, ExecutionMode::SharedAsync),
];

fn under_a_cluster_cap(mut definitions: AppDefinitions, limit: i32) -> AppDefinitions {
    definitions.cluster_settings.cluster_cap = Some(ClusterCapDeclaration {
        limit,
        stripes: None,
    });
    definitions
}

/// Whether `end` is a completed end.
pub(super) fn completed(what: &str, end: &TaskEnd) -> Result<(), String> {
    match end.outcome {
        COMPLETED => Ok(()),
        _ => Err(format!("{what} ended {end:?}")),
    }
}

/// Whether a workflow run ended completed.
pub(super) fn run_completed(what: &str, state: i16) -> Result<(), String> {
    match state {
        RUN_COMPLETED => Ok(()),
        other => Err(format!("{what} stopped in the state {other}")),
    }
}

/// Starts the run of `flow`, which must complete.
async fn completes(bench: &Bench, flow: &Flow) -> Result<(), String> {
    let run = bench.start_flow(flow).await;
    run_completed(flow.workflow, bench.run_end(run).await)
}

pub(super) static TASK_BURST: Scenario = Scenario {
    name: "task burst",
    children: ONE_OF_EACH,
    definitions: || under_a_cluster_cap(app_definitions(&TASKS, Vec::new()), 2),
    drive: |bench| {
        Box::pin(async move {
            let mut runs = Vec::new();
            for task in [ECHO_TASK, PAUSE_TASK, ECHO_TASK, PAUSE_TASK, PAUSE_TASK] {
                runs.push(bench.send(task, br#"{"micros":50000}"#).await);
            }
            for run in runs {
                completed("a task", &bench.task_end(run).await)?;
            }
            Ok(())
        })
    },
};

/// A durable function with a task step, a sleep of one second and a recorded
/// value, on the isolated child; its step runs there too, between two
/// wake-ups.
pub(super) static DURABLE: Scenario = Scenario {
    name: "durable function",
    children: ONE_OF_EACH,
    definitions: || {
        let workflows = vec![Workflow {
            name: DURABLE_FLOW,
            form: WorkflowForm::DurableFunction,
            mode: ExecutionMode::SharedAsync,
            steps: vec![WaitTarget::Task(ECHO_TASK.to_owned())],
        }];
        under_a_cluster_cap(app_definitions(&TASKS, workflows), 3)
    },
    drive: |bench| Box::pin(completes(bench, &DURABLE_RUN)),
};
pub(super) static DURABLE_RUN: Flow = Flow {
    workflow: DURABLE_FLOW,
    input: |_bench| b"{}".to_vec(),
};

/// A durable function that makes one call of each kind.
pub(super) static EVERY_CALL: Scenario = Scenario {
    name: "every call",
    children: ONE_OF_EACH,
    definitions: every_call_definitions,
    drive: |bench| Box::pin(completes(bench, &EVERY_CALL_RUN)),
};
pub(super) static EVERY_CALL_RUN: Flow = Flow {
    workflow: EVERY_CALL_FLOW,
    input: |bench| {
        let (task, workflow) = (bench.task_class, bench.workflow_class);
        format!(r#"{{"task_class":{task},"workflow_class":{workflow}}}"#).into_bytes()
    },
};

fn every_call_definitions() -> AppDefinitions {
    let workflows = vec![
        Workflow {
            name: EVERY_CALL_FLOW,
            form: WorkflowForm::DurableFunction,
            mode: ExecutionMode::SharedAsync,
            steps: vec![
                WaitTarget::Task(ECHO_TASK.to_owned()),
                WaitTarget::Task(UNTIL_STOPPED_TASK.to_owned()),
                WaitTarget::Task(LOCK_STEP.to_owned()),
                WaitTarget::Workflow(LEAF_FLOW.to_owned()),
            ],
        },
        leaf(),
    ];
    let mut definitions = app_definitions(&TASKS, workflows);
    definitions.tasks.push(TaskDeclaration {
        name: LOCK_STEP.to_owned(),
        placement: TaskPlacement::DatabaseStep,
        options: TaskOptionsSpec::from_encoded(b"{}".to_vec()),
        published_value_names: Vec::new(),
    });
    for workflow in &mut definitions.workflows {
        if workflow.name == EVERY_CALL_FLOW {
            workflow
                .published_value_names
                .push(EVERY_CALL_STATUS.to_owned());
        }
    }
    under_a_cluster_cap(definitions, 3)
}

/// The durable function that returns at once.
fn leaf() -> Workflow {
    Workflow {
        name: LEAF_FLOW,
        form: WorkflowForm::DurableFunction,
        mode: ExecutionMode::SharedAsync,
        steps: Vec::new(),
    }
}

pub(super) static GRAPH: Scenario = Scenario {
    name: "graph",
    children: ONE_OF_EACH,
    definitions: || {
        let workflows = vec![
            Workflow {
                name: GRAPH_FLOW,
                form: WorkflowForm::Graph,
                mode: ExecutionMode::SharedAsync,
                steps: vec![
                    WaitTarget::Task(ECHO_TASK.to_owned()),
                    WaitTarget::Workflow(LEAF_FLOW.to_owned()),
                ],
            },
            leaf(),
        ];
        under_a_cluster_cap(app_definitions(&TASKS, workflows), 3)
    },
    drive: |bench| Box::pin(completes(bench, &GRAPH_RUN)),
};
pub(super) static GRAPH_RUN: Flow = Flow {
    workflow: GRAPH_FLOW,
    input: |_bench| b"{}".to_vec(),
};

/// The input of a pause task that is still running when its cancel comes.
const PAUSE_PAST_THE_CANCEL: &[u8] = br#"{"micros":20000000}"#;

pub(super) static CANCELLED_TASK: Scenario = Scenario {
    name: "cancelled task",
    children: ONE_OF_EACH,
    definitions: || {
        // The walk waits for the class of each family.
        under_a_cluster_cap(app_definitions(&TASKS, vec![leaf()]), 2)
    },
    drive: |bench| Box::pin(cancel_a_running_task(bench)),
};

async fn cancel_a_running_task(bench: &Bench) -> Result<(), String> {
    let run = bench.send(PAUSE_TASK, PAUSE_PAST_THE_CANCEL).await;
    bench.begun(run).await;
    let cancel = operator_cancel(run, bench.task_class);
    let answer = outside_the_worker(cancel_task_run(
        &bench.pool,
        StatementLog::Off,
        &cancel,
        None,
    ))
    .await;
    match answer {
        Ok(CancelTaskRunOutcome::CancelRequested { .. }) => {}
        other => return Err(format!("the cancel of a begun task answered {other:?}")),
    }
    send_owed_notices(&bench.database).await;
    let end = bench.task_end(run).await;
    match end.outcome {
        CANCELLED => Ok(()),
        _ => Err(format!("the cancelled task ended {end:?}")),
    }
}
