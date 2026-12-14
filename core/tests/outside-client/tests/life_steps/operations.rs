//! The typed operations of the life: each is built from its request
//! (`ClientCore::build`) and run by `ClientCore::run`.

use std::future::Future;
use std::time::Duration;

use horsies_core::catalog::{InvalidCallCode, RunEndKind};
use horsies_core::client::{CallForm, ClientCore};
use horsies_core::operations::commands::queues::{
    PauseQueue, QueueClaiming, ReadQueueState, ResumeQueue,
};
use horsies_core::operations::commands::types::OperatorReason;
use horsies_core::operations::reads::{
    DecodedValue, ExpectedDefinition, PublicWorkflowRunEnd, ReadTaskState, TaskWaitAnswer,
    WaitTaskRun, WaitWorkflowRun, WorkflowWaitAnswer,
};
use horsies_core::operations::sends::task_send::{SendItemOutcome, SendTask};
use horsies_core::operations::sends::workflow_start::{StartWorkflow, StartWorkflowItemOutcome};
use horsies_core::operations::wire::families::commands::{NameArgs, NamedCommandArgs};
use horsies_core::operations::wire::families::reads::MaxWait;
use horsies_core::operations::wire::families::sends::requests::{
    SendTaskRequest, StartWorkflowRequest, TaskItem, TaskPriority, TaskTarget, WorkflowItem,
    WorkflowTarget,
};
use horsies_core::operations::wire::families::sends::values::{
    DueWire, RetentionWire, TaskSendDue, WorkflowDeadlineWire, WorkflowStartDeadline,
};
use horsies_core::operations::wire::scalars::{Int, SmallInt, UserJson};
use horsies_core::refusal::{RefusalCode, RegisteredName, TaskRunId, WorkflowRunId};
use horsies_outside_client::{ECHO_FLOW, ECHO_GRAPH, ECHO_TASK, QUEUE, RETENTION_DAYS};

use super::LifeFailure;

/// Every call of the life awaits its answer.
const ASYNC: CallForm = CallForm::Async;
/// The input of the send and of the durable start.
pub(super) const INPUT: &str = r#"{"n":1}"#;
/// The longest wait of the life for the worker to install the schema and
/// register the definitions.
const REGISTRATION_WAIT: Duration = Duration::from_secs(60);
/// The pause between two sends while the worker registers.
const REGISTRATION_POLL: Duration = Duration::from_millis(200);
/// The longest wait for the end of a run.
const END_WAIT: Duration = Duration::from_secs(60);

/// The refusals that a call answers while the worker installs the schema,
/// registers the definitions and opens the id ranges: the call is repeated.
const NOT_READY_CODES: [RefusalCode; 6] = [
    RefusalCode::DatabaseSchemaObjectMissing,
    RefusalCode::DatabaseSchemaNotOwnChain,
    RefusalCode::TaskNotRegistered,
    RefusalCode::RetentionClassNotRegistered,
    RefusalCode::QueueNotRegistered,
    RefusalCode::IdRangeNotOpen,
];

/// The name `text`.
fn name(text: &str) -> Result<RegisteredName, LifeFailure> {
    Ok(RegisteredName::new(text.to_owned())
        .map_err(horsies_outside_client::OutsideAppRefused::from)?)
}

/// Repeats `call` while it answers a refusal of [`NOT_READY_CODES`], for
/// at most [`REGISTRATION_WAIT`].
async fn once_ready<T, F, Fut>(step: &'static str, mut call: F) -> Result<T, LifeFailure>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T, LifeFailure>>,
{
    let started = tokio::time::Instant::now();
    loop {
        match call().await {
            Err(LifeFailure::Refused { refusal, .. })
                if NOT_READY_CODES.contains(&refusal.code())
                    && started.elapsed() < REGISTRATION_WAIT =>
            {
                tokio::time::sleep(REGISTRATION_POLL).await;
            }
            Err(LifeFailure::Refused { refusal, .. }) => {
                return Err(LifeFailure::Refused { step, refusal })
            }
            other => return other,
        }
    }
}

/// The send of the echo task with [`INPUT`].
pub(super) async fn send_echo(client: &ClientCore) -> Result<TaskRunId, LifeFailure> {
    let refused = |refusal| LifeFailure::Refused {
        step: "the send",
        refusal: Box::new(refusal),
    };
    let request = SendTaskRequest {
        task: TaskTarget {
            name: name(ECHO_TASK)?,
            queue: None,
            max_attempts: Int::new(1)?,
        },
        trace: None,
        item: TaskItem {
            input: UserJson::new(INPUT.to_owned())?,
            priority: Int::new(50)?,
            retention: RetentionWire::Days(SmallInt::new(RETENTION_DAYS)?),
            due: DueWire(TaskSendDue::Immediate),
            deadline: None,
            key: None,
            run_limit: None,
            sent_at: None,
            run: None,
        },
    };
    let send = client
        .build::<SendTask>(request, ASYNC)
        .await
        .map_err(refused)?;
    match client.run(send, ASYNC).await.map_err(refused)?.item {
        SendItemOutcome::Sent { task_run_id, .. } => Ok(TaskRunId::new(task_run_id)),
        other @ SendItemOutcome::Replayed { .. } => {
            Err(LifeFailure::unexpected("the send", &other))
        }
    }
}

/// The start of version 1 of `workflow` with `input`.
pub(super) async fn start(
    client: &ClientCore,
    workflow: &str,
    input: &str,
) -> Result<WorkflowRunId, LifeFailure> {
    let refused = |refusal| LifeFailure::Refused {
        step: "a start",
        refusal: Box::new(refusal),
    };
    let request = StartWorkflowRequest {
        workflow: WorkflowTarget {
            name: name(workflow)?,
            version: None,
        },
        trace: None,
        item: WorkflowItem {
            input: UserJson::new(input.to_owned())?,
            priority: None,
            retention: RetentionWire::Days(SmallInt::new(RETENTION_DAYS)?),
            due: DueWire(TaskSendDue::Immediate),
            deadline: WorkflowDeadlineWire(WorkflowStartDeadline::OfVersion),
            key: None,
            run_limit: None,
            started_at: None,
            run: None,
        },
    };
    let started = client
        .build::<StartWorkflow>(request, ASYNC)
        .await
        .map_err(refused)?;
    match client
        .run(started, ASYNC)
        .await
        .map_err(refused)?
        .answer
        .item
    {
        StartWorkflowItemOutcome::Started {
            workflow_run_id, ..
        } => Ok(WorkflowRunId::new(workflow_run_id)),
        other => Err(LifeFailure::unexpected("a start", &other)),
    }
}

/// The plain bytes of an end value that is decoded.
fn decoded(step: &'static str, value: Option<DecodedValue>) -> Result<Vec<u8>, LifeFailure> {
    match value {
        Some(DecodedValue::Decoded(bytes)) => Ok(bytes),
        other => Err(LifeFailure::unexpected(step, &other)),
    }
}

/// Waits for the end of the task run `run`: it completed with [`INPUT`].
pub(super) async fn wait_echo(client: &ClientCore, run: TaskRunId) -> Result<(), LifeFailure> {
    let refused = |refusal| LifeFailure::Refused {
        step: "the task wait",
        refusal: Box::new(refusal),
    };
    let request = WaitTaskRun {
        run,
        expected: ExpectedDefinition::Named(name(ECHO_TASK)?),
        max_wait: MaxWait::new(END_WAIT)?,
    };
    let wait = client
        .build::<WaitTaskRun>(request, ASYNC)
        .await
        .map_err(refused)?;
    match client.run(wait, ASYNC).await.map_err(refused)? {
        TaskWaitAnswer::Ended(end) if end.outcome == RunEndKind::Completed => {
            let output = decoded("the task wait", end.result)?;
            match output.as_slice() == INPUT.as_bytes() {
                true => Ok(()),
                false => Err(LifeFailure::unexpected("the task output", &output)),
            }
        }
        other @ (TaskWaitAnswer::Ended(_) | TaskWaitAnswer::TimedOut { .. }) => {
            Err(LifeFailure::unexpected("the task wait", &other))
        }
    }
}

/// Waits for the end of the workflow run `run` of `workflow`: it completed.
pub(super) async fn wait_completed(
    client: &ClientCore,
    workflow: &str,
    run: WorkflowRunId,
) -> Result<Vec<u8>, LifeFailure> {
    let refused = |refusal| LifeFailure::Refused {
        step: "a workflow wait",
        refusal: Box::new(refusal),
    };
    let request = WaitWorkflowRun {
        run,
        expected: ExpectedDefinition::Named(name(workflow)?),
        max_wait: MaxWait::new(END_WAIT)?,
    };
    let wait = client
        .build::<WaitWorkflowRun>(request, ASYNC)
        .await
        .map_err(refused)?;
    match client.run(wait, ASYNC).await.map_err(refused)? {
        WorkflowWaitAnswer::Ended(state) => match state.end {
            Some(PublicWorkflowRunEnd::Completed { value, .. }) => {
                decoded("a workflow wait", value)
            }
            _ => Err(LifeFailure::unexpected("a workflow wait", &state)),
        },
        other @ WorkflowWaitAnswer::TimedOut { .. } => {
            Err(LifeFailure::unexpected("a workflow wait", &other))
        }
    }
}

/// Pauses the queue, reads it paused, and resumes it.
async fn queue_commands(client: &ClientCore) -> Result<(), LifeFailure> {
    let refused = |refusal| LifeFailure::Refused {
        step: "a queue command",
        refusal: Box::new(refusal),
    };
    let reason = |text: &str| {
        OperatorReason::new(text.to_owned())
            .map_err(|refusal| LifeFailure::unexpected("an operator reason", &refusal))
    };
    let pause = NamedCommandArgs {
        name: name(QUEUE)?,
        reason: reason("the outside client pauses its queue")?,
    };
    let pause = client
        .build::<PauseQueue>(pause, ASYNC)
        .await
        .map_err(refused)?;
    let _applied = client.run(pause, ASYNC).await.map_err(refused)?;
    let read = NameArgs { name: name(QUEUE)? };
    let read = client
        .build::<ReadQueueState>(read, ASYNC)
        .await
        .map_err(refused)?;
    match client.run(read, ASYNC).await.map_err(refused)?.claiming {
        QueueClaiming::Paused { .. } => {}
        other @ QueueClaiming::Claiming => {
            return Err(LifeFailure::unexpected("the queue state", &other))
        }
    }
    let resume = NamedCommandArgs {
        name: name(QUEUE)?,
        reason: reason("the outside client resumes its queue")?,
    };
    let resume = client
        .build::<ResumeQueue>(resume, ASYNC)
        .await
        .map_err(refused)?;
    let _applied = client.run(resume, ASYNC).await.map_err(refused)?;
    Ok(())
}

/// A value of a call outside its bound is refused at its constructor, with
/// the code that the reader of the wire gives it, so no call that a client
/// builds by hand skips a bound: a priority of 500 (1 to 100), a wait of
/// zero, and a text that is not JSON as a user value.
///
/// Errors: [`LifeFailure::Unexpected`] for a value that a constructor took.
fn hand_built_values_outside_their_bounds_are_refused() -> Result<(), LifeFailure> {
    let step = "a hand-built value outside its bound";
    match TaskPriority::new(500) {
        Err(refused) if refused.invalid_call() == InvalidCallCode::CountOutOfRange => {}
        other => return Err(LifeFailure::unexpected(step, &other)),
    }
    match MaxWait::new(Duration::ZERO) {
        Err(refused) if refused.invalid_call() == InvalidCallCode::DurationOutOfRange => {}
        other => return Err(LifeFailure::unexpected(step, &other)),
    }
    match UserJson::new("not json".to_owned()) {
        Err(refused) if refused.invalid_call() == InvalidCallCode::InputRefused => Ok(()),
        other => Err(LifeFailure::unexpected(step, &other)),
    }
}

/// The operations of the served client: the refusal of hand-built values
/// outside their bounds; a send, its state, its end; a start of the durable
/// function and of the graph and their ends; the queue commands.
///
/// Errors: the first failure.
pub async fn served_operations(client: &ClientCore) -> Result<(), LifeFailure> {
    hand_built_values_outside_their_bounds_are_refused()?;
    println!("the hand-built values outside their bounds were refused");
    let task_run = once_ready("the send", || send_echo(client)).await?;
    let state = ReadTaskState {
        run: task_run,
        expected: ExpectedDefinition::Named(name(ECHO_TASK)?),
    };
    let state = client.build::<ReadTaskState>(state, ASYNC).await;
    let state = client
        .run(
            state.map_err(|refusal| LifeFailure::Refused {
                step: "the state read",
                refusal: Box::new(refusal),
            })?,
            ASYNC,
        )
        .await
        .map_err(|refusal| LifeFailure::Refused {
            step: "the state read",
            refusal: Box::new(refusal),
        })?;
    println!("the sent task run is {:?}", state.state);
    wait_echo(client, task_run).await?;
    let flow_run = once_ready("the durable start", || start(client, ECHO_FLOW, INPUT)).await?;
    let flow_output = wait_completed(client, ECHO_FLOW, flow_run).await?;
    if flow_output.as_slice() != INPUT.as_bytes() {
        return Err(LifeFailure::unexpected("the durable output", &flow_output));
    }
    let graph_run = once_ready("the graph start", || start(client, ECHO_GRAPH, "{}")).await?;
    let _graph_output = wait_completed(client, ECHO_GRAPH, graph_run).await?;
    queue_commands(client).await?;
    println!("the served operations answered");
    Ok(())
}
