---
title: Retrieving Results
summary: Wait for a task run with Client::wait, read its outcome with WaitAnswer and WaitError, read its state, input, attempts, history, output and published values.
related: [sending-tasks, errors, ../configuration/app-config, ../../concepts/task-lifecycle]
tags: [rust, result, TaskRunRef, WaitAnswer, WaitError, RunOutcome, TaskRunState]
---

# Retrieving Results

Every call that sends a task gives a typed `TaskRunRef<Input, Output, Error>` in its `Sent` answer. `Client::wait`
waits for the run to end, up to a maximum wait, and gives the end of the run:

| Answer | Meaning |
|---|---|
| `Ok(WaitAnswer::Completed(value))` | The run ended with this value of type `Output`. |
| `Ok(WaitAnswer::StillOpen(open))` | The maximum wait passed and the run is open. This is not a failure. |
| `Err(WaitError::Failed(error))` | The task ended with its declared error, as itself. |
| `Err(WaitError::NotCompleted(failure))` | The run ended with no value and no declared error. `failure.reason` is a `TaskRunEndReason`. |
| `Err(WaitError::NotRead(reason))` | The read itself failed; `reason.code()` names the cause. |

`Duration::ZERO` reads the current answer once and does not wait.

## Wait for a Result

```rust
use std::time::Duration;

use horsies::{Client, TaskRunEndReason, TaskRunRef, WaitAnswer, WaitError};

pub async fn wait_for_receipt(
    app: &Client,
    run: &TaskRunRef<String, (), horsies::NoError>,
) -> String {
    match app.wait(run, Duration::from_secs(10)).await {
        Ok(WaitAnswer::Completed(())) => "done".to_owned(),
        Ok(WaitAnswer::StillOpen(open)) => format!("still open: {}", open.state),
        Err(WaitError::Failed(error)) => format!("task failed: {}", error.code()),
        Err(WaitError::NotCompleted(failure)) => match failure.reason {
            TaskRunEndReason::SystemFailure(failed) => format!("horsies ended it: {}", failed.code()),
            TaskRunEndReason::FailedOutcomeReturned(returned) => {
                format!("returned a failed outcome: {}", returned.code())
            }
            TaskRunEndReason::Cancelled(cancelled) => format!("cancelled: {}", cancelled.code()),
            TaskRunEndReason::DeadlinePassed(passed) => format!("deadline passed: {}", passed.code()),
        },
        Err(WaitError::NotRead(reason)) => format!("could not read: {}", reason.code()),
    }
}
```

A declared error of the task comes back as itself in `WaitError::Failed`, not wrapped. The compiler checks the match. `WaitError` implements `std::error::Error`, so `?` passes a failure on. A task body does not wait for another run: `attempt.app()` has no waits; compose tasks with a workflow instead.

## Read One Run

| Call | Gives |
|---|---|
| `app.state(&run)` | `Ok(TaskRunState)` or `Ok(WorkflowRunState)`: state, queue, origin, times, deadline, operation key and limit place. A workflow run adds `allowed_commands`. |
| `app.input(&run)` | `Ok(input)`, typed from the run ref. |
| `app.attempts(&task_run)` | `Ok(Vec<AttemptFacts>)`: `Open`, `ReleasedAtDrain` or `Ended`, with the end and exit facts. |
| `app.history(&run, PageRequest::first(n))` | The events of the run with UTC times, in order. |
| `app.published(&run, VALUE)` | `PublishedAnswer::Published(value)` or `NotPublishedYet`. |
| `app.steps(&workflow_run, PageRequest::first(n))` | `Ok(Page<StepFacts>)` of step facts. |
| `app.workflow_run(&id)` | `EncodedWorkflowRunRef::DurableFunction(..)` or `Graph(..)`: the run ref from an id alone. |
| `app.run_for_key(Definition::definition(), "key")` | `RunForKeyAnswer::Found(KeyedRun::Open(..) \| KeyedRun::Ended(..))` or `NoRunForKey`. |

A task run is `TaskRunStatus::Open(TaskRunOpen { code })` with code `Waiting`, `WaitsForWorkflowRun`, `Claimed`, `Running`, `Cancelling`; or `TaskRunStatus::Ended(RunEnded { end })`. `RunEnded.end` is `RunEndKind::Completed`, `Failed`, `Cancelled` or `DeadlinePassed`. A state has a text form such as `OPEN RUNNING` or `ENDED COMPLETED`.

```rust
use horsies::{AttemptFacts, Client, PageRequest, TaskRunRef};

pub async fn print_history(app: &Client, run: &TaskRunRef<String, (), horsies::NoError>) -> Result<(), String> {
    let state = app.state(run).await.map_err(|reason| reason.to_string())?;
    println!("{} {}", state.task_name, state.state);
    let attempts: Vec<AttemptFacts> = app.attempts(run).await.map_err(|reason| reason.to_string())?;
    println!("{} attempt(s)", attempts.len());
    let history = app.history(run, PageRequest::first(20)).await.map_err(|reason| reason.to_string())?;
    println!("{} event(s)", history.items.len());
    Ok(())
}
```

## Wait for Other Changes

That are not the end of a run:

| Call | Waits for |
|---|---|
| `app.wait_change(&run, max_wait)` and `app.wait_change_after(&run, &token, max_wait)` | A change of the state of a workflow run. |
| `app.wait_published(&run, VALUE, max_wait)` and `app.wait_published_after(..)` | A newer published value of the run. |
| `app.wait_reply(&signaled, max_wait)` | The reply of a signal that has a reply type. Gives `ReplyWaitAnswer::Replied(value)` or a wait answer. |
| `app.wait_output(&run, after, max_wait)` | Live output chunks of a task after the given chunk pointer. |

A pause never ends a wait. `Duration::ZERO` reads the current answer once.

## Read Reasons

A read returns `Result<answer, reason>`; `?` passes a failure on and never an answer. A wait returns `WaitAnswer` and `WaitError`, and a read returns its answer directly. A reason has `code()`, `retry()`, `subject()` and optional `detail()`; import the `Reason` trait to call them. The closed code sets and the meaning of each code are on [Errors Reference](/horsies/tasks/errors/).

A read of a run that is not held gives a reason whose code is `TASK_NOT_FOUND`. A run that has not ended answers `StillOpen` on a wait or stays open in a state read. A stored value that does not read as the requested type gives a reason whose code is `RESULT_DESERIALIZATION_ERROR`; a stored custom error code that the requested error type does not name gives `UNKNOWN_CUSTOM_CODE`.
