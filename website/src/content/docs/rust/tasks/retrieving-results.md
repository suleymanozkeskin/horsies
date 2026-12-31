---
title: Retrieving Results
summary: Wait for a task run with Client::wait, read its outcome with WaitAnswer and WaitError, read its state, input, attempts, history, output and published values.
related: [sending-tasks, errors, ../configuration/app-config, ../../concepts/task-lifecycle]
tags: [rust, result, TaskRunRef, WaitAnswer, WaitError, RunOutcome, TaskRunFacts]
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

use perennial::{Client, Reason, TaskRunRef, WaitAnswer, WaitError, sets::TaskRunEndReason};

pub async fn wait_for_receipt(
    app: &Client,
    run: &TaskRunRef<String, (), perennial::NoError>,
) -> String {
    match app.wait(run, Duration::from_secs(10)).await {
        Ok(WaitAnswer::Completed(())) => "done".to_owned(),
        Ok(WaitAnswer::StillOpen(open)) => format!("still open: {}", open.state),
        Err(WaitError::Failed(_)) => "task failed".to_owned(),
        Err(WaitError::NotCompleted(failure)) => match failure.reason {
            TaskRunEndReason::BuiltInFailure(failed) => format!("perennial ended it: {}", failed.code()),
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
| `app.state(&run)` | `Ok(TaskRunFacts)` or `Ok(WorkflowRunFacts)`: state, origin, times, idempotency key, limit place and trace id. A task run adds `queue`, `operation_key` and `start_by`. A workflow run adds `deadline` and `allowed_commands`. |
| `app.input(&run)` | `Ok(input)`, typed from the run ref. |
| `app.attempts(&task_run)` | `Ok(Vec<AttemptFacts>)`: `Open`, `ReleasedAtDrain` or `Ended`, with the end and exit facts. |
| `app.history(&workflow_run, PageRequest::first(n))` | The events of a workflow run with UTC times, in order. A task run has no history read. |
| `app.published(&run, VALUE)` | `PublishedReadAnswer::Published(value)` or `NotPublishedYet`. |
| `app.steps(&workflow_run, PageRequest::first(n))` | `Ok(Page<StepFacts>)` of step facts. |
| `app.workflow_run(&id)` | `EncodedWorkflowRunRef::DurableFunction(..)` or `Graph(..)`: the run ref from an id alone. |
| `app.run_for_key(Definition::definition(), "key")` | `RunForKeyAnswer::Found(KeyedRun::Open(..) \| KeyedRun::Ended(..))` or `NoRunForKey`. |

A task run is `TaskRunState::Open(TaskRunOpen { code })` with code `Waiting`, `WaitsForWorkflowRun`, `Claimed`, `Running`, `Cancelling`; or `TaskRunState::Ended(RunEnded { end })`. `RunEnded.end` is `RunEndKind::Completed`, `Failed`, `Cancelled` or `DeadlinePassed`. A state has a text form such as `OPEN RUNNING` or `ENDED COMPLETED`.

<!-- rust-check: skip partial -- reads the state and the attempts of a task run -->
```rust
use perennial::{AttemptFacts, Client, TaskRunRef};

pub async fn print_state_and_attempts(app: &Client, run: &TaskRunRef<String, (), perennial::NoError>) -> Result<(), String> {
    let state = app.state(run).await.map_err(|reason| reason.to_string())?;
    println!("{} {}", state.task_name, state.state);
    let attempts: Vec<AttemptFacts> = app.attempts(run).await.map_err(|reason| reason.to_string())?;
    println!("{} attempt(s)", attempts.len());
    Ok(())
}
```

## Wait for Other Changes

That are not the end of a run:

| Call | Waits for |
|---|---|
| `app.wait_change(&run, max_wait)` and `app.wait_change_after(&run, &token, max_wait)` | A change of the state of a workflow run. |
| `app.wait_published(&run, VALUE, max_wait)` and `app.wait_published_after(..)` | A newer published value of the run. `NoNewValueYet { state }`: `max_wait` passed and the run is open, so wait again. `NoMoreValues { end }`: the run ended and published no newer value, so leave the loop. A value from before the end that you have not seen comes first, as `Seen`. |
| `app.wait_reply(&signaled, max_wait)` | The reply of a signal that has a reply type. Gives `ReplyWaitAnswer::Replied(value)`, `ReplyNotComing(..)` when the run ended and will not reply, or `StillOpen(..)`. A receiving run that is not in the database gives the error reasons of every read of an absent run: `RunNotFound`, `RunNotFoundMayStillCommit`, `RunDroppedByRetention` or `RunDroppedOutsideRetention`. |
| `app.wait_output(&run, after, max_wait)` | Live output chunks of a task after the given chunk pointer. Chunks send no notice: a waiting call reads again each second and at the end of the task. `OutputCut { position }`: the output of the attempt reached the output limit of its task, and every stored chunk was read. A read after `position` waits for the next attempt or the end of the run. |

A pause never ends a wait. `Duration::ZERO` reads the current answer once.

A `max_wait` can be the time left until a deadline (`deadline.saturating_duration_since(Instant::now())`): the client rounds a part below one microsecond up. A length that Perennial stores (a timeout, a delay, a key window) is a whole number of microseconds, else the call is refused with `DURATION_NOT_WHOLE_MICROSECONDS`.

## Read Reasons

A read returns `Result<answer, reason>`; `?` passes a failure on and never an answer. A wait returns `WaitAnswer` and `WaitError`. A reason has `code()`, `retry()`, `subject()` and optional `detail()`; import the `Reason` trait to call them. The closed code sets and the meaning of each code are on [Errors Reference](/perennial/tasks/errors/).

A read of a run that is not held gives a reason whose code is `RUN_NOT_FOUND`. A run that has not ended answers `StillOpen` on a wait or stays open in a state read. A stored value that does not read as the requested type gives a `DeployError` whose code is `RUN_VALUE_UNREADABLE`; a stored custom error code that the requested error type does not name gives `RUN_ERROR_CODE_UNKNOWN`.

## Run Refs Made From an Id

When your code has the definition of the run, make a typed ref from the id: `ChargeCard::ref_of(run_id)` for a task, a durable function or a graph. `app.wait` then gives the typed value and the declared error. `text.parse::<TaskRunId>()` and `text.parse::<WorkflowRunId>()` read an id from its text.

When you only have a run id, build an id-only ref with `TaskRunRef::of_id`, `DurableRunRef::of_id`, or `GraphRunRef::of_id`. Metadata getters return `RefFact<T>`: `RefFact::Known(value)` or `RefFact::NotKnown`:

- `TaskRunRef::of_id(id).task_name()` returns `RefFact::NotKnown`
- `DurableRunRef::of_id(id).workflow_name()` and `workflow_version()` return `RefFact::NotKnown`
- `GraphRunRef::of_id(id).workflow_name()` and `workflow_version()` return `RefFact::NotKnown`

Id-only refs are accepted by the calls that act on an existing run, and the core locates the run by id on the database:

- **Reads and waits:** `state`, `input`, `attempts`, `steps`, `history`, `published`, `wait`, `wait_change`, `wait_published`, `wait_output` (and `ctx.state`, `ctx.published`, wait helpers in durable bodies)
- **Signal and end request:** `signal`, `request_end` (on the client and on `ctx`)
- **Commands and cancel:** `pause`, `resume`, `unblock`, `fail`, `cancel`, `move_to_version` (on the client and on `ctx`)
- **Rerun:** `rerun`, `rerun_keyed` (on the client, on the Perennial database in `transaction` as `tx.now().rerun` and `tx.after_commit().rerun_keyed`, and in an app outbox via `transaction_in` as calls of `tx.after_commit()`, where the relay locates the run by id and keeps the workflow form from the ref's type)

An id-only ref names no definition, so its calls check no name. A workflow ref names the form of the run, and a read, a wait, a rerun, a signal or a command by a ref of the other form answers `RunOfAnotherDefinition`: `found` names the workflow of the run, and nothing changes.

Inside a durable body, a replay takes the recorded answer of each read. So the replay stays valid after retention removed the target run. In a durable body, the core reads the definition of the run from its row when the ref names none. A recorded read, a wait member or a command through a ref of another definition or of the other workflow form answers `RunOfAnotherDefinition` and changes nothing.

```rust
use perennial::{Client, DurableRunRef, RefFact, TaskRunId, TaskRunRef, WorkflowRunId};

async fn use_id_only_refs(client: &Client, task_id: TaskRunId, workflow_id: WorkflowRunId) {
    let task_ref = TaskRunRef::of_id(task_id);
    assert!(matches!(task_ref.task_name(), RefFact::NotKnown));

    let workflow_ref = DurableRunRef::of_id(workflow_id);
    assert!(matches!(workflow_ref.workflow_name(), RefFact::NotKnown));
    assert!(matches!(workflow_ref.workflow_version(), RefFact::NotKnown));

    let _state = client.state(&workflow_ref).await;
    let _rerun = client.rerun(&workflow_ref, "retry after fix").await;
}
```
