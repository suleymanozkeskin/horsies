---
title: Defining Tasks
summary: Define a task with impl Task or impl BlockingTask and #[perennial::task], choose its execution mode, timeout, cancel grace and retry policy, and read the facts of its attempt.
related: [errors, sending-tasks, ../configuration/app-config, ../../workers/execution-modes, ../../tasks/retry-policy, ../../concepts/fencing-token]
tags: [rust, task, attribute, execution, retry, Attempt, StopRequestAnswer, fencing token]
---

# Defining Tasks

A task is a type that implements `Task` (an `async fn` body) or `BlockingTask` (a `fn` body). The impl must carry
`#[perennial::task]`.

The attribute takes no arguments. It writes the hidden trait item `TASK_ATTRIBUTE` and puts
`#[deny(unused_must_use)]` on the body function `run`. A task body that drops an outcome therefore does not compile,
whatever lints the crate sets. An `impl Task` or `impl BlockingTask` without the attribute fails with rustc's E0046
error that names the missing item `TASK_ATTRIBUTE`. That error means the attribute is missing.

## Define a Task

```rust
use std::time::Duration;

use perennial::{Attempt, AttemptStop, Execution, PerennialError, Queue, Retention, Retry, Task, TaskSpec};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChargeInput {
    pub account: String,
    pub cents: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Receipt {
    pub receipt_id: String,
}

#[derive(Debug, Clone, PerennialError, Serialize, Deserialize)]
pub enum ChargeError {
    #[perennial(code = "CARD_DECLINED")]
    CardDeclined { decline_code: String },
}

pub const PAYMENTS: Queue = Queue::new("payments", 10);

pub struct ChargeCard;

#[perennial::task]
impl Task for ChargeCard {
    const NAME: &'static str = "charge_card";
    type Input = ChargeInput;
    type Output = Receipt;
    type Error = ChargeError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30))
            .queue(PAYMENTS)
            .retry(Retry::none())
            .retention(Retention::days(30))
    }

    async fn run(attempt: Attempt, input: ChargeInput) -> Result<Receipt, AttemptStop<ChargeError>> {
        if input.cents <= 0 {
            let declined = ChargeError::CardDeclined { decline_code: "AMOUNT_NOT_POSITIVE".to_owned() };
            return Err(declined.into());
        }
        Ok(Receipt { receipt_id: format!("rcpt-{}", attempt.operation_key()) })
    }
}
```

Rules of a definition:

- `#[perennial::task]` goes above `impl Task for ...` or `impl BlockingTask for ...`. `NAME` is the task name. `Input`, `Output` and `Error` are associated types.
- A task body is `async fn run(attempt: Attempt, input: Self::Input) -> Result<Self::Output, AttemptStop<Self::Error>>` for `Task`, and `fn run(attempt: perennial::blocking::Attempt, input: Self::Input) -> Result<Self::Output, AttemptStop<Self::Error>>` for `BlockingTask`.
- A task returns `Ok(value)` or `Err(error.into())`. The body does not panic for an expected failure. A body that panics ends the attempt with `UNHANDLED_EXCEPTION`. The attempt retries only when the retry policy lists that code.
- A declared error is an enum with `#[derive(PerennialError, Serialize, Deserialize)]`. Each variant has `#[perennial(code = "CODE")]`, and the code is unique in the enum. The code starts with `A-Z` and then uses `A-Z`, `0-9` and `_`, and has 1 to 64 bytes. A code that is a built-in code, `WORKFLOW_STOPPED`, another end code of a run (such as `CANCELLED_BY_RUN`), an outcome kind, or a reason name or code is refused by `perennial check` with `ERROR_CODE_RESERVED`. The derive also makes one constant per variant: `ChargeError::CARD_DECLINED`. A task with no declared error has `type Error = NoError`.
- `Err(AttemptStop::Failed(error))` and `Err(error.into())` are the same. `AttemptStop` also holds the failed outcome of a call (`CallFailed`) and a stop (`Stopped`).
- Required: `NAME`, the execution word and the timeout (`TaskSpec::new(execution, timeout)`, 1 s to 49.7 days). Defaults: `Queue::DEFAULT`, `Retry::none()` (at most one attempt), retention from `Definitions` (7 days), `cancel_grace` 5 s, `output_limit` 1 GiB for each attempt. A length is whole microseconds.
- A name is unique in the app. Never change the name or the code of a stored declared error: stored runs keep them.
- Wire types: the input, output, payload and reply types need `Serialize + DeserializeOwned + Send + Sync + 'static` (the `Value` bound). Values are stored as JSON. A type that does not meet the bound does not compile. A value that serde cannot encode is refused at the call with `InvalidCall`.
- `Serialize` and `Deserialize` of a type must be inverse: a value that is written and read gives an equal value. `#[serde(skip)]`, `#[serde(from = "..")]` or an own `Deserialize` can break this. A reader then gets another value, with no error. Perennial cannot see it from the type and does not compare the values.
- A run ref is a value too: a field can have the type `TaskRunRef<..>`, `DurableRunRef<..>` or `GraphRunRef<..>`, `EncodedWorkflowRunRef` for a workflow run of either form, or `AnyRunRef` for a run of any kind. A task run ref is stored as `{"id":"tr_...","task_name":"pay"}`, a workflow run ref as `{"id":"wr_...","form":"DURABLE_FUNCTION","workflow_name":"order","workflow_version":3}`, with `"form":"GRAPH"` for a graph run. A fact that a ref made with `of_id` does not know is `null`. A field of one kind refuses the ref of another kind.
- Change a stored type with care: add a field with `#[serde(default)]`. serde refuses a stored value that lacks a field with no default. It ignores a field that the type does not have, so a renamed field with a default loses the old value with no error. See [Change a Stored Type](/perennial/operations/deploying-code-changes/#change-a-stored-type).

List every task in `Definitions` with `.task::<T>()` or `.blocking_task::<T>()`. A send of a task that is not listed compiles and passes `create` and `check`; the core refuses it at send time with the `DeployError` `TASK_NOT_REGISTERED` when no worker registered the task. A definition that another definition uses must be listed: `check` refuses it otherwise.

## Execution modes, timeout and cancel grace

`Execution` is a required word. The trait says whether the body is async or blocking.

| `Execution` | Trait | Where it runs |
|---|---|---|
| `Execution::Shared` | `Task` | An async seat of a shared child process. Many runs share one async runtime. |
| `Execution::Shared` | `BlockingTask` | A thread seat of a shared child process. Many runs share one process. |
| `Execution::Isolated` | `Task` or `BlockingTask` | A child process that serves one attempt at a time. |

The timeout is the second argument of `TaskSpec::new` or `BlockingTaskSpec::new`: 1 s to 49.7 days. An attempt over the timeout ends with `TASK_TIMEOUT`, or with `TASK_STUCK` when the body does not stop and Perennial kills its child process. On a shared async seat, the timeout counts from the begin of the body: the time that it waits for the runtime does not count. The worker profile must have a seat group for each mode that its tasks use, or an isolated group (`WORKER_HAS_NO_SEAT_FOR_TASK_MODE`).

A body reads a stop request with `attempt.stop_request()`. `TaskSpec::cancel_grace(Duration)` sets how long the body then has to stop. The default is 5 s. What stops it depends on the seat:

| Seat | After a cancel | At the timeout | At a worker drain |
|---|---|---|---|
| Shared async | The child drops the future when the grace passes. | As after a cancel. | The worker waits for the body, up to `shutdown_wait_limit`. |
| Shared thread | The body runs on: a thread cannot be cancelled. Its `timeout` still applies. | The body runs on. The child process takes no new run. The worker kills it when only stuck runs remain in it, or `max_drain_time` later at the latest. | The worker waits for the body, up to `shutdown_wait_limit`. |
| Isolated | The child process is killed when the grace passes (`OnStopRequest::KillAfterGrace`, the default). With `OnStopRequest::LeaveToBody` the body stops itself: it must call `attempt.stop_request()` or `attempt.wait_stop_request()`, and `perennial::check` lists a body that calls neither with the finding `STOP_REQUEST_NOT_READ`. | As after a cancel. With `OnStopRequest::LeaveToBody` the child process is killed 5 s after the timeout. The attempt ends with `TASK_TIMEOUT`. | The worker waits for the body, up to `shutdown_wait_limit`. |

A request does not interrupt an `.await`. An `async fn` body waits for a request with `attempt.wait_stop_request().await`, which gives the `StopRequested`, and at once when a request came before. With no stop request the future does not end, so wait beside the work with `tokio::select!`:

```rust
use std::time::Duration;

use perennial::{Attempt, AttemptStop, NoError};

/// Sleeps for `length`, for example the time of a `Retry-After` header, and ends early at a stop request.
async fn sleep_or_stop(attempt: &Attempt, length: Duration) -> Result<(), AttemptStop<NoError>> {
    tokio::select! {
        requested = attempt.wait_stop_request() => Err(requested.into()),
        () = tokio::time::sleep(length) => Ok(()),
    }
}
```

A blocking body has no such wait. It sleeps in short parts and calls `attempt.stop_request()` between them.

A `BlockingTaskSpec` with `Execution::Shared` takes no `cancel_grace`: `check` refuses it (`CANCEL_GRACE_ON_BLOCKING_SHARED_TASK`). A task with `Execution::Shared` takes no `on_stop_request` (`ON_STOP_REQUEST_ON_SHARED_TASK`).

Perennial does not wait for a task that a body starts with `tokio::spawn`: the attempt ends without it. Await it in the body. For work that goes on after the attempt, send another task with `attempt.app()`.

```rust
use std::time::Duration;

use perennial::{AttemptStop, BlockingTask, BlockingTaskSpec, Execution, NoError, OnStopRequest, Task, TaskSpec};

pub struct ResizeImage;

#[perennial::task]
impl BlockingTask for ResizeImage {
    const NAME: &'static str = "resize_image";
    type Input = ChargeInput;
    type Output = i64;
    type Error = NoError;

    fn spec() -> BlockingTaskSpec<Self> {
        BlockingTaskSpec::new(Execution::Shared, Duration::from_secs(60))
    }

    fn run(_attempt: perennial::blocking::Attempt, input: ChargeInput) -> Result<i64, AttemptStop<NoError>> {
        Ok(input.cents * 2)
    }
}

pub struct RenderReport;

#[perennial::task]
impl Task for RenderReport {
    const NAME: &'static str = "render_report";
    type Input = ChargeInput;
    type Output = i64;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, Duration::from_secs(600))
            .cancel_grace(Duration::from_secs(20))
            .on_stop_request(OnStopRequest::KillAfterGrace)
    }

    async fn run(_attempt: perennial::Attempt, input: ChargeInput) -> Result<i64, AttemptStop<NoError>> {
        Ok(input.cents)
    }
}
```

- Shared async: do not block the runtime thread. A body that blocks it ends with `TASK_BLOCKED_EVENT_LOOP`, and its neighbours may be lost (`NEIGHBOUR_BLOCKED_LOOP`). Put blocking work in a `BlockingTask`.
- Shared thread: a blocking body cannot be cancelled in place.
- Isolated: the process is the boundary. An operator cancel or the timeout kills the child after the cancel grace; a lost claim kills it after the grace, or at once when no grace is set.
- A task body runs in a child process. A child process is the same binary, started again with child arguments. See [Worker Setup](/perennial/rust/workers/worker-setup/).

## Retry

`Retry::none()` is the default: at most one attempt. A retry policy names the failures that start a new attempt. A policy that names no code is a check problem (`RETRY_POLICY_HAS_NO_CODES`).

```rust
use std::time::Duration;

use perennial::{PROCESS_LOSS_CODES, Retry};

pub struct SyncLedger;

#[perennial::task]
impl Task for SyncLedger {
    const NAME: &'static str = "sync_ledger";
    type Input = ChargeInput;
    type Output = Receipt;
    type Error = ChargeError;

    fn spec() -> TaskSpec<Self> {
        let flaky_network = Retry::exponential(4, Duration::from_secs(2), Duration::from_secs(60))
            .jitter_pct(20)
            .on(ChargeError::CARD_DECLINED)
            .on_built_in(PROCESS_LOSS_CODES);
        TaskSpec::new(Execution::Shared, Duration::from_secs(30)).retry(flaky_network)
    }

    async fn run(attempt: Attempt, input: ChargeInput) -> Result<Receipt, AttemptStop<ChargeError>> {
        ChargeCard::run(attempt, input).await
    }
}

pub fn steady_policy() -> Retry<ChargeError> {
    Retry::fixed(3, Duration::from_secs(5)).on(ChargeError::CARD_DECLINED)
}
```

- `Retry::exponential(max_attempts, base, max_delay)` and `Retry::fixed(max_attempts, delay)`: `max_attempts` counts every attempt (2 to 32,767). The delay before attempt n is `min(base * 2^(n-2), max_delay)`, moved by up to `jitter_pct` percent (0 to 100). The delay never exceeds `max_delay`, with its jitter too. A delay and a max delay are at least 1 s.
- `Retry::none()`: no retry. `.jitter_pct(pct)` adds symmetric jitter.
- `.on(Error::CODE)` lists a declared error of this task. `.on_built_in(codes)` lists built-in codes. Each call adds to the list. `on` takes only a code of the task's own error type, so a foreign code does not compile. `PROCESS_LOSS_CODES` are the codes of a lost process that the attempt did not cause. `TIMEOUT_CODES` are the two codes of an attempt over its timeout, `TaskTimeout` and `TaskStuck`: a body that does not stop ends with the second one, so write `.on_built_in(TIMEOUT_CODES)` to retry after every timeout.
- A policy that retries `AttemptCrashedItsChildProcess` or `AttemptPassedChildMemoryLimit` must also name `PROCESS_LOSS_CODES` (`CERTAIN_CRASH_RETRY_WITHOUT_LOSS_CODES`).
- `StoredInputUnreadable`, `TaskRunRecordUnreadable`, `TaskRunBeginRefused`, `ResultTooLarge`, `StepInputRefused`, `RunLimitFull`, `ChildDepthLimitReached` and `SignalWaitTimedOut` are refused in a policy (`RETRY_CODE_NOT_DECLARED_BY_TASK`).
- A shared child process can die with several tasks in it. A task that was lost with its shared child (`ATTEMPT_LOST_WITH_SHARED_CHILD_PROCESS`) runs again only when its retry policy lists that code. Otherwise the run ends failed. After a crash, the next attempt of the lost run, and the next wake-up of a workflow run, run in an isolated child. Each task that had a run in the crashed child is also tested: its next attempts run alone. A task that crashes there, blocks the runtime or does not stop runs alone until 100 attempts in a row end with no crash, or until `app.tasks().share_again`. `Cluster::new().suspected_tasks(SuspectedTasks::KeepShared)` turns the tests off. See [A Task That Crashes Shared Child Processes](/perennial/workers/execution-modes/#a-task-that-crashes-shared-child-processes). A worker with shared groups only starts one isolated child for this work, in the place of one shared seat. See [Where the Next Attempt Runs](/perennial/workers/execution-modes/#where-the-next-attempt-runs).
- `UnhandledFailedOutcome` and `UnhandledMaybeOutcome` are written for Python and TypeScript bodies. A Rust body cannot end that way: the compiler refuses a body that does not look at an outcome.
- `attempt.operation_key()` is the same in every attempt of the run and in every rerun of it. Pass it to an outside system as its idempotency key: the system then does one effect for the run and all its reruns. `attempt.fencing_token()` grows with every attempt; pass it only to a store that refuses a lower token.

### When a Worker Is Lost

By default, a body does not run again when its worker or its child process is lost, for example in a deploy without a drain: the attempt fails, and the run ends as failed. Perennial cannot know whether the body already had its outside effect. [When a Worker Is Lost](/perennial/tasks/retry-policy/#when-a-worker-is-lost) says why, names each code with the time when it comes, and says how to deploy without failed attempts.

To run the body again, name `PROCESS_LOSS_CODES`, and give each outside effect the [operation key](/perennial/concepts/fencing-token/#the-operation-key) of the attempt:

```rust
/// The call to the payment provider. A real one sends `idempotency_key` with the request,
/// and the provider makes one charge for each key.
async fn charge_at_provider(order_id: &str, idempotency_key: &str) -> String {
    format!("charge of {order_id} under the key {idempotency_key}")
}

pub struct ChargeOrder;

#[perennial::task]
impl Task for ChargeOrder {
    const NAME: &'static str = "charge_order";
    type Input = String;
    type Output = String;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        let after_a_loss = Retry::exponential(5, Duration::from_secs(2), Duration::from_secs(60))
            .jitter_pct(20)
            .on_built_in(PROCESS_LOSS_CODES);
        TaskSpec::new(Execution::Shared, Duration::from_secs(30)).retry(after_a_loss)
    }

    async fn run(attempt: Attempt, order_id: String) -> Result<String, AttemptStop<NoError>> {
        Ok(charge_at_provider(&order_id, attempt.operation_key()).await)
    }
}
```

## Queues, priority, retention, run limits

```rust
use std::time::Duration;

use perennial::{Cap, Execution, NoError, Queue, RunLimit, Task, TaskSpec, WhenFull};

pub const BULK: Queue = Queue::new("bulk", 80).cap(Cap::AtMost(20));

pub const PER_ACCOUNT: RunLimit = RunLimit::new("per_account", 2, WhenFull::Wait);

pub struct SyncAccount;

#[perennial::task]
impl Task for SyncAccount {
    const NAME: &'static str = "sync_account";
    type Input = ChargeInput;
    type Output = ();
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(120))
            .queue(BULK)
            .run_limit(PER_ACCOUNT.per_key("account"))
    }

    async fn run(_attempt: Attempt, _input: ChargeInput) -> Result<(), AttemptStop<NoError>> {
        Ok(())
    }
}
```

- `Queue::new(name, priority)`: priority 1 to 100, 1 is the highest. `.cap(Cap::AtMost(n))` bounds the work claimed or running at once on the queue. `Cap::Unlimited` is the default.
- `Retention::days(n)` (1 to 18,250) or `Retention::forever()` sets how long an ended run is kept. `Definitions::default_retention(...)` sets the default.
- A `RunLimit` bounds the open runs under one name. `WhenFull::Wait` queues the run in arrival order, bounded by its start bound. `WhenFull::Refuse`: a send at a full limit gives `NotSent(RunLimitFull)` and writes nothing. A send with a delay, and a send of `tx.now()`, is written also at a full limit: its run takes its place when it arrives, and at a full limit it then ends cancelled with `REFUSED_BY_RUN_LIMIT`. `per_key(field)` limits per key: the value of that top-level field of the input, a text or an integer. `per_creating_run()` limits per creating run: the run whose body makes the call. Runs that no run makes (a call of the app, a fire of a schedule, a rerun) count together, as one creating run. `.place_reuse_delay(..)` keeps a place closed for a time. `PlaceReuseDelay::FromTake(duration)` is a rate: the least time from the start of one run to the start of the next in the same place, so a run longer than the delay is followed at once. `PlaceReuseDelay::FromEnd(duration)` is a gap: the least time from the end of one run to the start of the next, also after a crash or a timeout. Without it, a place is free at the end of its run.
- Change the live bound with `app.limits().set_max_open(name, n, reason)`.

## The attempt

The first argument of a body is the attempt: `perennial::Attempt` for `async fn`, `perennial::blocking::Attempt` for `fn`.

| Member | Meaning |
|---|---|
| `attempt.operation_key()` | The same in every attempt of the run and in every rerun of it. The equality key for outside systems. |
| `attempt.fencing_token()` | Strictly grows per attempt. |
| `attempt.number()`, `attempt.run_id()` | The 1-based attempt number and the run id. |
| `attempt.worker()` | `attempt.worker()` gives the worker id (`AttemptWorker::Worker(id)`), or `AttemptWorker::RanOnTestRuntime` on the test runtime. |
| `attempt.origin()` | What made this run (`Origin::SentByCaller`, `ScheduledFire`, `SentByRun`, `RerunOf`, `EndHookOf`). |
| `attempt.root_origin()` | The origin of the root run of the run tree of this attempt. A rerun starts a new tree, so every attempt in that tree reads `RerunOf` with the direct source of the rerun. |
| `attempt.app()` | The calls that a body may make (`NoWaitApp`). They never wait for another run. A call that writes commits only while the attempt holds its claim: after that it gives `AttemptLostClaim`, and nothing was written. In a worker child, call only `attempt.app()`: a call of the outer client is a defect. |
| `attempt.output().write(chunk).await` | Live output chunks. A chunk is 1 to 65,536 bytes. It gives no outcome. An attempt stores at most the output limit of its task (`TaskSpec::output_limit(OutputLimit::AtMostBytes(bytes))` or `OutputLimit::Unlimited`; 1 GiB when it names none). The limit counts the bytes of each chunk and 112 bytes for its row and index entry. The chunk that would pass it is not stored, and the body goes on. When a worker gives a running attempt back at its drain, the attempt runs again, and its new chunks follow the chunks that are there. |
| `attempt.publish(VALUE, value).await` | Publish a named value that readers see. It gives no outcome. A value that does not encode, a value over the stored value limit and a name that the task does not declare are a defect (a panic) of the body. A write that fails for another cause is recorded, and the attempt goes on. |
| `attempt.read_published(VALUE).await` | Read the latest value that this run published. |
| `attempt.stop_request()` | `StopRequestAnswer::StopRequested(requested)` or `StopRequestAnswer::NoStopRequest`. |
| `attempt.wait_stop_request().await` | Wait until a stop request reaches the attempt, and get its `StopRequested` (`async fn` only). |
| `attempt.spawn(name, future)` | Start a future as work of the attempt (`async fn` only). Gives a `tokio::task::JoinHandle`, or `Err(SpawnRefused)`. |

A body that sees a stop request returns the `StopRequested` that it got: `Err(requested.into())`. A cancel ends the run `Cancelled`. A drain releases the attempt with no failure and no retry.

```rust
use std::time::Duration;

use perennial::{Attempt, AttemptStop, Execution, NoError, OnStopRequest, PublishedValue, StopRequestAnswer, Task, TaskSpec};

pub const PROGRESS: PublishedValue<u32> = PublishedValue::new("progress");

pub struct ImportRows;

#[perennial::task]
impl Task for ImportRows {
    const NAME: &'static str = "import_rows";
    type Input = ChargeInput;
    type Output = i64;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, Duration::from_secs(1_800))
            .on_stop_request(OnStopRequest::LeaveToBody)
            .publish(PROGRESS)
    }

    async fn run(attempt: Attempt, input: ChargeInput) -> Result<i64, AttemptStop<NoError>> {
        for row in 0..input.cents {
            match attempt.stop_request() {
                StopRequestAnswer::NoStopRequest => {}
                StopRequestAnswer::StopRequested(requested) => return Err(requested.into()),
            }
            attempt.publish(PROGRESS, row as u32).await;
            attempt.output().write(format!("row {row}\n").as_bytes()).await;
        }
        Ok(input.cents)
    }
}
```

### The returned value

A value that a body returned belongs to Perennial until the end of the run is stored. Other code must not change it. Rust moves the value out of the body, so this matters only for a value that shares its content, such as an `Arc<Mutex<T>>`: return a copy of the content when other code can still write to it.

### Work that a body starts

An attempt ends after its body returned and the work that it started ended. Start that work with `attempt.spawn(name, future)`:

- After the return of the body, the work has the `cancel_grace` of the task. Work that still runs then is dropped at its next `await`.
- A cancel and a timeout stop the work together with the body. The work reads `attempt.stop_request()` too.
- No later attempt and no successor of the run starts beside the work. Work that does not stop is reported by its name, and the worker replaces the child process.
- The answer is `Err(SpawnRefused)` when the attempt ended (`AttemptEnded`), and when it has 10,000 pieces of work alive (`TooMuchWork`).
- The test runtime follows the same rules, also for the stand-in of a task.

A plain `tokio::spawn` starts work that belongs to no attempt. Perennial does not wait for it and does not stop it.

A task that uses a published value lists it in `.publish(VALUE)` of its spec. Read the latest value with `app.published(&run, PROGRESS)` or wait for a newer one with `app.wait_published(&run, PROGRESS, max_wait)`.

## Checks and the test runtime

`perennial::check(&definitions)` is a pure function. It checks the definitions, retry policies, run-limit keys and the bodies that `#[perennial::workflow]` scanned. It gives `Result<CheckPassed, InvalidConfig>`.

`TestRuntime::run(definitions, TestSettings::new(url), async |rt| { .. }).await` runs the engine in the test process on a real PostgreSQL test database, with a clock that the test moves. `rt.run_until_idle(max_items)` runs every due item; `rt.clock().advance(by)` makes retries and delays due. See [Testing](/perennial/rust/operations/testing/).
