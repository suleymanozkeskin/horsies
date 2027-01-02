# Tasks

A task is a type that implements `Task` (an `async fn` body) or `BlockingTask` (an `fn` body).
It has a name, a typed input, a typed output and a closed enum of declared errors.
Every call that sends, reads or waits gives its outcome as a value. No call panics.
Only a defect of the program panics, with a `PerennialDefect` payload.

All names import from the crate root: `use perennial::{...}`. The blocking forms are in `perennial::blocking`.
Open this page for: task definitions, execution modes, retry, sends, waits, lost replies, reruns, caller transactions.
For graphs and durable functions, open `workflows.md`. For the app, worker and checks, open `configs.md`.

## Define a task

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

- A task is a unit struct with `#[perennial::task]` on `impl Task for ...`. `NAME` is the task name. `Input`, `Output` and `Error` are associated types.
  The attribute is required: an impl without it does not compile (missing `TASK_ATTRIBUTE`). It denies `unused_must_use` on the body `run`.
- A task body is `async fn run(attempt: Attempt, input: Self::Input) -> Result<Self::Output, AttemptStop<Self::Error>>`: one typed input value.
- A task returns `Ok(value)` or `Err(error.into())`. The body does not panic for an expected failure. A body that panics ends the attempt with `UNHANDLED_EXCEPTION`.
  When the client, not the body, ends the attempt, the code names why: `AttemptLostBeforeBodyStart` (no body ran), `AttemptLostAsChildProcessEnded` (the child process ended while the body ran; the body may have run in part), `AttemptLostAfterBodyReturned` (the result was lost after the return), `ResultEncodeRaised` (the encode of the returned value failed, also by a panic in its `Serialize`) and `AttemptLostClientDefect` (a defect of the client). The first two are in `PROCESS_LOSS_CODES`. An attempt retries only when the retry policy lists its code.
- A declared error is an enum with `#[derive(PerennialError, Serialize, Deserialize)]`.
  Each variant has `#[perennial(code = "CODE")]`, and the code is unique in the enum.
  The code uses `A-Z`, `0-9` and `_`, starts with a letter, and has 1 to 64 bytes.
  A code that is a built-in code, `WORKFLOW_STOPPED`, another end code of a run (such as `CANCELLED_BY_RUN`), an outcome kind, or a reason name or code is refused by `check` and `create` (`ERROR_CODE_RESERVED`). The derive also makes one constant per variant. The code names it, not the variant: `#[perennial(code = "PAYMENT_REFUSED")] CardDeclined` gives `PAYMENT_REFUSED`.
  A task with no declared error has `type Error = NoError`.
- `Err(AttemptStop::Failed(error))` and `Err(error.into())` are the same. `AttemptStop` also holds the failed outcome of a call (`CallFailed`) and a stop (`Stopped`).
- A returned value belongs to Perennial until the end of the run is stored. Other code must not change it. This matters for a value that shares its content, such as an `Arc<Mutex<T>>`: return a copy of the content.
- Required: `NAME`, the execution word and the timeout (`TaskSpec::new(execution, timeout)`, 1 s to 49.7 days).
  Defaults: `Queue::DEFAULT`, `Retry::none()` (at most one attempt), retention from `Definitions` (7 days), `cancel_grace` 5 s.
  A length is whole microseconds.
- A task has no end hook. For work that follows each end of a task, see "End hooks" in `workflows.md`.
- A name is unique in the app. Never change the name or the code of a stored declared error: stored runs keep them.
- Wire types: the input, output, payload and reply types need `Serialize + DeserializeOwned + Send + Sync + 'static` (the `Value` bound).
  Values are stored as JSON. A type that does not meet the bound does not compile.
  A value that serde cannot encode is refused at the call with `InvalidCall` and the code `INPUT_REFUSED`.
- `Serialize` and `Deserialize` of a type must be inverse: a value that is written and read gives an equal value. `#[serde(skip)]`, `#[serde(from = "..")]` or an own `Deserialize` can break this. A reader then gets another value, with no error. Perennial cannot see it from the type and does not compare the values.
- Change a stored type with care. Add a field with `#[serde(default)]`: a stored value that lacks a field with no default is refused, and the run ends `STORED_INPUT_UNREADABLE`.
  serde ignores a stored field that the type does not have, so a renamed field with a default loses the old value with no error. To rename or retype a field, declare a new task name or a new workflow version, and keep the old one until its runs have ended.
- Rust does not send record unions to the check. A `#[serde(untagged)]` enum of structs must keep the required fields of its variants disjoint, or add a required literal tag field with a different value for each variant. The core check refuses a union whose members a decoder cannot tell apart (`RECORD_UNION_MEMBERS_OVERLAP`), but only for the clients that send their unions.

List every task in `Definitions` (see `configs.md`). A task that another definition uses and that is not listed is refused at `check` and `create` (`STEP_CALL_NOT_IN_DEFINITIONS`, `NODE_DEFINITION_NOT_IN_DEFINITIONS` or `DEFINITION_REFERENCED_NOT_LISTED`).
A task that is only sent: a send gives `NotSent` with `TASK_NOT_REGISTERED` when no worker registered it.

## Execution modes

`Execution` is one required word. The trait says async or blocking: `Task` has an `async fn` body, `BlockingTask` has an `fn` body.

| `Execution` | Trait | Where it runs |
|---|---|---|
| `Execution::Shared` | `Task` | An async seat of a shared child process. Many runs share one async runtime. |
| `Execution::Shared` | `BlockingTask` | A thread seat of a shared child process. Many runs share one process. |
| `Execution::Isolated` | `Task` or `BlockingTask` | In a child process that runs one attempt at a time. The process stays for the next attempt, and so does its global state. `recycle_after_count(1)` on the isolated group gives each attempt a new process. |

A task needs the group of its execution mode, or isolated children, which also serve the shared modes. A worker with neither is refused (`WORKER_HAS_NO_SEAT_FOR_TASK_MODE`).
See `configs.md`, `Worker and execution modes`.

```rust
use std::time::Duration;

use perennial::{BlockingTask, BlockingTaskSpec, NoError, OnStopRequest};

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

    async fn run(_attempt: Attempt, input: ChargeInput) -> Result<i64, AttemptStop<NoError>> {
        Ok(input.cents)
    }
}
```

- Shared async: do not block the runtime thread. A body that blocks it ends with `TASK_BLOCKED_EVENT_LOOP`, and its neighbours may be lost (`NEIGHBOUR_BLOCKED_LOOP`).
  Put blocking work in a `BlockingTask`.
  A cancel, the timeout and a drain first give a stop request (`attempt.stop_request()`), and the body runs on. When it has not ended `cancel_grace` after a cancel or the timeout, the child process drops its future.
  An `async fn` body waits for a stop request with `attempt.wait_stop_request().await`, which gives its `StopRequested`. With no stop it does not end: put it in a `tokio::select!` beside the work or the sleep (a `Retry-After`). A blocking body sleeps in short parts and reads `attempt.stop_request()` between them. At a drain no grace runs: the worker waits for the body up to `shutdown_wait_limit`.
- Shared thread: a blocking body cannot be cancelled in place. A `BlockingTaskSpec` with `Execution::Shared` takes no `cancel_grace` (`CANCEL_GRACE_ON_BLOCKING_SHARED_TASK`). At its timeout the body runs on and the child process takes no new run: the worker kills the child when only stuck runs remain in it, or `max_drain_time` later at the latest.
- An attempt over its timeout ends with `TASK_TIMEOUT`, or with `TASK_STUCK` when the body does not stop and Perennial kills its child process. On a shared async seat, the timeout counts from the begin of the body: the time that it waits for the runtime does not count.
- A body that returned, and whose result Perennial could not encode and send in time, ends `TASK_STUCK_AFTER_RETURN`. No timeout code retries it: name this code only for a body that can run twice.
- Isolated: the process is the boundary. `cancel_grace` after a cancel it is killed (`OnStopRequest::KillAfterGrace`, the default),
  or it is left to the body (`OnStopRequest::LeaveToBody`): the body checks `attempt.stop_request()` in its loop, or waits with `attempt.wait_stop_request()`. `check` lists a body that never does (`STOP_REQUEST_NOT_READ`, a finding). Its timeout is a stop request too: a body that goes on is killed after `cancel_grace` (5 s with `LeaveToBody`). A shared task takes no `on_stop_request` (`ON_STOP_REQUEST_ON_SHARED_TASK`).
- A shared child that dies with two or more runs in it and no known culprit ends each attempt in it with `AttemptLostWithSharedChildProcess` (a member of `PROCESS_LOSS_CODES`). With one run in it, the attempt ends with `AttemptCrashedItsChildProcess` when the child ran nothing before, and else with `AttemptLostWhenReusedChildProcessDied`. A child that ends at a defect of Perennial before any body began in it ends each run in it `AttemptLostSeatDefect`, and blames none. After a body began, such an end counts as a death of the child, because the body can have caused it. `PROCESS_LOSS_CODES` holds the `AttemptLost...` codes of this rule, and not `AttemptCrashedItsChildProcess`.
  A run whose retry policy lists the code runs again in an isolated child. Each task that had a run in the crashed child is also tested: its next attempts run alone (`SuspectedTasks::TestAlone`, the default). A task that crashes there, blocks the runtime or does not stop runs alone until 100 attempts in a row end with no crash, or until `app.tasks().share_again`. See `monitoring.md`. After a crash, a retry and the next wake-up of a workflow run in an isolated child. A worker with shared groups only starts one isolated child for this work, in the place of one shared seat. An `IsolatedProcesses` group keeps every shared seat for the other runs.
  With the default `Retry::none()` the run ends failed.
- A task body runs in a child process. A child process is the same binary, started again with child arguments. See `configs.md`, `Worker and execution modes`.

## Retry

`Retry::none()` is the default: at most one attempt. A retry policy names the failures that start a new attempt.
A policy that names no code is a check problem (`RETRY_POLICY_HAS_NO_CODES`).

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

- `max_attempts` counts every attempt (2 to 32,767). The delay before attempt `n` is `min(base * 2^(n-2), max_delay)`, moved by up to `jitter_pct` percent (0 to 100). The delay never exceeds `max_delay`, with its jitter too.
  A `delay` and a `max_delay` are at least 1 s.
- `on(Error::CODE)` lists a declared error of this task. `on_built_in(codes)` lists built-in codes. Each call adds to the list.
  A policy cannot list `StoredInputUnreadable`, `TaskRunRecordUnreadable`, `TaskRunBeginRefused`, `ResultTooLarge`, `StepInputRefused`, `RunLimitFull`, `ChildDepthLimitReached` or `SignalWaitTimedOut`: `create` refuses it.
  `on` takes only a code of the task's own error type, so a foreign code does not compile.
  `PROCESS_LOSS_CODES` are the codes of a lost process that the attempt did not cause.
  `TIMEOUT_CODES` are `TaskTimeout` and `TaskStuck`: a body that does not stop after its timeout ends with the second one, so write `on_built_in(TIMEOUT_CODES)` to retry after every timeout.
- `FailedOutcomeReturned` retries only when listed. `create` refuses a policy that names `UnhandledMaybeOutcome` (`RETRY_ON_UNHANDLED_MAYBE_OUTCOME`).
  `UnhandledFailedOutcome` and `UnhandledMaybeOutcome` are written for Python and TypeScript bodies. A Rust body cannot end that way: the compiler refuses a body that does not look at an outcome (`#[perennial::task]` denies `unused_must_use` on the task body `run`, and `#[perennial::workflow]` denies it on the `run` and `build` bodies it owns).
- A policy that retries `AttemptCrashedItsChildProcess` or `AttemptPassedChildMemoryLimit` must also name `PROCESS_LOSS_CODES` (`CERTAIN_CRASH_RETRY_WITHOUT_LOSS_CODES`).
- `AttemptLostNotHeldByWorker` is not in `PROCESS_LOSS_CODES`: the body has normally run to its end, and a failover of the database lost only the record of it. Name the code with `.on_built_in(..)` only when a second run of finished work is right.
- `attempt.operation_key()` is the same in every attempt of the run and in every rerun of it. Pass it to an outside system as its idempotency key: the system then does one effect for the run and all its reruns.
- `attempt.fencing_token()` grows with every attempt. Pass it only to a store that refuses a lower token. After a database failover that lost the begin of an attempt (asynchronous replication), two runs of the body can have one token: the operation key still names one operation.

### When a Worker Is Lost

- **By default a body does not run again when its process is lost.** With `Retry::none()`, the run ends as failed. Perennial cannot know whether the body already had its outside effect, so it repeats nothing by itself.
- This holds for a worker that dies or is killed (a crash, a lost machine, a deploy without a drain), a body that still runs at the end of the drain, a lost child process, and a database outage that stops the worker.
- To run again, name `PROCESS_LOSS_CODES` in the policy, and pass `attempt.operation_key()` to each outside system as its idempotency key. Without such a key the effect can happen twice: ask the user before you add the codes.
- A deploy without a drain fails the running attempts, unless their policy names the codes. Stop a worker with `SIGTERM` or `app.ops().drain_worker(&worker_id, reason)`: it waits for its running bodies up to `shutdown_wait_limit` (25 s). systemd with `KillMode=control-group` (the default) and Heroku send `SIGTERM` to each process of the worker: the child processes go on, and the worker drains them. A process that a body started itself ends at once, unless it handles the signal. Give the supervisor a longer stop time than `shutdown_wait_limit`: 30 s with the default. See `configs.md`.
- Each code, and when it comes: https://suleymanozkeskin.github.io/perennial/tasks/retry-policy/#when-a-worker-is-lost .

## Queues, priority, retention, run limits

```rust
use std::time::Duration;

use perennial::{Cap, RunLimit, WhenFull};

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
- A `RunLimit` bounds the open runs under one name. `WhenFull::Wait` queues the run in arrival order. The start bound of a task run, or the deadline of a workflow run, bounds this wait.
  `WhenFull::Refuse`: a send at a full limit gives `NotSent(RunLimitFull)` and writes nothing. A send with a delay, and a send of `tx.now()`, is written also at a full limit: its run takes its place when it arrives, and at a full limit it then ends cancelled with `REFUSED_BY_RUN_LIMIT`.
  `per_key(field)` limits per key: the value of that top-level field of the input, a text or an integer. `per_creating_run()` limits per creating run (the run whose body makes the call). Runs that no run makes (a call of the app, a fire of a schedule, a rerun) count together, as one creating run.
  `.place_reuse_delay(..)` keeps a place closed for a time. `PlaceReuseDelay::FromTake(d)` is a rate, from the start of one run to the start of the next: a run longer than the delay is followed at once. `PlaceReuseDelay::FromEnd(d)` is a gap, from the end of one run to the start of the next, also after a crash or a timeout. Do not sleep in the body for a gap.
- Change the live bound with `app.limits().set_max_open(name, n, reason)`. See `monitoring.md`.

## The attempt

The first argument of a body is the attempt: `perennial::Attempt` for `async fn`, `perennial::blocking::Attempt` for `fn`.

| Member | Meaning |
|---|---|
| `attempt.operation_key()` | The same in every attempt of the run and in every rerun of it. The equality key for outside systems. |
| `attempt.fencing_token()` | Strictly grows per attempt. |
| `attempt.number()`, `attempt.run_id()` | The 1-based attempt number, the run id. |
| `attempt.worker()` | `attempt.worker()` gives the worker id (`AttemptWorker::Worker(id)`), or `AttemptWorker::RanOnTestRuntime` on the test runtime. |
| `attempt.origin()` | What made this run (`Origin::SentByCaller`, `ScheduledFire`, `SentByRun`, `RerunOf`, `EndHookOf`). |
| `attempt.root_origin()` | The origin of the root run of the run tree of this attempt. A rerun starts a new tree: every attempt in it reads `RerunOf` with the direct source of the rerun. |
| `attempt.app()` | The calls that a body may make (`NoWaitApp`). They never wait for another run. A call that writes commits only while the attempt holds its claim: after that it gives `AttemptLostClaim`, and nothing was written. In a worker child, call only `attempt.app()`: a call of the outer client is a defect. |
| `attempt.output().write(chunk).await` | Live output chunks. A chunk is 1 to 65,536 bytes. Another size is a defect. It gives no outcome. One attempt stores at most 1 GiB of live output by default. The output is cut there, and the body goes on. `.output_limit(..)` in the spec sets another limit: `OutputLimit::AtMostBytes(bytes)` or `OutputLimit::Unlimited`. The limit counts the bytes of each chunk and 112 bytes more for each chunk. |
| `attempt.publish(VALUE, value).await` | Publish a named value that readers see (see below). It gives no outcome. A value that does not encode, a value over the stored value limit and a name that the task does not declare are a defect (a panic) of the body. A write that fails for another cause is recorded, and the attempt goes on. |
| `attempt.read_published(VALUE).await` | Read the latest value that this run published. |
| `attempt.stop_request()` | `StopRequestAnswer::StopRequested(requested)` or `StopRequestAnswer::NoStopRequest`. |
| `attempt.wait_stop_request().await` | Waits for a stop request and gives its `StopRequested` (`async fn` only). |
| `attempt.spawn(name, future)` | Start a future as work of the attempt (`async fn` only). After the return of the body the work has the `cancel_grace` of the task (5 s by default), and then it is dropped at its next `await`: await its handle in the body when the work must finish. A cancel and a timeout stop it with the body. It gives `Err(SpawnRefused)` when the attempt has ended or has 10,000 pieces of work. Do not use `tokio::spawn` for work of the attempt. |

A body that sees a stop request returns the `StopRequested` that it got: `Err(requested.into())`. A cancel ends the run `Cancelled`.
A drain (`WorkerDraining`) releases the attempt with no failure and no retry.

```rust
use std::time::Duration;

use perennial::{PublishedValue, StopRequestAnswer};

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

A task that uses a published value lists it in `.publish(VALUE)` of its spec.
Read the latest value with `app.published(&run, PROGRESS)` or wait for a newer one with `app.wait_published(&run, PROGRESS, max_wait)`: `PublishedWaitAnswer::Seen(seen)`, `NoNewValueYet { state }` (the run is open: wait again) or `NoMoreValues { end }` (the run ended: stop).

## Send a task

`app.send(call)` writes a run. A call is made by the task type: `ChargeCard::call(input)`.
`send` gives one of three facts: it happened, it did not happen, or it may have happened.

```rust
use perennial::{Client, Reason, SendOutcome};

pub async fn send_charge(app: &Client) -> String {
    let call = ChargeCard::call(ChargeInput { account: "a-1".to_owned(), cents: 500 });
    match app.send(call).await {
        SendOutcome::Sent(sent) => sent.run.id().to_string(),
        SendOutcome::NotSent(reason) => format!("not sent: {} (retry: {})", reason.code(), reason.retry()),
        SendOutcome::MaybeSent(maybe) => format!("lost reply, repair with app.repeat: {}", maybe.reason),
    }
}
```

- `SendOutcome::Sent(sent)`: the run is committed. `sent.run` is a typed `TaskRunRef`.
- `SendOutcome::NotSent(reason)`: nothing was written, and nothing will be. `reason.code()` names the cause. `reason.retry()` says what must change before a second try works.
- `SendOutcome::MaybeSent(maybe)`: the reply was lost and the write may have committed. Never call `send` again. See `Lost replies`.
- Options are builder calls on the call: `.delay(duration_or_instant)`, `.start_by(StartBy::FirstAttempt(..))` or `StartBy::EveryAttempt(..)`, `.priority(n)`, `.retention(..)`, `.queue(..)`. `.retention(..)` must be one that a registered definition uses. Another one gives `NotSent` with the deploy error `RETENTION_CLASS_NOT_REGISTERED`.
- A call of the client repeats a lost write and retries a passing fault inside the call, within `give_up_after` (5 s by default), always with the same run id.
  Only after that does it give `MaybeSent`, or `NotSent` for the passing fault. A call of `attempt.app()` is one try: it gives the `NotSent` or the `MaybeSent` at once. Repair its `MaybeSent` with `attempt.app().repeat(maybe)`.
- `?` does not compile on a write outcome. This is on purpose: `?` would turn a lost reply into a failure.

### Keyed send: one run per key

```rust
use std::time::Duration;

use perennial::{KeyedSendOutcome, Once};

pub async fn send_charge_once(app: &Client, order_id: &str) -> String {
    let key = Once::keep(format!("charge-{order_id}"), Duration::from_secs(24 * 3_600));
    let call = ChargeCard::call(ChargeInput { account: order_id.to_owned(), cents: 500 });
    match app.send_keyed(call, key).await {
        KeyedSendOutcome::Sent(sent) => format!("sent: {}", sent.run.id()),
        KeyedSendOutcome::AlreadySent(already) => format!("an earlier, equal send made it: {}", already.run.id()),
        KeyedSendOutcome::KeyConflict(conflict) => format!("key names another request: {}", conflict.run.id()),
        KeyedSendOutcome::NotSent(reason) => format!("not sent: {}", reason.code()),
        KeyedSendOutcome::MaybeKeyedSent(maybe) => {
            format!("call the same send_keyed again: a key makes it safe ({})", maybe.reason)
        }
    }
}
```

- While the run is open, and for `keep` after it ends, the same request gives the existing run: `AlreadySent`.
  Another request with the same key gives `KeyConflict`. `Once::forever(key)` keeps the key with no end.
- The window of `keep` starts at each end of the run, also when the run failed, was cancelled or passed its deadline. Inside it no new run starts: the same request gives the ended run (`AlreadySent`), and another request gives `KeyConflict`. `AlreadySent` does not say that the run has ended: read it with `app.run_for_key(..)`.
- Choose the key by what it names:
  - One request, for example an idempotency header or the id of an event. Set `keep` to the time in which a repeat can come. The repeat gets the run of the first call, also a failed one.
  - A thing that your code may try again after a failure, for example an invitation. Put a round into the key: `Once::keep(format!("invite-{id}-{round}"), length)`. Store `round` with the thing, and raise it for each new try. A repeat in one round gives the run of that round.
  - "One open run at a time": `Once::keep(key, Duration::ZERO)`. Each end of the run frees the key, also a completed one.
- `app.rerun(&run, reason)` makes a new run of a failed one, also inside the window. The key still names the first run.
- A key belongs to one definition name. A request is the input and the options (delay, start bound or deadline, priority, retention, queue): another option under the key is another request. Give a delay or a start bound as a `Duration`, not as an instant that the code computes again. Use ordered collections (`Vec`, `BTreeMap`, `BTreeSet`) in the input: a `HashMap` or a `HashSet` has another order in each process, and that is another input.
- A repeat that the library makes inside one call, after a lost reply, is the same call with the same run id: it answers
  `Sent`.
- A lost reply of a keyed send gives `MaybeKeyedSent`. Make the same call again, or call `app.repeat(maybe)`: the answer can also be `AlreadySent` or `KeyConflict`.
- `app.run_for_key(ChargeCard::definition(), "key-text")` reads the run that a key names (`RunForKeyAnswer::Found(KeyedRun::Open(..) | KeyedRun::Ended(..))` or `NoRunForKey`).

### Batches

```rust
use perennial::BatchSendOutcome;

pub async fn send_charge_batch(app: &Client, accounts: Vec<String>) -> String {
    let calls: Vec<_> = accounts
        .into_iter()
        .map(|account| ChargeCard::call(ChargeInput { account, cents: 100 }))
        .collect();
    match app.send_batch(calls).await {
        BatchSendOutcome::BatchSent(batch) => format!("{} runs sent", batch.answers.len()),
        BatchSendOutcome::NotSent(reason) => format!("nothing sent: {}", reason.code()),
        BatchSendOutcome::MaybeBatchSent(maybe) => format!("batch not confirmed: {}", maybe.reason),
    }
}
```

`app.send_batch(calls)` writes 1 to 1,000 runs of one task in one transaction. `send_batch_keyed` takes `Vec<(TaskCall, Once)>`.
The outcome is `BatchSent` with one `Sent` per item, in input order (`send_batch_keyed`: `KeyedBatchSent`, one `Sent` or `AlreadySent` per item; `item.run()` gives the run of either), or one `NotSent` for the whole batch: a batch commits every item or none.
A batch can lose its reply too: `MaybeBatchSent`, repaired only with `app.repeat(maybe)`; with keys `MaybeKeyedBatchSent`, repaired by the same call again or by `app.repeat(maybe)`.
These reasons name the item (`item`, from 0) that stopped the batch: `BatchItemRefused` (`cause`), `BatchItemKeyConflict` (`existing`: the run that the key names) and `BatchItemRunLimitFull` (`limit`).

## Wait and read

```rust
use std::time::Duration;

use perennial::{TaskRunRef, WaitAnswer, WaitError, sets::TaskRunEndReason};

pub async fn wait_for_charge(app: &Client, run: &TaskRunRef<ChargeInput, Receipt, ChargeError>) -> String {
    match app.wait(run, Duration::from_secs(10)).await {
        Ok(WaitAnswer::Completed(receipt)) => receipt.receipt_id,
        Ok(WaitAnswer::StillOpen(open)) => format!("still open: {}", open.state),
        Err(WaitError::Failed(ChargeError::CardDeclined { decline_code })) => format!("declined {decline_code}"),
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

- A declared error of the task comes back as itself in `WaitError::Failed`, not wrapped. The compiler checks the match.
- `wait` reads the end of the run. `Duration::ZERO` reads the current answer once.
- A `max_wait` can be the time left until a deadline (`deadline.saturating_duration_since(Instant::now())`): the client rounds a part below one microsecond up. A length that Perennial stores (a timeout, a delay, a key window) is a whole number of microseconds, else the call is refused with `DURATION_NOT_WHOLE_MICROSECONDS`.
- `WaitAnswer::StillOpen` means `max_wait` passed. It is not a failure.
- `?` passes a failure on: `WaitError` implements `std::error::Error`.
- Do not wait inside a task body. `attempt.app()` has no waits.
- Reads: `app.state(&run)`, `app.input(&run)`, `app.attempts(&run)`. `app.history(&run, page)` takes a workflow run only: a task run has no history call, read its attempts. A read gives `Result<value, reason>`. See `monitoring.md`.
- A stored id: `text.parse::<TaskRunId>()` reads it, and `ChargeCard::ref_of(id)` makes the typed ref for `app.wait` and the reads. `TaskRunRef::of_id(id)` is for a tool that has no definition: it leaves the values encoded.

## Lost replies

A reply can be lost after the commit. The outcome is then `MaybeSent`, `MaybeStarted`, `MaybeSignaled` or `MaybeRerun`, and with a key `MaybeKeyedSent`, `MaybeKeyedStarted`, `MaybeKeyedSignaled` or `MaybeKeyedRerun` (a command gives `MaybeApplied`).
`maybe.reason.retry()` says the repair. `maybe.reason.why()` says why the outcome is unknown: `ReplyLost`, `WorkEndedWithNoAnswer` (the log of the process has the cause), or a repeat that was refused.

| `reason.retry()` | Repair |
|---|---|
| `RetryCondition::SameCallAgain` | The call had a key (or a signal dedup key). Call it again, or call `app.repeat(maybe)`. A `signal_or_start` whose signal has a dedup key takes only the same call again: `app.repeat` does not take its maybe (it does not compile). |
| `RetryCondition::OnlyAsRepeat` | The call had no key. Call `app.repeat(maybe)`. Never call `send` again: it writes a second run. |
| `RetryCondition::SameCallReadsTheState` | A command, a schedule write or a schedule fire. Make the same call again: its answer says which state it found. `app.repeat` does not take it (it does not compile). |
| `RetryCondition::ReconcileByIds` | `app.repeat`, `app.held_answer`, and a repeated command whose record retention removed give it (`OutcomeUnknowable`): retention removed the record of the first call, so no call can tell whether it committed. Read the runs that its `run_ids` names (empty for a command that names no run; read the state of its target). |

```rust
use perennial::{Client, SendOutcome};

pub async fn send_and_repair(app: &Client, input: ChargeInput) -> String {
    match app.send(ChargeCard::call(input)).await {
        SendOutcome::Sent(sent) => sent.run.id().to_string(),
        SendOutcome::NotSent(reason) => format!("not sent: {}", reason.code()),
        SendOutcome::MaybeSent(maybe) => match app.repeat(maybe).await {
            SendOutcome::Sent(sent) => sent.run.id().to_string(),
            other => format!("repair did not commit: {other:?}"),
        },
    }
}

pub async fn repair_stored(app: &Client, stored: &str) -> Result<String, String> {
    let maybe = ChargeCard::parse_lost_send(stored).map_err(|reason| reason.to_string())?;
    match app.repeat(maybe).await {
        SendOutcome::Sent(sent) => Ok(sent.run.id().to_string()),
        other => Err(format!("repair did not commit: {other:?}")),
    }
}
```

`app.repeat(maybe)` gives the outcome enum of the call with two other type parameters: the reasons of the repeat, and the reason of its maybe.
So `answered => answered` beside `app.repeat(maybe).await` in one `match` does not compile. Give both outcomes to one generic function:

```rust
use perennial::{KeyedSendOutcome, Once, Reason, RunRef};

/// The run id of a keyed send or of its repeat. `N` and `M` are the reasons, which differ between the two.
fn run_id_of<R: RunRef, N: Reason, M: Reason>(outcome: KeyedSendOutcome<R, N, M>) -> Result<String, String> {
    match outcome {
        KeyedSendOutcome::Sent(sent) => Ok(sent.run.id().to_string()),
        KeyedSendOutcome::AlreadySent(already) => Ok(already.run.id().to_string()),
        KeyedSendOutcome::KeyConflict(conflict) => Err(format!("key names another request: {}", conflict.run.id())),
        KeyedSendOutcome::NotSent(reason) => Err(format!("not sent: {}", reason.code())),
        KeyedSendOutcome::MaybeKeyedSent(maybe) => Err(format!("still unknown: {}", maybe.reason.code())),
    }
}

pub async fn send_once_and_repair(app: &Client, input: ChargeInput, key: Once) -> Result<String, String> {
    match app.send_keyed(ChargeCard::call(input), key).await {
        KeyedSendOutcome::MaybeKeyedSent(maybe) => run_id_of(app.repeat(maybe).await),
        answered => run_id_of(answered),
    }
}
```

- While the database does not answer, `app.repeat` gives a `Maybe...` again: the first call may still have written the run. `app.repeat` does not take this second maybe (it does not compile). Keep a clone of the first maybe, or its `to_text()`, and repeat that again later.
- `maybe.to_text()` stores the maybe. It holds the request input: store it as private data. `ChargeCard::parse_lost_send(text)` reads it back, typed for `app.repeat`. `ChargeCard::parse_lost_keyed_send(text)` reads back the text of a keyed send. Each refuses the text of the other with `TextOfAnotherKind`.
- A write outcome is `#[must_use]`. A body may return the reason of a `NotSent` or the maybe of a keyed call with `Err(value.into())`: the attempt then fails with `FailedOutcomeReturned`, and the retry policy decides.
  The `Maybe` of an unkeyed call has no conversion into `AttemptStop`: it does not compile.
- There is no run-time check for a dropped outcome. The compiler checks it: `#[perennial::task]` denies `unused_must_use` on the task body. Set `unused_must_use = "deny"` and `unused_variables = "deny"` in `[lints.rust]`.
  `let _ = outcome;` is the one deliberate discard. Do not discard a `Maybe`.

## Cancel, rerun, commands

```rust
use std::time::Duration;

use perennial::{CancelScope, CommandOutcome, RerunOutcome, WaitAnswer, WaitError};

pub async fn cancel_then_rerun(app: &Client, run: &TaskRunRef<ChargeInput, Receipt, ChargeError>) -> String {
    match app.cancel(run, CancelScope::StopIfRunning, "customer cancelled").await {
        CommandOutcome::Applied { .. } | CommandOutcome::AlreadyInTargetState => {}
        CommandOutcome::NotApplied(reason) => return format!("not cancelled: {}", reason.code()),
        CommandOutcome::MaybeApplied(maybe) => return format!("cancel not confirmed: {}", maybe.reason),
    }
    match app.wait(run, Duration::from_secs(30)).await {
        Ok(WaitAnswer::StillOpen(open)) => return format!("not rerun, the run is still open: {}", open.state),
        Err(WaitError::NotRead(reason)) => return format!("not rerun, the end was not read: {}", reason.code()),
        Ok(WaitAnswer::Completed(_)) | Err(WaitError::Failed(_) | WaitError::NotCompleted(_)) => {}
    }
    match app.rerun(run, "operator retry").await {
        RerunOutcome::Rerun(rerun) => rerun.run.id().to_string(),
        RerunOutcome::NotRerun(reason) => format!("not rerun: {}", reason.code()),
        RerunOutcome::MaybeRerun(maybe) => format!("rerun not confirmed: {}", maybe.reason),
    }
}
```

- `CancelScope::StopIfRunning` stops a running attempt (it gets a stop request). `CancelScope::OnlyIfNotRunning` cancels only a waiting run.
- `Applied` for a running task says that the stop was requested, not that the run has ended. Wait for the end with `app.wait` before `app.rerun`: a rerun of a run that has not ended gives `NotRerun` with `RERUN_REFUSED_SOURCE_NOT_ENDED`.
- A command gives `CommandOutcome::Applied { applied_at }`, `AlreadyInTargetState`, `NotApplied(reason)` or `MaybeApplied(maybe)`. A command sets a state: after `MaybeApplied`, make the same command again. Its answer shows whether the first call was applied. `app.repeat` does not take `MaybeApplied`.
- `app.rerun(&run, reason)` makes a new run from a failed, cancelled or deadline-passed run. The new run has `Origin::RerunOf`.
  `rerun_keyed(&run, key, reason)` takes a `Once`. A rerun of a task run has the queue, the priority of that queue, the attempts and the run limit that the task has now. A rerun of a workflow run keeps the version and the run limit of its source.
- A cancel of a run of a workflow step is refused (`TASK_RUN_IS_STEP_OF_WORKFLOW_RUN`): cancel the workflow run.
- A cancel that finds no run gives the reason of the absence, as a read does. `RUN_NOT_FOUND_MAY_STILL_COMMIT`: an open transaction can still commit the run, so cancel again later. `RUN_NOT_FOUND`: the run never exists. `RUN_DROPPED_BY_RETENTION` and `RUN_DROPPED_OUTSIDE_RETENTION`: the run is gone.

## Caller transactions

`app.transaction(&mut connection)` wraps a driver connection that holds an open transaction on the Perennial database.
A new run with no key is written in that transaction; every other call is held. The object of a call says when the call takes effect:

| Are your tables in the Perennial database? | Which call do you make? | Use | What it guarantees |
|------|------|------|------|
| Yes | `send`, `start`, `send_batch`, `start_batch` or `rerun`, with no key | `tx.now()` | The run exists if and only if your transaction commits. |
| Yes | A call with a key, or a signal | `tx.after_commit()` | Perennial applies the call after your commit. The apply can refuse it: read its answer. |
| No, in a separate app database | Any call | `tx.after_commit()`, through the outbox table of that database | The same as in the row above, while the app database keeps each commit that a worker has read: use synchronous replication on it, and promote its synchronous standby. `check --live` does not read its replication settings. |

- `tx.now()` writes the call in that transaction: `send`, `start`, `send_batch`, `start_batch`, `rerun`. The run exists if and only if the caller commits.
- `tx.after_commit()` holds the call: `send_keyed`, `send_batch_keyed`, `start_keyed`, `start_batch_keyed`, `signal`, `signal_or_start`, `rerun_keyed`. Perennial applies it after the commit, and the apply can refuse it.

The transaction has no call of its own.
Perennial never commits or rolls back for the caller.

The adapters are Cargo features: `tokio-postgres` (for `tokio_postgres::Transaction`) and `sqlx` (for `sqlx::Transaction`).
Any type that implements `CallerConnection` works. The trait has two methods, each with a `Send` future: `execute(&mut self, statement: &str, params: &[&str]) -> Result<u64, CallerStatementError>` gives the rows affected, and `query(..)` with the same arguments gives `Result<Vec<Vec<Option<String>>>, CallerStatementError>`, the columns of each row as text (`None` for NULL). Perennial does not check that such a connection has an open transaction: begin it first. Its `CallerStatementError { cause, message }` names a `DriverFailureCause`: `RefusedByDatabase { sqlstate: SqlState::parse("23505")? }`, `ConnectionLost`, or `DriverFailed` (no answer of the database). Give `ConnectionLost` for a lost connection: with `DriverFailed` for each statement, the call cannot prove that the transaction rolls back, and it panics with `PerennialDefect`.

```rust
use perennial::{Client, Reason};

pub async fn send_with_the_order(app: &Client, database_url: &str, order_id: &str) -> Result<String, Box<dyn std::error::Error>> {
    let (mut pg_client, connection) = tokio_postgres::connect(database_url, tokio_postgres::NoTls).await?;
    let connection_task = tokio::spawn(async move {
        let _ = connection.await;
    });
    let mut pg_tx = pg_client.transaction().await?;
    let sent = {
        let mut tx = app.transaction(&mut pg_tx);
        let call = ChargeCard::call(ChargeInput { account: order_id.to_owned(), cents: 500 });
        let sent = tx.now().send(call).await;
        sent
    };
    let answer: Result<String, Box<dyn std::error::Error>> = match sent {
        Ok(on_commit) => {
            pg_tx.commit().await?;
            Ok(format!("exists after the commit: {}", on_commit.run.id()))
        }
        Err(reason) => {
            pg_tx.rollback().await?;
            Err(format!("send refused: {}", reason.code()).into())
        }
    };
    connection_task.abort();
    answer
}
```

- A caller-transaction call gives `Result<..., reason>`. It gives no `Maybe`: the caller's commit decides.
  `tx.now().send` gives `Ok(SentOnCommit { run })`, or `Err(TxSendReason::CallerTransactionFailed(..))`. `TxSendReason` is in `perennial::sets`, with the other exact sets of the calls.
- `tx.now().start` gives `Ok(StartedOnCommit { run })`, and `tx.now().start_batch` gives `Ok(BatchStartedOnCommit { runs })`. Nothing of a workflow runs at the start: a worker builds the graph, or runs the function for the first time, after the commit. A start in the transaction does not read a run limit: at a full limit that refuses, its run ends `REFUSED_BY_RUN_LIMIT` after the commit.
- A failed call leaves the caller transaction able only to roll back, also an `InvalidCall`. To go on, set a savepoint before the call and roll back to it. Run the whole transaction again (`AFTER_CALLER_TRANSACTION_RESTART`).
  A failed statement gives `CallerTransactionFailed` with its cause. Two causes have no more exact code: `SQLSTATE_NOT_CLASSIFIED` (`detail` has the SQLSTATE and the text of the server) and `CALLER_DRIVER_FAILED` (`DriverFailureCause::DriverFailed`: no answer of the database; `detail` has the text of the driver).
- A call of `tx.after_commit()` gives its held value with a `call`: `SendHeld { run, call }` for a keyed send, `StartHeld` for a keyed start, `SendBatchHeld { runs, call }` for a keyed batch. Read its answer with `app.held_answer(&held.call)`: `HeldAnswer::Resolved(outcome)` with the outcome enum of the call, `CallNotCommittedYet`, `CallNotYetApplied` or `CallNotCommitted` (the transaction rolled back: the call never applies). A refusal at the apply also writes a `FeedEvent::HeldCallRefused` to the feed and to `on_notice`. Its `call_id` equals `held.call.id()`. The answer comes after your commit, so a request that has answered its user does not see it. `AlreadySent` and `AlreadyStarted` are no refusals: they write no event, also when the run of the key has failed. Only `app.held_answer` gives them, for `repeat_records` after the apply (1 day by default). For a call that must start again after a failed run, choose the key as "Keyed send" says.
  `held.call.to_string()` is the text to store, and `text.parse::<AnyHeldCall>()` reads it back.
- `app.transaction_in(&mut connection, "name")` wraps a connection to a separate app database declared with `AppDatabase`.
  Install the outbox once for each app database: `app.ops().install_outbox("name").await` (idempotent). It gives an `OutboxInstallOutcome`: `OutboxInstalled`, `OutboxAlreadyCurrent` or `OutboxNotInstalled(reason)`. Without it each call is refused `DATABASE_SCHEMA_OBJECT_MISSING`.
  It has only `tx.after_commit()`, with every call. Each call writes one outbox row, and a worker relays it. See `configs.md`.

## The blocking client

`perennial::blocking::Client` is the same surface with no `async`: `blocking::Client::create(definitions, config)`, then `client.send(call)`, `client.wait(&run, max_wait)`, `client.close()`.
Use it in sync code (a CLI, a script). Do not call it on a thread that an async runtime drives: that is a defect (a panic with `PerennialDefect`).
A blocking body (`BlockingTask`) gets `blocking::Attempt`.

```rust
use perennial::{Config, Database, Definitions, SendOutcome};

pub fn send_from_sync_code(database_url: &str) -> Result<String, String> {
    let definitions = Definitions::new().task::<ChargeCard>();
    let client = perennial::blocking::Client::create(definitions, Config::new(Database::new(database_url)))
        .map_err(|invalid| invalid.to_string())?;
    let outcome = client.send(ChargeCard::call(ChargeInput { account: "a-1".to_owned(), cents: 500 }));
    client.close();
    match outcome {
        SendOutcome::Sent(sent) => Ok(sent.run.id().to_string()),
        SendOutcome::NotSent(reason) => Err(format!("not sent: {}", reason.code())),
        SendOutcome::MaybeSent(maybe) => Err(format!("not confirmed: {}", maybe.reason)),
    }
}
```

## Test a task

`TestRuntime::run` runs the tasks in the test process, on a real PostgreSQL test database, with a clock that the test moves.
`rt.run_until_idle(max_items)` runs every due item. `rt.clock().advance(by)` makes retries and delays due.
The full surface is in `configs.md`, `Test runtime`.
A test function that holds a runtime is an `async fn` (use `#[tokio::test]` in a test file).

```rust
use std::time::Duration;

use perennial::{Definitions, SendOutcome, TestRuntime, TestSettings, WaitAnswer};

pub struct FlakyTotal;

#[perennial::task]
impl Task for FlakyTotal {
    const NAME: &'static str = "flaky_total";
    type Input = ChargeInput;
    type Output = i64;
    type Error = ChargeError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30))
            .retry(Retry::fixed(3, Duration::from_secs(5)).on(ChargeError::CARD_DECLINED))
    }

    async fn run(attempt: Attempt, input: ChargeInput) -> Result<i64, AttemptStop<ChargeError>> {
        if attempt.number() < 3 {
            let declined = ChargeError::CardDeclined { decline_code: format!("ATTEMPT_{}", attempt.number()) };
            return Err(declined.into());
        }
        Ok(input.cents)
    }
}

pub async fn run_retry_example(database_url: &str) -> Result<(), Box<dyn std::error::Error>> {
    let definitions = Definitions::new().task::<FlakyTotal>();
    TestRuntime::run(definitions, TestSettings::new(database_url), async |rt| -> Result<(), Box<dyn std::error::Error>> {
        let call = FlakyTotal::call(ChargeInput { account: "a-1".to_owned(), cents: 700 });
        let run = match rt.app().send(call).await {
            SendOutcome::Sent(sent) => sent.run,
            other => return Err(format!("expected Sent, got {other:?}").into()),
        };
        rt.run_until_idle(100).await?;
        let first = rt.app().wait(&run, Duration::ZERO).await?;
        assert!(matches!(first, WaitAnswer::StillOpen(_)));
        for _ in 0..2 {
            // attempts 2 and 3 wait for their retry delay
            rt.clock().advance(Duration::from_secs(5)).await?;
            rt.run_until_idle(100).await?;
        }
        let WaitAnswer::Completed(total) = rt.app().wait(&run, Duration::ZERO).await? else {
            return Err("the run is still open".into());
        };
        assert_eq!(total, 700);
        Ok(())
    })
    .await
}
```

A keyed send, a delay, a cancel and a rerun on the test runtime:

```rust
use perennial::{CancelScope, CommandOutcome, KeyedSendOutcome, Once, RerunOutcome, WaitError, sets::TaskRunEndReason};

pub async fn run_key_cancel_rerun_example(database_url: &str) -> Result<(), Box<dyn std::error::Error>> {
    let definitions = Definitions::new().task::<ChargeCard>();
    TestRuntime::run(definitions, TestSettings::new(database_url), async |rt| -> Result<(), Box<dyn std::error::Error>> {
        let app = rt.app();
        let key = Once::keep("charge-order-1", Duration::from_secs(24 * 3_600));
        let order = ChargeInput { account: "o-1".to_owned(), cents: 500 };
        let first = match app.send_keyed(ChargeCard::call(order.clone()), key.clone()).await {
            KeyedSendOutcome::Sent(sent) => sent,
            other => return Err(format!("expected Sent, got {other:?}").into()),
        };
        let again = match app.send_keyed(ChargeCard::call(order.clone()), key.clone()).await {
            KeyedSendOutcome::AlreadySent(already) => already,
            other => return Err(format!("expected AlreadySent, got {other:?}").into()),
        };
        assert_eq!(again.run.id(), first.run.id());
        let other_request = ChargeInput { account: "o-1".to_owned(), cents: 900 };
        match app.send_keyed(ChargeCard::call(other_request), key).await {
            KeyedSendOutcome::KeyConflict(conflict) => assert_eq!(conflict.run.id(), first.run.id()),
            other => return Err(format!("expected KeyConflict, got {other:?}").into()),
        }

        let delayed_call = ChargeCard::call(ChargeInput { account: "o-2".to_owned(), cents: 500 }).delay(Duration::from_secs(3_600));
        let delayed = match app.send(delayed_call).await {
            SendOutcome::Sent(sent) => sent,
            other => return Err(format!("expected Sent, got {other:?}").into()),
        };
        rt.run_until_idle(100).await?;
        let cancelled = app.cancel(&delayed.run, CancelScope::OnlyIfNotRunning, "not needed").await;
        assert!(matches!(cancelled, CommandOutcome::Applied { .. }));
        match app.wait(&delayed.run, Duration::ZERO).await {
            Err(WaitError::NotCompleted(failure)) => assert!(matches!(failure.reason, TaskRunEndReason::Cancelled(_))),
            other => return Err(format!("expected a cancelled run, got {other:?}").into()),
        }

        match app.rerun(&delayed.run, "needed after all").await {
            RerunOutcome::Rerun(rerun) => assert_ne!(rerun.run.id(), delayed.run.id()),
            other => return Err(format!("expected Rerun, got {other:?}").into()),
        }
        Ok(())
    })
    .await
}
```
