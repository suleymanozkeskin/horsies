---
title: Workflow API
summary: Define graphs with Graph and GraphBuilder and durable functions with DurableFunction and WorkflowContext, both with #[perennial::workflow], then start, signal, wait for and command their runs.
related: [typed-node-builder, subworkflows, ../../tasks/defining-tasks, ../../guides/crash-safe-multi-step-work, ../../monitoring/monitoring-queries]
tags: [rust, workflow, Graph, DurableFunction, GraphBuilder, WorkflowContext, start, signal, wait]
---

# Workflow API

Perennial has two forms of workflow:

| | Graph | Durable function |
|---|---|---|
| You write | A builder that makes nodes from the input | An `async fn` body that calls steps, waits and sleeps |
| Shape | A DAG known when the run starts | Any control flow; a replay rebuilds the state from recorded steps |
| Joins and branches | `AllOf`, `AnyOf`, `QuorumOf` on nodes | `if`, `match`, loops, `wait_first!`, `wait_all` |
| Definition | `impl Graph for X` with `#[perennial::workflow]` | `impl DurableFunction for X` with `#[perennial::workflow]` |
| Run ref | `GraphRunRef<Input, Output>` | `DurableRunRef<Input, Output, Error>` |

Both impls take the required attribute `#[perennial::workflow]`. It denies `unused_must_use` on the builder or body.
Without it rustc fails with E0046 naming the hidden item `BODY_FACTS`; that error means the attribute is missing.

`#[perennial::workflow]` puts `#[deny(unused_must_use)]` on the body function it owns (`run` of a durable function, `build` of a graph), so a workflow body that drops an outcome does not compile regardless of the crate's lint settings. There is no run-time check for dropped outcomes. `#[perennial::task]` does the same for task bodies (`run` of a task).

## Define and Start a Workflow

```rust
use std::time::Duration;

use perennial::{
    AllOf, Attempt, AttemptStop, Execution, Graph, GraphBuilder, GraphEnd, GraphSpec, NoError,
    RunDeadline, Task, TaskSpec,
};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OrderInput {
    pub order_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Receipt {
    pub receipt_id: String,
}

pub struct ReserveStock;

#[perennial::task]
impl Task for ReserveStock {
    const NAME: &'static str = "reserve_stock";
    type Input = OrderInput;
    type Output = Receipt;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30))
    }

    async fn run(_attempt: Attempt, input: OrderInput) -> Result<Receipt, AttemptStop<NoError>> {
        Ok(Receipt { receipt_id: input.order_id })
    }
}

pub struct FulfilOrder;

#[perennial::workflow]
impl Graph for FulfilOrder {
    const NAME: &'static str = "fulfil_order";
    const VERSION: u16 = 1;
    type Input = OrderInput;
    type Output = Receipt;

    fn spec() -> GraphSpec<Self> {
        GraphSpec::new(
            Execution::Shared,
            RunDeadline::After(Duration::from_secs(3_600)),
            OrderInput { order_id: "order-1".to_owned() },
        )
    }

    fn build(g: &mut GraphBuilder, input: OrderInput) -> GraphEnd<Receipt> {
        let stock = g.task("reserve", ReserveStock::node_call(input));
        g.end(&stock, AllOf::new().completed(&stock))
    }
}
```

- Required on a graph: `NAME`, `VERSION` (1 to 32,767), the execution word, the deadline (`RunDeadline::After(..)` or `RunDeadline::NoDeadline`) and one check input in `GraphSpec::new(execution, deadline, check_input)`. `.check_input(input)` adds more check inputs, up to 100 in all.
- A graph builder is pure. `#[perennial::workflow]` scans the `build` body at compile time and refuses a clock read (`GRAPH_BUILDER_READS_CLOCK`). It returns `g.end(..)`.
- A node id is unique in the graph (1 to 255 bytes). A graph has at most 10,000 nodes. Nodes are `g.task(id, call)`, `g.task_after(id, call, join)`, `g.child(id, call)`, `g.child_after(id, call, join)`, `g.signal_wait(id, signal.arrival(), until)`, `g.sleep(id, until)`, `g.join(id, join)` and `g.publish_as(&node, VALUE)`. A task node takes `Task::node_call(input)` and a child node `Flow::child_call(input)`. A task node has no deadline of its own: its call takes a start bound (`NodeCall::start_by`), and the timeout of the task bounds each attempt. A child node takes `.deadline(..)` on its child call (`DurableChildCall`, `GraphChildCall`). A node queue is a queue that a task or a workflow of `Definitions` names; `perennial::check` and `Client::create` refuse another one with `NODE_QUEUE_NOT_IN_DEFINITIONS`. The check reads the nodes that the check inputs build. A node that only another input builds is found at run time.
- A graph declares no error: its wait has `NoError`. A graph signal takes no reply (`Signal<P, Infallible>`). A graph cannot wait for the end request.

A durable function is a type with an `async fn run(ctx: WorkflowContext, input) -> Result<Output, RunStop<Error>>`
body. Every call on `ctx` is recorded; a replay returns the recorded answer. The body is deterministic: the
`#[perennial::workflow]` scan refuses a clock read, randomness, environment, file, network or database call directly.

The input of a step uses ordered collections: `BTreeSet` and `BTreeMap`, not `HashSet` and `HashMap`. The same rule
holds for the value of a child, a send, a start, a signal, a publish and a reply. A replay builds the value again and
compares its JSON text with the recorded text. A `HashSet` or a `HashMap` gives its entries in another order each time,
so the replay finds another input and quarantines the run with `STEP_INPUT_CHANGED`.

An enum with `#[serde(tag = "...")]` holds no `i128` and no `u128`. `serde` writes such a value and does not read it
back (`i128 is not supported`), so a run with that input fails at its decode. Use `i64`, or a `String` for a larger number.

A keyed call compares the JSON text too. Use ordered collections in the input of a keyed send or start, and in the
payload of a signal with a dedup key: a repeat with an equal `HashMap` can be another request for the same key. A task
output and a recorded value of `ctx.record` are not compared, so a `HashMap` works there.

```rust
use std::time::Duration;

use perennial::{
    BoundedWaitAnswer, DurableFunction, DurableFunctionSpec, Execution, PerennialError, RunDeadline,
    RunStop, Signal, WorkflowContext,
};
use serde::{Deserialize, Serialize};

pub const APPROVAL: Signal<(), ()> = Signal::new("approval", 5);

#[derive(Debug, Clone, PerennialError, Serialize, Deserialize)]
pub enum OrderError {
    #[perennial(code = "NOT_APPROVED")]
    NotApproved { order_id: String },
}

pub struct OrderFlow;

#[perennial::workflow]
impl DurableFunction for OrderFlow {
    const NAME: &'static str = "order_flow";
    const VERSION: u16 = 1;
    type Input = OrderInput;
    type Output = Receipt;
    type Error = OrderError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, RunDeadline::After(Duration::from_secs(3_600)))
            .signal(APPROVAL)
    }

    async fn run(ctx: WorkflowContext, input: OrderInput) -> Result<Receipt, RunStop<OrderError>> {
        let order_id = input.order_id.clone();
        let receipt = ctx.run_step(ReserveStock::step_call(input)).await?;
        match ctx.wait(APPROVAL.arrival(), Duration::from_secs(600)).await {
            BoundedWaitAnswer::Member(_approval) => Ok(receipt),
            BoundedWaitAnswer::TimeReached(_) => Err(OrderError::NotApproved { order_id }.into()),
        }
    }
}
```

- Required on a durable function: `NAME`, `VERSION` (1 to 32,767), the execution word and the deadline (`DurableFunctionSpec::new(execution, deadline)`; `RunDeadline::NoDeadline` is a written choice). Spec options: `.queue`, `.retention`, `.signal`, `.publish`, `.end_hook`, `.run_limit`, `.patch`, `.max_steps_per_segment` (1,000) and `.other_target`.
- A step or child call that picks its target at run time lists its candidates: `ctx.run_step(picked.among([ChargeCard::definition(), RefundCard::definition()]))`. The call types of a step, a node and a child have `.among([..])`: `StepCall`, `InlineStepCall`, `DatabaseStepCall`, `NodeCall`, `DurableChildCall` and `GraphChildCall`. Write it in the argument of the call: the attribute reads the tokens `X::definition()` there, and no list that a variable holds. With no `.among`, `perennial::check` and `Client::create` refuse a call that names no target with `WAIT_TARGETS_NOT_DECLARED`, also beside an `.other_target`. When the code picks a definition outside the list, a run of a durable function is quarantined with `STEP_NOT_IN_DEFINITIONS` before the step is written, and a run of a graph with `GRAPH_BUILD_REFUSED` (`NODE_DEFINITION_NOT_IN_CANDIDATES`). A step that is already recorded is not checked again. The call of a send or of a start (`TaskCall`, `DurableFunctionCall`, `GraphCall`) has no `.among`, so a program that writes it does not compile.
- `.other_target(Definition::definition())` in a `DurableFunctionSpec` or a `GraphSpec` is for calls that the scan cannot see: a context or a builder that goes to another function, and a body that the scan cuts short. The scan does not read helpers, so a body whose calls stand in a helper names every target with `.other_target`, also when these calls have an `.among`. Without an `.other_target` such a body is refused with `WAIT_TARGETS_NOT_DECLARED`. With one, `perennial::check` lists each place where the context or the builder goes to other code as the finding `WAIT_TARGET_NOT_NAMED`.
- The wait edges of a version are the named targets, the definitions of `.among`, and `.other_target`. They stay the same when an unrelated definition is added, so the next deploy does not refuse the version with `VERSION_DEFINITION_CONFLICT`.
- A body that reads another run (`ctx.state`, `ctx.published`) or waits on it (`ChangeOf::end`, `ChangeOf::state`, `ChangeOf::published`, `ChangeOf::reply`) names the definition of that run with `.other_target(Definition::definition())`. A child of the run is another run too. `perennial::check` refuses such a body with `WAIT_TARGETS_NOT_DECLARED` when it declares no `.other_target`, and when the call writes a definition that no `.other_target` names (`ChangeOf::end(&ChargeCard::ref_of(run_id))`). A ref whose definition the call does not write is checked at run time: a read or a wait of a run whose definition is not listed quarantines the run with `OBSERVED_RUN_NOT_IN_DEFINITIONS`. A read of a published value, or a wait on one, whose name the definition of the run does not register answers `InvalidCall` with the code `PUBLISHED_VALUE_NOT_DECLARED`, and the run goes on. The record keeps that answer, also after a deploy that registers the name. A token of another run, of another value or of the other kind of wait answers `TokenOfAnotherRun` at once.
- The compile-time body scan reads only direct calls in the body source. It cannot see a call through helpers, type aliases or renamed imports, and it cannot see a body whose source it cannot read. The scan reads the list of `ctx.start_steps` in the call itself and through a name of the same body: a `let` with the calls, and `push`, `extend` or `insert` on it. A side effect in a helper that reaches no recorded context call can repeat on every replay.
- A body returns `Result<T, RunStop<E>>`. `Ok(value)` completes the run. `Err(error.into())` ends it with a declared error. `Err(failure.into())` ends it failed with a step or a child that did not complete as the cause. `Err(RunStop::ReturnedDeclaredError(error))` returns the declared error of a step or child as the outcome of the run: the run ends failed with `FailedOutcomeReturned`. `?` passes the failure of a step or a child up: see [Pass a Failure Up](#pass-a-failure-up).
- A recorded value that does not read as its declared type quarantines the run with `RECORD_UNREADABLE`: the `ctx` call panics. A call that has no `InvalidCall` outcome quarantines the run with `WORKFLOW_CODE_RAISED` when Perennial refuses it (a step input, a published value or a reply that `serde` does not encode, a start bound of a step (`.start_by(..)`) of zero length, a sleep of zero, a second reply to one signal): it panics too, and the detail of the quarantine names the call and the code of the refusal. A body that takes the panic (the `JoinError` of a spawned task, `catch_unwind` in a helper) does not change that, and each later `ctx` call panics too. A call that has an `InvalidCall` outcome, for example `ctx.signal`, gives the refusal to the body, and the body goes on.
- The failed outcome of a `ctx` call converts with `?` into `RunStop::CallFailed`. The run ends failed with `FailedOutcomeReturned`.
- A durable function has no cancel grace. Cleanup time belongs on the tasks that do the work.
- Use ordered collections in the input of a call on `ctx`: `Vec`, `BTreeMap`, `BTreeSet`. A `HashMap` or a `HashSet` writes its entries in another order in each process. A replay then sees another input, and the run is quarantined (`STEP_INPUT_CHANGED` for a step).
- A wake-up holds its seat until its body has ended, so the next wake-up of the run never starts beside it. At a suspend the engine drops an `async fn` body, and a blocking body unwinds. The destructors belong to the body: one that blocks holds the seat too, and one that panics quarantines the run with `WORKFLOW_CODE_RAISED`.
- A body that does not end holds its seat up to the time limit of the wake-up (`WorkflowPolicy::wake_up_time_limit`, default 60 s). Then the worker replaces the child process, also a shared one. See [When a Seat Is Free Again](/perennial/workers/execution-modes/#when-a-seat-is-free-again).
- A task that the body starts with `tokio::spawn`, or a thread that it starts, does not belong to the body: it can run on after the wake-up. Its later `ctx` calls record nothing.
- `BlockingDurableFunction` is the blocking twin: an `fn run(ctx: blocking::WorkflowContext, ..)` body. It suspends by unwinding, so a destructor (`Drop`) in the body does not call `ctx`: the call comes after the suspend and quarantines the run with `DURABLE_SUSPEND_SWALLOWED`, and a call that gives a value (`run_step`, `record`) ends the process, as each panic in a destructor does during an unwind. `Client::create` and the `check` command refuse a build with `panic = "abort"`: `PANIC_STRATEGY_IS_ABORT` for the program, and `BLOCKING_DURABLE_BODY_NEEDS_PANIC_UNWIND` for each blocking durable function.
- A body makes one `ctx` call at a time. A call that comes while another one runs (`tokio::join!`, a spawned task, a future that was dropped before its call ended) is refused, and the run is quarantined with `WORKFLOW_CODE_RAISED`, also when the body catches the panic of the refusal. To run steps beside each other, start each one with `ctx.start_step` and wait with `ctx.wait_all`.

<!-- rust-check: skip partial -- shows a step chosen by a helper and its candidates -->
```rust
use std::time::Duration;

use perennial::{DurableFunction, DurableFunctionSpec, Execution, NoError, RunDeadline, RunStop, WorkflowContext};

pub struct SettleOrder;

#[perennial::workflow]
impl DurableFunction for SettleOrder {
    const NAME: &'static str = "settle_order";
    const VERSION: u16 = 1;
    type Input = Order;
    type Output = Receipt;
    type Error = OrderError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, RunDeadline::After(Duration::from_secs(3_600)))
    }

    async fn run(ctx: WorkflowContext, order: Order) -> Result<Receipt, RunStop<OrderError>> {
        let picked = pick_card_task(&order);
        let _outcome = ctx
            .run_step(picked.among([ChargeCard::definition(), RefundCard::definition()]))
            .await;
        Ok(Receipt { receipt_id: order.order_id })
    }
}
```

### The Rules Hold for Every Helper

The rules hold for the body **and for every function that the body calls**, at every depth. A helper gets the time, an id or a random value as an argument, from `ctx.now().await`, `ctx.new_id().await` or `ctx.record(closure).await`. A helper does no I/O: a task does it.

<!-- rust-check: skip partial -- shows one helper in the wrong and in the right form -->
```rust
// Wrong: the helper reads the clock. Each replay makes another invoice.
fn make_invoice(order: &Order) -> Invoice {
    Invoice { order_id: order.order_id.clone(), issued_at: Utc::now() }
}

// Right: the helper gets the time, and the record of the run holds it.
fn make_invoice(order: &Order, issued_at: Timestamp) -> Invoice {
    Invoice { order_id: order.order_id.clone(), issued_at }
}

// In the body:
let invoice = make_invoice(&order, ctx.now().await);
let sent = ctx.run_step(SendInvoice::step_call(invoice)).await?;
```

**What the check reads.** `#[perennial::workflow]` reads the body of `run` only. It reads no helper: `make_invoice` with the clock read compiles. So this rule is yours to keep.

**What happens when a helper breaks the rule:**

- The value goes into the input of a step: the next replay finds another input, and the run is quarantined with `STEP_INPUT_CHANGED`.
- The value decides which `ctx` call comes next: the run is quarantined with `JOURNAL_MISMATCH` at the first call that differs.
- In both cases the run does not fail, and a step that the record holds does not run again. The run waits until you repair the code and unblock it.
- A request, a file or a row that the helper itself writes is in no record. It happens again on each replay, and nothing reports it.
- A value that reaches no `ctx` call is not compared either.

**How to find it before a deploy.** `app.ops().replay_test(1_000).await` replays the open runs on this build and gives `ReplayFoundProblems` with the runs that would be quarantined. It needs open runs with a recorded call after the helper. A repair that adds a `ctx` call changes the order of the calls of open runs: put it behind a patch, see [Versions and Patches](#versions-and-patches).

### Steps, Children and Waits

| Call | Meaning |
|---|---|
| `ctx.run_step(Task::step_call(input)).await` | Run a queued task and wait for its end. `Task::step_call(input)` gives a `StepCall`: it takes `.start_by(..)`, `.priority(..)` and `.among(..)`, and it has no `delay`, `queue` or `retention`. Gives `StepOutcome<T, E>`: `Ok(value)`, `Err(StepError::Failed(error))` or `Err(StepError::NotCompleted(..))`. A step whose start bound (`.start_by(..)`) is a time that passed before the start of the step sends no task run: it gives `NotCompleted` with `DEADLINE_PASSED_BEFORE_ATTEMPT`. |
| `ctx.start_step(call).await` | Start a step with no wait. Gives a `Pending`. |
| `ctx.start_steps(calls).await` | Start one step for each `StepCall` of a `Vec`, 1 to 10,000 calls of one task. Gives a `Vec` of `Pending` in the order of the calls, for `wait_all_list`. A call that a full run limit or a passed start bound refuses is a step that failed; the other calls start. A list that does not fit into the segment starts none of its steps, and the call does not return: Perennial quarantines the run with `SEGMENT_FULL` before it writes anything. Read `ctx.segment_steps_left()` first, or raise `.max_steps_per_segment` (default 1,000, at most 10,000). A wait takes one place of the segment too, so with a wait the largest list is 9,999. `start_steps_with_end_hooks` takes pairs of a call and its hooks. |
| `ctx.run_inline_step(Task::inline_call(input)).await` | Run a short task in the seat of the wake-up. No queue, no deadline, no priority. A step that passes its timeout gets a stop request, and is cancelled when the `cancel_grace` of its task passed, or just before the time limit of its wake-up when that comes first. The step ends when its code has stopped, so a retry never starts beside it. It also gets a stop request when the run is cancelled or failed with its running steps, and when the deadline of the run passes (`WORKFLOW_RUN_ENDING`): it has the same grace, its result is dropped, it ends cancelled, and then the run ends. When its worker stops (`WORKER_DRAINING`), it gets a stop request and can run on up to the drain deadline of the worker. The retry policy of the task applies. `check` refuses `INLINE_STEP_TIMEOUT_NOT_BELOW_WAKE_UP_TIME_LIMIT`, `INLINE_STEP_OF_LIMITED_TASK`, `INLINE_STEP_TASK_PUBLISHES_VALUE` and `INLINE_STEP_ISOLATION_REFUSED`. |
| `ctx.run_database_step(call).await` | Run a `DatabaseStepTask` call inside the step transaction. Its writes commit once, together with the record of the step. A body that returns after a refused call or a failed statement of its transaction stores nothing: the attempt ends with `STEP_TRANSACTION_ABORTED`, and a retry policy can name this code. A deadlock or a serialization failure (SQLSTATE class 40) uses no attempt: the next wake-up runs the step again. The body holds no lock of the run: a signal, a cancel and a pause of the run do not wait for it. When another worker took the run during the body, nothing of the step is written. See [Database Steps](#database-steps). |
| `ctx.run_child(call).await` | Start a child workflow (a graph or a durable function) and wait. Nesting depth is at most 32. |
| `ctx.start_child(call, ChildAtParentEnd::Cancel).await` | Start a child with no wait. Gives a `ChildPending` with `run` as the child's typed run ref. `ChildAtParentEnd::KeepRunning` lets it outlive the parent. A signal sent to the parent is never routed to the child. |
| `ctx.wait(member, until).await` | One member: a signal, the end request, a pending step or child, or a `ChangeOf`. The answer is `BoundedWaitAnswer::Member(x)` or `TimeReached`. |
| `wait_first!(ctx, until = bound, { name = member => .., timeout => .. })` | The first of 2 to 8 named members, or `until`. See [Wait for the First of Several Members](#wait-for-the-first-of-several-members). |
| `ctx.wait_all((p1, p2, ...)).await` | Every pending member (1 to 8). Gives a tuple of their outcomes. |
| `ctx.wait_all_until((p1, p2), until).await` | The same with a time bound. `wait_all_or_signal` adds an early member such as `EndRequest::arrival()`. |
| `ctx.unfinished(Unfinished::Stop).wait(member, until).await`, `ctx.unfinished(Unfinished::Stop).wait_first_list(vec, until).await` | As `wait` and `wait_first_list`, and the open steps and children that have not finished are stopped, as `ctx.stop_steps` does. The answer comes when they have ended. |
| `ctx.wait_first_list(vec, until).await` | The first member of a runtime-length list of wait members, or `until`. The answer is `FirstOfList::First { index, answer }` (`index` is the 0-based position in the list) or `FirstOfList::TimeReached`. |
| `ctx.wait_all_list(vec).await` | A vector of 1 to 10,000 `Pending` of one type. `_until` and `_or_signal` forms exist. |
| `ctx.sleep(until).await` | Suspend with no worker seat. `until` is a `Duration` or an instant. |
| `ctx.stop_steps((p1, ..)).await`, `stop_steps_list(vec)` | Stops 1 to 1,000 open steps or children, and waits until each one has ended. An empty or a longer list quarantines the run: stop a longer list in parts. |
| `ctx.now().await`, `ctx.new_id().await`, `ctx.record(closure).await` | Recorded time, UUID and value. The closure does no I/O and calls no Perennial. |
| `ctx.patch_applies(PATCH).await` | True in a run that first asks for the patch on a build that has it. False in a run whose record already goes past that first call. Each later call gives the same answer, until a new segment. |
| `ctx.segment_steps_left()` | The number of steps left in the current segment before the run must roll over with `new_segment`. It counts by the limit that your code declared when the segment began. A deploy with a lower limit holds from the next segment. A deploy with a higher limit holds at once, so you can unblock a run that was quarantined with `SEGMENT_FULL`. |
| `ctx.new_segment::<D>(input)` | Continue in a fresh record with the same run id (long-lived loops). Gives `Result<NewSegment, NewSegmentReason>`. Before the call, wait for or stop every open step, child and wait: with one open, the call gives `NewSegmentReason::NewSegmentWithOpenSteps`. On `Ok(segment)`, return `Err(segment.into())`. An input over the size limit of a stored value gives `VALUE_TOO_LARGE`: the size is known when the body has returned, so Perennial records the refusal and runs the body again at once. Return the segment right after the call: a body that makes another `ctx` call between the two is held (`WORKFLOW_CODE_RAISED`) when the input is over the limit. A segment on another version of the workflow needs the same run limit there, and a wait for each signal in the buffer of the run. Otherwise the run is quarantined with `NEW_SEGMENT_CHANGES_RUN_LIMIT` or `NEW_SEGMENT_DROPS_BUFFERED_SIGNAL`. |

Wait members are `Signal::arrival()`, `Signal::arrival_matching(key)`, `EndRequest::arrival()`, `ChangeOf::end(&run)`,
`ChangeOf::state(&run)`, `ChangeOf::published(&run, VALUE)`, `ChangeOf::reply(&signaled)` and a `Pending` of a started
step or child. A `ChangeOf` member needs `.other_target(..)` for the definition of its run: without it the run is
quarantined with `OBSERVED_RUN_NOT_IN_DEFINITIONS`. Every `ctx` call that makes a run or sends a signal is recorded and
gives `Result<answer, reason>`: a recorded call has no `Maybe`. An argument that Perennial refuses is recorded too:
`send`, `start` and `signal_or_start` give `InvalidCall` with the code and the `field` of the refusal, for example
`DEADLINE_NOT_AFTER_DUE_TIME` at `start_by`, and the replay gives the same refusal. When the worker cannot make the id of
the new run (its clock is outside the time range of an id), nothing is recorded: the wake-up ends, and the run is due
again after 5 seconds. A durable body also has the commands `ctx.cancel`, `pause`, `resume`, `unblock`, `fail`, `request_end` and `move_to_version` on another run; they are recorded too.

A worker that dies during a `run_step` or a `run_inline_step` ends the attempt with a code of `PROCESS_LOSS_CODES`. The
step is tried again only when the policy of `.retry(..)` lists the code (see [When a Worker Is Lost](/perennial/tasks/retry-policy/#when-a-worker-is-lost)). A database step runs again without a policy:
nothing of it was recorded. Two other losses have codes outside `PROCESS_LOSS_CODES`. A failover that lost the commit of the end of an attempt gives `ATTEMPT_LOST_NOT_HELD_BY_WORKER`: to retry it, add `.on_built_in(&[BuiltInCode::AttemptLostNotHeldByWorker])` to the policy. A body that crashes the fresh child process in which it runs alone gives `ATTEMPT_CRASHED_ITS_CHILD_PROCESS`. An inline step has no live output: Perennial records a call of `attempt.output().write` as a
failure, and the body goes on.

A member that loses a `wait_first!` goes on while the body runs. Wait for it later, or stop it with `ctx.stop_steps(..)`.
`unfinished = Unfinished::Stop` stops the members that have not finished before the wait answers, also when `until`
passes: the body never goes on beside one. A running attempt ends inside its cancel grace, so the answer can come that
much after `until`. The history of the run shows the stop as a step of its own after the wait.
When the body returns, Perennial stops every step that is still open: a waiting step is cancelled, and a running step
gets a stop request. A running step gets it in the next wake-up after the run is `Ending`, also after a cancel and at the deadline. A body that returns before that keeps its value, and its step ends `Completed`. A child of `start_child` follows its `ChildAtParentEnd`. For work that must go on after the run,
use `ctx.send` or `ctx.start`: the run that they make is not a part of this run.

### Pass a Failure Up

When a failure of a step or a child is also the failure of the run, use `?` on the outcome:

<!-- rust-check: skip partial -- one line of a durable body; the page shows no body around it -->
```rust
let receipt = ctx.run_step(ReserveStock::step_call(order)).await?;
```

- A declared error becomes `RunStop::Failed(error)`: the run ends with that error. The step and the run must declare the same error type.
- A step that did not complete becomes `RunStop::StepNotCompleted`: the run ends failed with that step as the cause.
- `?` compiles for a step with no declared error (`NoError`) in every body.
- `?` does not compile when the step declares another error type than the run. Match `StepError::Failed(error)` and say what the error means for the run.

This works for `run_step`, `run_inline_step`, `run_database_step` and `run_child`, and for each outcome that `wait_all` gives for a `Pending`.

### Wait for the First of Several Members

<!-- rust-check: skip partial -- the end of a durable body; the page shows no body around it -->
```rust
wait_first!(ctx, until = Duration::from_secs(600), unfinished = Unfinished::Stop, {
    paid = PAID.arrival() => Ok(paid.payload),
    stop = EndRequest::arrival() => Err(stop.end_run_cancelled()),
    timeout(reached) => Err(late(reached.reached_at)),
})
```

- Each arm is `name = member => code`. The name is the answer of the member in its arm. The code is a part of the body: `return`, `?` and `.await` work in it.
- The last arm is `timeout => code`, or `timeout(name) => code` when the code reads the bound that passed.
- A call has 2 to 8 members, and each has its own name of ASCII letters, digits and `_`; the macro refuses another call at compile time. A name that starts with `_` says that the code does not read the answer.
- `unfinished` says what happens to the members that have not finished when the answer comes. `Unfinished::LetRun` is the value when you leave it out. `Unfinished::Stop` stops the open steps and children, also when `until` passes, and the answer comes when they have ended.
- For one member, write `ctx.unfinished(Unfinished::Stop).wait(member, until)`.
- A blocking body uses `blocking::wait_first!`, with the same arms.
- The run records the members by their position. A deploy that changes the order of the members of an open wait is a change of the body: give the durable function a new version.

### Database Steps

A database step writes your own tables and the record of the step in one transaction. Both commit, or neither does. Implement `DatabaseStepTask`, add it with `.database_step_task::<T>()`, and call it with `ctx.run_database_step(T::call(input)).await`:

<!-- rust-check: alone -->
```rust
use std::time::Duration;

use perennial::{CallerTransaction, DatabaseStepSpec, DatabaseStepStop, DatabaseStepTask, PerennialError};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Payment {
    pub order_id: String,
    pub cents: i64,
}

#[derive(Debug, Clone, PerennialError, Serialize, Deserialize)]
pub enum PaymentError {
    #[perennial(code = "STATEMENT_FAILED")]
    StatementFailed { detail: String },
}

pub struct RecordPayment;

impl DatabaseStepTask for RecordPayment {
    const NAME: &'static str = "record_payment";
    type Input = Payment;
    type Output = u64;
    type Error = PaymentError;

    fn spec() -> DatabaseStepSpec<Self> {
        DatabaseStepSpec::new(Duration::from_secs(10))
    }

    async fn run(tx: &mut CallerTransaction<'_>, input: Payment) -> Result<u64, DatabaseStepStop<PaymentError>> {
        let paid = "UPDATE orders SET paid_cents = paid_cents + $1 WHERE order_id = $2";
        let answer = tx
            .connection()
            .execute(paid, &[input.cents.into(), input.order_id.into()])
            .await
            .map_err(|failed| PaymentError::StatementFailed { detail: failed.to_string() })?;
        Ok(answer.row_count.unwrap_or(0))
    }
}
```

- `tx.connection()` has one method, `execute(sql, params)`. It gives a `StatementAnswer`: `rows` holds the values of each row in column order, and `row_count` is the number of rows that the command read or wrote. `row_count` is `None` for a command that has no count, such as `SET`.
- A parameter and an answered value are an `SqlValue`: `Null`, `Text`, `Bytes`, `Int64`, `Float64`, `Bool`, `Json`, `Timestamp` or `Uuid`. `input.cents.into()` makes one, and `None` makes `Null`. Cast a value of another type in the SQL (`$1::numeric`, `amount::text`), also an array (`ids::text`). `Null` goes as `text`: cast it for a column of another type (`$1::bigint`). A function that returns nothing (the type `void`, as `pg_notify`) answers `Null`. One statement answers at most 10,000 rows.
- A body returns `Result<T, DatabaseStepStop<E>>`. `?` gives back a declared error, and also the refusal of a call of `tx`: after `tx.now().send(call).await?` the step ends with `FAILED_OUTCOME_RETURNED`.
- `tx` is a [caller transaction](/perennial/rust/operations/send-in-your-transaction/). A call of `tx.now()` makes a new run with no key (a send, a start, a batch of each, a rerun), and it is written with the step: the run exists if and only if the step commits. Every other call is in `tx.after_commit()` (a keyed call, a signal), and it is held: Perennial applies it after the commit.
- `Ok(value)` commits your writes and the record of the step. A returned error, a panic, or a `timeout` that passes rolls your writes back, and the step ends with that error. When the policy of `.retry(..)` lists the code, the body runs again in a new transaction.
- A lost connection, a deadlock, a serialization failure (SQLSTATE class 40), or the time limit of the wake-up records nothing and uses no attempt of the policy. The next wake-up runs the body again. So the body can run more than one time, and its writes commit one time. Do nothing else in the body: a call to another system belongs in a task.
- When the run is told to stop while the body runs (a cancel or a fail that includes the running steps, or the deadline of the run), Perennial cancels the statement that runs and rolls your writes back. This attempt is not recorded, and the run ends. An end hook of the step runs only when an earlier attempt of the step is recorded.
- A failed statement gives `DatabaseStatementFailed`. Its `cause` is one of three:
  - `RefusedByDatabase { sqlstate }`: PostgreSQL refused the statement. Nothing of the transaction can commit. Return an error: an `Ok` after it ends the step with `STEP_TRANSACTION_ABORTED`.
  - `ConnectionLost`: the connection was lost. Nothing of the step commits, whatever the body does next, and the next wake-up runs the body again.
  - `RefusedByEngine { code }`: Perennial refused the statement or its answer. The code is `TransactionControl`, `TransactionAborted` (an earlier statement or call failed), `StepTimeoutPassed` (the timeout of the step passed before the statement; the attempt ends with `TASK_TIMEOUT`), `WakeUpStopped` (the next wake-up runs the body again), `WorkflowRunEnding`, `AnswerTooLarge` or `ColumnTypeNotSupported`.
- A statement that starts with `BEGIN`, `COMMIT`, `ROLLBACK`, `SAVEPOINT` or a similar word is refused.
- The transaction of the step runs at READ COMMITTED, also when the server has another default. The body cannot change the level: Perennial has run statements before it, so PostgreSQL refuses `SET TRANSACTION ISOLATION LEVEL SERIALIZABLE` (SQLSTATE `25001`), and nothing of the transaction can commit. Two steps at once can each read rows that the other one changes. When a write depends on rows that the body read, lock them with `SELECT ... FOR UPDATE`. When it depends on rows that do not exist yet, use a unique or exclusion constraint, or `pg_advisory_xact_lock` with one key for the rule.
- `statement_timeout` and `lock_timeout` are the time that the step has left. `search_path` and the planner settings (`jit`, `plan_cache_mode`, `enable_seqscan`, `enable_bitmapscan`) are those of your server, your database and your role, so a table name without a schema is your table. A `SET LOCAL` of the body holds for the body only. So does a `SET`, a `RESET ALL` or a `set_config`: the session gets the settings of Perennial back with the end of the step. Behind a transaction pooler use `SET LOCAL` only, because the server session is shared and keeps a `SET`. There the step resets only the settings that a later statement of Perennial relies on: the user and the role, `synchronous_commit`, `client_min_messages`, `default_transaction_isolation`, `default_transaction_read_only`, `statement_timeout`, `lock_timeout` and `session_replication_role`.
- An advisory lock of the session (`pg_advisory_lock`) ends with the body, before the commit. Use `pg_advisory_xact_lock`, which holds up to the commit. Behind a transaction pooler `pg_advisory_lock` stays on the shared session.
- The tables are in the Perennial database, and the database role of the worker has the rights to write them.
- The step runs in the seat of the wake-up and holds one database connection until it ends. Keep it short. At its timeout (1 second or more) Perennial cancels the statement that runs. It does not interrupt other code: the step ends when the body returns. Set the timeout below `.wake_up_time_limit(..)` of the worker, 60 s by default: the check does not compare the two for a database step.
- `BlockingDatabaseStepTask` is the twin with an `fn` body.

### Signals and Published Values

- Declare a signal as a constant: `const APPROVAL: Signal<String, String> = Signal::new("approval", 5)`. The first type is the payload, the second is the reply type (`Infallible`: no reply). The buffer limit is 1 to 10,000. List the signal in `.signal(APPROVAL)` of each workflow that waits for it.
- Send it with `app.signal(&run, APPROVAL.with(payload)).await`. `.dedup_key("d")` makes a repeat with the same payload write nothing (`SignalDelivery::Duplicate`); the same key with another payload gives `NotSignaled` with `SignalDedupKeyConflict`. A signal to an ended run gives `NotSignaled` with `RunAlreadyEnded`. A signal to a run whose buffer for that name is full gives `NotSignaled` with `SIGNAL_BUFFER_FULL`. Nothing is written; send it again after a wait took one. A run that is ending gives `SIGNAL_REFUSED_WORKFLOW_RUN_ENDING`.
- A signal of `Signal::new(..)` takes no match key. `Signal::new("paid", 5).match_key_required()` (type `Signal<P, R, MatchKeyRequired>`) takes one in each send and each wait: `PAID.with_match_key(payload, "order-1")` and `PAID.arrival_matching("order-1")`. A wait takes only the signals of its key. A forgotten key does not compile. A match key has 1 to 255 bytes; the check of the app reports `SIGNAL_MATCH_KEY_SIZE_OUT_OF_RANGE` for a key of another size in a graph.
- A signal with a dedup key is a keyed write: it gives `KeyedSignalOutcome`, and its `MaybeKeyedSignaled` is repaired by the same call again or by `app.repeat(maybe)`. Without a dedup key, `MaybeSignaled` is repaired by `app.repeat(maybe)`.
- `app.signal_or_start(call, Once::keep(..), SIGNAL.with(payload))` signals the open run of the key, or starts a run with the key and the signal when the key names no run. It gives `SignaledOpenRun` or `StartedWithSignal`. It does neither, and gives `NotSignaledOrStarted`, when the run of the key is ending (`KEY_RUN_ENDING`), when it ended and its `keep` has not passed (`KEY_RUN_ENDED_INSIDE_WINDOW`), or when it ended and the key is kept for ever (`KEY_RUN_ENDED_KEY_KEPT_FOREVER`). A refused call stores nothing, so its payload is lost. The window also counts after a failed run. When the next signal after an end must start a new run, give `Once::keep(key, Duration::ZERO)`. Of these three codes, only `KEY_RUN_ENDING` is then left: it is short, so make the call again. With `Duration::ZERO`, send the signal with no `.dedup_key`. Then `app.repeat(maybe)` repairs a lost reply. With a dedup key the repair is the same call again, and after the end of the run that call starts a new run with the signal once more. A dedup key (`.dedup_key(text)`) is optional.
  A lost reply gives `MaybeSignaledOrStarted`. With no dedup key, call `app.repeat(maybe)`: it answers what the first call did, `StartedWithSignal` or `SignaledOpenRun`, or it makes the call now. `maybe.to_text()` stores the outcome, and `text.parse::<LostCall>()` reads it back as `LostCall::SignalOrStartDurable` or `LostCall::SignalOrStartGraph`. One limit of `app.repeat`: the first call signaled a run, that run ended, its key window passed, and a later run took the key. A repeat of the outcome in the same process still finds the first signal. A repeat from the stored text cannot find it, and signals the later run.
  With a dedup key, make the same call again: after an applied first call it answers `SignaledOpenRun` with delivery `SignalDelivery::Duplicate`. This holds while the key refuses a new start: also when the run ends, and after its end inside the window of the key. After the window, the same call starts a new run, as a keyed start does.
- A reply: the body calls `ctx.reply(&received, value).await` once. A second reply is a defect: it writes nothing and quarantines the run. The sender calls `app.wait_reply(&signaled, max_wait)` and gets `ReplyWaitAnswer::Replied(value)`, `ReplyNotComing(..)` or `StillOpen(..)`. A receiving run that is not in the database gives the error reasons of every read of an absent run: `RunNotFound`, `RunNotFoundMayStillCommit`, `RunDroppedByRetention` or `RunDroppedOutsideRetention`. `ChangeOf::reply(&signaled)` in a durable body gives the same four.
- `const STAGE: PublishedValue<String> = PublishedValue::new("stage")` declares a published value. A workflow lists it with `.publish(STAGE)`; the body calls `ctx.publish(STAGE, "packing".to_owned()).await`. A reader calls `app.published(&run, STAGE)` or `app.wait_published(&run, STAGE, max_wait)`.

### Versions and Patches

A run keeps its version. Deploy a new version as a second type with the same `NAME` and a higher `VERSION`; list both
in `Definitions`. Do not remove a version that has open runs (`VERSION_WITH_OPEN_RUNS_REMOVED`). Declare
`Patch::new("name")` and list it with `.patch(PATCH)` for a small change of an existing body; branch on
`ctx.patch_applies(PATCH).await`. The first call decides the answer for the run, until a new segment: each later
call gives the same answer and records nothing. For a second change, declare a second patch.
A replay that finds a different step than the record quarantines the run with `JOURNAL_MISMATCH`. A run
input or a recorded value that does not decode into the type of this build quarantines it with `RECORD_UNREADABLE`.
`app.ops().replay_test(max_runs)` finds such runs before a deploy, and `check --live` reports a changed outcome type of
a task, a step or a workflow version as `STORED_OUTCOME_TYPE_CHANGED`. A rerun runs the version of its source. `app.move_to_version(&run, version, reason)` moves
an open durable-function run to another version; a graph run has no version move. The next wake-up replays on that
version. A quarantined run has no wake-up until you unblock it: move it first, then call `app.unblock(&run, &quarantine_id, reason)`.

### End Hooks

`.end_hook(EndHook::task(Hook::definition(), Some(start_within)))` in a workflow spec starts a task when the run ends. The
task input is `RunEndHookInput<In, T, E>` for a durable function or `GraphRunEndHookInput<In, T>` for a graph, with
`.run`, `.input`, `.end` and `.end_kind()`. A step hook has `StepEndHookInput`: use
`ctx.run_step_with_end_hooks(call, [hook])` and `g.task_with_end_hooks(id, call, [hook])`. A hook target is a queued
task or a workflow (`EndHook::workflow(Target::definition())`). At most 8 hooks per definition. Read the hook runs
with `app.end_hooks(&run)`. A step or a node whose start is refused (a full run limit, a passed deadline, the nesting depth) ends as failed with no run, and its end hooks run too: they get the input of the step and the code of the refusal. A step or a node whose input is above the stored value limit (`STEP_INPUT_REFUSED`) has no stored input, so the code of its hook does not run: a task run of the hook ends as failed with `STORED_INPUT_UNREADABLE`, and a workflow run of the hook is quarantined. A node that is skipped starts no hook.

## Register and Start

List every definition in `Definitions` with `.graph::<D>()`, `.durable_function::<D>()`, `.task::<T>()` and
`.blocking_task::<T>()`. A definition that another definition uses must be listed: `check` refuses a step or child call of an unlisted
definition with `STEP_CALL_NOT_IN_DEFINITIONS`, and a graph node with `NODE_DEFINITION_NOT_IN_DEFINITIONS`.

```rust
use perennial::{Client, Reason, StartOutcome, WaitAnswer};

pub async fn start_order(app: &Client) -> Result<Receipt, String> {
    let call = FulfilOrder::call(OrderInput { order_id: "order-1".to_owned() });
    let run = match app.start(call).await {
        StartOutcome::Started(started) => started.run,
        StartOutcome::NotStarted(reason) => return Err(format!("not started: {}", reason.code())),
        StartOutcome::MaybeStarted(maybe) => return Err(format!("start not confirmed: {}", maybe.reason)),
    };
    match app.wait(&run, Duration::from_secs(30)).await {
        Ok(WaitAnswer::Completed(receipt)) => Ok(receipt),
        Ok(WaitAnswer::StillOpen(open)) => Err(format!("still open: {}", open.state)),
        Err(error) => Err(error.to_string()),
    }
}
```

- `app.start(call)`, `start_keyed(call, key)`, `start_batch(calls)` and `start_batch_keyed(items)` give the same outcomes as `send`: `Started`, `NotStarted`, `MaybeStarted` and, for a keyed start, `AlreadyStarted` and `KeyConflict`. `start_batch_keyed` gives `KeyedBatchStarted`: `item.run()` is the run of an item, whichever call made it. Options are builder calls on the call: `.deadline(Duration)`, `.delay(..)`, `.priority(n)` and `.retention(..)`. No `.retention(..)` carries none; the core uses the class of the registered workflow version.
- A `MaybeKeyedStarted` of a keyed start is repaired by the same call again or with `app.repeat(maybe)`; a `MaybeStarted` is repaired with `app.repeat(maybe)`. `maybe.to_text()` stores each of them. `Definition::parse_lost_start(text)` reads back a `MaybeStarted` and `Definition::parse_lost_keyed_start(text)` a `MaybeKeyedStarted`, typed for `repeat`, on a graph and on a durable function.
- `app.wait(&run, max_wait)` gives `Ok(WaitAnswer::Completed(value))`, `Ok(WaitAnswer::StillOpen(..))`, `Err(WaitError::Failed(error))`, `Err(WaitError::NotCompleted(..))` or `Err(WaitError::NotRead(..))`. `Duration::ZERO` reads the current answer once.

## Reads and Commands of a Run

<a id="workflowhandle"></a>

```rust
use perennial::{Client, DurableRunRef, Reason, ChangeWaitAnswer, WaitAnswer};

pub async fn read_state(app: &Client, run: &DurableRunRef<OrderInput, Receipt, perennial::NoError>) -> String {
    match app.state(run).await {
        Ok(state) => format!("{} {}", state.workflow_name, state.state),
        Err(reason) => format!("not read: {} (retry: {})", reason.code(), reason.retry()),
    }
}
```

- Reads: `app.state(&run)` gives `Ok(TaskRunFacts)` for a task or `Ok(WorkflowRunFacts)` for a workflow; `app.input(&run)` gives the typed input; `app.attempts(&task_run)` gives `AttemptFacts`; `app.steps(&workflow_run, PageRequest::first(n))` gives step facts; `app.step(&workflow_run, step, Definition::definition())` gives one step or node; `app.step(&graph_run, node, SIGNAL)` gives one signal wait node; `app.history(&run, page)` gives the events; `app.published(&run, VALUE)` gives `PublishedReadAnswer`; `app.end_hooks(&workflow_run)` gives `EndHooksReadAnswer`; `app.workflow_run(&id)` gives `EncodedWorkflowRunRef`; `app.run_for_key(Definition::definition(), "key")` gives `RunForKeyAnswer`.
- Waits for other changes: `app.wait_change(&run, max_wait)`, `app.wait_change_after(&run, &token, max_wait)` (gives `ChangeWaitAnswer::Seen` or `NoChangeYet`), `app.wait_published` and `app.wait_published_after` (gives `PublishedWaitAnswer::Seen`, `NoNewValueYet` for an open run or `NoMoreValues` for a run that ended), `app.wait_reply`, `app.wait_output(&run, after, max_wait)`.
- Commands: `app.pause(&run, reason)`, `app.resume(&run, reason)`, `app.cancel(&run, RunningSteps::StopRunningSteps, reason)`, `app.fail(&run, RunningSteps::LetRunningStepsFinish, reason)`, `app.request_end(&run, window, reason)`, `app.unblock(&run, &quarantine_id, reason)` and `app.move_to_version(&run, version, reason)`. `request_end` and `move_to_version` take only a `DurableRunRef`: a graph run does not compile there. Allowed commands depend on the state: read `app.state(&run).await?.allowed_commands`. A run that is ending takes only a cancel. When it was quarantined while it was ending, it also takes `unblock`.
- A command gives `CommandOutcome::Applied { applied_at }`, `AlreadyInTargetState`, `NotApplied(reason)` or `MaybeApplied(maybe)`. A command sets a state: after `MaybeApplied`, the same command again is safe, and its answer shows whether the first call was applied. `app.repeat` does not take `MaybeApplied`. See [The Same Call Again](/perennial/tasks/errors/#the-same-call-again). `request_end` gives `RequestEndOutcome::EndRequestRecorded` or `EarlierEndRequestKept` (each with `window_ends_at`), and `move_to_version` gives `VersionMoveOutcome::VersionMoveRecorded`, in place of `Applied` and `AlreadyInTargetState`. The `reason` of a command, a rerun and a schedule write is 1 to 1,024 bytes.
- A run that panics in its body, or whose replay differs, is quarantined, not failed. Fix the cause and `unblock` it. See [Monitoring and Operations](/perennial/rust/monitoring/monitoring-queries/).

## Check Cases of a Dynamic Builder

`GraphSpec::new(execution, deadline, check_input)` takes one check input, and `.check_input(input)` adds more (1 to
100 in all). `perennial::check(&definitions)` runs the builder on each check input and validates the nodes, joins and
end with no database. A builder that fails on a check input gives the check problem `GRAPH_BUILDER_RAISED_ON_CHECK_INPUT`.
A static node input above the stored value limit of the cluster gives `NODE_INPUT_TOO_LARGE`.
A node of another builder gives `NODE_OF_ANOTHER_BUILDER`, and a stand-in that the builder reads gives
`NODE_VALUE_USED_OUTSIDE_INPUT`. Child graphs that start each other with no end give `CHILD_NESTING_CANNOT_END`. A problem
of a node names the line of the builder call that made the node.
A body that the scan cuts short gives `BODY_SCAN_BOUND_REACHED` as a finding. With no `.other_target`, `create` refuses it with `WAIT_TARGETS_NOT_DECLARED`.

The nodes, field tokens and data flow are on [Typed Node Builder](/perennial/rust/concepts/workflows/typed-node-builder/).
A node whose run is a child workflow is on [Subworkflows](/perennial/rust/concepts/workflows/subworkflows/).
