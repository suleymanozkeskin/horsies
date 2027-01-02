# Workflows: graphs and durable functions

Perennial has two forms of workflow. Both run on one engine, share one run model, and compose in both directions.

| | Graph | Durable function |
|---|---|---|
| You write | A builder that makes nodes from the input. | A body that calls steps, waits and sleeps in code. |
| Shape | A DAG known when the run starts. | Any control flow. A replay rebuilds the state from recorded steps. |
| Joins and branches | `AllOf`, `AnyOf`, `QuorumOf` on nodes. | `if`, `match`, loops, `wait_first!`, `wait_all`. |
| Definition | `impl Graph for X`, with `#[perennial::workflow]` | `impl DurableFunction for X`, with `#[perennial::workflow]` |
| Ref type | `GraphRunRef` | `DurableRunRef` |

Use a graph when the structure is data: fan-out over a list, a fixed pipeline, joins.
Use a durable function when the next step depends on a result, a signal or a time.
Tasks are the steps of both. See `tasks.md` for tasks, sends and waits.

All names import from the crate root: `use perennial::{...}`.

## Graphs

```rust
use std::time::Duration;

use perennial::{
    AllOf, Attempt, AttemptStop, Execution, Graph, GraphBuilder, GraphEnd, GraphSpec, PerennialError, NoError,
    NodeOutcome, NodeOutcomeValue, StepError, Task, TaskSpec, outcomes_of,
};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Item {
    pub sku: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Basket {
    pub skus: Vec<String>,
}

#[derive(Debug, Clone, PerennialError, Serialize, Deserialize)]
pub enum StockError {
    #[perennial(code = "OUT_OF_STOCK")]
    OutOfStock { sku: String },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SizesInput {
    pub sizes: Vec<NodeOutcomeValue<i64, StockError>>,
}

pub struct CheckStock;

#[perennial::task]
impl Task for CheckStock {
    const NAME: &'static str = "check_stock";
    type Input = Item;
    type Output = i64;
    type Error = StockError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30))
    }

    async fn run(_attempt: Attempt, input: Item) -> Result<i64, AttemptStop<StockError>> {
        if input.sku.starts_with('x') {
            return Err(StockError::OutOfStock { sku: input.sku }.into());
        }
        Ok(input.sku.len() as i64)
    }
}

#[derive(Debug, Clone, PerennialError, Serialize, Deserialize)]
pub enum SumError {
    #[perennial(code = "SIZE_NOT_KNOWN")]
    SizeNotKnown,
}

pub struct SumSizes;

#[perennial::task]
impl Task for SumSizes {
    const NAME: &'static str = "sum_sizes";
    type Input = SizesInput;
    type Output = i64;
    type Error = SumError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30))
    }

    async fn run(_attempt: Attempt, input: SizesInput) -> Result<i64, AttemptStop<SumError>> {
        let mut total = 0;
        for outcome in input.sizes {
            match outcome.into_inner() {
                NodeOutcome::Completed(size) => total += size,
                // an out-of-stock item adds nothing
                NodeOutcome::Failed(StockError::OutOfStock { .. }) => {}
                // a total without this size would look complete
                NodeOutcome::NotCompleted(_) | NodeOutcome::Failed(_) | NodeOutcome::NodeNotEnded(_) => {
                    return Err(SumError::SizeNotKnown.into());
                }
            }
        }
        Ok(total)
    }
}

pub struct BasketTotals;

#[perennial::workflow]
impl Graph for BasketTotals {
    const NAME: &'static str = "basket_totals";
    const VERSION: u16 = 1;
    type Input = Basket;
    type Output = i64;

    fn spec() -> GraphSpec<Self> {
        let two_items = Basket { skus: vec!["a".to_owned(), "bb".to_owned()] };
        GraphSpec::new(Execution::Shared, Duration::from_secs(3_600), two_items)
            .check_input(Basket { skus: Vec::new() })
    }

    fn build(g: &mut GraphBuilder, input: Basket) -> GraphEnd<i64> {
        let stock_nodes: Vec<_> = input
            .skus
            .into_iter()
            .enumerate()
            .map(|(index, sku)| g.task(format!("stock_{index}"), CheckStock::node_call(Item { sku })))
            .collect();
        let total_call = SumSizes::node_call(SizesInput { sizes: outcomes_of(&stock_nodes) });
        let total = if stock_nodes.is_empty() {
            g.task("total", total_call)
        } else {
            g.task_after("total", total_call, AllOf::new().all_ended(&stock_nodes))
        };
        g.end(&total, AllOf::new().completed(&total))
    }
}
```

Rules of a graph:

- Required: `NAME`, `VERSION`, the execution word, the deadline (`RunDeadline::NoDeadline` is a written choice; a workflow with a `WhenFull::Wait` run limit takes a finite deadline: `LIMITED_WORKFLOW_WITHOUT_DEADLINE`) and one check input. `GraphSpec::new(execution, deadline, check_input)` takes them. `.check_input(..)` adds more (1 to 100 in all).
  `perennial::check` runs the builder on each check input and validates the graph, with no database.
- The builder is pure. `#[perennial::workflow]` scans the `build` body at compile time and refuses a clock read (`GRAPH_BUILDER_READS_CLOCK`). It reads no database or other outside state either: the builder can run again later for the same run, so such a read can give another graph, and no check sees it. It returns `g.end(..)`.
- A node id is unique in the graph (1 to 255 bytes). A graph has at most 10,000 nodes.
- Nodes: `g.task(id, call)`, `g.task_after(id, call, join)`, `g.child(id, call)`, `g.child_after(id, call, join)`,
  `g.signal_wait(id, SIGNAL.arrival(), until)`, `g.sleep(id, until)`, `g.join(id, join)`, `g.publish_as(&node, VALUE)`.
  When `until` of a signal wait passes first, the node fails with `SIGNAL_WAIT_TIMED_OUT`. A node that needs its value is skipped, and a join with `.ended(&node)` goes on.
  A `_after` form has a `waits_for` join. A `_with_end_hooks` form takes end hooks. A task node takes the start bound of its call (`NodeCall::start_by`). A `NodeCall` (`Task::node_call(input)`) also takes `.priority(..)`, `.queue(..)` and `.among(..)`. A child node takes a child call (`Flow::child_call(input)`) with `.deadline(..)`, `.priority(..)` and `.among(..)`. Neither has `delay` or `retention`: use `g.sleep`, and a node keeps the retention of its run. A node queue is a queue that a task or a workflow of `Definitions` names; `perennial::check` and `Client::create` refuse another one with `NODE_QUEUE_NOT_IN_DEFINITIONS`. The check reads the nodes that the check inputs build. A node that only another input builds is found at run time.
- A node with no `waits_for` runs at once. A node whose join can never hold is skipped.
- Data flows through inputs: `node.value()` stands for the output of a node that completes (`NodeValue<T>`); `node.outcome()` stands for its outcome (`NodeOutcomeValue<T, E>`).
  `values_of(&nodes)` and `outcomes_of(&nodes)` stand for a vector in order. Use them only as a field of the input of a later node.
  In the body of the later node, `value.into_inner()` gives the real value. Any other use of a stand-in is a defect (`NODE_VALUE_USED_OUTSIDE_INPUT`).
  A node whose input reads `value()` or `outcome()` of another node lists that node in its `waits_for` join (`NODE_INPUT_NOT_A_DEPENDENCY`).
  For `value()`, the join must also need that node to complete (`NODE_VALUE_NOT_REQUIRED_BY_WAITS_FOR`): use `.completed(&node)` or `.all_completed(&nodes)`.
  For `outcome()`, use `.ended(&node)` or `.all_ended(&nodes)`, or a failure skips the reader.
- Joins: `AllOf::new()`, `AnyOf::new()`, `QuorumOf::new(min)`. Add members with `.completed(&node)` (needs it to complete), `.ended(&node)` (any end), `.all_completed(&nodes)`, `.all_ended(&nodes)` and `.join(other_join)`.
- `NodeOutcome<T, E>` is an enum: `Completed(value)`, `Failed(error)`, `NotCompleted(not_completed)` or `NodeNotEnded(..)`. `not_completed.reason` is a `NodeEndReason`: `BuiltInFailure`, `FailedOutcomeReturned`, `Cancelled`, `DeadlinePassed` or `NodeSkipped`. A child-graph node adds `EndJoinNotMet`. `NotCompleted` is `#[non_exhaustive]`: a pattern ends with `..`.
- `g.end(&node, join)`: the node is a task, a child or a signal wait (a sleep and a join have no value). Every sink node must be in the join (`SINK_NODE_NOT_IN_END_JOIN`). If the join cannot hold, Perennial skips the nodes that did not start, the running attempts finish, and then the run ends `NotCompleted` with `EndJoinNotMet`.
  A node behind `.ended(&x)` is refused when the end join needs `x` to complete, directly or through a later node (`ENDED_NODE_REQUIRED_BY_END_JOIN`): it never runs after a failure of `x`. For a cleanup node, end with `g.end(&cleanup, AllOf::new().completed(&cleanup).ended(&report))`.
- A graph signal takes no reply (`Signal<P, Infallible>`). A graph cannot wait for the end request.
- A graph declares no error: its `wait` has `NoError`.

## Durable functions

A durable function is a type with an `async fn run(ctx: WorkflowContext, input)` body. Every call on `ctx` is recorded. A replay returns the recorded answer.
The body must be deterministic: read no clock, randomness, environment, file, network or database directly.
**This holds for every helper that the body calls, at every depth.** The compile-time scan reads the body of `run` only, and no helper.
Give a helper the value from `ctx`: `make_invoice(&order, ctx.now().await)`, not `Utc::now()` inside `make_invoice`. A helper does no I/O.
A helper that breaks this rule makes another value on each replay. The run is then quarantined: `STEP_INPUT_CHANGED` for another step input, `JOURNAL_MISMATCH` for another call. I/O in a helper happens again on each replay, and nothing reports it.
`app.ops().replay_test(max_runs)` finds such open runs before a deploy.
The input of a step uses ordered collections: `BTreeSet` and `BTreeMap`, not `HashSet` and `HashMap`. A `HashSet` or a `HashMap` gives its entries in another order at each replay, so the replay quarantines the run with `STEP_INPUT_CHANGED`. The same holds for the value of a child, a send, a start, a signal, a publish and a reply.
A keyed call compares the JSON text too: use ordered collections in the input of a keyed send or start, and in the payload of a signal with a dedup key. A task output and a value of `ctx.record` are not compared.
`#[perennial::workflow]` scans the body at compile time and gives one compile error per finding (`DURABLE_BODY_READS_CLOCK`, `DURABLE_BODY_CALLS_NETWORK`, and others).
The scan reads the written call paths. It does not follow an alias or a helper function. Put side effects in tasks.

```rust
use std::time::Duration;

use perennial::{
    BoundedWaitAnswer, DurableFunction, DurableFunctionSpec, RunStop, Signal, WorkflowContext,
};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Approval {
    pub by: String,
}

pub const APPROVAL: Signal<Approval, String> = Signal::new("approval", 5);

#[derive(Debug, Clone, PerennialError, Serialize, Deserialize)]
pub enum Rejected {
    #[perennial(code = "NO_APPROVAL")]
    NoApproval { hours: u32 },
    #[perennial(code = "TOO_SLOW")]
    TooSlow { minutes: u32 },
}

pub struct OrderFlow;

#[perennial::workflow]
impl DurableFunction for OrderFlow {
    const NAME: &'static str = "order_flow";
    const VERSION: u16 = 1;
    type Input = Basket;
    type Output = i64;
    type Error = Rejected;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, Duration::from_secs(2 * 86_400)).signal(APPROVAL)
    }

    async fn run(ctx: WorkflowContext, input: Basket) -> Result<i64, RunStop<Rejected>> {
        let total = ctx.run_child(BasketTotals::child_call(input)).await?;
        match ctx.wait(APPROVAL.arrival(), Duration::from_secs(4 * 3_600)).await {
            BoundedWaitAnswer::Member(received) => {
                ctx.reply(&received, format!("approved by {}", received.payload.by)).await;
            }
            BoundedWaitAnswer::TimeReached(_) => return Err(Rejected::NoApproval { hours: 4 }.into()),
        }
        ctx.sleep(Duration::from_secs(600)).await;
        Ok(total)
    }
}
```

Rules of a durable function:

- Required: `NAME`, `VERSION` (1 to 32,767), the execution word and the deadline (`DurableFunctionSpec::new(execution, deadline)`; `RunDeadline::NoDeadline` is a written choice).
  Spec options: `.queue`, `.retention`, `.signal`, `.publish`, `.end_hook`, `.run_limit`, `.patch`, `.max_steps_per_segment` (1 to 10,000, default 1,000), `.other_target`.
  A segment holds at most `max_steps_per_segment` steps. A run past that limit is quarantined (`SEGMENT_FULL`). Read `ctx.segment_steps_left()`, and roll over with `ctx.new_segment` before the limit.
  A workflow with a `WhenFull::Wait` run limit takes a finite deadline (`LIMITED_WORKFLOW_WITHOUT_DEADLINE`).
- A body returns `Result<T, RunStop<E>>`. `Ok(value)` completes the run. `Err(error.into())` ends it with a declared error.
  `Err(failure.into())` ends it failed with a step or a child that did not complete as the cause.
- `?` on the outcome of a step or a child passes its failure up: a declared error ends the run with that error, and a step that did not complete is the cause of the end.
  It compiles when the step declares the error type of the run, or no error (`NoError`). For another error type, match `StepError::Failed(error)` and say what it means for the run.
- The failed outcome of a `ctx` call (`Err(reason)` of `ctx.send`, `ctx.state`, ...) converts with `?` into `RunStop::CallFailed`. The run ends failed with `FailedOutcomeReturned`.
- A body that does not look at an outcome does not compile (`#[must_use]`). `let _ = outcome;` is the one deliberate discard.
- A body makes one `ctx` call at a time. A call that comes while another one runs (`tokio::join!`, a spawned task) quarantines the run with `WORKFLOW_CODE_RAISED`. To run steps beside each other, use `ctx.start_step` and `ctx.wait_all`.
- A `ctx` call with no `InvalidCall` outcome panics when Perennial refuses it, for example a sleep of zero or a step input that serde cannot encode. The run is quarantined with `WORKFLOW_CODE_RAISED`, also when the body catches the panic.
- A durable function has no cancel grace. Cleanup time belongs on the tasks that do the work.
- When the body returns, Perennial stops every step that is still open (a member that lost a `wait_first!` too): waiting steps are cancelled, running steps get a stop request, and a child follows its `ChildAtParentEnd`. A running step gets its stop request in the next wake-up after the run is `Ending`, also after a cancel and at the deadline. A body that returns before that keeps its value, and its step ends `Completed`. For work that goes on after the run, use `ctx.send` or `ctx.start`.
- Use ordered collections (`Vec`, `BTreeMap`, `BTreeSet`) in the input of a call on `ctx`. A `HashMap` or a `HashSet` has another order in each process: the replay sees another input, and the run is quarantined (`STEP_INPUT_CHANGED` for a step).
- `BlockingDurableFunction` is the blocking twin: an `fn run(ctx: blocking::WorkflowContext, ..)` body. It suspends by unwinding, so a destructor (`Drop`) in the body does not call `ctx`. `Client::create` and the `check` command refuse a build with `panic = "abort"` (`PANIC_STRATEGY_IS_ABORT`), and each blocking durable function under it (`BLOCKING_DURABLE_BODY_NEEDS_PANIC_UNWIND`): a panic of a body would end the process.

### Steps, children and waits

| Call | Meaning |
|---|---|
| `ctx.run_step(Task::step_call(input)).await` | Run a queued task, wait for its end. `Task::step_call(input)` gives a `StepCall`: it takes `.start_by(..)`, `.priority(..)` and `.among(..)`, and it has no `delay`, `queue` or `retention`. Gives `StepOutcome<T, E>`: `Ok(value)`, `Err(StepError::Failed(e))` or `Err(StepError::NotCompleted(..))`. |
| `ctx.start_step(call).await` | Start a step with no wait. Gives a `Pending`. |
| `ctx.start_steps(calls).await` | Start one step for each `StepCall` of a `Vec` (1 to 10,000 calls of one task). Gives their `Pending` in the same order: pass them to `wait_all_list`. A refused call is a failed step; the others start. Above 1,000 steps in a segment, raise `.max_steps_per_segment`. |
| `ctx.run_inline_step(Task::inline_call(input)).await` | Run a short task in the seat of the wake-up. No queue, no deadline, no priority. The retry policy of the task applies. `check` refuses an inline step of an isolated task (`INLINE_STEP_ISOLATION_REFUSED`), of a task with a run limit (`INLINE_STEP_OF_LIMITED_TASK`), of a task that publishes a value (`INLINE_STEP_TASK_PUBLISHES_VALUE`), and of a task whose timeout is not below the wake-up time limit (`INLINE_STEP_TIMEOUT_NOT_BELOW_WAKE_UP_TIME_LIMIT`). |
| `ctx.run_database_step(DbTask::call(input)).await` | Run a `DatabaseStepTask` inside the step transaction (see the example below). Its writes commit once, together with the record of the step. A shared group with `database_step_connections(0)` runs none; with no setting the group has the connections that it needs. |
| `ctx.run_child(call).await` | Start a child workflow (graph or durable) and wait. Nesting depth is at most 32. |
| `ctx.start_child(call, ChildAtParentEnd::Cancel).await` | Start a child with no wait. Gives a `ChildPending` with `run` as the child's typed run ref. `ChildAtParentEnd::KeepRunning` lets it outlive the parent. A signal to the parent is never routed to the child; forward with `ctx.signal(&pending.run, SIGNAL.with(payload)).await`. |
| `ctx.wait(member, until).await` | One member: a signal, the end request, a pending step or child, or a `ChangeOf`. The answer is `BoundedWaitAnswer::Member(x)` or `TimeReached`. |
| `wait_first!(ctx, until = bound, { name = member => .., timeout => .. })` | The first of 2 to 8 named members, or `until`. The rules stand below the table. |
| `ctx.unfinished(Unfinished::Stop).wait(member, until).await`, `ctx.unfinished(Unfinished::Stop).wait_first_list(vec, until).await` | As `wait` and `wait_first_list`, and the open steps and children that have not finished are stopped. The answer comes when they have ended. |
| `ctx.wait_first_list(vec, until).await` | The first of a vector of members of one type, or `until`. The answer is `FirstOfList::First { index, answer }` or `TimeReached`. |
| `ctx.wait_all((p1, p2, ...)).await` | Every pending member (1 to 8). Gives a tuple of their outcomes. |
| `ctx.wait_all_until((p1, p2), until).await`, `wait_all_or_signal` | The same with a time bound, or with an early member (`EndRequest::arrival()`). |
| `ctx.wait_all_list(vec).await` | A vector of 1 to 10,000 pending steps or children of one type. `_until` and `_or_signal` forms exist. |
| `ctx.sleep(until).await` | Suspend with no worker seat. `until` is a `Duration` or an instant. |
| `ctx.stop_steps((p1, ..)).await`, `stop_steps_list(vec)` | Stops 1 to 1,000 open steps or children, and waits until each one has ended. An empty or a longer list quarantines the run: stop a longer list in parts. |
| `ctx.now().await`, `ctx.new_id().await`, `ctx.record(closure).await` | Recorded time, UUID and value. The closure does no I/O and calls no Perennial. |
| `ctx.patch_applies(PATCH).await` | True in a run that first asks for the patch on a build that has it. False in a run whose record already goes past that first call. Each later call gives the same answer, until a new segment. |
| `ctx.new_segment::<D>(input)` | Continue in a fresh record with the same run id (long-lived loops). It gives `Result<NewSegment, NewSegmentReason>`: on `Ok(segment)` return `Err(segment.into())`. With open steps it gives `NewSegmentReason::NewSegmentWithOpenSteps`: wait for or stop them first. An input over the size limit of a stored value gives `VALUE_TOO_LARGE`: the size is known when the body has returned, so Perennial records the refusal and runs the body again at once. Return the segment right after the call: a body that makes another `ctx` call between the two is held (`WORKFLOW_CODE_RAISED`) when the input is over the limit. `ctx.segment_steps_left()` gives the steps left in the segment. |

Rules of `wait_first!`:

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

Wait members: `Signal::arrival()`, `Signal::arrival_matching(key)`, `EndRequest::arrival()`, `ChangeOf::end(&run)`, `ChangeOf::state(&run)`,
`ChangeOf::published(&run, VALUE)`, `ChangeOf::reply(&signaled)`, and a `Pending` of a started step or a `ChildPending` of a child.
Name with `.other_target(Definition::definition())` the definition of each run that the body reads (`ctx.state`, `ctx.published`) or watches with `ChangeOf`. `check` refuses a body that does so with no `.other_target` (`WAIT_TARGETS_NOT_DECLARED`). It also refuses a call that writes a definition that the list does not have (`ctx.state(&ChargeCard::ref_of(run_id))`). A ref whose definition the call does not write is checked at run time: the run is quarantined with `OBSERVED_RUN_NOT_IN_DEFINITIONS`.
Every `ctx` call that makes a run or sends a signal (`ctx.send`, `ctx.start`, `ctx.signal`, ...) is recorded. It gives `Result<answer, reason>`: a recorded call has no `Maybe`. A refused argument of `ctx.send`, `ctx.start` or `ctx.signal_or_start` is recorded as `InvalidCall` with its code and `field` (for example `DEADLINE_NOT_AFTER_DUE_TIME` at `start_by`); the replay gives the same refusal. A durable body also has the commands `ctx.cancel`, `pause`, `resume`, `unblock`, `fail`, `request_end` and `move_to_version` on another run; they are recorded too.

```rust
pub struct Double;

#[perennial::task]
impl Task for Double {
    const NAME: &'static str = "double";
    type Input = Item;
    type Output = i64;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30))
    }

    async fn run(_attempt: Attempt, input: Item) -> Result<i64, AttemptStop<NoError>> {
        Ok(input.sku.len() as i64 * 2)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Pair {
    pub left: String,
    pub right: String,
}

pub struct ParallelSizes;

#[perennial::workflow]
impl DurableFunction for ParallelSizes {
    const NAME: &'static str = "parallel_sizes";
    const VERSION: u16 = 1;
    type Input = Pair;
    type Output = i64;
    type Error = Rejected;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, Duration::from_secs(3_600))
    }

    async fn run(ctx: WorkflowContext, input: Pair) -> Result<i64, RunStop<Rejected>> {
        let first = ctx.start_step(Double::step_call(Item { sku: input.left })).await;
        let second = ctx.start_step(Double::step_call(Item { sku: input.right })).await;
        match ctx.wait_all_until((first, second), Duration::from_secs(300)).await {
            BoundedWaitAnswer::TimeReached(_) => Err(Rejected::TooSlow { minutes: 5 }.into()),
            BoundedWaitAnswer::Member((left, right)) => Ok(left? + right?),
        }
    }
}
```

A database step task writes your tables and the record of the step in one transaction. The tables are in the Perennial database. `tx.connection()` runs a statement in that transaction. Set the timeout below the wake-up time limit (`check` does not compare them). The commit of the step takes the `synchronous_commit` of the server, also after `SET LOCAL synchronous_commit = off` in the body:

```rust
use perennial::{CallerTransaction, DatabaseStepSpec, DatabaseStepStop, DatabaseStepTask};

#[derive(Debug, Clone, PerennialError, Serialize, Deserialize)]
pub enum LedgerError {
    #[perennial(code = "STATEMENT_FAILED")]
    StatementFailed { detail: String },
}

pub struct CountSku;

impl DatabaseStepTask for CountSku {
    const NAME: &'static str = "count_sku";
    type Input = Item;
    type Output = u64;
    type Error = LedgerError;

    fn spec() -> DatabaseStepSpec<Self> {
        DatabaseStepSpec::new(Duration::from_secs(5))
    }

    async fn run(tx: &mut CallerTransaction<'_>, input: Item) -> Result<u64, DatabaseStepStop<LedgerError>> {
        let answer = tx
            .connection()
            .execute("SELECT $1", &[input.sku.into()])
            .await
            .map_err(|failed| LedgerError::StatementFailed { detail: failed.to_string() })?;
        Ok(answer.row_count.unwrap_or(0))
    }
}
```

- List it with `.database_step_task::<CountSku>()`. A durable body runs it with `ctx.run_database_step(CountSku::call(item)).await`.
- `execute(sql, params)` gives a `StatementAnswer`: `rows` (the values of each row) and `row_count` (`None` for a command with no count). A parameter and a value are an `SqlValue`: `input.cents.into()` makes one, and `None` makes `Null`. One statement answers at most 10,000 rows. Cast a value of another type, and an array, in the SQL (`$1::numeric`, `ids::text`).
- `?` gives back a declared error or the refusal of a call of `tx` (`tx.now().send(call).await?` ends the step with `FAILED_OUTCOME_RETURNED`).
- A failed statement gives `DatabaseStatementFailed`. Its `cause` is `RefusedByDatabase { sqlstate }`, `ConnectionLost` (the next wake-up runs the body again) or `RefusedByEngine { code }`.
- A returned error, a panic or the timeout rolls the writes back. After a failed statement, return an error, never `Ok`: nothing of the transaction can commit. A deadlock, a serialization failure (SQLSTATE class 40) and a lost connection need no retry policy: they use no attempt, and the next wake-up runs the body again, whatever the body returned.
- The step runs at READ COMMITTED, and the body cannot raise the level (PostgreSQL refuses it with `25001`). When a write depends on rows that the body read, lock them with `SELECT ... FOR UPDATE`. For rows that do not exist yet, use a unique constraint or `pg_advisory_xact_lock`.
- The body can run again after a lost connection, so it does nothing but SQL and the calls of `tx.now()` and `tx.after_commit()`. A send or a start of `tx.now()` exists if and only if the step commits.

### Signals

- Declare a signal as a constant: `const APPROVAL: Signal<Approval, String> = Signal::new("approval", 5)`. The first type is the payload, the second is the reply type.
  `Signal<P, Infallible>` takes no reply. The buffer limit is 1 to 10,000. List the signal in `.signal(APPROVAL)` of each workflow that waits for it.
- Send: `app.signal(&run, APPROVAL.with(payload)).await`. `.dedup_key("d")` makes a repeat of the same signal write nothing (`SignalDelivery::Duplicate`). The same key with another payload gives `NotSignaled` with `SIGNAL_DEDUP_KEY_CONFLICT`.
  A buffered signal waits until a wait takes it. A signal to an ended run gives `NotSignaled` with `RunAlreadyEnded`. A payload that serde cannot encode gives an `InvalidCall` with `PAYLOAD_REFUSED`. A signal to a run whose buffer for that name is full gives `NotSignaled` with `SIGNAL_BUFFER_FULL`. Nothing is written; send it again after a wait took one. A run that is ending gives `SIGNAL_REFUSED_WORKFLOW_RUN_ENDING`.
- A signal with a dedup key is a keyed write: `app.signal` gives a `KeyedSignalOutcome` in place of a `SignalOutcome`.
- `app.signal_or_start(call, Once::keep(..), SIGNAL.with(payload))` signals the open run of the key, or starts a run with the key and the signal when the key names no run. It gives `SignaledOpenRun` or `StartedWithSignal`. It does neither, and gives `NotSignaledOrStarted`, when the run of the key is ending (`KEY_RUN_ENDING`), when it ended and its `keep` has not passed (`KEY_RUN_ENDED_INSIDE_WINDOW`), or when it ended and the key is kept for ever (`KEY_RUN_ENDED_KEY_KEPT_FOREVER`). A refused call stores nothing, so its payload is lost. The window also counts after a failed run. When the next signal after an end must start a new run, give `Once::keep(key, Duration::ZERO)`. Of these three codes, only `KEY_RUN_ENDING` is then left: it is short, so make the call again. With `Duration::ZERO`, send the signal with no `.dedup_key`. Then `app.repeat(maybe)` repairs a lost reply. With a dedup key the repair is the same call again, and after the end of the run that call starts a new run with the signal once more.

  The repair of a lost reply:

  | Call | Outcome | Repair |
  |---|---|---|
  | `app.signal(&run, S.with(p))` | `MaybeSignaled` | `app.repeat(maybe)` only |
  | `app.signal(&run, S.with(p).dedup_key(k))` | `MaybeKeyedSignaled` | The same call again, or `app.repeat(maybe)` |
  | `app.signal_or_start(call, key, S.with(p))` | `MaybeSignaledOrStarted` | `app.repeat(maybe)` only |
  | `app.signal_or_start(call, key, S.with(p).dedup_key(k))` | `MaybeSignaledOrStarted` | The same call again only. After an applied first call it answers `SignaledOpenRun` with `SignalDelivery::Duplicate`. |

- A reply: the body calls `ctx.reply(&received, value)` once. A second reply is a defect. The sender calls `app.wait_reply(&signaled, max_wait)`.
  A signal with a reply goes only to a durable function.
  The answer is `Ok` with `ReplyWaitAnswer::Replied(value)`, `ReplyNotComing(..)` (the run ended and will not reply) or `StillOpen(..)`, or `Err(reason)`. A receiving run that is not in the database gives the reason `RunNotFound`, `RunNotFoundMayStillCommit`, `RunDroppedByRetention` or `RunDroppedOutsideRetention`.
- A match key routes a signal to the wait with the same key. Declare it: `const PAID: Signal<Paid, Infallible, MatchKeyRequired> = Signal::new("paid", 5).match_key_required()`. Each send and each wait then gives the key: `PAID.with_match_key(payload, "order-1")`, `PAID.arrival_matching("order-1")`. A signal with no such declaration has `with` and `arrival()` only. A call of the other form does not compile.
- A body that accepts the end request (`EndRequest::arrival()` as a member) returns `Err(requested.end_run_cancelled())`: the run ends cancelled.

### Published values

`const STAGE: PublishedValue<String> = PublishedValue::new("stage")` declares a named value. A workflow lists it with `.publish(STAGE)` in its spec; the body calls `ctx.publish(STAGE, "packing".to_owned()).await`.
A reader calls `app.published(&run, STAGE)` (latest value, `PublishedReadAnswer::Published(v)` or `NotPublishedYet`) or `app.wait_published(&run, STAGE, max_wait)`.
A graph node can publish its output with `g.publish_as(&node, STAGE)`.

### Versions and patches

A start runs the version that it names, and the run keeps it. A rerun runs the version of its source. Deploy a new version beside the old one: a second type with the same `NAME` and a higher `VERSION`. List both in `Definitions`.
Do not remove a version that has open runs (`VERSION_WITH_OPEN_RUNS_REMOVED`).
Declare a `Patch::new("name")` constant and list it with `.patch(PATCH)` for a small change of an existing body. Branch on `ctx.patch_applies(PATCH).await`. The first call decides the answer for the run, until a new segment: each later call gives the same answer and records nothing. For a second change, declare a second patch.
A replay that finds a different step than the record quarantines the run (see `monitoring.md`). A run input or a recorded value that does not decode into the type of this build quarantines it with `RECORD_UNREADABLE`.
`app.ops().replay_test(max_runs)` finds such runs before a deploy, and `app.ops().check_live()` reports a changed output type of a task, a step or a workflow version (`STORED_OUTCOME_TYPE_CHANGED`).
`app.move_to_version(&run, version, reason)` moves an open durable-function run to another version. A graph run has no version move. The next wake-up replays on that version. A quarantined run has no wake-up until you unblock it, so move it first and then unblock it.
A move to a version that no worker registered gives a `DeployError` with `WORKFLOW_VERSION_NOT_REGISTERED`, also from `ctx.move_to_version`. A later call works after a worker registered it.

```rust
use perennial::Patch;

pub const NEW_PRICING: Patch = Patch::new("new_pricing");

pub struct PricedFlow;

#[perennial::workflow]
impl DurableFunction for PricedFlow {
    const NAME: &'static str = "priced_flow";
    const VERSION: u16 = 1;
    type Input = Basket;
    type Output = i64;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, Duration::from_secs(3_600)).patch(NEW_PRICING)
    }

    async fn run(ctx: WorkflowContext, input: Basket) -> Result<i64, RunStop<NoError>> {
        let cents_per_item = if ctx.patch_applies(NEW_PRICING).await { 200 } else { 100 };
        Ok(cents_per_item * input.skus.len() as i64)
    }
}
```

### End hooks

`.end_hook(EndHook::task(Hook::definition(), Some(start_within)))` in the spec starts a task when the run ends. The task input is `RunEndHookInput<In, T, E>` (a graph: `GraphRunEndHookInput<In, T>`)
with `.run`, `.input`, `.end` and `.end_kind()`. A step hook has `StepEndHookInput`: use `ctx.run_step_with_end_hooks(call, [hook])` and `g.task_with_end_hooks(id, call, [hook])`.
A hook target is a queued task or a workflow (`EndHook::workflow(Target::definition())`). At most 8 hooks per definition. Read them with `app.end_hooks(&run)`.

A plain task has no end hook. Three ways to follow its end:

- For each end, also a timeout, a cancel and used-up retries: make it the one step (`ctx.run_step(..)`) of a durable function with an end hook. Retry, timeout and queue stay on the task. Start it with `app.start`, not with `app.send`. Perennial stores the run of the hook in the transaction that ends the run. A quarantined run has not ended, so its hook has not started.
- For many tasks with the same follow-up, which can come a little later: read `TaskRunEvent::Ended` from the event feed (see `monitoring.md`). It has the run id and not the input, so store the run id in your row. The feed can give an event again.
- For a state that you only show: store the run id in your row and read `app.state(&run)`.

```rust
use perennial::{EndHook, RunEndHookInput};

pub struct AuditEnd;

#[perennial::task]
impl Task for AuditEnd {
    const NAME: &'static str = "audit_end";
    type Input = RunEndHookInput<Basket, i64, Rejected>;
    type Output = ();
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30))
    }

    async fn run(_attempt: Attempt, _input: Self::Input) -> Result<(), AttemptStop<NoError>> {
        Ok(())
    }
}

pub struct AuditedFlow;

#[perennial::workflow]
impl DurableFunction for AuditedFlow {
    const NAME: &'static str = "audited_flow";
    const VERSION: u16 = 1;
    type Input = Basket;
    type Output = i64;
    type Error = Rejected;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, Duration::from_secs(3_600))
            .end_hook(EndHook::task(AuditEnd::definition(), Some(Duration::from_secs(60))))
    }

    async fn run(_ctx: WorkflowContext, input: Basket) -> Result<i64, RunStop<Rejected>> {
        Ok(input.skus.len() as i64)
    }
}
```

## Compose graphs and durable functions

A durable function can run a graph as a child (`ctx.run_child(Graph::child_call(input))`), as `OrderFlow` does above.
A graph can run a durable function as a node (`g.child(id, DurableFunction::child_call(input))`). Nesting goes both ways, to depth 32.

```rust
pub struct WrappedOrder;

#[perennial::workflow]
impl Graph for WrappedOrder {
    const NAME: &'static str = "wrapped_order";
    const VERSION: u16 = 1;
    type Input = Basket;
    type Output = i64;

    fn spec() -> GraphSpec<Self> {
        GraphSpec::new(Execution::Shared, Duration::from_secs(3 * 86_400), Basket { skus: vec!["a".to_owned()] })
    }

    fn build(g: &mut GraphBuilder, input: Basket) -> GraphEnd<i64> {
        let order = g.child("order", OrderFlow::child_call(input));
        g.end(&order, AllOf::new().completed(&order))
    }
}
```

### One run per entity in a graph

A child node takes no key. Choose by what each graph needs:

| Need | Pattern |
|---|---|
| At most one open run per entity, and each graph gets its own run | A run limit per key on the child: `RunLimit::new("per_basket", 1, WhenFull::Wait).per_key("basket_id")`. The node waits in line. The child needs a finite deadline. |
| At most one open run, and skip when one is open | The same with `WhenFull::Refuse`. The node then ends failed with `RUN_LIMIT_FULL`: the join must accept an ended node (`.ended(&node)`). |
| Join the run that is open, and take its result | A small durable function as the child node: it starts the work with a key and waits for its end. |

The limit counts every open run of the definition: children of each graph, starts and schedule fires. The key is an input field that the builder knows, not the output of another node (`RUN_LIMIT_KEY_IS_NODE_REFERENCE`).

```rust
use perennial::{BoundedWaitAnswer, ChangeOf, KeyedStarted, Once, RunEndAnswer};

#[derive(Debug, Clone, PerennialError, Serialize, Deserialize)]
pub enum SharedTotalsFailed {
    #[perennial(code = "SHARED_TOTALS_FAILED")]
    NoResult { cause: String },
}

pub struct SharedTotals;

#[perennial::workflow]
impl DurableFunction for SharedTotals {
    const NAME: &'static str = "shared_totals";
    const VERSION: u16 = 1;
    type Input = Basket;
    type Output = i64;
    type Error = SharedTotalsFailed;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, Duration::from_secs(7_200)).other_target(BasketTotals::definition())
    }

    async fn run(ctx: WorkflowContext, input: Basket) -> Result<i64, RunStop<SharedTotalsFailed>> {
        // Zero: the key is free again when the shared run ends.
        let key = Once::keep(input.skus.join(","), Duration::ZERO);
        let totals = match ctx.start_keyed(BasketTotals::call(input), key).await? {
            KeyedStarted::Started(started) => started.run,
            KeyedStarted::AlreadyStarted(already) => already.run,
            KeyedStarted::KeyConflict(conflict) => {
                return Err(SharedTotalsFailed::NoResult { cause: format!("another input: {}", conflict.run.id()) }.into());
            }
        };
        match ctx.wait(ChangeOf::end(&totals), Duration::from_secs(3_600)).await {
            BoundedWaitAnswer::Member(Ok(RunEndAnswer::Ended(Ok(total)))) => Ok(total),
            other => Err(SharedTotalsFailed::NoResult { cause: format!("{other:?}") }.into()),
        }
    }
}
```

In each graph: `g.child("totals", SharedTotals::child_call(input))`.

- The shared run is no child: a cancel or the end of a graph does not stop it.
- The same key needs the same input, else the answer is a key conflict. So the input holds the entity, and nothing of the graph that asks.

A child outcome adds `EndJoinNotMet` when the child is a graph whose end join was not met (`GraphChildEndReason`, `GraphNodeEndReason`). In the input of a later node, its outcome has the type `NodeOutcomeValue<T, E, GraphNodeEndReason>`. A child runs the version of its type, and it has the retention of the root run of its tree.
`check` refuses four things that never end. `GRAPH_NESTS_ITSELF_WITHOUT_WAITS_FOR`: a graph node starts the same graph with the same input and waits for nothing. `CHILD_NESTING_CANNOT_END`: child graphs that wait for nothing start each other in a chain that comes back to the same graph and input, or that is deeper than 32. `RUN_LIMIT_WAIT_CYCLE`: definitions that hold run limits wait for each other in a cycle. `END_HOOK_CYCLE`: an end hook of a run or of a graph node starts a workflow that leads back to its own workflow, also through a child node of a graph. A target that a durable function may start at run time makes no such cycle.
A step, child or node call that picks its target at run time lists the candidates in the argument of the call: `ctx.run_step(picked.among([TaskA::definition(), TaskB::definition()]))`, also in `g.task` and `g.child`. Without that list `check` refuses the call (`WAIT_TARGETS_NOT_DECLARED`), also beside an `.other_target`. A pick outside the list quarantines the run (`STEP_NOT_IN_DEFINITIONS`; a graph: `GRAPH_BUILD_REFUSED`). `.other_target(Definition::definition())` is for calls that the scan cannot see: a context or a builder that goes to a helper needs one for every target, also when the calls in the helper have an `.among`. The wait edges are the named targets, `.among` and `.other_target`.
A body that reads another run (`ctx.state`, `ctx.published`) or waits on it (`ChangeOf`) declares the definition of that run in `.other_target` too. `check` refuses a body with no `.other_target` at all, and a call that writes a definition that no `.other_target` names. A missing one behind any other ref quarantines the run at the read or the wait (`OBSERVED_RUN_NOT_IN_DEFINITIONS`).
List every child and step (`STEP_CALL_NOT_IN_DEFINITIONS`), the definition of every node (`NODE_DEFINITION_NOT_IN_DEFINITIONS`) and every hook target (`DEFINITION_REFERENCED_NOT_LISTED`) in `Definitions`.

## Start, command and wait

```rust
use perennial::{Client, Reason, SignalOutcome, StartOutcome, WaitAnswer};

pub async fn start_and_approve(app: &Client) -> Result<i64, String> {
    let basket = Basket { skus: vec!["aa".to_owned(), "b".to_owned()] };
    let started = match app.start(OrderFlow::call(basket)).await {
        StartOutcome::Started(started) => started,
        StartOutcome::NotStarted(reason) => return Err(format!("not started: {}", reason.code())),
        StartOutcome::MaybeStarted(maybe) => return Err(format!("start not confirmed: {}", maybe.reason)),
    };
    let approval = APPROVAL.with(Approval { by: "ann".to_owned() });
    match app.signal(&started.run, approval).await {
        SignalOutcome::Signaled(_) => {}
        SignalOutcome::NotSignaled(reason) => return Err(format!("not signaled: {}", reason.code())),
        SignalOutcome::MaybeSignaled(maybe) => return Err(format!("signal not confirmed: {}", maybe.reason)),
    }
    match app.wait(&started.run, Duration::from_secs(30)).await {
        Ok(WaitAnswer::Completed(total)) => Ok(total),
        Ok(WaitAnswer::StillOpen(open)) => Err(format!("still open: {}", open.state)),
        Err(failure) => Err(failure.to_string()),
    }
}
```

- `app.start(call)`, `start_keyed(call, key)`, `start_batch(calls)`, `start_batch_keyed(items)`: the same outcomes as `send`. `.deadline(length)` of a start and of a child call takes a `Duration`; with no call, the run has the deadline of its version. Only a definition can say `RunDeadline::NoDeadline`
  (`Started`, `NotStarted`, `MaybeStarted`; a keyed start also `AlreadyStarted` and `KeyConflict`, and `MaybeKeyedStarted` for a lost reply; `start_batch_keyed` gives `KeyedBatchStarted`). A lost reply of a batch start gives `MaybeBatchStarted`, repaired only with `app.repeat(maybe)`; with keys `MaybeKeyedBatchStarted`, repaired by the same call again or by `app.repeat(maybe)`. The window of a key also counts after a failed run: see "Keyed send" in `tasks.md`. Options are builder calls on the call: `.deadline(..)`, `.delay(..)`, `.priority(n)`, `.retention(..)`. `.retention(..)` must be one that a registered definition uses. Another one gives `NotStarted` with the deploy error `RETENTION_CLASS_NOT_REGISTERED`.
- `app.wait(&run, max_wait)` gives `Ok(WaitAnswer::Completed(value))`, `Ok(WaitAnswer::StillOpen(..))`, `Err(WaitError::Failed(error))`, `Err(WaitError::NotCompleted(..))` or `Err(WaitError::NotRead(..))`.
  A graph run adds `EndJoinNotMet` to the `NotCompleted` reasons.
- Commands: `app.pause(&run, reason)`, `app.resume`, `app.cancel(&run, RunningSteps::StopRunningSteps, reason)`,
  `app.fail(&run, RunningSteps::LetRunningStepsFinish, reason)`, `app.request_end(&run, window, reason)`, `app.unblock(&run, &quarantine_id, reason)`, `app.move_to_version(&run, version, reason)`.
  `request_end` and `move_to_version` take only a `DurableRunRef`: a graph run does not compile there. A pause lets running steps finish.
  `request_end` gives `RequestEndOutcome::EndRequestRecorded` or `EarlierEndRequestKept` (each with `window_ends_at`), and `move_to_version` gives `VersionMoveOutcome::VersionMoveRecorded`, in place of `Applied` and `AlreadyInTargetState`.
  Allowed commands depend on the state: read `app.state(&run).await?.allowed_commands`. A run that is ending takes only a cancel. When it was quarantined while it was ending, it also takes `unblock`.
- A run that panics in its body, or whose replay differs, is quarantined, not failed. Fix the cause and `unblock` it.

## Run it on the test runtime

```rust
use perennial::{
    Definitions, PageRequest, ReplyWaitAnswer, RunFilter, RunSummary, TestRuntime, TestSettings,
};

pub fn workflow_definitions() -> Definitions {
    Definitions::new()
        .task::<CheckStock>()
        .task::<SumSizes>()
        .task::<Double>()
        .task::<AuditEnd>()
        .graph::<BasketTotals>()
        .graph::<WrappedOrder>()
        .durable_function::<OrderFlow>()
        .durable_function::<ParallelSizes>()
        .durable_function::<AuditedFlow>()
        .durable_function::<PricedFlow>()
        .durable_function::<SharedTotals>()
}

pub async fn run_workflow_example(database_url: &str) -> Result<(), Box<dyn std::error::Error>> {
    TestRuntime::run(workflow_definitions(), TestSettings::new(database_url), async |rt| -> Result<(), Box<dyn std::error::Error>> {
        let app = rt.app();

        // a graph with a fan-out: 'xx' is out of stock and adds nothing
        let skus = vec!["a".to_owned(), "bbb".to_owned(), "xx".to_owned()];
        let graph_run = match app.start(BasketTotals::call(Basket { skus })).await {
            StartOutcome::Started(started) => started.run,
            other => return Err(format!("expected Started, got {other:?}").into()),
        };
        rt.run_until_idle(500).await?;
        let WaitAnswer::Completed(total) = app.wait(&graph_run, Duration::ZERO).await? else {
            return Err("the graph is still open".into());
        };
        assert_eq!(total, 4);

        // a durable function: a child graph, a signal with a reply, and a sleep
        let basket = Basket { skus: vec!["aa".to_owned(), "b".to_owned()] };
        let flow_run = match app.start(OrderFlow::call(basket)).await {
            StartOutcome::Started(started) => started.run,
            other => return Err(format!("expected Started, got {other:?}").into()),
        };
        rt.run_until_idle(500).await?;
        let signaled = match app.signal(&flow_run, APPROVAL.with(Approval { by: "ann".to_owned() })).await {
            SignalOutcome::Signaled(signaled) => signaled,
            other => return Err(format!("expected Signaled, got {other:?}").into()),
        };
        rt.run_until_idle(500).await?;
        match app.wait_reply(&signaled, Duration::ZERO).await? {
            ReplyWaitAnswer::Replied(text) => assert_eq!(text, "approved by ann"),
            other => return Err(format!("expected a reply, got {other:?}").into()),
        }
        // the ten-minute sleep ends
        rt.clock().advance(Duration::from_secs(11 * 60)).await?;
        rt.run_until_idle(500).await?;
        let WaitAnswer::Completed(total) = app.wait(&flow_run, Duration::ZERO).await? else {
            return Err("the order flow is still open".into());
        };
        assert_eq!(total, 3);

        // two steps in parallel
        let pair = Pair { left: "aa".to_owned(), right: "bbb".to_owned() };
        let pair_run = match app.start(ParallelSizes::call(pair)).await {
            StartOutcome::Started(started) => started.run,
            other => return Err(format!("expected Started, got {other:?}").into()),
        };
        rt.run_until_idle(500).await?;
        let WaitAnswer::Completed(total) = app.wait(&pair_run, Duration::ZERO).await? else {
            return Err("the parallel run is still open".into());
        };
        assert_eq!(total, 10);

        // two runs of `SharedTotals` share one run of `BasketTotals`
        let shared = Basket { skus: vec!["a".to_owned(), "bbb".to_owned()] };
        let calls = vec![SharedTotals::call(shared.clone()), SharedTotals::call(shared)];
        let batch = match app.start_batch(calls).await {
            perennial::BatchStartOutcome::BatchStarted(batch) => batch,
            other => return Err(format!("expected BatchStarted, got {other:?}").into()),
        };
        rt.run_until_idle(500).await?;
        for started in &batch.answers {
            let WaitAnswer::Completed(total) = app.wait(&started.run, Duration::ZERO).await? else {
                return Err("a shared run is still open".into());
            };
            assert_eq!(total, 4);
        }

        // an end hook and a patch
        let audited_run = match app.start(AuditedFlow::call(Basket { skus: vec!["a".to_owned()] })).await {
            StartOutcome::Started(started) => started.run,
            other => return Err(format!("expected Started, got {other:?}").into()),
        };
        let priced_run = match app.start(PricedFlow::call(Basket { skus: vec!["a".to_owned()] })).await {
            StartOutcome::Started(started) => started.run,
            other => return Err(format!("expected Started, got {other:?}").into()),
        };
        rt.run_until_idle(500).await?;
        let WaitAnswer::Completed(priced) = app.wait(&priced_run, Duration::ZERO).await? else {
            return Err("the priced flow is still open".into());
        };
        assert_eq!(priced, 200);
        let WaitAnswer::Completed(_) = app.wait(&audited_run, Duration::ZERO).await? else {
            return Err("the audited flow is still open".into());
        };
        match app.end_hooks(&audited_run).await? {
            perennial::EndHooksReadAnswer::Found(hook_runs) => assert_eq!(hook_runs.len(), 1),
            perennial::EndHooksReadAnswer::SubjectNotEnded => return Err("the audited flow has not ended".into()),
        }
        Ok(())
    })
    .await
}

pub async fn run_composition_example(database_url: &str) -> Result<(), Box<dyn std::error::Error>> {
    TestRuntime::run(workflow_definitions(), TestSettings::new(database_url), async |rt| -> Result<(), Box<dyn std::error::Error>> {
        let app = rt.app();
        // a graph whose node is a durable function, which runs a graph
        let wrapped = match app.start(WrappedOrder::call(Basket { skus: vec!["a".to_owned()] })).await {
            StartOutcome::Started(started) => started.run,
            other => return Err(format!("expected Started, got {other:?}").into()),
        };
        rt.run_until_idle(500).await?;
        let children = app.ops().list_runs(RunFilter::children_of(&wrapped), PageRequest::first(10)).await?;
        let child = match children.items.first() {
            Some(RunSummary::Workflow(child)) => OrderFlow::ref_of(child.run_id.clone()),
            _ => return Err("the graph has no child run".into()),
        };
        match app.signal(&child, APPROVAL.with(Approval { by: "ann".to_owned() })).await {
            SignalOutcome::Signaled(_) => {}
            other => return Err(format!("expected Signaled, got {other:?}").into()),
        }
        rt.run_until_idle(500).await?;
        rt.clock().advance(Duration::from_secs(11 * 60)).await?;
        rt.run_until_idle(500).await?;
        let WaitAnswer::Completed(total) = app.wait(&wrapped, Duration::ZERO).await? else {
            return Err("the wrapped order is still open".into());
        };
        assert_eq!(total, 1);
        Ok(())
    })
    .await
}
```
