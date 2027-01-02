# Workflows: graphs and durable functions

Perennial has two forms of workflow. Both run on one engine, share one run model, and compose in both directions.

| | Graph | Durable function |
|---|---|---|
| You write | A builder that makes nodes from the input. | A body that calls steps, waits and sleeps in code. |
| Shape | A DAG known when the run starts. | Any control flow. A replay rebuilds the state from recorded steps. |
| Joins and branches | `AllOf`, `AnyOf`, `QuorumOf` on nodes. | `if`, `switch`, loops, `waitFirst`, `waitAll`. |
| Definition | `defineGraph` | `defineDurableFunction` |
| Ref type | `GraphRunRef` | `DurableRunRef` |

Use a graph when the structure is data: fan-out over a list, a fixed pipeline, joins.
Use a durable function when the next step depends on a result, a signal or a time.
Tasks are the steps of both. See `tasks.md` for tasks, sends and waits.

All names import from the top level: `import { ... } from "perennial-engine"`.
An import names each name once per page. Later blocks of a page use the names of the blocks above them.
Give a definition its body with `implement`, and list the result in `Definitions` (see `configs.md`).

## Graphs

```ts
import {
  AllOf, Duration, defineError, defineGraph, defineTask, err, h, implement, ok, outcomesOf,
  RunDeadline,
} from "perennial-engine";
import type { TaskResult } from "perennial-engine";

const Item = h.object({ sku: h.string() });
const Basket = h.object({ skus: h.array(h.string()) });
type Basket = h.infer<typeof Basket>;

const OutOfStock = defineError("OUT_OF_STOCK", h.object({ sku: h.string() }));
type OutOfStock = h.infer<typeof OutOfStock>;
const SizeNotKnown = defineError("SIZE_NOT_KNOWN");
type SizeNotKnown = ReturnType<typeof SizeNotKnown>;

const checkStock = defineTask({
  name: "check_stock",
  input: Item,
  output: h.int(),
  errors: [OutOfStock],
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(30),
});

const SizesInput = h.object({ sizes: h.array(h.nodeOutcome(checkStock)) });

const sumSizes = defineTask({
  name: "sum_sizes",
  input: SizesInput,
  output: h.int(),
  errors: [SizeNotKnown],
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(30),
});

const checkStockBody = implement(checkStock, async (_attempt, input): Promise<TaskResult<number, OutOfStock>> => {
  if (input.sku.startsWith("x")) {
    return err(OutOfStock({ sku: input.sku }));
  }

  return ok(input.sku.length);
});

const sumSizesBody = implement(sumSizes, async (_attempt, input): Promise<TaskResult<number, SizeNotKnown>> => {
  let total = 0;

  for (const outcome of input.sizes) {
    switch (outcome.kind) {
      case "COMPLETED":
        total += outcome.value;
        break;
      case "OUT_OF_STOCK":
        // An out-of-stock item adds nothing.
        break;
      case "NOT_COMPLETED":
      case "NODE_NOT_ENDED":
        // A total without this size would look complete.
        return err(SizeNotKnown());
      default:
        return outcome satisfies never;
    }
  }

  return ok(total);
});

const basketTotals = defineGraph({
  name: "basket_totals",
  version: 1,
  input: Basket,
  output: h.int(),
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.hours(1)),
});

const basketTotalsBody = implement(basketTotals, {
  checkInputs: [{ skus: ["a", "bb"] }, { skus: [] }],
  build(g, input) {
    const stockNodes = input.skus.map((sku, index) => g.task(`stock_${index}`, checkStock, { sku }));
    // A join takes at least one member (`JoinMembers` is a non-empty tuple): with no SKU there is no join.
    const [firstStock, ...otherStocks] = stockNodes;
    const allEnded =
      firstStock === undefined ? undefined : AllOf([firstStock.ended(), ...otherStocks.map((node) => node.ended())]);
    const total = g.task("total", sumSizes, { sizes: outcomesOf(stockNodes) }, { waitsFor: allEnded });

    return g.end({ output: total, completesWhen: AllOf([total]) });
  },
});
```

Rules of a graph:

- Required: `name`, `version`, `input`, `output`, `execution`, `deadline` (`RunDeadline.after(duration)` or `RunDeadline.NO_DEADLINE`; a workflow with a `WAIT` run limit takes a finite deadline: `LIMITED_WORKFLOW_WITHOUT_DEADLINE`). Give the builder and `checkInputs` (1 to 100 sample inputs) to `implement`.
  `perennial check` runs the builder on each sample and validates the graph, with no database.
- The builder is pure. It reads no clock, randomness or environment. `check` finds a clock read only (`GRAPH_BUILDER_READS_CLOCK`): randomness and environment are your duty. It reads no database or other outside state either: the builder can run again later for the same run, so such a read can give another graph, and `check` does not see it. It returns `g.end(...)`.
- A node id is unique in the graph (1 to 255 bytes). A graph has at most 10,000 nodes.
- Nodes: `g.task(id, task, input, { waitsFor, startBy, queue, priority, publishAs, endHooks })`, `g.child(id, workflow, input, { waitsFor, deadline, priority, endHooks })`,
  `g.signalWait(id, signal, { until, matchKey, waitsFor })`, `g.sleep(id, until, { waitsFor })`, `g.join(id, join)`.
  `queue` must be the queue of a definition in `Definitions` (`NODE_QUEUE_NOT_IN_DEFINITIONS`).
  When `until` of a signal wait passes first, the node fails with `SIGNAL_WAIT_TIMED_OUT`. A node that needs its value is skipped, and a join with `node.ended()` goes on.
- A node with no `waitsFor` runs at once. A node whose join can never hold is skipped.
- Data flows through inputs: `node.value()` stands for the output of a node that completes; `node.outcome()` stands for its outcome.
  `valuesOf(nodes)` and `outcomesOf(nodes)` stand for an array in order. Use them only inside the input of a later node.
  A node whose input reads `value()` or `outcome()` of another node lists that node in its `waitsFor` (`NODE_INPUT_NOT_A_DEPENDENCY`).
  For `value()`, the join must also need that node to complete (`NODE_VALUE_NOT_REQUIRED_BY_WAITS_FOR`). For `outcome()`, use `node.ended()`, or a failure skips the reader.
- Joins: `AllOf([...members])`, `AnyOf([...members])`, `QuorumOf(minCompleted, [...members])`. A member is a node (needs it to complete), `node.ended()` (any end) or a join.
- `h.nodeOutcome(definition)` is the schema of a node outcome; use `h.nodeOutcome(signal)` for a signal wait and `h.nodeOutcome()` for a sleep or a join. A value of it has `kind` `"COMPLETED"` (with `value`), the code of a declared error, `"NOT_COMPLETED"` (with `reason`: `BUILT_IN_FAILURE`, `FAILED_OUTCOME_RETURNED`, `CANCELLED`, `DEADLINE_PASSED`, `NODE_SKIPPED`; a child-graph node adds `END_JOIN_NOT_MET`) or `"NODE_NOT_ENDED"`.
- `g.end({ output: node, completesWhen: join })`: the output is a task, a child or a signal wait (a sleep and a join have no value). Every sink node must be in `completesWhen`. If the join cannot hold, Perennial skips the nodes that did not start, the running attempts finish, and then the run ends `NOT_COMPLETED` with the reason `END_JOIN_NOT_MET`.
  A node behind `x.ended()` is refused when `completesWhen` needs `x` to complete, directly or through a later node (`ENDED_NODE_REQUIRED_BY_END_JOIN`): it never runs after a failure of `x`. For a cleanup node, use `{ output: cleanup, completesWhen: AllOf([cleanup, report.ended()]) }`.
- A graph signal takes no reply. A graph cannot wait for the end request.

## Durable functions

A durable function is a normal `async` body. Every call on `ctx` is recorded. A replay returns the recorded answer.
The body must be deterministic: read no clock, randomness, environment, file, network or database directly.
**This holds for every helper that the body calls, at every depth.** The check reads the text of the body only, and no helper.
Give a helper the value from `ctx`: `makeInvoice(order, await ctx.now())`, not `new Date()` inside `makeInvoice`. A helper does no I/O.
A helper that breaks this rule makes another value on each replay. The run is then quarantined: `STEP_INPUT_CHANGED` for another step input, `JOURNAL_MISMATCH` for another call. I/O in a helper happens again on each replay, and nothing reports it.
`app.ops.replayTest({ maxRuns })` finds such open runs before a deploy.
`perennial check` scans bodies for these (`DURABLE_BODY_READS_CLOCK`, `DURABLE_BODY_CALLS_NETWORK`, and others). Put side effects in tasks.
Use no `Promise.all`, `Promise.race` or timer in the body (`DURABLE_BODY_CONCURRENCY_PRIMITIVE`). Use `ctx.startStep` with `ctx.waitAll`, and `ctx.sleep`.
Do not catch and ignore what a `ctx` call throws: a swallowed suspend quarantines the run (`DURABLE_SUSPEND_SWALLOWED`).
A `ctx` call that Perennial refuses and that has no refusal outcome quarantines the run with `WORKFLOW_CODE_RAISED`, also when the body catches the error: a step input that does not fit, an unknown option, a length with a part below one microsecond, a sleep of zero, a second `ctx` call while one runs. A call with a refusal outcome (`ctx.send`, `ctx.start`, `ctx.signal`, ...) gives a refused value as `INVALID_CALL`. An argument of a wrong type (a number for a run ref or for a `Duration`) ends the wake-up there too.

```ts
import { defineDurableFunction, defineSignal } from "perennial-engine";
import type { WorkflowResult } from "perennial-engine";

const Rejected = defineError("REJECTED", h.object({ why: h.string() }));
type Rejected = h.infer<typeof Rejected>;

const Approval = defineSignal({
  name: "approval",
  payload: h.object({ by: h.string() }),
  reply: h.string(),
  bufferLimit: 5,
});

const orderFlow = defineDurableFunction({
  name: "order_flow",
  version: 1,
  input: Basket,
  output: h.int(),
  errors: [Rejected],
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.days(2)),
  signals: [Approval],
});

const orderFlowBody = implement(orderFlow, async (ctx, input): Promise<WorkflowResult<number, Rejected>> => {
  const child = await ctx.runChild(basketTotals, input);

  if (child.kind !== "COMPLETED") {
    return child;
  }

  const approval = await ctx.wait(Approval.arrival(), { until: Duration.hours(4) });

  switch (approval.kind) {
    case "SIGNAL_RECEIVED":
      await ctx.reply(approval, `approved by ${approval.payload.by}`);
      break;
    case "TIME_REACHED":
      return err(Rejected({ why: "no approval in 4 hours" }));
    default:
      return approval satisfies never;
  }

  await ctx.sleep(Duration.minutes(10));

  return ok(child.value);
});
```

Rules of a durable function:

- Required: `name`, `version` (1 to 32,767), `input`, `output`, `execution`, `deadline` (`RunDeadline.after(duration)` or `RunDeadline.NO_DEADLINE`).
  Options: `errors`, `queue`, `retention`, `signals`, `published`, `endHooks`, `runLimit`, `patches`, `maxStepsPerSegment` (1 to 10,000, default 1,000), `otherTargets`.
  A segment holds at most `maxStepsPerSegment` steps. A run past that limit is quarantined (`SEGMENT_FULL`). Read `ctx.segmentStepsLeft()`, and return the value of `ctx.newSegment(...)` before the limit.
  A workflow with a `WAIT` run limit takes a finite deadline (`LIMITED_WORKFLOW_WITHOUT_DEADLINE`).
- Write the return type of the body: `Promise<WorkflowResult<O, E>>`.
  A body returns `ok(value)`, `err(declaredError)`, or a failed outcome of a `ctx` call (`NOT_COMPLETED`, `NOT_SENT`, `NOT_READ`, ...).
  Returning a failed outcome ends the run as failed, with that call as the cause. A declared error of a step is yours to map: say what it means for the run.
- To end the run with the failure of a step or a child, return `passedUp(outcome)`: `COMPLETED` and `NOT_COMPLETED` stay as they are, and a declared error becomes `err(error)`.
  Write `const done = passedUp(await ctx.runStep(task, input)); if (done.kind !== "COMPLETED") return done;`. The compiler refuses the return when the errors of the run do not include the error of the step.
  To handle a failure, branch on the outcome itself. A branch on the `ERR` that `passedUp` gives is not a look at the outcome, so the run ends with `UNHANDLED_FAILED_OUTCOME` when the body returns something else.
- A failed outcome that the body never looks at ends the run as failed (`UNHANDLED_FAILED_OUTCOME`). `ignore(outcome)` is the one deliberate discard.
- A durable function has no cancel grace. Cleanup time belongs on the tasks that do the work.
- When the body returns, Perennial stops every step that is still open (a member that did not come first in a `waitFirst` or `waitFirstList` too): waiting steps are cancelled, running steps get a stop request, and a child follows its `whenParentEnds`. For work that goes on after the run, use `ctx.send` or `ctx.start`.
  A running step gets its stop request in the next wake-up after the run is `ENDING`, also after a cancel and at the deadline. A body that returns before that keeps its value, and its step ends `COMPLETED`.

### Steps, children and waits

| Call | Meaning |
|---|---|
| `await ctx.runStep(task, input)` | Run a queued task, wait for its end. Returns `COMPLETED`, a declared error (by its code), or `NOT_COMPLETED`. |
| `await ctx.startStep(task, input)` | Start a step with no wait. Returns a `Pending`. |
| `await ctx.startSteps(task, [{ input, ... }, ...])` | Start one step for each item (1 to 10,000). Returns their `Pending` in item order: pass them to `waitAllList`. A refused item is a failed step; the others start. Above 1,000 steps in a segment, raise `maxStepsPerSegment`. |
| `await ctx.runInlineStep(task, input)` | Run a short task in the seat of the wake-up. No queue, no deadline. The retry policy of the task applies. `check` refuses an inline step of an isolated task, and of a `SHARED_THREAD` task in a `SHARED_ASYNC` function (`INLINE_STEP_ISOLATION_REFUSED`), of a task with a run limit (`INLINE_STEP_OF_LIMITED_TASK`), of a task that publishes a value (`INLINE_STEP_TASK_PUBLISHES_VALUE`), and, for an app with a worker, of a task whose `timeout` is not below the wake-up time limit (`INLINE_STEP_TIMEOUT_NOT_BELOW_WAKE_UP_TIME_LIMIT`). When the wake-up time limit passes, the step ends with `INLINE_STEP_STOPPED_BY_WAKE_UP_TIME_LIMIT`, but JavaScript cannot stop its body: it goes on and its effects happen. Read `attempt.stopRequest()` before each effect, and return the request. |
| `await ctx.runDatabaseStep(dbTask, input)` | Run a `defineDatabaseStepTask` inside the step transaction. Its writes commit once, together with the record of the step. A group with `databaseStepConnections: 0` runs none; with no setting the group has the connections that it needs. |
| `await ctx.runChild(workflow, input)` | Start a child workflow (graph or durable) and wait. Options: `deadline` (a `Duration`; absent: the deadline of the version), `priority`, `endHooks`. Nesting depth is at most 32. |
| `await ctx.startChild(workflow, input, { whenParentEnds: "CANCEL" })` | Start a child with no wait. Gives a `ChildPending` (a `Pending` with `run`, the child's typed run ref). `"KEEP_RUNNING"` lets it outlive the parent. A signal to the parent is never routed to the child; forward it with `ctx.signal(pending.run, signal, payload)`, and give the `matchKey` when the signal takes one. |
| `await ctx.wait(member, { until })` | One member: a signal, the end request, a pending step or child, or a `ChangeOf`. The answer is the answer of the member itself, or `TIME_REACHED`. |
| `await ctx.waitFirst({ nameA: m1, nameB: m2 }, { until })` | The first of 2 to 8 named members that the code writes, or `until`. The answer is `{ kind: "FIRST", member, answer }` or `TIME_REACHED`. Check `TIME_REACHED` first: only a `FIRST` answer has `member`. Then match the member name (`switch (first.member)`), then the answer. A name is an identifier, not `_` alone and not `__proto__`. |
| `await ctx.waitFirstList(members, { until })` | The first of a list that the program builds at run time (1 to 10,000 members of one answer type), or `until`. The answer is `{ kind: "FIRST_OF_LIST", index, answer }` or `TIME_REACHED`. |
| `await ctx.waitAll([p1, p2, ...])` | Every `Pending` member, 1 to 8. `await ctx.waitAll([...], { until, onSignal })` takes `Pending` and `ChangeOf` members (`ChangeOf.end(...)` needs the options) and can end early. |
| `await ctx.waitAllList(pendings)` | A list of 1 to 10,000 members. |
| `await ctx.sleep(until)` | Suspend with no worker seat. `until` is a `Duration`, a `Date` or an `Instant`. |
| `await ctx.stopSteps(pendings)` | Stops 1 to 1,000 open steps or children, and waits until each one has ended. An empty or a longer list quarantines the run: stop a longer list in parts. |
| `await ctx.now()`, `await ctx.newId()`, `await ctx.record(schema, compute)` | Recorded time, id and value. `ctx.record` gives `OK` (`value`), or `ERR` with `VALUE_TOO_LARGE` for a value above 1 MiB. `compute` does no I/O and calls no Perennial. |
| `await ctx.patchApplies(patch)` | True in a run that first asks for the patch on a build that has it. False in a run whose record already goes past that first call. Each later call gives the same answer, until a new segment. |
| `ctx.newSegment(workflow, input)` | Continue in a fresh record with the same run id (long-lived loops). It gives `OK` or `ERR`: return `next.value` of an `OK`. With open steps or children it is refused (`NEW_SEGMENT_WITH_OPEN_STEPS`): wait for them or stop them first. Return the segment right after the call, with no other `ctx` call between the two. `ctx.segmentStepsLeft()` gives the places left in the segment. |

`ctx.wait`, `ctx.waitFirst` and `ctx.waitFirstList` take `unfinished` (default `"LET_RUN"`). With `"STOP"`, the open steps and children that have not finished are stopped (at most 1,000 open steps), and the answer comes when they have ended.
The engine records members by position, so reordering the members of a wait that is still open, across a deploy, is a change that the version rule must handle.
The names of `waitFirst` are keys of an object literal. `check` gives `WAIT_MEMBER_NAME_NOT_LITERAL` for a variable, a spread or a computed key. Do not use a name that reads as an integer.

Wait members: `Signal.arrival({ matchKey })`, `EndRequest.arrival()`, `ChangeOf.end(run)`, `ChangeOf.state(run)`,
`ChangeOf.published(run, value)`, `ChangeOf.reply(sent)`, and a `Pending` of a started step or a `ChildPending` of a child.
The answer of `EndRequest.arrival()` is `END_REQUESTED`. Return `answer.endRunCancelled()` to end the run cancelled. A run that is still open at the end of the window (`windowEndsAt`) ends cancelled (`END_WINDOW_PASSED`).
List in `otherTargets` the definition of each run that the body reads (`ctx.state`, `ctx.published`) or watches with `ChangeOf`. `check` refuses a body that does so with an empty `otherTargets` (`WAIT_TARGETS_NOT_DECLARED`). It also refuses a call that writes a definition that the list does not have (`ctx.state(chargeCard.ref(runId))`). A ref whose definition the call does not write is checked at run time: the run is quarantined with `OBSERVED_RUN_NOT_IN_DEFINITIONS`.
Every `ctx` call that makes a run or sends a signal (`ctx.send`, `ctx.start`, `ctx.signal`, ...) is recorded and returns the same outcome kinds as the app, without the `MAYBE_...` kinds. A refused argument of `ctx.send`, `ctx.start` or `ctx.signalOrStart` is recorded as `INVALID_CALL` with its code and `field` (for example `DEADLINE_NOT_AFTER_DUE_TIME` at `startBy`); the replay gives the same refusal.

```ts
const double = defineTask({
  name: "double",
  input: Item,
  output: h.int(),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(30),
});

const doubleBody = implement(double, async (_attempt, input): Promise<TaskResult<number>> => ok(input.sku.length * 2));

const parallelSizes = defineDurableFunction({
  name: "parallel_sizes",
  version: 1,
  input: Basket,
  output: h.int(),
  errors: [Rejected],
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.hours(1)),
});

const parallelSizesBody = implement(parallelSizes, async (ctx, input): Promise<WorkflowResult<number, Rejected>> => {
  const [firstSku = "", secondSku = ""] = input.skus;
  const first = await ctx.startStep(double, { sku: firstSku });
  const second = await ctx.startStep(double, { sku: secondSku });
  const answers = await ctx.waitAll([first, second], { until: Duration.minutes(5) });

  if ("kind" in answers) {
    return err(Rejected({ why: "the steps took longer than 5 minutes" }));
  }

  const [left, right] = answers;

  if (left.kind !== "COMPLETED") {
    return left;
  }

  if (right.kind !== "COMPLETED") {
    return right;
  }

  return ok(left.value + right.value);
});
```

A database step task writes your tables and the record of the step in one transaction:

```ts
import { defineDatabaseStepTask } from "perennial-engine";
import type { DatabaseStepResult } from "perennial-engine";

const recordSale = defineDatabaseStepTask({
  name: "record_sale",
  input: Item,
  output: h.string(),
  timeout: Duration.seconds(10),
});

const recordSaleBody = implement(recordSale, async (tx, input): Promise<DatabaseStepResult<string>> => {
  await tx.connection.query("INSERT INTO sales (sku) VALUES ($1)", [input.sku]);

  return ok(input.sku);
});
```

- List its body in `Definitions({ tasks: [...] })`. A durable body runs it with `await ctx.runDatabaseStep(recordSale, item)`. The tables are in the Perennial database.
- Set the timeout below the wake-up time limit (60 s by default). `check` does not compare the two.
- `tx.connection.query(text, params)` takes `$1` placeholders and gives a `StatementAnswer`, `{ rows, rowCount }`. A row is an array of its values, each with the type `unknown`. A parameter is `null`, a boolean, a `bigint`, a number, a string, a `Uint8Array` (not one on a `SharedArrayBuffer`: pass `view.slice()`), a `Date`, or an object or an array (`jsonb`). Cast a value or a column of another type in the SQL (`$1::uuid`, `amount::text`). One statement answers at most 10,000 rows (`ANSWER_TOO_LARGE`).
- A failed statement throws `DatabaseStatementFailed`. Its `cause.kind` is `REFUSED_BY_DATABASE` (with `sqlstate`), `CONNECTION_LOST` (the next wake-up runs the body again) or `REFUSED_BY_ENGINE` (with `code`).
- A returned error, a thrown error or the timeout rolls the writes back. After a failed statement, let the error leave the body or return an error, never a value: nothing of the transaction can commit, and a body that returns a value ends the attempt with `STEP_TRANSACTION_ABORTED`. A deadlock, a serialization failure (SQLSTATE class 40) and a lost connection need no retry policy: they use no attempt, and the next wake-up runs the body again, whatever the body returned.
- The step runs at READ COMMITTED, and the body cannot raise the level (PostgreSQL refuses it with `25001`). When a write depends on rows that the body read, lock them with `SELECT ... FOR UPDATE`. For rows that do not exist yet, use a unique constraint or `pg_advisory_xact_lock`.
- The body can run again after a lost connection, so it does nothing but SQL and the calls of `tx.now` and `tx.afterCommit`. A send or a start of `tx.now` exists if and only if the step commits.
- The commit of the step takes the `synchronous_commit` of the server, also after `SET LOCAL synchronous_commit = off` in the body.

### Signals

- Declare a signal: `defineSignal({ name, payload, reply?, bufferLimit, matchKey? })` (`bufferLimit` 1 to 10,000). The payload is a plain object that matches its schema.
  List it in `signals: [...]` of each workflow that waits for it.
- Send: `await app.signal(run, Approval, { by: "ann" }, { dedupKey })`. The signal and its payload are two arguments. A buffered signal waits until a wait takes it.
  `dedupKey` makes a repeat of the same signal write nothing (`delivery: "DUPLICATE"`). The same key with another payload gives `NOT_SIGNALED` with `SIGNAL_DEDUP_KEY_CONFLICT`. A signal to an ended run gives `NOT_SIGNALED` with `RUN_ALREADY_ENDED`. A payload that does not fit its schema gives an `INVALID_CALL` with `PAYLOAD_REFUSED`.
  A signal to a run whose buffer for that name is full gives `NOT_SIGNALED` with `SIGNAL_BUFFER_FULL`. Nothing is written; send it again after a wait took one. A run that is ending gives `SIGNAL_REFUSED_WORKFLOW_RUN_ENDING`.
- `app.signalOrStart(workflow, input, signal, payload, { key: Once(...) })` signals the open run of the key, or starts a run with the key and the signal when the key names no run. It gives `SIGNALED_OPEN_RUN` or `STARTED_WITH_SIGNAL`. It does neither, and gives `NOT_SIGNALED_OR_STARTED`, when the run of the key is ending (`KEY_RUN_ENDING`), when it ended and its `keep` has not passed (`KEY_RUN_ENDED_INSIDE_WINDOW`), or when it ended and the key is kept for ever (`KEY_RUN_ENDED_KEY_KEPT_FOREVER`). A refused call stores nothing, so its payload is lost. The window also counts after a failed run. When the next signal after an end must start a new run, give `Once(key, { keep: Duration.seconds(0) })`. Of these three codes, only `KEY_RUN_ENDING` is then left: it is short, so make the call again. With `keep: Duration.seconds(0)`, send the signal with no `dedupKey`. Then `app.repeat(maybe)` repairs a lost reply. With a dedup key the repair is the same call again, and after the end of the run that call starts a new run with the signal once more.

  The repair of a lost reply:

  | Call | Outcome | Repair |
  |---|---|---|
  | `app.signal(run, S, payload)` | `MAYBE_SIGNALED` | `app.repeat(maybe)` only |
  | `app.signal(run, S, payload, { dedupKey })` | `MAYBE_KEYED_SIGNALED` | The same call again, or `app.repeat(maybe)` |
  | `app.signalOrStart(workflow, input, S, payload, { key })` | `MAYBE_SIGNALED_OR_STARTED` | `app.repeat(maybe)` only |
  | `app.signalOrStart(workflow, input, S, payload, { key, dedupKey })` | `MAYBE_SIGNALED_OR_STARTED` | The same call again only. After an applied first call it answers `SIGNALED_OPEN_RUN` with the delivery `"DUPLICATE"`. |

- A reply: the body calls `ctx.reply(received, value)` once. The sender calls `app.waitReply(signaled.sent, { maxWait })`. A signal with a reply goes only to a durable function: the type refuses a graph run.
  The answer is `REPLIED` (`value`), `REPLY_NOT_COMING` (`cause`: the run ended and will not reply), `STILL_OPEN` or `NOT_READ` (`reason`). A receiving run that is not in the database gives `NOT_READ` with `RUN_NOT_FOUND`, `RUN_NOT_FOUND_MAY_STILL_COMMIT`, `RUN_DROPPED_BY_RETENTION` or `RUN_DROPPED_OUTSIDE_RETENTION`.
- A match key routes a signal to the wait with the same key. Declare it: `defineSignal({ ..., matchKey: "REQUIRED" })`. Each send and each wait then gives the key: `app.signal(run, Paid, payload, { matchKey: "order-1" })`, `Paid.arrival({ matchKey: "order-1" })`. A signal with `matchKey: "NOT_TAKEN"` (the default) takes none. The type refuses a call of the other form; in plain JavaScript a send gives `INVALID_CALL` (`SIGNAL_MATCH_KEY_MISSING`, `SIGNAL_MATCH_KEY_NOT_TAKEN`).

### Published values

`definePublishedValue({ name: "stage", value: h.string() })` declares a named value. A workflow lists it in `published: [...]`; the body calls `await ctx.publish(STAGE, "packing")`.
A reader calls `app.published(run, STAGE)` (latest value) or `app.waitPublished(...)`. A graph node can publish its output with `publishAs`.

### Versions and patches

A start runs the version that it names, and the run keeps it. A rerun runs the version of its source. Deploy a new version beside the old one: list both in `Definitions({ workflows: [...] })`.
Do not remove a version that has open runs (`VERSION_WITH_OPEN_RUNS_REMOVED`).
Declare a `Patch("name")` in `patches: [...]` for a small change of an existing body, and branch on `await ctx.patchApplies(patch)`. The first call decides the answer for the run, until a new segment: each later call gives the same answer and records nothing. For a second change, declare a second patch.
A replay that finds a different step than the record quarantines the run (see `monitoring.md`). A run input or a recorded value that does not decode into the schema of this build quarantines it with `RECORD_UNREADABLE`.
`app.ops.replayTest({ maxRuns })` finds such runs before a deploy, and `perennial check --live` reports a changed output schema of a task, a step or a workflow version (`STORED_OUTCOME_TYPE_CHANGED`).
`app.moveToVersion(run, { version: 2, reason })` moves an open durable-function run to another version. The next wake-up replays on that version. A quarantined run has no wake-up until you unblock it, so move it first and then unblock it.
A move to a version that no worker registered gives `NOT_APPLIED` with a `DEPLOY_ERROR` and the code `WORKFLOW_VERSION_NOT_REGISTERED`, also from `ctx.moveToVersion`. A later call works after a worker registered it.

### End hooks

`endHooks: [EndHook.task(audit)]` starts a task when the run ends. The task input is `RunEndHookInput` (`run`, `input`, `end`, `endKind`):
build its schema with `h.runEndHookInput(workflowDefinition)`, or with a signature (`{ input, output, errors }`) when the definition is not at hand.
`ctx.runStep(..., { endHooks: [...] })` and `g.task(..., { endHooks: [...] })` hook one step or node (`h.stepEndHookInput(task)`).
A hook target is a queued task or a workflow (`EndHook.workflow(target)`). At most 8 hooks per definition. Read them with `app.endHooks(run)`.

A plain task has no end hook. Three ways to follow its end:

- For each end, also a timeout, a cancel and used-up retries: make it the one step (`ctx.runStep(...)`) of a durable function with an end hook. Retry, timeout and queue stay on the task. Start it with `app.start`, not with `app.send`. Perennial stores the run of the hook in the transaction that ends the run. A quarantined run has not ended, so its hook has not started.
- For many tasks with the same follow-up, which can come a little later: read `TASK_RUN_ENDED_EVENT` from the event feed (see `monitoring.md`). It has the run id and not the input, so store the run id in your row. The feed can give an event again.
- For a state that you only show: store the run id in your row and read `app.state(run)`.

```ts
import { EndHook } from "perennial-engine";

const AuditInput = h.runEndHookInput({ input: Basket, output: h.int(), errors: [Rejected] });

const auditOrder = defineTask({
  name: "audit_order",
  input: AuditInput,
  output: h.none(),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(30),
});

const auditOrderBody = implement(auditOrder, async (_attempt, _hook): Promise<TaskResult<null>> => ok(null));

const auditedFlow = defineDurableFunction({
  name: "audited_flow",
  version: 1,
  input: Basket,
  output: h.int(),
  errors: [Rejected],
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.hours(1)),
  endHooks: [EndHook.task(auditOrder)],
});

const auditedFlowBody = implement(auditedFlow, async (_ctx, input): Promise<WorkflowResult<number, Rejected>> => {
  return ok(input.skus.length);
});
```

## Compose graphs and durable functions

A durable function can run a graph as a child (`ctx.runChild(graph, input)`), as the body above does.
A graph can run a durable function as a node (`g.child(id, durableFunction, input)`). Nesting goes both ways, to depth 32.

```ts
const wrappedOrder = defineGraph({
  name: "wrapped_order",
  version: 1,
  input: Basket,
  output: h.int(),
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.days(3)),
});

const wrappedOrderBody = implement(wrappedOrder, {
  checkInputs: [{ skus: ["a"] }],
  build(g, input) {
    const order = g.child("order", orderFlow, input);

    return g.end({ output: order, completesWhen: AllOf([order]) });
  },
});
```

### One run per entity in a graph

A child node takes no key. Choose by what each graph needs:

| Need | Pattern |
|---|---|
| At most one open run per entity, and each graph gets its own run | A run limit per key on the child: `runLimit: RunLimit("per_basket", { initialMaxOpen: 1, whenFull: "WAIT" }).perKey({ field: "basketId" })`. The node waits in line. The child needs a finite deadline. |
| At most one open run, and skip when one is open | The same with `"REFUSE"`. The node then ends failed with `RUN_LIMIT_FULL`: the join must accept an ended node (`node.ended()`). |
| Join the run that is open, and take its result | A small durable function as the child node: it starts the work with a key and waits for its end. |

The limit counts every open run of the definition: children of each graph, starts and schedule fires. The key is an input field that the builder knows, not the output of another node (`RUN_LIMIT_KEY_IS_NODE_REFERENCE`).

```ts
import { ChangeOf, Once } from "perennial-engine";

const SharedTotalsFailed = defineError("SHARED_TOTALS_FAILED", h.object({ cause: h.string() }));
type SharedTotalsFailed = h.infer<typeof SharedTotalsFailed>;

const sharedTotals = defineDurableFunction({
  name: "shared_totals",
  version: 1,
  input: Basket,
  output: h.int(),
  errors: [SharedTotalsFailed],
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.hours(2)),
  otherTargets: [basketTotals],
});

const sharedTotalsBody = implement(sharedTotals, async (ctx, input): Promise<WorkflowResult<number, SharedTotalsFailed>> => {
  // Zero: the key is free again when the shared run ends.
  const key = Once(input.skus.join(","), { keep: Duration.seconds(0) });
  const started = await ctx.startKeyed(basketTotals, input, { key });

  if (started.kind === "KEY_CONFLICT" || started.kind === "NOT_STARTED") {
    return err(SharedTotalsFailed({ cause: started.kind }));
  }

  const ended = await ctx.wait(ChangeOf.end(started.run), { until: Duration.hours(1) });

  return ended.kind === "COMPLETED" ? ok(ended.value) : err(SharedTotalsFailed({ cause: ended.kind }));
});
```

In each graph: `g.child("totals", sharedTotals, input)`.

- The shared run is no child: a cancel or the end of a graph does not stop it.
- The same key needs the same input, else the answer is a key conflict. So the input holds the entity, and nothing of the graph that asks.

A row of a run list names the form of a child run and its id. `definition.ref(id)` makes the typed ref of that definition (a signal or a command takes it).
A child outcome adds `END_JOIN_NOT_MET` when the child is a graph whose end join was not met. A child runs the version that the call names, and it has the retention of the root run of its tree.
`check` refuses four things that never end. `GRAPH_NESTS_ITSELF_WITHOUT_WAITS_FOR`: a graph node starts the same graph with the same input and waits for nothing. `CHILD_NESTING_CANNOT_END`: child graphs that wait for nothing start each other in a chain that comes back to the same graph and input, or that is deeper than 32. `RUN_LIMIT_WAIT_CYCLE`: definitions that hold run limits wait for each other in a cycle. `END_HOOK_CYCLE`: the end hooks of a workflow, or of the nodes of its graph, lead back to it, also through a child node. A target that a durable function may start does not count.
The check names the target of a step or child call by the variable, or the member of an object, that holds the definition: it reads the source line of the `defineTask`, `defineDatabaseStepTask`, `defineDurableFunction` or `defineGraph` call. The definition can have any name.
A step, child or node call that picks its target at run time lists the candidates at the call, by name: `ctx.runStep(picked, x, { among: [taskA, taskB] })`, `g.task("n", picked, x, { among: [taskA, taskB] })`. Without that list `check` refuses the call (`WAIT_TARGETS_NOT_DECLARED`), also beside an `otherTargets`. A pick outside the list quarantines the run (`STEP_NOT_IN_DEFINITIONS`; a graph: `GRAPH_BUILD_REFUSED`).
`otherTargets: [...]` is for calls that the check does not follow: an import with another name (`import { sendEmail as mail }`), a definition that a function of the program makes, an unreadable body, and a `ctx` or a builder that goes to a helper. List every target there, also when the calls in the helper have an `among`. When a source file cannot be read, the check compares the name of the definition: `checkStock` names `"check_stock"`. The wait edges are the named targets, `among` and `otherTargets`.

## Start, command and wait

```ts
import type { Perennial } from "perennial-engine";

async function startAndApprove(app: Perennial): Promise<number> {
  const started = await app.start(orderFlow, { skus: ["aa", "b"] });

  if (started.kind !== "STARTED") {
    throw new Error(`start did not commit: ${started.kind}`);
  }

  const signaled = await app.signal(started.run, Approval, { by: "ann" });

  if (signaled.kind !== "SIGNALED") {
    throw new Error(`signal did not commit: ${signaled.kind}`);
  }

  const done = await app.wait(started.run, { maxWait: Duration.seconds(30) });

  if (done.kind !== "COMPLETED") {
    throw new Error(`no total: ${done.kind}`);
  }

  return done.value;
}
```

- `app.start(workflow, input, { deadline, delay, priority, retention })` (`deadline` is a `Duration` above 0; absent: the deadline of the version; a start cannot ask for no deadline; a send takes `startBy`), `startKeyed`, `startBatch`, `startBatchKeyed`: the same outcomes as `send` (`STARTED`, `NOT_STARTED`, `MAYBE_STARTED`; a keyed start also `ALREADY_STARTED` and `KEY_CONFLICT`, and `MAYBE_KEYED_STARTED` for a lost reply; `startBatchKeyed` gives `KEYED_BATCH_STARTED`). The window of a key also counts after a failed run: see "Keyed send" in `tasks.md`.
  `retention` must be one that a registered definition uses. Another one gives `NOT_STARTED` with the deploy error `RETENTION_CLASS_NOT_REGISTERED`.
  `orderFlow.parseLostStart(text)` and `orderFlow.parseLostKeyedStart(text)` read back a stored lost start.
- `app.wait(run, { maxWait })` gives `COMPLETED`, a declared error (by its code), `NOT_COMPLETED`, `STILL_OPEN` or `NOT_READ`. A graph adds `END_JOIN_NOT_MET` to the reasons of `NOT_COMPLETED`.
- Commands: `app.pause(run, { reason })`, `app.resume`, `app.cancel(run, { runningSteps: "STOP_RUNNING_STEPS", reason })`,
  `app.fail(run, { runningSteps, reason })`, `app.requestEnd(run, { window, reason })`, `app.unblock(run, { quarantine, reason })`, `app.moveToVersion`.
  `runningSteps` is `"STOP_RUNNING_STEPS"` or `"LET_RUNNING_STEPS_FINISH"`. A pause lets running steps finish.
  They give `APPLIED`, `ALREADY_IN_TARGET_STATE`, `NOT_APPLIED` or `MAYBE_APPLIED`. In place of the first two, `requestEnd` gives `END_REQUEST_RECORDED` or `EARLIER_END_REQUEST_KEPT`, and `moveToVersion` gives `VERSION_MOVE_RECORDED`.
  Allowed commands depend on the state: read `allowedCommands` of the state of the run (`app.state(run)`). A run that is ending takes only a cancel.
- A run whose body throws an exception, or whose replay differs, is quarantined, not failed. Fix the cause and `unblock` it.

## Run it on the test runtime

<!-- check: run runWorkflowExample -->
```ts
import assert from "node:assert/strict";

import { Definitions, RunFilter, TestRuntime, check, ignore } from "perennial-engine";

const READ_ONCE = Duration.seconds(0);
const WORKFLOW_DEFINITIONS = Definitions({
  tasks: [checkStockBody, sumSizesBody, doubleBody, auditOrderBody],
  workflows: [basketTotalsBody, orderFlowBody, parallelSizesBody, auditedFlowBody, wrappedOrderBody, sharedTotalsBody],
});

export async function runWorkflowExample(url: string): Promise<void> {
  assert.equal(check(WORKFLOW_DEFINITIONS).kind, "OK");

  const created = await TestRuntime.create(WORKFLOW_DEFINITIONS, { url });

  assert.ok(created.kind === "OK", "test runtime refused");

  const runtime = created.value;

  try {
    const app = runtime.app;
    const idle = async (): Promise<void> => {
      ignore(await runtime.runUntilIdle({ maxItems: 500 }));
    };

    // A graph with a fan-out over the input.
    const graphStart = await app.start(basketTotals, { skus: ["a", "bbb", "xx"] });

    assert.ok(graphStart.kind === "STARTED");
    await idle();

    const totals = await app.wait(graphStart.run, { maxWait: READ_ONCE });

    // "xx" is out of stock and adds nothing.
    assert.ok(totals.kind === "COMPLETED" && totals.value === 4);

    // A durable function with a child graph, a signal with a reply, and a sleep.
    const flowStart = await app.start(orderFlow, { skus: ["aa", "b"] });

    assert.ok(flowStart.kind === "STARTED");
    await idle();

    const signaled = await app.signal(flowStart.run, Approval, { by: "ann" });

    assert.ok(signaled.kind === "SIGNALED");
    await idle();

    const reply = await app.waitReply(signaled.sent, { maxWait: READ_ONCE });

    assert.ok(reply.kind === "REPLIED" && reply.value === "approved by ann");

    // The ten-minute sleep ends.
    ignore(await runtime.clock.advance(Duration.minutes(11)));
    await idle();

    const flowDone = await app.wait(flowStart.run, { maxWait: READ_ONCE });

    assert.ok(flowDone.kind === "COMPLETED" && flowDone.value === 3);

    // Two steps that run side by side.
    const pairStart = await app.start(parallelSizes, { skus: ["aa", "bbb"] });

    assert.ok(pairStart.kind === "STARTED");
    await idle();

    const pairDone = await app.wait(pairStart.run, { maxWait: READ_ONCE });

    assert.ok(pairDone.kind === "COMPLETED" && pairDone.value === 10);

    // Two runs of `sharedTotals` share one run of `basketTotals`.
    const firstShared = await app.start(sharedTotals, { skus: ["a", "bbb"] });
    const secondShared = await app.start(sharedTotals, { skus: ["a", "bbb"] });

    assert.ok(firstShared.kind === "STARTED" && secondShared.kind === "STARTED");
    await idle();

    for (const run of [firstShared.run, secondShared.run]) {
      const total = await app.wait(run, { maxWait: READ_ONCE });

      assert.ok(total.kind === "COMPLETED" && total.value === 4);
    }

    // A graph with a durable function as a node. The node runs the durable function with its own child graph.
    const wrapStart = await app.start(wrappedOrder, { skus: ["aa", "b"] });

    assert.ok(wrapStart.kind === "STARTED");
    await idle();

    const children = await app.ops.listRuns(RunFilter.childrenOf(wrapStart.run), { pageSize: 10 });

    assert.ok(children.kind === "FOUND");

    const nodeRun = children.value.items[0];

    assert.ok(nodeRun?.kind === "WORKFLOW" && nodeRun.form === "DURABLE_FUNCTION");
    // The row names the run and its form. `definition.ref(id)` makes the typed ref of that definition.
    assert.equal((await app.signal(orderFlow.ref(nodeRun.runId), Approval, { by: "bob" })).kind, "SIGNALED");
    await idle();
    ignore(await runtime.clock.advance(Duration.minutes(11)));
    await idle();

    const wrapDone = await app.wait(wrapStart.run, { maxWait: READ_ONCE });

    assert.ok(wrapDone.kind === "COMPLETED" && wrapDone.value === 3);

    // An end hook started a task for the audited flow.
    const auditedStart = await app.start(auditedFlow, { skus: ["a", "b", "c"] });

    assert.ok(auditedStart.kind === "STARTED");
    await idle();

    const hooks = await app.endHooks(auditedStart.run);

    assert.ok(hooks.kind === "FOUND" && hooks.value.runs.length === 1);
  } finally {
    await runtime.close();
  }
}
```
