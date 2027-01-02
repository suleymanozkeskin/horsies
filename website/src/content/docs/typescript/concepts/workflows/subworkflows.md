---
title: Subworkflows
summary: Run a workflow as a child of another workflow. A graph has a child node. A durable function calls runChild or startChild. Both forms nest in both directions, and a child that ends badly is an answer that the parent reads.
related: [workflow-api, durable-functions, signals, ../../../concepts/workflows/workflow-semantics]
tags: [typescript, workflow, child run, runChild, startChild, g.child, composition]
---

# Subworkflows

A child run is a workflow run that another workflow run starts and waits for. The child is a graph or a durable function. The parent is a graph or a durable function. All four pairs work.

| Parent | Starts the child with | Child |
|--------|-----------------------|-------|
| Graph | `g.child(id, workflow, input, { waitsFor })` | Graph or durable function |
| Durable function | `ctx.runChild(workflow, input)` | Graph or durable function |
| Durable function | `ctx.startChild(workflow, input, { whenParentEnds })` | Graph or durable function |

A child is a run of its own. It has its own run id, its own deadline, its own state and its own record. It runs the version of the definition that the call names, and it has the retention of the root run of its tree. The parent holds the child as a step or a node.

## An Example

The program has both directions of the composition and a child that ends badly.

- `review` is a durable function. It refuses a negative number with the declared error `NEGATIVE`. Otherwise it runs the task `double` as a step.
- `pipeline` is a graph. Its node `double` runs the task. Its node `review` is a durable-function child run. The graph is the parent, and the durable function is the child.
- `report` is a durable function. It starts one `pipeline` child run for each value and waits for all of them. The durable function is the parent, and the graph is the child. Each `pipeline` run starts a `review` child run, so the nesting is three levels deep.

`tasks.ts`:

```ts title="tasks.ts"
import { defineTask, Duration, h, implement, ok, Retention, type TaskResult } from "perennial-engine";

export const double = defineTask({
  name: "double",
  input: h.int(),
  output: h.int(),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(15),
  retention: Retention.days(1),
});

export const doubleBody = implement(double, async (_attempt, n): Promise<TaskResult<number>> => ok(n * 2));
```

`workflows.ts`:

```ts title="workflows.ts"
import {
  AllOf,
  defineDurableFunction,
  defineError,
  defineGraph,
  Duration,
  err,
  h,
  implement,
  ok,
  Retention,
  RunDeadline,
  type WorkflowResult,
} from "perennial-engine";

import { double } from "./tasks.ts";

export const Negative = defineError("NEGATIVE", h.object({ n: h.int() }));

// A durable function: the child of the graph `pipeline`.
export const review = defineDurableFunction({
  name: "review",
  version: 1,
  input: h.object({ n: h.int() }),
  output: h.int(),
  errors: [Negative],
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.minutes(5)),
  retention: Retention.days(1),
});

export const reviewBody = implement(review, async (ctx, input): Promise<WorkflowResult<number, h.infer<typeof Negative>>> => {
  if (input.n < 0) return err(Negative({ n: input.n }));
  const doubled = await ctx.runStep(double, input.n);
  if (doubled.kind !== "COMPLETED") return doubled;
  return ok(doubled.value);
});

// A graph: its second node is a durable-function child run.
export const pipeline = defineGraph({
  name: "pipeline",
  version: 1,
  input: h.object({ n: h.int() }),
  output: h.int(),
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.minutes(5)),
  retention: Retention.days(1),
});

export const pipelineBody = implement(pipeline, {
  checkInputs: [{ n: 3 }, { n: -3 }],
  build(g, input) {
    const doubled = g.task("double", double, input.n);
    const reviewed = g.child("review", review, { n: doubled.value() }, { waitsFor: AllOf([doubled]) });
    return g.end({ output: reviewed, completesWhen: AllOf([reviewed]) });
  },
});

export interface ReportOutput {
  readonly total: number;
  readonly failures: readonly string[];
}

// A durable function: it starts one graph child run for each value and waits for all of them.
export const report = defineDurableFunction({
  name: "report",
  version: 1,
  input: h.object({ values: h.array(h.int()) }),
  output: h.object({ total: h.int(), failures: h.array(h.string()) }),
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.minutes(10)),
  retention: Retention.days(1),
});

export const reportBody = implement(report, async (ctx, input): Promise<WorkflowResult<ReportOutput>> => {
  const children = [];
  for (const n of input.values) {
    children.push(await ctx.startChild(pipeline, { n }, { whenParentEnds: "CANCEL" }));
  }
  const ended = await ctx.waitAllList(children);
  let total = 0;
  const failures: string[] = [];
  ended.forEach((outcome, index) => {
    if (outcome.kind === "COMPLETED") total += outcome.value;
    else failures.push(`value ${input.values[index]}: ${outcome.reason.code}`);
  });
  return ok({ total, failures });
});
```

`app.ts`:

```ts title="app.ts"
import { Definitions, Duration, Perennial } from "perennial-engine";

import { doubleBody } from "./tasks.ts";
import { pipelineBody, reportBody, reviewBody } from "./workflows.ts";

export const definitions = Definitions({
  tasks: [doubleBody],
  workflows: [reviewBody, pipelineBody, reportBody],
});

const created = Perennial.create(definitions, {
  database: { url: process.env["DATABASE_URL"] ?? "" },
  worker: {
    name: "docs-worker",
    sharedAsync: { count: 1, seatsPerProcess: 8, maxDrainTime: Duration.seconds(30) },
    workflows: { wakeUpCrashLimit: 3 },
  },
});
if (created.kind !== "OK") throw new Error(JSON.stringify(created.error.problems));

export const app = created.value;
```

`producer.ts` starts `report` with the values 1, 2 and -3:

```ts title="producer.ts"
import { Duration, Perennial } from "perennial-engine";

import { definitions } from "./app.ts";
import { report } from "./workflows.ts";

const created = Perennial.create(definitions, { database: { url: process.env["DATABASE_URL"] ?? "" } });
if (created.kind !== "OK") throw new Error(JSON.stringify(created.error.problems));
const app = created.value;

try {
  const started = await app.start(report, { values: [1, 2, -3] });
  if (started.kind !== "STARTED") throw new Error(`start refused: ${started.kind}`);
  const ended = await app.wait(started.run, { maxWait: Duration.seconds(30) });
  if (ended.kind !== "COMPLETED") throw new Error(`report: ${ended.kind}`);
  console.log("total:", ended.value.total);
  for (const failure of ended.value.failures) console.log("failed:", failure);
} finally {
  await app.close();
}
```

```bash
perennial check app.ts
perennial worker app.ts
bun producer.ts
```

```text
check passed: 4 definitions, 2 builders
[DEFAULT] queue (task double): default (priority 50)
[DEFAULT] retry (task double): none (at most one attempt)
[DEFAULT] cancel_grace (task double): 5 s
[DEFAULT] output_limit (task double): 1 GiB
[DEFAULT] queue (workflow review version 1): default (priority 50)
[DEFAULT] queue (workflow pipeline version 1): default (priority 50)
[DEFAULT] queue (workflow report version 1): default (priority 50)
[WORKER] a lost worker is declared dead after 185 s (self_stop_after 120 s + beat_interval 30 s + kill of the children 5 s + liveness_margin 30 s); its running work is recovered within 310 s (+ beat_interval 30 s + kill of the children 5 s + 3 recovery turns of 30 s)
total: 12
failed: value -3: END_JOIN_NOT_MET
```

The value -3 ends the chain badly. The task `double` gives -6. The child `review` returns the declared error `NEGATIVE`. The node `review` of `pipeline` ends with that error, and the join `completesWhen` cannot hold. `pipeline` ends `NOT_COMPLETED` with `END_JOIN_NOT_MET`. The durable function `report` reads that answer from `waitAllList` and records the failure. The parent run ends `COMPLETED`: a child that ends badly does not end its parent.

## A Child in a Graph

`g.child(id, workflow, input, options)` makes a node that runs a child. The node takes `waitsFor`, `deadline` (a `Duration`), `priority` (1 to 100) and `endHooks`. Its `value()` and `outcome()` stand for the output and the outcome of the child.

- A durable-function child gives `COMPLETED`, its declared errors as themselves, or `NOT_COMPLETED`.
- A graph child gives `COMPLETED` or `NOT_COMPLETED`. The reasons of a graph child include `END_JOIN_NOT_MET`.

A node that reads the value of the child must wait for it, as for a task node (see [Workflow API](/perennial/typescript/concepts/workflows/workflow-api/#values-and-outcomes)).

A child node takes no key. To allow one open run per entity, give the child a run limit per key: `runLimit: RunLimit("per_basket", { initialMaxOpen: 1, whenFull: "WAIT" }).perKey({ field: "basketId" })`. The limit counts every open run of the definition: children of each graph, starts and schedule fires. With the wait form the node waits in line, and the child needs a finite deadline. With `"REFUSE"` the node ends failed with `RUN_LIMIT_FULL`, and a join that accepts an ended node (`node.ended()`) goes on. To join the run that is open and take its result, make the node a small durable function that starts the work with a key (`ctx.startKeyed`, then `ctx.wait(ChangeOf.end(run), { until })`) and waits for its end.

## A Child in a Durable Function

`ctx.runChild(workflow, input, options)` starts the child and waits for its end. The answer has the form of the child:

| Child | Answer |
|-------|--------|
| Durable function | `COMPLETED`, a declared error of the child as itself, or `NOT_COMPLETED` |
| Graph | `COMPLETED` or `NOT_COMPLETED`. The reason can be `END_JOIN_NOT_MET`. |

`ctx.startChild(workflow, input, { whenParentEnds })` starts the child and gives a `ChildPending`: a `Pending` for `wait`, `waitFirst`, `waitFirstList`, `waitAll` and `waitAllList`, with `run` as the child's typed run ref. Pass it to one of these waits or to `stopSteps`; pass `pending.run` to `ctx.signal` to signal the child. A signal sent to the parent is never routed to the child. `whenParentEnds` is required:

| Value | When the parent ends first |
|-------|----------------------------|
| `"CANCEL"` | The child is cancelled (`CANCELLED_BY_PARENT`). |
| `"KEEP_RUNNING"` | The child keeps running. The parent step ends `KEPT_RUNNING`. |

A full run limit with `whenFull: "REFUSE"`, or the nesting depth, can refuse a child at its start. The child then has no run, and its outcome names the cause. `runChild` returns that outcome, and a wait on the `ChildPending` gives it. A parent that neither waits for a refused child nor passes it to `stopSteps` ends with `UNHANDLED_FAILED_OUTCOME`.

## How a Child Ends

A child ends like any workflow run: `COMPLETED`, a declared error, `NOT_COMPLETED` with a system failure, a cancel or a deadline. The parent reads the end as an answer. It decides what the end means.

- A durable parent that returns a `NOT_COMPLETED` answer ends failed, with the child as the cause.
- A graph parent skips the nodes that wait for a child that did not complete. A node that waits for `child.ended()` runs only while `completesWhen` can still hold. When a failure makes `completesWhen` impossible, no new node starts, every node that has not started is skipped, and the run ends when its running attempts finish.
- A cancel of the parent cancels its running children with `CANCELLED_BY_PARENT`, and so their own children. The task steps of each cancelled run end with `CANCELLED_BY_WORKFLOW_ENDING`. A child of `KEEP_RUNNING` goes on.

## Limits

| Limit | Value |
|-------|-------|
| Nesting depth of child runs | 32 (`CHILD_DEPTH_LIMIT_REACHED`) |
| A durable function waiting for children | 1 member in `wait`, 2 to 8 in `waitFirst`, 1 to 8 in `waitAll`, 1 to 10,000 in `waitFirstList` and `waitAllList` |
| Nodes of one graph | 10,000 |

## Next Steps

- [Workflow API](/perennial/typescript/concepts/workflows/workflow-api/)
- [Durable Functions](/perennial/typescript/concepts/workflows/durable-functions/)
- [Signals](/perennial/typescript/concepts/workflows/signals/)
- [Workflow Semantics](/perennial/concepts/workflows/workflow-semantics/)
