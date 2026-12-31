---
title: First Graph
summary: Define a graph of two tasks and one task that waits for both, run it on a worker, and read its output.
related: [getting-started, first-durable-function, running-a-worker, ../../concepts/workflows/workflow-semantics]
tags: [typescript, quick start, graph, workflow, tutorial]
---

# First Graph

A graph is a workflow whose nodes are known when the run starts. A builder function reads the input and declares the nodes. Each node says what it waits for. This page builds a graph with three nodes. Two nodes double a number. The third node adds the two results.

The page assumes the setup of [Getting Started](/perennial/typescript/quick-start/getting-started/). Use a new folder with the setup of Getting Started, and stop the worker of the last page with Ctrl+C: this page writes its own `workflow.ts`, `app.ts` and `producer.ts`.

## 1. Define the Tasks and the Graph

`workflow.ts`:

```ts title="workflow.ts"
import {
  AllOf,
  defineGraph,
  defineTask,
  Definitions,
  Duration,
  h,
  implement,
  ok,
  RunDeadline,
  type TaskResult,
} from "perennial-engine";

export const double = defineTask({
  name: "double",
  input: h.object({ number: h.int() }),
  output: h.int(),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(15),
});

export const doubleBody = implement(double, async (_attempt, input): Promise<TaskResult<number>> => {
  return ok(input.number * 2);
});

export const add = defineTask({
  name: "add",
  input: h.object({ left: h.int(), right: h.int() }),
  output: h.int(),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(15),
});

export const addBody = implement(add, async (_attempt, input): Promise<TaskResult<number>> => {
  return ok(input.left + input.right);
});

export const sumOfDoubles = defineGraph({
  name: "sum_of_doubles",
  version: 1,
  input: h.object({ first: h.int(), second: h.int() }),
  output: h.int(),
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.minutes(5)),
});

export const sumOfDoublesBody = implement(sumOfDoubles, {
  checkInputs: [{ first: 1, second: 2 }],
  build(g, input) {
    const first = g.task("double_first", double, { number: input.first });
    const second = g.task("double_second", double, { number: input.second });
    const total = g.task(
      "add",
      add,
      { left: first.value(), right: second.value() },
      { waitsFor: AllOf([first, second]) },
    );

    return g.end({ output: total, completesWhen: AllOf([total]) });
  },
});

export const definitions = Definitions({
  tasks: [doubleBody, addBody],
  workflows: [sumOfDoublesBody],
});
```

- `defineGraph` takes six required fields: `name`, `version`, `input`, `output`, `execution` and `deadline`. The deadline is `RunDeadline.after(duration)` or `RunDeadline.NO_DEADLINE`. `version` is from 1 to 32,767.
- `implement(graph, { checkInputs, build })` gives the graph its builder. `build(g, input)` reads the input and declares the nodes on the graph builder `g`. It returns `g.end(...)`.
- `g.task(nodeId, task, input)` adds a node that runs a task. The node id is unique in the graph. The type of the input is the input type of the task.
- A node with no `waitsFor` is ready at once. Both `double` nodes run at the same time.
- `first.value()` stands for the output of the node `double_first` inside the input of a later node. Its type is `number`, so the compiler holds the wiring to the input of `add`.
- `waitsFor: AllOf([first, second])` makes the node `add` wait until both nodes completed.
- `g.end({ output: total, completesWhen: AllOf([total]) })` names the node whose output is the output of the graph, and the rule that ends the run as completed.
- `checkInputs` are example inputs. `perennial check` runs the builder on each one and validates the graph that it makes.

## 2. Build the App

`app.ts`:

```ts title="app.ts"
import { Duration, Perennial } from "perennial-engine";

import { definitions } from "./workflow.ts";

export function buildApp() {
  return Perennial.create(definitions, {
    database: { url: process.env["DATABASE_URL"] ?? "" },
    worker: {
      name: "docs-worker",
      sharedAsync: { count: 1, seatsPerProcess: 8, maxDrainTime: Duration.seconds(30) },
      workflows: { wakeUpCrashLimit: 3 },
    },
  });
}

export { definitions };
```

`workflows: { wakeUpCrashLimit: 3 }` sets the count of failed wake-ups that quarantines one run (1 to 1,000). A wake-up is one turn in which a worker moves a workflow run forward. A quarantined run runs no wake-up until `app.unblock` after a fix of the cause. See [What Counts Toward the Crash Limit](/perennial/workers/worker-architecture/#what-counts-toward-the-crash-limit). A worker that serves workflows sets this policy.

Check the graph, then run the worker:

```bash
npx perennial check app.ts:buildApp
npx perennial worker app.ts:buildApp
```

```text
check passed: 3 definitions, 1 builders
[DEFAULT] queue (task double): default (priority 50)
[DEFAULT] retry (task double): none (at most one attempt)
[DEFAULT] retention (task double): 7 days
[DEFAULT] cancel_grace (task double): 5 s
[DEFAULT] output_limit (task double): 1 GiB
[DEFAULT] queue (task add): default (priority 50)
[DEFAULT] retry (task add): none (at most one attempt)
[DEFAULT] retention (task add): 7 days
[DEFAULT] cancel_grace (task add): 5 s
[DEFAULT] output_limit (task add): 1 GiB
[DEFAULT] queue (workflow sum_of_doubles version 1): default (priority 50)
[DEFAULT] retention (workflow sum_of_doubles version 1): 7 days
[WORKER] a lost worker is declared dead after 185 s (self_stop_after 120 s + beat_interval 30 s + kill of the children 5 s + liveness_margin 30 s); its running work is recovered within 310 s (+ beat_interval 30 s + kill of the children 5 s + 3 recovery turns of 30 s)
```

## 3. Start the Graph

`producer.ts`:

```ts title="producer.ts"
import { Duration, Perennial } from "perennial-engine";

import { definitions, sumOfDoubles } from "./workflow.ts";

const created = Perennial.create(definitions, { database: { url: process.env["DATABASE_URL"] ?? "" } });

if (created.kind !== "OK") {
  throw new Error(`invalid Perennial config: ${JSON.stringify(created.error.problems)}`);
}

const app = created.value;

try {
  const started = await app.start(sumOfDoubles, { first: 3, second: 4 });

  switch (started.kind) {
    case "STARTED": {
      const result = await app.wait(started.run, { maxWait: Duration.seconds(30) });

      switch (result.kind) {
        case "COMPLETED":
          console.log(result.value);
          break;
        case "NOT_COMPLETED":
          throw new Error(`the graph did not complete (${result.reason.code}): ${result.reason.detail}`);
        case "STILL_OPEN":
          throw new Error(`the graph is still open: ${result.state}`);
        case "NOT_READ":
          throw new Error(`wait refused (${result.reason.code}): ${result.reason.detail}`);
        default:
          result satisfies never;
      }

      break;
    }
    case "NOT_STARTED":
      throw new Error(`start refused (${started.reason.code}): ${started.reason.detail}`);
    case "MAYBE_STARTED":
      throw new Error(`start outcome unknown (${started.reason.code}): run ${started.run.id.toText()} may exist`);
    default:
      started satisfies never;
  }
} finally {
  await app.close();
}
```

```bash
bun producer.ts
```

```text
14
```

`app.start` takes a graph or a durable function. It returns `STARTED`, `NOT_STARTED` or `MAYBE_STARTED` like `app.send`. `app.wait` returns `COMPLETED` with the value that `g.end({ output })` named.

## What the Graph Does When a Node Fails

A failed or skipped dependency skips the nodes that wait for it. Only a node that waits for `node.ended()` tolerates a failed dependency. A node that reads `node.outcome()` must have that node in its own `waitsFor`. To read a failed outcome, wait for `node.ended()`: a wait for the node itself skips the reader when the node fails.

The other nodes run while `completesWhen` can still hold. When a failure makes it impossible, Perennial skips the nodes that did not start, and the run ends when its running attempts finish. In this example every node must complete, so one failed node ends the run. See [What a Failing Node Does](/perennial/typescript/concepts/workflows/workflow-api/#what-a-failing-node-does).

`node.outcome()` gives a later node the outcome of a node: a completed value, a declared error, a failure with a code of Perennial (`BUILT_IN_FAILURE`), a returned failed outcome (`FAILED_OUTCOME_RETURNED`), a cancel, a deadline, `NODE_SKIPPED`, or `NODE_NOT_ENDED` (the node had not ended when the task read it). `outcomesOf(nodes)` gives the outcomes of a list of nodes in order. See [Workflow Semantics](/perennial/concepts/workflows/workflow-semantics/).

## Next Steps

- [First Durable Function](/perennial/typescript/quick-start/first-durable-function/): the other form of workflow, written as a function.
- [Running a Worker](/perennial/typescript/quick-start/running-a-worker/): the child processes of a worker.
- [Web UI Mount](/perennial/typescript/monitoring/web-ui-mount/): see your runs in a browser.
- [Deploy Checklist](/perennial/operations/deploy-checklist/): the settings to check before production.
