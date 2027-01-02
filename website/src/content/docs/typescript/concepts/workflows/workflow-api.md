---
title: Workflow API
summary: A graph is a workflow whose nodes a builder function declares. Nodes wait for joins, pass values and outcomes to later nodes, and the run ends by one rule.
related: [durable-functions, signals, subworkflows, ../../tasks/retrieving-results, ../../../concepts/workflows/workflow-semantics]
tags: [typescript, workflow, graph, defineGraph, GraphBuilder, joins, nodes, fan-out]
---

# Workflow API

A graph is one of the two forms of a workflow. The other form is a [durable function](/perennial/typescript/concepts/workflows/durable-functions/). A graph is a set of nodes. Each node runs a task, runs a child workflow, waits for a signal or waits for a time. A node says what it waits for. The graph ends by one rule.

A builder function declares the nodes. Perennial calls the builder with the input of the run, so the number of nodes can depend on the input: a fan-out over a list is a loop in the builder. The builder only declares. It runs no task and reads no outside state.

The statuses, the joins and the failure rules are shared with the other clients. See [Workflow Semantics](/perennial/concepts/workflows/workflow-semantics/).

## An Example

`tasks.ts` defines the tasks of three graphs. `graphs.ts` defines the graphs.

- `process_batch` processes a list of files, summarizes the outcomes of every file, and ends with the summary.
- `release` waits for a signal, sleeps, and publishes.
- `gate` runs three checks and deploys when two of them passed.

`tasks.ts`:

```ts title="tasks.ts"
import { defineError, defineTask, Duration, err, h, implement, ok, Retention, type TaskResult } from "perennial-engine";

export const FileCorrupt = defineError("FILE_CORRUPT", h.object({ fileName: h.string() }));
export type FileCorrupt = h.infer<typeof FileCorrupt>;

export const processFile = defineTask({
  name: "process_file",
  input: h.object({ fileName: h.string() }),
  output: h.object({ byteCount: h.int() }),
  errors: [FileCorrupt],
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(15),
  retention: Retention.days(1),
});

export const processFileBody = implement(
  processFile,
  async (_attempt, input): Promise<TaskResult<{ readonly byteCount: number }, FileCorrupt>> => {
    if (input.fileName.startsWith("bad")) return err(FileCorrupt({ fileName: input.fileName }));
    return ok({ byteCount: input.fileName.length * 10 });
  },
);

export const summarize = defineTask({
  name: "summarize",
  input: h.object({ outcomes: h.array(h.nodeOutcome(processFile)) }),
  output: h.object({ good: h.int(), corrupt: h.int(), unfinished: h.int(), totalBytes: h.int() }),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(15),
  retention: Retention.days(1),
});

export interface Summary {
  readonly good: number;
  readonly corrupt: number;
  readonly unfinished: number;
  readonly totalBytes: number;
}

export const summarizeBody = implement(summarize, async (_attempt, input): Promise<TaskResult<Summary>> => {
  let good = 0;
  let corrupt = 0;
  let unfinished = 0;
  let totalBytes = 0;
  for (const outcome of input.outcomes) {
    switch (outcome.kind) {
      case "COMPLETED":
        good += 1;
        totalBytes += outcome.value.byteCount;
        break;
      case "FILE_CORRUPT":
        corrupt += 1;
        break;
      case "NOT_COMPLETED":
      case "NODE_NOT_ENDED":
        unfinished += 1;
        break;
      default:
        return outcome satisfies never;
    }
  }
  return ok({ good, corrupt, unfinished, totalBytes });
});

export const publishRelease = defineTask({
  name: "publish_release",
  input: h.object({ version: h.string(), approval: h.object({ by: h.string() }) }),
  output: h.string(),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(15),
  retention: Retention.days(1),
});

export const publishReleaseBody = implement(publishRelease, async (_attempt, input): Promise<TaskResult<string>> => {
  return ok(`${input.version} published, approved by ${input.approval.by}`);
});

export const CheckFailed = defineError("CHECK_FAILED", h.object({ name: h.string() }));
export type CheckFailed = h.infer<typeof CheckFailed>;

export const runCheck = defineTask({
  name: "run_check",
  input: h.object({ name: h.string(), failing: h.array(h.string()) }),
  output: h.string(),
  errors: [CheckFailed],
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(15),
  retention: Retention.days(1),
});

export const runCheckBody = implement(runCheck, async (_attempt, input): Promise<TaskResult<string, CheckFailed>> => {
  if (input.failing.includes(input.name)) return err(CheckFailed({ name: input.name }));
  return ok(`${input.name} passed`);
});

export const deploy = defineTask({
  name: "deploy",
  input: h.object({ version: h.string() }),
  output: h.string(),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(15),
  retention: Retention.days(1),
});

export const deployBody = implement(deploy, async (_attempt, input): Promise<TaskResult<string>> => ok(`deployed ${input.version}`));
```

`graphs.ts`:

```ts title="graphs.ts"
import { AllOf, defineGraph, defineSignal, Duration, h, implement, outcomesOf, QuorumOf, Retention, RunDeadline } from "perennial-engine";

import { deploy, processFile, publishRelease, runCheck, summarize } from "./tasks.ts";

// Fan-out at run time, fan-in after every file node has ended with any outcome.
export const processBatch = defineGraph({
  name: "process_batch",
  version: 1,
  input: h.object({ fileNames: h.array(h.string()) }),
  output: h.object({ good: h.int(), corrupt: h.int(), unfinished: h.int(), totalBytes: h.int() }),
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.hours(1)),
  retention: Retention.days(1),
});

export const processBatchBody = implement(processBatch, {
  checkInputs: [{ fileNames: ["a.csv", "b.csv"] }, { fileNames: [] }],
  build(g, input) {
    const files = input.fileNames.map((fileName, index) => g.task(`file_${index}`, processFile, { fileName }));
    // A join takes at least one member (a non-empty tuple): with no file there is no join.
    const [firstFile, ...otherFiles] = files;
    const allEnded =
      firstFile === undefined ? undefined : AllOf([firstFile.ended(), ...otherFiles.map((node) => node.ended())]);
    const summary = g.task("summarize", summarize, { outcomes: outcomesOf(files) }, { waitsFor: allEnded });
    return g.end({ output: summary, completesWhen: AllOf([summary]) });
  },
});

export const releaseApproved = defineSignal({
  name: "release_approved",
  payload: h.object({ by: h.string() }),
  bufferLimit: 3,
});

// A signal wait node and a sleep node gate the publish node.
export const release = defineGraph({
  name: "release",
  version: 1,
  input: h.object({ version: h.string() }),
  output: h.string(),
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.hours(1)),
  retention: Retention.days(1),
  signals: [releaseApproved],
});

export const releaseBody = implement(release, {
  checkInputs: [{ version: "1.0.0" }],
  build(g, input) {
    const approval = g.signalWait("approval", releaseApproved, { until: Duration.minutes(10) });
    const coolOff = g.sleep("cool_off", Duration.seconds(1), { waitsFor: AllOf([approval]) });
    const published = g.task(
      "publish",
      publishRelease,
      { version: input.version, approval: approval.value() },
      { waitsFor: AllOf([approval, coolOff]) },
    );
    return g.end({ output: published, completesWhen: AllOf([published]) });
  },
});

// Three checks, and the deploy waits for two of them. A check that fails does not end the run by itself.
export const gate = defineGraph({
  name: "gate",
  version: 1,
  input: h.object({ failing: h.array(h.string()) }),
  output: h.string(),
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.minutes(10)),
  retention: Retention.days(1),
});

export const gateBody = implement(gate, {
  checkInputs: [{ failing: [] }, { failing: ["lint", "unit"] }],
  build(g, input) {
    const check = (name: string) => g.task(name, runCheck, { name, failing: input.failing });
    const checks = [check("unit"), check("lint"), check("e2e")] as const;
    const deployed = g.task("deploy", deploy, { version: "2.0.0" }, { waitsFor: QuorumOf(2, checks) });
    return g.end({ output: deployed, completesWhen: AllOf([deployed]) });
  },
});
```

`app.ts`:

```ts title="app.ts"
import { Definitions, Duration, Perennial } from "perennial-engine";

import { deployBody, processFileBody, publishReleaseBody, runCheckBody, summarizeBody } from "./tasks.ts";
import { gateBody, processBatchBody, releaseBody } from "./graphs.ts";

export const definitions = Definitions({
  tasks: [processFileBody, summarizeBody, publishReleaseBody, runCheckBody, deployBody],
  workflows: [processBatchBody, releaseBody, gateBody],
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

`producer.ts`:

```ts title="producer.ts"
import { Duration, Perennial } from "perennial-engine";

import { definitions } from "./app.ts";
import { gate, processBatch, release, releaseApproved } from "./graphs.ts";

const created = Perennial.create(definitions, { database: { url: process.env["DATABASE_URL"] ?? "" } });
if (created.kind !== "OK") throw new Error(JSON.stringify(created.error.problems));
const app = created.value;
const WAIT = { maxWait: Duration.seconds(30) };

try {
  const batch = await app.start(processBatch, { fileNames: ["a.csv", "bad.csv", "c.csv"] });
  if (batch.kind !== "STARTED") throw new Error(`start refused: ${batch.kind}`);
  const summary = await app.wait(batch.run, WAIT);
  if (summary.kind !== "COMPLETED") throw new Error(`batch: ${summary.kind}`);
  console.log("batch:", JSON.stringify(summary.value));

  const started = await app.start(release, { version: "1.0.0" });
  if (started.kind !== "STARTED") throw new Error(`start refused: ${started.kind}`);
  const signaled = await app.signal(started.run, releaseApproved, { by: "ada" });
  if (signaled.kind !== "SIGNALED") throw new Error(`signal: ${signaled.kind}`);
  const published = await app.wait(started.run, WAIT);
  if (published.kind !== "COMPLETED") throw new Error(`release: ${published.kind}`);
  console.log("release:", published.value);

  for (const failing of [[], ["lint"], ["lint", "unit"]]) {
    const run = await app.start(gate, { failing });
    if (run.kind !== "STARTED") throw new Error(`start refused: ${run.kind}`);
    const ended = await app.wait(run.run, WAIT);
    switch (ended.kind) {
      case "COMPLETED":
        console.log(`failing [${failing.join(", ")}]:`, ended.value);
        break;
      case "NOT_COMPLETED":
        console.log(`failing [${failing.join(", ")}]:`, ended.reason.code);
        break;
      default:
        throw new Error(`gate: ${ended.kind}`);
    }
    if (failing.length === 2) {
      const steps = await app.steps(run.run, { pageSize: 10 });
      if (steps.kind !== "FOUND") throw new Error(`steps: ${steps.kind}`);
      for (const step of steps.value.items) console.log(`  ${step.node}: ${step.text}`);
    }
  }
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
check passed: 8 definitions, 5 builders
[DEFAULT] queue (task process_file): default (priority 50)
[DEFAULT] retry (task process_file): none (at most one attempt)
[DEFAULT] cancel_grace (task process_file): 5 s
[DEFAULT] output_limit (task process_file): 1 GiB
[DEFAULT] queue (task summarize): default (priority 50)
[DEFAULT] retry (task summarize): none (at most one attempt)
[DEFAULT] cancel_grace (task summarize): 5 s
[DEFAULT] output_limit (task summarize): 1 GiB
[DEFAULT] queue (task publish_release): default (priority 50)
[DEFAULT] retry (task publish_release): none (at most one attempt)
[DEFAULT] cancel_grace (task publish_release): 5 s
[DEFAULT] output_limit (task publish_release): 1 GiB
[DEFAULT] queue (task run_check): default (priority 50)
[DEFAULT] retry (task run_check): none (at most one attempt)
[DEFAULT] cancel_grace (task run_check): 5 s
[DEFAULT] output_limit (task run_check): 1 GiB
[DEFAULT] queue (task deploy): default (priority 50)
[DEFAULT] retry (task deploy): none (at most one attempt)
[DEFAULT] cancel_grace (task deploy): 5 s
[DEFAULT] output_limit (task deploy): 1 GiB
[DEFAULT] queue (workflow process_batch version 1): default (priority 50)
[DEFAULT] queue (workflow release version 1): default (priority 50)
[DEFAULT] queue (workflow gate version 1): default (priority 50)
[WORKER] a lost worker is declared dead after 185 s (self_stop_after 120 s + beat_interval 30 s + kill of the children 5 s + liveness_margin 30 s); its running work is recovered within 310 s (+ beat_interval 30 s + kill of the children 5 s + 3 recovery turns of 30 s)
batch: {"good":2,"corrupt":1,"unfinished":0,"totalBytes":100}
release: 1.0.0 published, approved by ada
failing []: deployed 2.0.0
failing [lint]: deployed 2.0.0
failing [lint, unit]: END_JOIN_NOT_MET
  unit: ENDED FAILED FAILED
  lint: ENDED FAILED FAILED
  e2e: ENDED SUCCEEDED COMPLETED
  deploy: SKIPPED
```

## The Declaration

`defineGraph({ name, version, input, output, execution, deadline, ... })` has six required fields. `implement(graph, { checkInputs, build })` gives the body.

| Field | Meaning |
|-------|---------|
| `name`, `version` | The stored name and the version (1 to 32,767). |
| `input`, `output` | The schemas of the input and the output of the run. |
| `execution` | `"SHARED_ASYNC"` or `"ISOLATED"`: the kind of seat that runs the wake-ups of the run, and the builder with them. `"SHARED_THREAD"` is refused with `EXECUTION_MODE_NOT_SUPPORTED_BY_CLIENT`. The tasks of the nodes have their own `execution`. |
| `deadline` | `RunDeadline.after(duration)` or `RunDeadline.NO_DEADLINE`. A run that is open at its deadline ends `DEADLINE_PASSED`. |
| `signals` | The signals that the graph receives. A graph takes only signals with no reply. |
| `queue`, `retention`, `published`, `endHooks`, `runLimit`, `otherTargets` | As for a durable function. `perennial check` reads the source of `build` and names the target of each `g.task` and `g.child` call, on each branch, as it does for the calls of a durable body. A call that picks its target lists the candidates: `g.task("work", picked, input, { among: [small, large] })`. Without that list it is refused with `WAIT_TARGETS_NOT_DECLARED`. `otherTargets` is for a builder object that goes to another function, and for a name that the check does not follow. A run whose builder makes a node outside the list of the version, or outside the `among` of its call (`NODE_DEFINITION_NOT_IN_CANDIDATES`), is quarantined with `GRAPH_BUILD_REFUSED`. See [Declare Wait Targets](/perennial/typescript/concepts/workflows/durable-functions/#declare-wait-targets). |

The body has two parts:

- `checkInputs` has 1 to 100 example inputs. `perennial check` runs the builder on each one and validates the graph that it makes. Include the edge cases: an empty list, one item, the failing item.
- `build(g, input)` takes a `GraphBuilder` and the input. It returns `g.end(...)`.

The calls that start a run, and their options, are in [Workflow Semantics](/perennial/concepts/workflows/workflow-semantics/#starts).

A workflow definition (a graph or a durable function) has `parseLostStart(text)`. It reads a stored lost start (`maybe.toText()` of a `MAYBE_STARTED` outcome), typed for `app.repeat`. `parseLostKeyedStart(text)` reads the text of a `MAYBE_KEYED_STARTED` outcome. The text holds the input: treat it as private data.

## Nodes

A graph has up to 10,000 nodes. A node id is unique in the graph and has 1 to 255 bytes. Every builder method returns a node object.

| Method | Node |
|--------|------|
| `g.task(id, task, input, { waitsFor, startBy, queue, priority, publishAs, endHooks })` | Runs a task. With no `waitsFor` the node is ready at once. `queue` takes the place of the task's queue, and `priority` (1 to 100, 1 first) the place of the queue's priority. A queue that no definition names is not registered, and the run is quarantined at the node. |
| `g.child(id, workflow, input, { waitsFor, deadline, priority, endHooks })` | Runs a durable function or a graph as a child run. See [Subworkflows](/perennial/typescript/concepts/workflows/subworkflows/). |
| `g.signalWait(id, signal, { until, matchKey, waitsFor })` | Waits for a signal. If `until` passes first, the node fails with `SIGNAL_WAIT_TIMED_OUT`. |
| `g.sleep(id, until, { waitsFor })` | Waits for a length of time from the moment it is ready, or for a time (a `Date` or an `Instant`). A sleep that becomes ready while the run is paused starts at the resume, so its length counts from the resume. A sleep of a fixed length that is longer than the deadline of the graph is refused with `SLEEP_LONGER_THAN_DEADLINE`. |
| `g.join(id, join)` | Holds a join as a node, so that several later nodes can wait for it. |
| `g.origin()`, `g.rootOrigin()` | What made this run, and the origin of the root run of its tree. A rerun starts a new tree, so its `rootOrigin()` is `RERUN_OF` with its direct source. |

## End Hooks

An end hook starts a task or a workflow when a run or a step ends. It runs for every end. A step or a node whose start is refused (a full run limit, a passed deadline, the nesting depth) ends as failed with no run, and its end hooks run too: they get the input of the step and the code of the refusal. A step or a node whose input is above the stored value limit (`STEP_INPUT_REFUSED`) has no stored input, so the code of its hook does not run: a task run of the hook ends as failed with `STORED_INPUT_UNREADABLE`, and a workflow run of the hook is quarantined. A node that is skipped starts no hook. A definition takes 0 to 8 `endHooks`. A node or a step takes 1 to 8.

- `EndHook.task(task, { startWithin })` starts a task run. `startWithin` is a length above 0 from the end of the run or the step in which every attempt, retries too, must begin, or absent for no bound.
- `EndHook.workflow(definition)` starts a run of a durable function or a graph.
- The input of the target is `RunEndHookInput` for a run (`run`, `input`, `end`, `endKind`) or `StepEndHookInput` for a step or a node (`runId`, `step`, `input`, `end`, `endKind`). Declare the input of the target with `h.runEndHookInput(definition)` or `h.stepEndHookInput(definition)`.
- A graph that an end hook starts takes a sample of this input in its `checkInputs`, as a plain object with these members.
- A durable function that an end hook starts can go on in a new segment with the input that it got: `ctx.newSegment(definition, input)`. A copy that the body builds itself is refused.
- A hook whose target meets the depth limit or a full `REFUSE` run limit starts no run. The event `END_HOOK_NOT_STARTED_EVENT` records the cause.
- `app.endHooks(run)` lists the runs that the end hooks of a run started. `app.endHooks(run, { step })` and `app.endHooks(run, { node })` do the same for one step of a durable function or one node of a graph.

## Joins

A join is a rule over nodes. It is the value of `waitsFor` and of `completesWhen`.

| Join | Holds when |
|------|------------|
| `AllOf([a, b])` | Every member holds. |
| `AnyOf([a, b])` | At least one member holds. |
| `QuorumOf(n, [a, b, c])` | At least `n` members hold. An `n` above the number of members is refused with `QUORUM_ABOVE_DEPENDENCY_COUNT`. |

A member is a node, `node.ended()`, or another join (at most 16 levels and 16,384 items). A node as a member holds when the node **completed**. `node.ended()` holds when the node ended with any outcome: completed, a declared error, a failure, a cancel or a skip. Use `ended()` for a node that must run after a failure, such as the summary of mixed outcomes in `process_batch`. A node that waits for `ended()` runs only while `completesWhen` can still hold (see [The End of the Run](#the-end-of-the-run)).

A join that can no longer hold **skips** the nodes that wait for it. A join needs at least one member (`GRAPH_JOIN_WITHOUT_MEMBERS`), names a member once (`GRAPH_JOIN_MEMBER_REPEATED`), and a `QuorumOf` needs an `n` above 0 (`QUORUM_NOT_ABOVE_ZERO`). A skipped node never runs and has the outcome `NOT_COMPLETED` with `NODE_SKIPPED`. In `gate`, the node `deploy` waits for two of three checks. When two checks fail, the join cannot hold, and `deploy` is skipped.

## Values and Outcomes

The input of a node can hold the result of an earlier node. The builder writes that result as a stand-in.

- `node.value()` stands for the output of a node. It has the output type of the task, so the type checker holds the wiring: `{ version, approval: approval.value() }`. A node that reads `value()` must have a `waitsFor` that requires the source to complete, such as an `AllOf` with the source.
- `node.outcome()` stands for the outcome of a node: `COMPLETED` with a value, the declared error as itself, `NOT_COMPLETED`, or `NODE_NOT_ENDED`. Each kind of node has it. The outcome of a sleep or a join that completes is `COMPLETED` with `null`. Its schema is `h.nodeOutcome(definition)` for a task or a child, `h.nodeOutcome(signal)` for a signal wait, and `h.nodeOutcome()` for a sleep or a join.
- `valuesOf(nodes)` and `outcomesOf(nodes)` stand for the values or the outcomes of a list of nodes, in order. `outcomesOf` is the way to fan in a list whose members can fail. The task that takes it declares the field with `h.array(h.nodeOutcome(task))`, as `summarize` does.

A stand-in is the whole value of one field of the input of a node. A `node.value()` can also be the whole input. A stand-in that the builder reads, such as `approval.value().by`, is refused with `NODE_VALUE_USED_OUTSIDE_INPUT`. A node that reads the value or the outcome of another node must wait for it. For `outcome()` and `outcomesOf()`, the source is a member of the `waitsFor` of the node itself; in an `AnyOf` or a `QuorumOf` the outcome can be `NODE_NOT_ENDED`. For `value()` and `valuesOf()`, the source can also be behind a `g.join` node. A binding to a node that is not a dependency is refused with `NODE_INPUT_NOT_A_DEPENDENCY`. A `value()` of a node that its `waitsFor` does not require to complete is refused with `NODE_VALUE_NOT_REQUIRED_BY_WAITS_FOR`. A `value()` of a sleep or a join node is refused with `NODE_VALUE_OF_NODE_WITHOUT_VALUE`.

Perennial holds each input to the declared input type of the task when the node starts.

## The End of the Run

`g.end({ output, completesWhen })` names two things: the node whose output is the output of the run, and the join that says the run is complete. The output is a node with a value: a task, a child workflow or a signal wait. A sleep and a join have no value, and the type checker refuses them.

- When `completesWhen` holds, the run ends `COMPLETED` with the output of `output`.
- When every node ended and `completesWhen` does not hold, or when a failure makes `completesWhen` impossible, the run ends `NOT_COMPLETED` with `END_JOIN_NOT_MET`. The reason lists up to 100 of the needed nodes that did not complete, and the total count.
- Every sink node (a node that no other node waits for) must be in `completesWhen`. A graph that leaves a sink out is refused with `SINK_NODE_NOT_IN_END_JOIN`. Use `node.ended()` for a sink whose failure the run tolerates.

`output` names a node that gives a value, not a sleep or a join (`OUTPUT_NODE_HAS_NO_VALUE`), and `completesWhen` requires that node to complete (`OUTPUT_NODE_NOT_REQUIRED_BY_END_JOIN`). A graph has no declared errors. Its wait answers `COMPLETED` with the value, or `NOT_COMPLETED` with a failure, a cancel, a deadline or `END_JOIN_NOT_MET`.

## What a Failing Node Does

A node that ends with a declared error, a failure, a cancel or a deadline does not end the run by itself. It ends. The nodes that wait for it through a join that needs it to complete are skipped. A node that waits for `node.ended()` runs only while `completesWhen` can still hold. `perennial check` refuses such a node when `completesWhen` needs `node` to complete, directly or through the nodes after it (`ENDED_NODE_REQUIRED_BY_END_JOIN`): it never runs after a failure of `node`. Wait for the node itself, or use an output and a `completesWhen` that do not need it. When a failure makes `completesWhen` impossible, the run enters its ending: no new node starts, each running attempt finishes and keeps its result, and Perennial cancels each waiting step and each open child workflow, and skips every node that has not started. The run then ends `END_JOIN_NOT_MET`. The end rule decides the result of the run.

## Reading a Run

`app.steps(run, { pageSize })` lists the nodes of a graph run with their states: `ENDED`, `SKIPPED`, an open state, or `KEPT_RUNNING`. The `gate` example prints it for the run with two failing checks. `app.step(run, "node_id", task)` reads one node by its id, typed by its definition. `app.step(run, "node_id", signal)` reads a signal wait node: its outcome is `COMPLETED` with the payload, or `NOT_COMPLETED` with `BUILT_IN_FAILURE` (`SIGNAL_WAIT_TIMED_OUT`), `CANCELLED` when the run ended first, or `NODE_SKIPPED`. A node of another definition, or of none (a sleep, a join), gives `NOT_READ` with the code `STEP_OF_ANOTHER_DEFINITION`. A read before the first wake-up built the graph gives `NOT_READ` with `GRAPH_NOT_BUILT_YET`.

## Next Steps

- [Subworkflows](/perennial/typescript/concepts/workflows/subworkflows/)
- [Signals](/perennial/typescript/concepts/workflows/signals/)
- [Durable Functions](/perennial/typescript/concepts/workflows/durable-functions/)
- [Workflow Semantics](/perennial/concepts/workflows/workflow-semantics/)
