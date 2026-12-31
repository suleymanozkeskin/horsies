/** A signal to a run whose record retention dropped, an end request or a version move of a graph run, a read or a wait
 * by a ref of the other workflow form, and a rerun by a ref of another definition: each call answers with the reason of
 * its contract, in a caller transaction, in a database step, from the app and from a durable body. */

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import { Client } from "pg";

import {
  AllOf,
  HeldCall,
  Definitions,
  Duration,
  DurableRunRef,
  GraphRunRef,
  Once,
  Retention,
  Retry,
  RunDeadline,
  TestRuntime,
  WorkflowRunId,
  defineDatabaseStepTask,
  defineDurableFunction,
  defineGraph,
  definePublishedValue,
  defineSignal,
  defineTask,
  h,
  implement,
  ok,
  ignore,
} from "perennial-engine";
import type { ChangeToken, WorkflowRunRef } from "perennial-engine";

import { assertKind, assertOk } from "../support/outcomes.ts";
import { withTempDatabase } from "../support/pg.ts";

const TEST_TIMEOUT_MS = 60_000;
const ECHO_NAME = "other_runs_echo";
const RECEIVER_NAME = "other_runs_receiver";
const GRAPH_NAME = "other_runs_graph";
const THE_GRAPH = { kind: "WORKFLOW", name: GRAPH_NAME };

const GO = defineSignal({ name: "go", payload: h.object({ tag: h.string() }), bufferLimit: 4 });
const STATUS = definePublishedValue({ name: "status", value: h.string() });

const ECHO = defineTask({
  name: ECHO_NAME,
  input: h.object({ label: h.string() }),
  output: h.object({ label: h.string() }),
  execution: "SHARED_ASYNC",
  cancelGrace: Duration.seconds(1),
  timeout: Duration.seconds(10),
  retry: Retry.none(),
  retention: Retention.days(1),
});

const OTHER_TASK = defineTask({
  name: "other_runs_other_task",
  input: h.object({ label: h.string() }),
  output: h.object({ label: h.string() }),
  execution: "SHARED_ASYNC",
  cancelGrace: Duration.seconds(1),
  timeout: Duration.seconds(10),
  retry: Retry.none(),
  retention: Retention.days(1),
});

/** The test runtime drops no partition: its purge removes the record of an ended run after the retention. The purge
 * leaves a record to the drop of its partition when that drop is at most one partition away, as it always is with a
 * retention of one day. */
const PURGED_AFTER = Retention.days(7);

const RECEIVER = defineDurableFunction({
  name: RECEIVER_NAME,
  version: 1,
  input: h.object({ label: h.string() }),
  output: h.object({ label: h.string() }),
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.days(1)),
  retention: PURGED_AFTER,
  signals: [GO],
});

const GRAPH = defineGraph({
  name: GRAPH_NAME,
  version: 1,
  input: h.object({ label: h.string() }),
  output: h.object({ label: h.string() }),
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.days(1)),
  retention: Retention.days(1),
});

const SIGNAL_IN_STEP = defineDatabaseStepTask({
  name: "other_runs_signal_in_step",
  input: h.object({ receiver: h.string() }),
  output: h.object({ held: h.string() }),
  timeout: Duration.seconds(10),
  retry: Retry.none(),
});

const SIGNALS_IN_STEP = defineDurableFunction({
  name: "other_runs_signals_in_step",
  version: 1,
  input: h.object({ receiver: h.string() }),
  output: h.object({ held: h.string() }),
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.days(1)),
  retention: Retention.days(1),
  otherTargets: [SIGNAL_IN_STEP],
});

const ASKER = defineDurableFunction({
  name: "other_runs_asker",
  version: 1,
  input: h.object({ run: h.string() }),
  output: h.object({ end: h.string(), move: h.string(), signal: h.string() }),
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.days(1)),
  retention: Retention.days(1),
});

function runIdOf(text: string): WorkflowRunId {
  return assertOk(WorkflowRunId.parse(text));
}

/** The definition that a refused call found, or the whole outcome. It reads `kind`: a body that returns and never read
 * the `kind` of a failed outcome ends as failed. */
function foundBy(outcome: { readonly kind: string; readonly reason?: { readonly kind: string } }): string {
  const { kind, reason } = outcome;

  if (reason !== undefined && reason.kind === "RUN_OF_ANOTHER_DEFINITION" && "found" in reason) {
    return JSON.stringify(reason.found);
  }

  return `${kind}: ${JSON.stringify(outcome)}`;
}

const DEFINITIONS = Definitions({
  tasks: [
    implement(ECHO, async (_attempt, input) => ok(input)),
    implement(OTHER_TASK, async (_attempt, input) => ok(input)),
    implement(SIGNAL_IN_STEP, async (tx, input) => {
      const signaled = await tx.afterCommit.signal(RECEIVER.ref(runIdOf(input.receiver)), GO, { tag: "late" });

      return ok({ held: signaled.kind === "SIGNAL_HELD" ? signaled.call.toText() : JSON.stringify(signaled) });
    }),
  ],
  workflows: [
    implement(RECEIVER, async (ctx, input) => {
      ignore(await ctx.wait(GO.arrival(),{ until: Duration.hours(12) }));

      return ok(input);
    }),
    implement(GRAPH, {
      checkInputs: [{ label: "check" }],
      build(g, input) {
        const node = g.task("node", ECHO, input);

        return g.end({ output: node, completesWhen: AllOf([node]) });
      },
    }),
    implement(SIGNALS_IN_STEP, async (ctx, input) => {
      const step = await ctx.runDatabaseStep(SIGNAL_IN_STEP, input);

      return ok({ held: step.kind === "COMPLETED" ? step.value.held : JSON.stringify(step) });
    }),
    implement(ASKER, async (ctx, input) => {
      const run = DurableRunRef.ofId(runIdOf(input.run));
      const ended = await ctx.requestEnd(run, { window: Duration.days(1), reason: "stop" });
      const moved = await ctx.moveToVersion(run, { version: 2, reason: "next" });

      const signaled = await ctx.signal(run, GO, { tag: "other form" });

      return ok({ end: foundBy(ended), move: foundBy(moved), signal: foundBy(signaled) });
    }),
  ],
});

async function withRuntime(suffix: string, body: (rt: TestRuntime, databaseUrl: string) => Promise<void>): Promise<void> {
  await withTempDatabase(suffix, async (databaseUrl) => {
    const rt = assertOk(await TestRuntime.create(DEFINITIONS, { url: databaseUrl }));

    try {
      await body(rt, databaseUrl);
    } finally {
      await rt.close();
    }
  });
}

async function idle(rt: TestRuntime): Promise<void> {
  assertOk(await rt.runUntilIdle({ maxItems: 500 }));
}

/** The id of a run of `RECEIVER` that ended, and whose record retention dropped. */
async function droppedRun(rt: TestRuntime): Promise<WorkflowRunId> {
  const started = assertKind(await rt.app.start(RECEIVER, { label: "x" }), "STARTED");

  ignore(assertKind(
    await rt.app.cancel(started.run, { runningSteps: "STOP_RUNNING_STEPS", reason: "not needed" }),
    "APPLIED",
  ));
  await idle(rt);
  assertOk(await rt.clock.advance(Duration.days(60)));
  await idle(rt);

  const state = assertKind(await rt.app.state(started.run), "NOT_READ");

  assert.equal(state.reason.kind, "RUN_DROPPED_BY_RETENTION", JSON.stringify(state));

  return started.run.id;
}

/** Fails unless the apply of a held signal was refused because retention dropped its run. */
function assertNamesTheDrop(answer: { readonly kind: string }): void {
  const reason = "reason" in answer ? answer.reason : undefined;

  assert.equal(answer.kind, "NOT_SIGNALED", JSON.stringify(answer));
  assert.match(JSON.stringify(reason), /"RUN_DROPPED_BY_RETENTION"/);
}

/** A ref made from an id alone: its values stay encoded. */
type DurableRunById = ReturnType<typeof DurableRunRef.ofId>;

type GraphRunById = ReturnType<typeof GraphRunRef.ofId>;

interface Answered {
  readonly kind: string;
  readonly reason?: { readonly kind: string };
}

/** What each read and each wait that takes a run of either form answers. */
async function readsOfEitherForm(
  rt: TestRuntime,
  run: DurableRunById | GraphRunById,
  token: ChangeToken,
): Promise<[string, Answered][]> {
  const maxWait = Duration.seconds(0);

  return [
    ["state", await rt.app.state(run)],
    ["input", await rt.app.input(run)],
    ["published", await rt.app.published(run, STATUS)],
    ["endHooks", await rt.app.endHooks(run)],
    ["history", await rt.app.history(run, { pageSize: 10 })],
    ["waitChange", await rt.app.waitChange(run, { maxWait })],
    ["waitChange after a token", await rt.app.waitChange(run, { after: token, maxWait })],
    ["waitPublished", await rt.app.waitPublished(run, STATUS, { maxWait })],
    ["waitPublished after a token", await rt.app.waitPublished(run, STATUS, { after: token, maxWait })],
  ];
}

async function eachReadOfADurableRef(rt: TestRuntime, run: DurableRunById, token: ChangeToken): Promise<[string, Answered][]> {
  return [
    ...(await readsOfEitherForm(rt, run, token)),
    ["wait", await rt.app.wait(run, { maxWait: Duration.seconds(0) })],
    ["steps", await rt.app.steps(run, { pageSize: 10 })],
    ["step", await rt.app.step(run, 1, ECHO)],
    ["endHooks of a step", await rt.app.endHooks(run, { step: 1 })],
  ];
}

async function eachReadOfAGraphRef(rt: TestRuntime, run: GraphRunById, token: ChangeToken): Promise<[string, Answered][]> {
  return [
    ...(await readsOfEitherForm(rt, run, token)),
    ["wait", await rt.app.wait(run, { maxWait: Duration.seconds(0) })],
    ["steps", await rt.app.steps(run, { pageSize: 10 })],
    ["step", await rt.app.step(run, "node", ECHO)],
    ["endHooks of a node", await rt.app.endHooks(run, { node: "node" })],
  ];
}

async function stateToken(rt: TestRuntime, run: WorkflowRunRef<unknown, unknown, unknown>): Promise<ChangeToken> {
  return assertKind(await rt.app.waitChange(run, { maxWait: Duration.seconds(0) }), "SEEN").token;
}

describe("calls on a run that retention dropped and on a graph run", () => {
  test("a signal in a caller transaction to a dropped run is held, and its answer names the drop", { timeout: TEST_TIMEOUT_MS }, async () => {
    await withRuntime("dropped_caller_tx", async (rt, databaseUrl) => {
      const run = RECEIVER.ref(await droppedRun(rt));
      const pg = new Client({ connectionString: databaseUrl });

      await pg.connect();

      try {
        const committed = await rt.app.inTransaction(pg, async (tx) => tx.afterCommit.signal(run, GO, { tag: "late" }));
        const held = assertKind(assertKind(committed, "COMMITTED").value, "SIGNAL_HELD");

        await idle(rt);
        assertNamesTheDrop(await rt.app.heldAnswer(held.call));
      } finally {
        await pg.end();
      }
    });
  });

  test("a signal in a database step to a dropped run is held, and its answer names the drop", { timeout: TEST_TIMEOUT_MS }, async () => {
    await withRuntime("dropped_step", async (rt) => {
      const receiver = await droppedRun(rt);
      const sender = assertKind(await rt.app.start(SIGNALS_IN_STEP, { receiver: receiver.toText() }), "STARTED");

      await idle(rt);

      const output = assertOk(await rt.app.wait(sender.run, { maxWait: Duration.seconds(5) }));
      const call = assertOk(HeldCall.parse(output.held));

      assert.ok(call.kind === "SIGNAL", call.kind);
      await idle(rt);
      assertNamesTheDrop(await rt.app.heldAnswer(call));
    });
  });

  test("an end request and a version move of a graph run answer the graph that the run is of", { timeout: TEST_TIMEOUT_MS }, async () => {
    await withRuntime("graph_app", async (rt) => {
      const graph = assertKind(await rt.app.start(GRAPH, { label: "x" }), "STARTED");
      const run = DurableRunRef.ofId(graph.run.id);
      const ended = await rt.app.requestEnd(run, { window: Duration.days(1), reason: "stop" });
      const moved = await rt.app.moveToVersion(run, { version: 2, reason: "next" });

      assert.equal(ended.kind, "NOT_APPLIED", JSON.stringify(ended));
      assert.equal(foundBy(ended), JSON.stringify(THE_GRAPH));
      assert.equal(moved.kind, "NOT_APPLIED", JSON.stringify(moved));
      assert.equal(foundBy(moved), JSON.stringify(THE_GRAPH));
    });
  });

  test("a durable body that asks a graph run to end or to move, or signals it, gets the graph that the run is of", { timeout: TEST_TIMEOUT_MS }, async () => {
    await withRuntime("graph_body", async (rt) => {
      const graph = assertKind(await rt.app.start(GRAPH, { label: "x" }), "STARTED");
      const asker = assertKind(await rt.app.start(ASKER, { run: graph.run.id.toText() }), "STARTED");

      await idle(rt);

      const answers = assertOk(await rt.app.wait(asker.run, { maxWait: Duration.seconds(5) }));

      const found = JSON.stringify(THE_GRAPH);

      assert.deepEqual(answers, { end: found, move: found, signal: found });
    });
  });

  test("a signal by a ref of the other form answers the workflow of the run and sends nothing", { timeout: TEST_TIMEOUT_MS }, async () => {
    await withRuntime("signal_form", async (rt, databaseUrl) => {
      const started = assertKind(await rt.app.start(RECEIVER, { label: "x" }), "STARTED");
      const found = JSON.stringify({ kind: "WORKFLOW", name: RECEIVER_NAME });
      const otherForm = GraphRunRef.ofId(started.run.id);

      await idle(rt);
      assert.equal(foundBy(await rt.app.signal(otherForm, GO, { tag: "now" })), found);

      const pg = new Client({ connectionString: databaseUrl });

      await pg.connect();

      try {
        const committed = await rt.app.inTransaction(pg, async (tx) => tx.afterCommit.signal(otherForm, GO, { tag: "held" }));
        const held = assertKind(assertKind(committed, "COMMITTED").value, "SIGNAL_HELD");

        await idle(rt);
        assert.equal(foundBy(await rt.app.heldAnswer(held.call)), found);
      } finally {
        await pg.end();
      }

      ignore(assertKind(await rt.app.wait(started.run, { maxWait: Duration.seconds(0) }), "STILL_OPEN"));
      ignore(assertKind(await rt.app.signal(DurableRunRef.ofId(started.run.id), GO, { tag: "own" }), "SIGNALED"));
    });
  });

  test("each read and wait by a ref of the other form answers the workflow of the run", { timeout: TEST_TIMEOUT_MS }, async () => {
    await withRuntime("other_form", async (rt) => {
      const receiver = assertKind(await rt.app.start(RECEIVER, { label: "x" }), "STARTED").run;
      const graph = assertKind(await rt.app.start(GRAPH, { label: "x" }), "STARTED").run;

      await idle(rt);

      const ofReceiver = await stateToken(rt, receiver);
      const ofGraph = await stateToken(rt, graph);
      const receiverAsGraph = await eachReadOfAGraphRef(rt, GraphRunRef.ofId(receiver.id), ofReceiver);
      const graphAsDurable = await eachReadOfADurableRef(rt, DurableRunRef.ofId(graph.id), ofGraph);

      for (const [reads, name] of [[receiverAsGraph, RECEIVER_NAME], [graphAsDurable, GRAPH_NAME]] as const) {
        assert.equal(reads.length, 13);

        for (const [call, answer] of reads) {
          assert.equal(foundBy(answer), JSON.stringify({ kind: "WORKFLOW", name }), call);
        }
      }

      const receiverById = await eachReadOfADurableRef(rt, DurableRunRef.ofId(receiver.id), ofReceiver);
      const graphById = await eachReadOfAGraphRef(rt, GraphRunRef.ofId(graph.id), ofGraph);

      for (const [call, answer] of [...receiverById, ...graphById]) {
        assert.notEqual(answer.reason?.kind, "RUN_OF_ANOTHER_DEFINITION", call);
      }
    });
  });

  test("each command by a ref of the other form answers the workflow of the run and changes nothing", { timeout: TEST_TIMEOUT_MS }, async () => {
    await withRuntime("command_form", async (rt) => {
      const receiver = assertKind(await rt.app.start(RECEIVER, { label: "x" }), "STARTED").run;
      const graph = assertKind(await rt.app.start(GRAPH, { label: "x" }), "STARTED").run;
      const asGraph = GraphRunRef.ofId(receiver.id);
      const asDurable = DurableRunRef.ofId(graph.id);
      const reason = "by another form";
      const ending = { runningSteps: "STOP_RUNNING_STEPS", reason } as const;

      const ofTheReceiver = [
        await rt.app.pause(asGraph, { reason }),
        await rt.app.resume(asGraph, { reason }),
        await rt.app.fail(asGraph, ending),
        await rt.app.cancel(asGraph, ending),
      ].map(foundBy);

      const ofTheGraph = [
        await rt.app.pause(asDurable, { reason }),
        await rt.app.requestEnd(asDurable, { window: Duration.minutes(1), reason }),
        await rt.app.moveToVersion(asDurable, { version: 2, reason }),
        await rt.app.cancel(asDurable, ending),
      ].map(foundBy);

      const found = (name: string): readonly string[] => Array.from({ length: 4 }, () => JSON.stringify({ kind: "WORKFLOW", name }));

      assert.deepEqual(ofTheReceiver, found(RECEIVER_NAME));
      assert.deepEqual(ofTheGraph, found(GRAPH_NAME));
      ignore(assertKind(await rt.app.pause(DurableRunRef.ofId(receiver.id), { reason }), "APPLIED"));
    });
  });

  test("a rerun by a ref of another definition answers the definition of the run", { timeout: TEST_TIMEOUT_MS }, async () => {
    await withRuntime("other_source", async (rt, databaseUrl) => {
      const sent = assertKind(await rt.app.send(ECHO, { label: "x" }), "SENT").run;
      const started = assertKind(await rt.app.start(RECEIVER, { label: "x" }), "STARTED").run;

      ignore(assertKind(await rt.app.cancel(sent, { scope: "STOP_IF_RUNNING", reason: "not needed" }), "APPLIED"));
      ignore(assertKind(
        await rt.app.cancel(started, { runningSteps: "STOP_RUNNING_STEPS", reason: "not needed" }),
        "APPLIED",
      ));
      await idle(rt);

      const task = OTHER_TASK.ref(sent.id);
      const workflow = ASKER.ref(started.id);
      const keyed = { reason: "again", key: Once("again", { keep: Duration.days(1) }) };

      const ofTask: Answered[] = [
        await rt.app.rerun(task, { reason: "again" }),
        await rt.app.rerunKeyed(task, keyed),
      ];

      const ofWorkflow: Answered[] = [
        await rt.app.rerun(workflow, { reason: "again" }),
        await rt.app.rerunKeyed(workflow, keyed),
      ];

      const pg = new Client({ connectionString: databaseUrl });

      await pg.connect();

      try {
        const refusedInTransaction = await rt.app.inTransaction(pg, async (tx) => ({
          task: [await tx.now.rerun(task, { reason: "again" }), await tx.afterCommit.rerunKeyed(task, keyed)],
          workflow: [await tx.now.rerun(workflow, { reason: "again" }), await tx.afterCommit.rerunKeyed(workflow, keyed)],
        }));

        // A refused call rolls the transaction back; `value` is what the body returned.
        const reruns = assertKind(refusedInTransaction, "ROLLED_BACK").value;

        ofTask.push(...reruns.task);
        ofWorkflow.push(...reruns.workflow);
      } finally {
        await pg.end();
      }

      for (const answer of ofTask) {
        assert.equal(answer.kind, "NOT_RERUN", JSON.stringify(answer));
        assert.equal(foundBy(answer), JSON.stringify({ kind: "TASK", name: ECHO_NAME }));
      }

      for (const answer of ofWorkflow) {
        assert.equal(answer.kind, "NOT_RERUN", JSON.stringify(answer));
        assert.equal(foundBy(answer), JSON.stringify({ kind: "WORKFLOW", name: RECEIVER_NAME }));
      }

      ignore(assertKind(await rt.app.rerun(ECHO.ref(sent.id), { reason: "again" }), "RERUN"));
      ignore(assertKind(await rt.app.rerun(RECEIVER.ref(started.id), { reason: "again" }), "RERUN"));
    });
  });
});
