// The calls of a durable function on a run whose retention is not the retention of its definition: a run whose start or send
// named another retention, and a child run, which lives in the retention of its root run. On the test runtime. Needs the
// addon (PERENNIAL_NATIVE_ADDON_PATH) and the test database (PERENNIAL_TEST_DATABASE_URL).

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import {
  ChangeOf,
  Definitions,
  Duration,
  Retention,
  TestRuntime,
  WorkflowRunId,
  defineDurableFunction,
  defineSignal,
  defineTask,
  h,
  implement,
  ok,
  RunDeadline,
} from "../../perennial/src/index.ts";
import type { DurableRunRef } from "../../perennial/src/index.ts";
import { assertDone, assertOk } from "../support/outcomes.ts";
import { withTempDatabase } from "../support/pg.ts";

/** The bound of a test that creates a test runtime on a fresh database (the default of bun is 5 s). */
const TEST_TIMEOUT_MS = 120_000;
const DAY = { until: Duration.days(1) } as const;
const OF_THE_DEFINITION = Retention.days(7);
const ANOTHER = Retention.days(30);

const GO = defineSignal({ name: "retention_go", payload: h.string(), reply: h.string(), bufferLimit: 4 });

const TASK = { input: h.int(), output: h.int(), execution: "SHARED_ASYNC", timeout: Duration.seconds(30) } as const;
const FLOW = { version: 1, input: h.int(), output: h.string(), execution: "SHARED_ASYNC", deadline: RunDeadline.NO_DEADLINE, retention: ANOTHER } as const;

const echo = defineTask({ ...TASK, name: "retention_echo", retention: OF_THE_DEFINITION });

/** Its definition names the other retention, so the database has that retention for task runs. */
const echoKept = defineTask({ ...TASK, name: "retention_echo_kept", retention: ANOTHER });

/** Waits for the signal, replies, and completes with the payload. */
const target = defineDurableFunction({ ...FLOW, name: "retention_target", retention: OF_THE_DEFINITION, signals: [GO] });

const starts = defineDurableFunction({ ...FLOW, name: "retention_starts", otherTargets: [target] });
const sends = defineDurableFunction({ ...FLOW, name: "retention_sends", otherTargets: [echo] });
const forwards = defineDurableFunction({ ...FLOW, name: "retention_parent", otherTargets: [target] });
const readsById = defineDurableFunction({ ...FLOW, name: "retention_reads_by_id", input: h.string(), otherTargets: [target] });

/** The kind of an outcome, and the code of its reason when it has one. */
function answerText(outcome: { readonly kind: string; readonly reason?: { readonly code: string } }): string {
  return outcome.reason === undefined ? outcome.kind : `${outcome.kind} ${outcome.reason.code}`;
}

const DEFINITIONS = Definitions({
  tasks: [implement(echo, async (_attempt, input) => ok(input)), implement(echoKept, async (_attempt, input) => ok(input))],
  workflows: [
    implement(target, async (ctx) => {
      const received = await ctx.wait(GO.arrival(), DAY);

      if (received.kind === "TIME_REACHED") {
        return ok("no signal");
      }

      await ctx.reply(received, `ack ${received.payload}`);

      return ok(received.payload);
    }),
    implement(starts, async (ctx, input) => {
      const started = await ctx.start(target, input, { retention: ANOTHER });

      if (started.kind !== "STARTED") {
        return ok(started.kind);
      }

      const state = answerText(await ctx.state(started.run));
      const signaled = answerText(await ctx.signal(started.run, GO, "hello"));
      const ended = await ctx.wait(ChangeOf.end(started.run), DAY);

      return ok(`${state}, ${signaled}, ${ended.kind === "TIME_REACHED" ? ended.kind : answerText(ended)}`);
    }),
    implement(sends, async (ctx, input) => {
      const sent = await ctx.send(echo, input, { retention: ANOTHER });

      if (sent.kind !== "SENT") {
        return ok(sent.kind);
      }

      const state = answerText(await ctx.state(sent.run));
      const ended = await ctx.wait(ChangeOf.end(sent.run), DAY);

      return ok(`${state}, ${ended.kind === "TIME_REACHED" ? ended.kind : answerText(ended)}`);
    }),
    implement(forwards, async (ctx, input) => {
      const child = await ctx.startChild(target, input, { whenParentEnds: "CANCEL" });
      const signaled = answerText(await ctx.signal(child.run, GO, "to the child"));
      const [ended] = await ctx.waitAll([child]);

      return ok(`${signaled}, ${ended.kind === "COMPLETED" ? ended.value : answerText(ended)}`);
    }),
    implement(readsById, async (ctx, input) => ok(answerText(await ctx.state(target.ref(assertOk(WorkflowRunId.parse(input))))))),
  ],
});

async function onRuntime(run: (rt: TestRuntime) => Promise<void>): Promise<void> {
  await withTempDatabase("other_retention", async (url) => {
    const rt = assertOk(await TestRuntime.create(DEFINITIONS, { url }));

    try {
      await run(rt);
    } finally {
      await rt.close();
    }
  });
}

/** Runs the due work, then gives the output of `run`. */
async function outputOf<I>(rt: TestRuntime, run: DurableRunRef<I, string, never>): Promise<string> {
  assertDone(await rt.runUntilIdle({ maxItems: 300 }));

  return assertOk(await rt.app.wait(run, { maxWait: Duration.seconds(5) }));
}

describe("a durable function and a run that lives in another retention than its definition names", () => {
  test("reads, signals and awaits a run that it started with another retention", { timeout: TEST_TIMEOUT_MS }, async () => {
    await onRuntime(async (rt) => {
      assert.equal(await outputOf(rt, assertOk(await rt.app.start(starts, 1)).run), "FOUND, SIGNALED, COMPLETED");
    });
  });

  test("reads and awaits a task run that it sent with another retention", { timeout: TEST_TIMEOUT_MS }, async () => {
    await onRuntime(async (rt) => {
      assert.equal(await outputOf(rt, assertOk(await rt.app.start(sends, 1)).run), "FOUND, COMPLETED");
    });
  });

  test("signals its child, whose definition names another retention than the parent", { timeout: TEST_TIMEOUT_MS }, async () => {
    await onRuntime(async (rt) => {
      assert.equal(await outputOf(rt, assertOk(await rt.app.start(forwards, 1)).run), "SIGNALED, to the child");
    });
  });

  test("reads by a ref of the definition a run that a caller started with another retention", { timeout: TEST_TIMEOUT_MS }, async () => {
    await onRuntime(async (rt) => {
      const { run } = assertOk(await rt.app.start(target, 1, { retention: ANOTHER }));

      assertDone(await rt.runUntilIdle({ maxItems: 100 }));
      assertDone(await rt.app.state(run));
      assert.equal(await outputOf(rt, assertOk(await rt.app.start(readsById, run.id.toText())).run), "FOUND");
    });
  });
});
