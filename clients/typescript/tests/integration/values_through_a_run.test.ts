// The values that one body stores and the next body reads: many bytes, an output of null, and the outcome of a step that
// a body passes on.

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import {
  AllOf,
  Definitions,
  Duration,
  EndHook,
  Instant,
  Queue,
  TestRuntime,
  defineDurableFunction,
  defineError,
  defineGraph,
  defineTask,
  err,
  h,
  implement,
  ok,
  ignore,
  RunDeadline,
} from "../../perennial/src/index.ts";
import { assertKind, assertOk } from "../support/outcomes.ts";
import { withTempDatabase } from "../support/pg.ts";

const queue = Queue("stored_values_q", { priority: 50 });
const taskOptions = { execution: "SHARED_ASYNC", timeout: Duration.seconds(30), queue } as const;
const workflowOptions = { version: 1, execution: "SHARED_ASYNC", deadline: RunDeadline.NO_DEADLINE, queue } as const;
const soon = { maxWait: Duration.seconds(5) };

/** 2026-06-15T12:00:00.123456Z. */
const NOON = Instant.fromEpochMicroseconds(1_781_524_800_123_456n);

const copy = defineTask({
  name: "stored_values_copy",
  input: h.object({ data: h.bytes() }),
  output: h.object({ data: h.bytes() }),
  ...taskOptions,
});

const givesNull = defineTask({ name: "stored_values_gives_null", input: h.none(), output: h.json(), ...taskOptions });

const readsNull = defineTask({
  name: "stored_values_reads_null",
  input: h.object({ outcome: h.nodeOutcome(givesNull) }),
  output: h.string(),
  ...taskOptions,
});

const givesNullInGraph = defineGraph({ name: "stored_values_graph", input: h.none(), output: h.string(), ...workflowOptions });

const flowSignature = { input: h.none(), output: h.json() };

const readsEnd = defineTask({
  name: "stored_values_reads_end",
  input: h.runEndHookInput(flowSignature),
  output: h.none(),
  ...taskOptions,
});

const givesNullAtTheEnd = defineDurableFunction({
  name: "stored_values_flow",
  ...flowSignature,
  endHooks: [EndHook.task(readsEnd)],
  ...workflowOptions,
});

const Refused = defineError("STORED_VALUES_REFUSED", h.object({ at: h.instant() }));

const measure = defineTask({
  name: "stored_values_measure",
  input: h.object({ end: h.enumOf(["COMPLETES", "DECLARES", "THROWS"]) }),
  output: h.object({ at: h.instant() }),
  errors: [Refused],
  ...taskOptions,
});

const report = defineTask({
  name: "stored_values_report",
  input: h.object({ measured: h.nodeOutcome(measure) }),
  output: h.string(),
  ...taskOptions,
});

const passesOn = defineDurableFunction({
  name: "stored_values_passes_on",
  input: h.none(),
  output: h.array(h.string()),
  otherTargets: [measure, report],
  ...workflowOptions,
});

/** What the end hook of the flow read. */
const endsRead: string[] = [];

const DEFINITIONS = Definitions({
  tasks: [
    implement(copy, async (_attempt, input) => ok({ data: input.data })),
    implement(givesNull, async () => ok(null)),
    implement(readsNull, async (_attempt, { outcome }) => ok(outcome.kind === "COMPLETED" ? `COMPLETED ${String(outcome.value)}` : outcome.kind)),
    implement(readsEnd, async (_attempt, { end }) => {
      endsRead.push(end.kind === "COMPLETED" ? `COMPLETED ${String(end.value)}` : end.kind);

      return ok(null);
    }),
    implement(measure, async (_attempt, { end }) => {
      switch (end) {
        case "COMPLETES":
          return ok({ at: NOON });
        case "DECLARES":
          return err(Refused({ at: NOON }));
        case "THROWS":
          throw new Error("the measure broke");
      }
    }),
    implement(report, async (_attempt, { measured }) => {
      switch (measured.kind) {
        case "COMPLETED":
          return ok(`COMPLETED ${measured.value.at.epochMicroseconds}`);
        case "STORED_VALUES_REFUSED":
          return ok(`STORED_VALUES_REFUSED ${measured.at.epochMicroseconds}`);
        case "NOT_COMPLETED":
          return ok(`NOT_COMPLETED ${measured.reason.kind} ${measured.reason.code}`);
        case "NODE_NOT_ENDED":
          return ok("NODE_NOT_ENDED");
      }
    }),
  ],
  workflows: [
    implement(givesNullInGraph, {
      checkInputs: [null],
      build(g) {
        const source = g.task("source", givesNull, null);
        const reader = g.task("reader", readsNull, { outcome: source.outcome() }, { waitsFor: AllOf([source.ended()]) });

        return g.end({ output: reader, completesWhen: AllOf([reader]) });
      },
    }),
    implement(givesNullAtTheEnd, async () => ok(null)),
    implement(passesOn, async (ctx) => {
      const texts: string[] = [];

      for (const end of ["COMPLETES", "DECLARES", "THROWS"] as const) {
        const measured = await ctx.runStep(measure, { end });
        const said = await ctx.runStep(report, { measured });

        texts.push(said.kind === "COMPLETED" ? said.value : JSON.stringify(said));
      }

      return ok(texts);
    }),
  ],
});

async function withRuntime(body: (rt: TestRuntime) => Promise<void>): Promise<void> {
  await withTempDatabase("stored_values", async (url) => {
    const rt = assertOk(await TestRuntime.create(DEFINITIONS, { url }));

    try {
      await body(rt);
    } finally {
      await rt.close();
    }
  });
}

describe("a value that one body stores", () => {
  test("of 5,600,000 bytes is read as it was by the body, by app.wait and by app.input", async () => {
    await withRuntime(async (rt) => {
      const data = new Uint8Array(5_600_000).map((_byte, index) => index % 251);
      const { run } = assertKind(await rt.app.send(copy, { data }), "SENT");

      assertOk(await rt.runUntilIdle({ maxItems: 200 }));

      const output = assertKind(await rt.app.wait(run, soon), "COMPLETED").value;
      const input = assertKind(await rt.app.input(run), "FOUND").value;

      assert.ok(Buffer.from(output.data).equals(data));
      assert.ok(Buffer.from(input.data).equals(data));
    });
  });

  test("of null is a completed value for a node that takes the outcome of its node", async () => {
    await withRuntime(async (rt) => {
      const { run } = assertKind(await rt.app.start(givesNullInGraph, null), "STARTED");

      assertOk(await rt.runUntilIdle({ maxItems: 200 }));

      assert.equal(assertKind(await rt.app.wait(run, soon), "COMPLETED").value, "COMPLETED null");
    });
  });

  test("of null is a completed value for the end hook of its run", async () => {
    await withRuntime(async (rt) => {
      endsRead.length = 0;
      ignore(assertKind(await rt.app.start(givesNullAtTheEnd, null), "STARTED"));
      assertOk(await rt.runUntilIdle({ maxItems: 200 }));

      assert.deepEqual(endsRead, ["COMPLETED null"]);
    });
  });

  test("is read by another task when a durable function passes the outcome of its step on, for each way to end", async () => {
    await withRuntime(async (rt) => {
      const { run } = assertKind(await rt.app.start(passesOn, null), "STARTED");

      assertOk(await rt.runUntilIdle({ maxItems: 200 }));

      const micros = NOON.epochMicroseconds;

      assert.deepEqual(assertKind(await rt.app.wait(run, soon), "COMPLETED").value, [
        `COMPLETED ${micros}`,
        `STORED_VALUES_REFUSED ${micros}`,
        "NOT_COMPLETED BUILT_IN_FAILURE UNHANDLED_EXCEPTION",
      ]);
    });
  });
});
