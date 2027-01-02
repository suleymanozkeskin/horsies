// The definitions of the live caller-transaction tests, shared by the test and by the worker process it spawns.
//
// Every body leaves one marker file per execution (`<label>.<unique>`) in the folder of its input, so a test counts
// the executions of a call that Perennial held and applied: exactly one on a commit, none on a rollback.

import { randomUUID } from "node:crypto";
import { writeFileSync } from "node:fs";
import path from "node:path";

import {
  AllOf,
  Definitions,
  Duration,
  Queue,
  Retention,
  Retry,
  defineDurableFunction,
  defineError,
  defineGraph,
  defineSignal,
  defineTask,
  err,
  h,
  implement,
  ok,
  RunDeadline,
} from "../../perennial/src/index.ts";

export const TX_QUEUE = Queue("tx_main", { priority: 50 });
export const TX_WF_QUEUE = Queue("tx_wf", { priority: 20 });

export const TX_FAILURE = defineError("TX_FAILURE");

const EFFECT = h.object({ label: h.string(), markerDir: h.string() });

export type EffectInput = { readonly label: string; readonly markerDir: string };

export function leaveMarker(input: EffectInput): void {
  writeFileSync(path.join(input.markerDir, `${input.label}.${randomUUID()}`), "1", "utf8");
}

export const TX_EFFECT = defineTask({
  name: "tx_effect",
  input: EFFECT,
  output: h.object({ done: h.string() }),
  execution: "SHARED_ASYNC",
  cancelGrace: Duration.seconds(1),
  queue: TX_QUEUE,
  timeout: Duration.seconds(30),
  retry: Retry.none(),
  retention: Retention.days(7),
});

export const TX_FAIL = defineTask({
  name: "tx_fail",
  input: EFFECT,
  output: h.object({ done: h.string() }),
  errors: [TX_FAILURE],
  execution: "SHARED_ASYNC",
  cancelGrace: Duration.seconds(1),
  queue: TX_QUEUE,
  timeout: Duration.seconds(30),
  retry: Retry.none(),
  retention: Retention.days(7),
});

export const GO = defineSignal({ name: "tx_go", payload: h.object({ note: h.string() }), bufferLimit: 4, matchKey: "REQUIRED" });

const FLOW_OPTIONS = {
  execution: "SHARED_ASYNC",
  queue: TX_WF_QUEUE,
  deadline: RunDeadline.after(Duration.minutes(10)),
  retention: Retention.days(7),
} as const;

export const TX_FLOW = defineDurableFunction({
  name: "tx_flow",
  version: 1,
  input: EFFECT,
  output: h.object({ out: h.string() }),
  ...FLOW_OPTIONS,
});

export const TX_FLOW_FAIL = defineDurableFunction({
  name: "tx_flow_fail",
  version: 1,
  input: EFFECT,
  output: h.object({ out: h.string() }),
  errors: [TX_FAILURE],
  ...FLOW_OPTIONS,
});

export const TX_GRAPH = defineGraph({
  name: "tx_graph",
  version: 1,
  input: EFFECT,
  output: h.object({ done: h.string() }),
  ...FLOW_OPTIONS,
});

export const TX_WAIT = defineDurableFunction({
  name: "tx_wait",
  version: 1,
  input: EFFECT,
  output: h.object({ out: h.string() }),
  signals: [GO],
  ...FLOW_OPTIONS,
});

export const DEFINITIONS = Definitions({
  tasks: [
    implement(TX_EFFECT, async (_attempt, input) => {
      leaveMarker(input);

      return ok({ done: input.label });
    }),
    implement(TX_FAIL, async (_attempt, input) => {
      leaveMarker(input);

      return err(TX_FAILURE());
    }),
  ],
  workflows: [
    implement(TX_FLOW, async (_ctx, input) => {
      leaveMarker(input);

      return ok({ out: input.label });
    }),
    implement(TX_FLOW_FAIL, async (_ctx, input) => {
      leaveMarker(input);

      return err(TX_FAILURE());
    }),
    implement(TX_GRAPH, {
      checkInputs: [{ label: "check", markerDir: "/nonexistent" }],
      build(g, input) {
        const node = g.task("effect", TX_EFFECT, input);

        return g.end({ output: node, completesWhen: AllOf([node]) });
      },
    }),
    implement(TX_WAIT, async (ctx, input) => {
      leaveMarker(input);

      const answer = await ctx.wait(GO.arrival({ matchKey: input.label }), { until: Duration.minutes(5) });

      if (answer.kind === "SIGNAL_RECEIVED") {
        return ok({ out: answer.payload.note });
      }

      return ok({ out: "timed-out" });
    }),
  ],
});

export const APP_DATABASE_NAME = "sales";
