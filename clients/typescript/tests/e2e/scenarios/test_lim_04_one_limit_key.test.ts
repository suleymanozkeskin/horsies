// Scenario LIM-04 (limits): one key value is one limit key on every path that makes a run.
//
// A sent run, a durable step, a graph node that starts after the build and a recorded send of one key value share the
// one place of their key and take it in arrival order; a run of another key value holds its own place; `limits.listRuns`
// by the key value finds every run of the key.

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import * as H from "../../../perennial/src/index.ts";

import * as helpers from "./helpers.ts";
import * as harness from "./harness.ts";
import * as invariants from "./invariants.ts";
import * as ledger from "./ledger.ts";
import type { Mode } from "./programs/common.ts";
import { TENANT_NAME, program, workGate } from "./programs/one_key.ts";

const KEY = "acme";
const OTHER_KEY = "globex";
const MODES: readonly Mode[] = ["isolated", "shared_async"];

type Role = "HOLDS_PLACE" | "WAITS_FOR_PLACE";

/** The ids of the runs that hold or wait for a place of the key `key`, in list order, as text. */
async function runsAt(app: H.Perennial, role: Role, key: string): Promise<string[]> {
  const found = await app.limits.listRuns(TENANT_NAME, { role, key, pageSize: invariants.PAGE_SIZE });

  // guarantee: R08p
  assert.equal(found.kind, "FOUND", JSON.stringify(found));

  return found.kind === "FOUND" ? found.value.items.map((item) => item.runId.toText()) : [];
}

/** Wait until `count` runs wait for the place of `KEY`; answer them in arrival order. */
async function waitWaiting(app: H.Perennial, count: number, what: string): Promise<string[]> {
  return await harness.waitUntil(
    async () => {
      const waiting = await runsAt(app, "WAITS_FOR_PLACE", KEY);

      return waiting.length === count ? waiting : undefined;
    },
    { bound: harness.STEP_BOUND, what },
  );
}

async function began(url: string, ref: string): Promise<boolean> {
  return (await ledger.bodyStarts(url, "work")).some((start) => start.key === ref);
}

async function waitBegan(url: string, ref: string, what: string): Promise<void> {
  await harness.waitUntil(async () => ((await began(url, ref)) ? true : undefined), {
    bound: harness.STEP_BOUND,
    what,
  });
}

async function begun(url: string): Promise<string[]> {
  return [...new Set((await ledger.bodyStarts(url, "work")).map((start) => start.key))].sort();
}

async function runMode(mode: Mode): Promise<void> {
  await harness.withScenario(`lim04_${mode}`, async ({ url, workers }) => {
    const prog = program(mode);
    const worker = workers.start(`one_key:${mode}`, { name: "w1" });

    await harness.openApp(prog.definitions, url, async (app) => {
      await harness.liveWorkerId(app, worker.pid);

      // The sent run takes the one place of its key.
      const sent = await harness.whenRangeOpen(() => app.send(prog.work, { tenant: KEY, ref: "sent" }));

      // guarantee: R09p
      assert.equal(sent.kind, "SENT", JSON.stringify(sent));

      if (sent.kind !== "SENT") {
        return;
      }

      await waitBegan(url, "sent", "the sent run at its gate");

      // The durable step of the same key value waits for the place.
      const stepFlow = await app.start(prog.stepFlow, { tenant: KEY, ref: "step" });

      // guarantee: R10p
      assert.equal(stepFlow.kind, "STARTED", JSON.stringify(stepFlow));

      if (stepFlow.kind !== "STARTED") {
        return;
      }

      await waitWaiting(app, 1, "the durable step waits for the place of the key");

      // The graph node that starts after the build waits for the same place.
      const graph = await app.start(prog.keyedGraph, { tenant: KEY, ref: "graph" });

      assert.equal(graph.kind, "STARTED", JSON.stringify(graph));

      if (graph.kind !== "STARTED") {
        return;
      }

      await waitWaiting(app, 2, "the graph node after the build waits for the place of the key");

      // The recorded send waits for the same place, and its own run ends at once.
      const sendFlow = await app.start(prog.sendFlow, { tenant: KEY, ref: "recorded" });

      assert.equal(sendFlow.kind, "STARTED", JSON.stringify(sendFlow));

      if (sendFlow.kind !== "STARTED") {
        return;
      }

      const waiting = await waitWaiting(app, 3, "the recorded send waits for the place of the key");
      const sendFlowEnd = await helpers.waitForEnd(app, sendFlow.run, { bound: harness.STEP_BOUND });

      assert.deepEqual(sendFlowEnd, { kind: "COMPLETED", value: { ref: "recorded" } }, JSON.stringify(sendFlowEnd));

      // A run of another key value holds a place of its own.
      const other = await app.start(prog.stepFlow, { tenant: OTHER_KEY, ref: "other" });

      assert.equal(other.kind, "STARTED", JSON.stringify(other));

      if (other.kind !== "STARTED") {
        return;
      }

      await waitBegan(url, "other", "the run of another key at its gate");
      assert.equal((await runsAt(app, "HOLDS_PLACE", OTHER_KEY)).length, 1);
      assert.deepEqual(await runsAt(app, "HOLDS_PLACE", KEY), [sent.run.id.toText()]);
      assert.deepEqual(await runsAt(app, "WAITS_FOR_PLACE", KEY), waiting);
      assert.deepEqual(await begun(url), ["other", "sent"], "no run of the key began beside its holder");

      // The gate of each holder opens: the place goes to the next waiting run in arrival order.
      for (const [holder, nextRef] of [
        ["sent", "step"],
        ["step", "graph"],
        ["graph", "recorded"],
      ] as const) {
        await ledger.openGate(url, workGate(holder));
        await waitBegan(url, nextRef, `${nextRef} begins when ${holder} ends`);
      }

      assert.deepEqual(await begun(url), ["graph", "other", "recorded", "sent", "step"]);
      await ledger.openGate(url, workGate("recorded"));
      await ledger.openGate(url, workGate("other"));

      const stepEnd = await helpers.waitForEnd(app, stepFlow.run, { bound: harness.STEP_BOUND });
      const graphEnd = await helpers.waitForEnd(app, graph.run, { bound: harness.STEP_BOUND });
      const otherEnd = await helpers.waitForEnd(app, other.run, { bound: harness.STEP_BOUND });

      assert.deepEqual(
        stepEnd,
        { kind: "COMPLETED", value: { ref: "step" } },
        `${JSON.stringify(stepEnd)}: ${await helpers.describeRun(app, stepFlow.run)}`,
      );
      assert.deepEqual(
        graphEnd,
        { kind: "COMPLETED", value: { ref: "graph" } },
        `${JSON.stringify(graphEnd)}: ${await helpers.describeRun(app, graph.run)}`,
      );
      assert.deepEqual(otherEnd, { kind: "COMPLETED", value: { ref: "other" } }, JSON.stringify(otherEnd));
      assert.deepEqual(
        await app.wait(sent.run, { maxWait: harness.STEP_BOUND }),
        { kind: "COMPLETED", value: { ref: "sent" } },
      );

      const starts = await ledger.startTimes(url, "work");
      const sentAt = starts.get("sent")?.[0];
      const stepAt = starts.get("step")?.[0];
      const graphAt = starts.get("graph")?.[0];
      const recordedAt = starts.get("recorded")?.[0];

      assert.ok(
        sentAt !== undefined
          && stepAt !== undefined
          && graphAt !== undefined
          && recordedAt !== undefined
          && sentAt < stepAt
          && stepAt < graphAt
          && graphAt < recordedAt,
        JSON.stringify([...starts]),
      );

      await harness.waitUntil(
        async () => ((await runsAt(app, "HOLDS_PLACE", KEY)).length === 0 ? true : undefined),
        { bound: harness.STEP_BOUND, what: "the key is free after its last run ended" },
      );

      const refs = new Set(["sent", "step", "graph", "recorded", "other"]);

      await invariants.checkEffectsOnce(url, { work: refs, prepare: new Set(["graph"]) });
      await invariants.checkBodyStarts(url, [
        ...[...refs].map((ref) => ({ body: "work", key: ref, count: 1 })),
        { body: "prepare", key: "graph", count: 1 },
      ]);
      await invariants.checkNoStuckRun(app);
    });
  });
}

describe("LIM-04 one limit key on every path", () => {
  for (const mode of MODES) {
    test(`lim_04_one_limit_key_on_every_path_${mode}`, async () => {
      await runMode(mode);
    }, 180_000);
  }
});
