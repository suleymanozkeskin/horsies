// Scenario QUE-01, the claim order of one queue: the due time and then the id decide between runs of one priority, a retry
// waits at its new due time, and the options of a step call decide although its input has fields of the same names.

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import type * as H from "../../../perennial/src/index.ts";
import { taskRunIdToUuid } from "../../../perennial/src/engine/ids.ts";

import * as harness from "./harness.ts";
import * as helpersG from "./helpers_g.ts";
import * as helpersH from "./helpers_h.ts";
import * as invariants from "./invariants.ts";
import * as ledger from "./ledger.ts";
import * as mix from "./mix.ts";
import {
  OPTION_PRIORITY,
  OPTION_START_BY,
  RETRY_GATE,
  holdGate,
  program,
  type NamedLikeOptions,
} from "./programs/claim_order.ts";
import { microsOf, type Micros } from "./time.ts";
import { waitingDueAt } from "./waiting_entry.ts";

const STEP_BOUND = harness.STEP_BOUND;
const LOCATOR = "claim_order:isolated";

/** The key of the `hold` run that has the one task seat while the other runs wait. */
const SEAT = "seat";

/** From the read of the database clock to the first due time. The five sends take 0.3 s (Python client, 16 cores,
 * three test processes at once). */
const FIRST_DUE_AFTER_MS = 2_000;

/** Waits until the database clock is past `moment`. */
async function waitPast(app: H.Perennial, moment: Micros, what: string): Promise<void> {
  await harness.waitUntil(
    async () => (microsOf(await helpersG.databaseTime(app)) > moment ? true : undefined),
    { bound: STEP_BOUND, what },
  );
}

/** The key and the attempt of each body start on the one task seat, in the order of the claims. */
async function claimOrder(url: string): Promise<[string, number][]> {
  return (await ledger.bodyStarts(url, "ordered")).map((start) => [start.key, start.attempt]);
}

async function checkCompleted(app: H.Perennial, run: invariants.AnyTaskRunRef, key: string): Promise<void> {
  const end = await app.wait(run, { maxWait: STEP_BOUND });

  assert.deepEqual(end, { kind: "COMPLETED", value: { key } }, `${key}: ${JSON.stringify(end)}`);
}

describe("QUE-01 the claim order of one queue", () => {
  test("que_01_runs_of_one_priority_are_claimed_by_due_time_and_then_by_id", async () => {
    await harness.withScenario("que01_due_then_id", async ({ url, workers }) => {
      const prog = program();
      const worker = workers.start(LOCATOR, { name: "w1" });

      await harness.openApp(prog.definitions, url, async (app) => {
        await helpersH.liveWorkerId(app, worker.pid);
        await mix.sendTask(app, prog.hold, { key: SEAT });
        await mix.waitBodyStarts(url, "hold", SEAT, 1);
        const earlier = new Date((await helpersG.databaseTime(app)).toDate().getTime() + FIRST_DUE_AFTER_MS);
        const later = new Date(earlier.getTime() + 1_000);

        // The runs that are sent first have the lower ids and the later due time: an order by id alone puts them first.
        const dueOf: readonly (readonly [string, Date])[] = [
          ["late-1", later],
          ["late-2", later],
          ["early-1", earlier],
          ["early-2", earlier],
          ["early-3", earlier],
        ];

        const runs: (readonly [string, invariants.AnyTaskRunRef])[] = [];

        for (const [key, due] of dueOf) {
          const sent = await app.send(prog.ordered, { key }, { delay: due });

          assert.equal(sent.kind, "SENT", JSON.stringify(sent));

          if (sent.kind === "SENT") {
            runs.push([key, sent.run]);
          }
        }

        const ids = runs.map(([, run]) => taskRunIdToUuid(run.id));

        assert.deepEqual(ids, [...ids].sort(), "the ids do not follow the sends");
        await waitPast(app, microsOf(later), "every due time passed");
        const dueTimes: [string, Micros][] = [];

        for (const [key, run] of runs) {
          dueTimes.push([key, await waitingDueAt(url, run)]);
        }

        assert.deepEqual(dueTimes, dueOf.map(([key, due]) => [key, microsOf(due)]));
        await ledger.openGate(url, holdGate(SEAT));

        for (const [key, run] of runs) {
          await checkCompleted(app, run, key);
        }

        const order = await claimOrder(url);

        // guarantee: C2
        assert.deepEqual(
          order,
          [["early-1", 1], ["early-2", 1], ["early-3", 1], ["late-1", 1], ["late-2", 1]],
          JSON.stringify(order),
        );
        await invariants.checkEffectsOnce(url, { hold: new Set([SEAT]), ordered: new Set(dueOf.map(([key]) => key)) });
      });
    });
  }, 240_000);

  test("que_01_a_retry_is_claimed_between_the_runs_sent_before_and_after_its_new_due_time", async () => {
    await harness.withScenario("que01_retry_between", async ({ url, workers }) => {
      const prog = program();
      const worker = workers.start(LOCATOR, { name: "w1" });

      await harness.openApp(prog.definitions, url, async (app) => {
        await helpersH.liveWorkerId(app, worker.pid);
        const retried = await mix.sendTask(app, prog.orderedRetry, { key: "retried" });

        await mix.waitBodyStarts(url, "ordered", "retried", 1);
        const seat = await mix.sendTask(app, prog.hold, { key: SEAT });
        const before = await mix.sendTask(app, prog.ordered, { key: "before" });

        assert.ok(await waitingDueAt(url, seat) < await waitingDueAt(url, before), "the seat run is due first");

        // The first attempt fails; `hold` takes the seat, so the retry and the others wait past the new due time.
        await ledger.openGate(url, RETRY_GATE);
        await mix.waitBodyStarts(url, "hold", SEAT, 1);
        const retryDue = await waitingDueAt(url, retried, 2);

        await waitPast(app, retryDue, "the due time of the retry passed");
        const after = await mix.sendTask(app, prog.ordered, { key: "after" });
        const beforeDue = await waitingDueAt(url, before);
        const afterDue = await waitingDueAt(url, after);

        assert.ok(
          beforeDue < retryDue && retryDue < afterDue,
          `due times ${JSON.stringify([beforeDue, retryDue, afterDue])}`,
        );
        assert.equal(await waitingDueAt(url, retried, 2), retryDue, "the retry left the wait line");
        await ledger.openGate(url, holdGate(SEAT));
        await checkCompleted(app, before, "before");
        await checkCompleted(app, retried, "retried");
        await checkCompleted(app, after, "after");
        const order = await claimOrder(url);

        // guarantee: R5
        assert.deepEqual(order, [["retried", 1], ["before", 1], ["retried", 2], ["after", 1]], JSON.stringify(order));
        await invariants.checkEffectsOnce(url, {
          hold: new Set([SEAT]),
          ordered: new Set(["retried", "before", "after"]),
        });
      });
    });
  }, 240_000);

  test("que_01_the_options_of_a_step_call_apply_beside_input_fields_of_the_same_names", async () => {
    await harness.withScenario("que01_named_options", async ({ url, workers }) => {
      const prog = program();
      const worker = workers.start(LOCATOR, { name: "w1" });

      const value: NamedLikeOptions = {
        key: "named",
        priority: 99,
        startBy: "the startBy field",
        endHooks: "the endHooks field",
      };

      await harness.openApp(prog.definitions, url, async (app) => {
        await helpersH.liveWorkerId(app, worker.pid);
        await mix.sendTask(app, prog.hold, { key: SEAT });
        await mix.waitBodyStarts(url, "hold", SEAT, 1);
        const sibling = await mix.sendTask(app, prog.ordered, { key: "sibling" });
        const run = await helpersH.startWorkflow(app, prog.callWithOptions, value);
        const step = await mix.taskStepRun(app, run, 1, prog.namedLikeOptions);

        assert.ok(await waitingDueAt(url, sibling) < await waitingDueAt(url, step), "the sibling is due first");
        const state = await app.state(step);

        assert.equal(state.kind, "FOUND", JSON.stringify(state));

        if (state.kind !== "FOUND") {
          return;
        }

        // guarantee: D12p
        assert.equal(
          state.value.priority,
          OPTION_PRIORITY,
          `the step has priority ${String(state.value.priority)}, not its option`,
        );
        // guarantee: D12p
        assert.equal(
          state.value.startBy?.toDate().getTime(),
          state.value.dueAt.toDate().getTime() + harness.durationMs(OPTION_START_BY),
          `the step has another start bound: ${JSON.stringify(state)}`,
        );
        await ledger.openGate(url, holdGate(SEAT));
        const end = await app.wait(run, { maxWait: STEP_BOUND });

        // guarantee: D12p
        assert.deepEqual(end, { kind: "COMPLETED", value }, `the step got another input: ${JSON.stringify(end)}`);
        await checkCompleted(app, sibling, "sibling");
        const order = await claimOrder(url);

        // guarantee: D12p
        assert.deepEqual(
          order,
          [["named", 1], ["sibling", 1]],
          `the priority option did not decide the claim: ${JSON.stringify(order)}`,
        );
        await invariants.checkWorkflowEnd(app, run, "COMPLETED", end);
        await invariants.checkNoStuckRun(app);
      });
    });
  }, 240_000);
});
