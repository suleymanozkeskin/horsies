// Scenario DUR-03, the route of a retry: the second attempt of a step waits on the queue of the first one, with the priority
// of its call, and runs on a seat of the same kind, after a declared error and after the loss of its worker.

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import * as harness from "./harness.ts";
import * as helpers from "./helpers.ts";
import * as helpersG from "./helpers_g.ts";
import * as helpersH from "./helpers_h.ts";
import * as helpersI from "./helpers_i.ts";
import * as helpersJ from "./helpers_j.ts";
import * as invariants from "./invariants.ts";
import * as ledger from "./ledger.ts";
import * as mix from "./mix.ts";
import {
  FIRST_ATTEMPT_GATE,
  ROUTED,
  SIBLING_PRIORITY,
  STEP_PRIORITY,
  program,
} from "./programs/retry_route.ts";
import { microsOf } from "./time.ts";
import { waitingDueAt, waitingSince } from "./waiting_entry.ts";

const STEP_BOUND = harness.STEP_BOUND;
const LOCATOR = "retry_route:shared_async";
const KEY = "r";

/** How the first attempt of the step ends. */
type FirstAttemptEnds = "declared_error" | "lost_worker";

const CASES: readonly FirstAttemptEnds[] = ["declared_error", "lost_worker"];

describe("DUR-03 the route of a retry", () => {
  for (const ends of CASES) {
    test(`dur_03_a_retry_keeps_the_queue_the_priority_and_the_seat_kind_of_its_step [${ends}]`, async () => {
      await harness.withScenario(`dur03_route_${ends}`, async ({ url, workers }) => {
        const prog = program();
        let worker = workers.start(LOCATOR, { name: "w1" });

        await harness.openApp(prog.definitions, url, async (app) => {
          await helpersH.liveWorkerId(app, worker.pid);
          const run = await helpersH.startWorkflow(app, prog.runRouted, { key: KEY });

          await mix.waitBodyStarts(url, "routed", KEY, 1);
          const step = await mix.taskStepRun(app, run, 1, prog.routed);
          const pause = await app.queues.pause(ROUTED.name, { reason: "scenario" });

          assert.equal(pause.kind, "APPLIED", JSON.stringify(pause));

          switch (ends) {
            case "declared_error":
              await ledger.openGate(url, FIRST_ATTEMPT_GATE);
              break;
            case "lost_worker":
              await worker.killTree();
              worker = workers.start(LOCATOR, { name: "w2" });
              await helpersH.liveWorkerId(app, worker.pid);
              break;
          }

          const retryDue = await harness.waitUntil(
            async () => await waitingSince(url, step, 2),
            { bound: helpersI.RECOVERED_WORK_BOUND, what: "the second attempt waiting" },
          );

          const sibling = await app.send(prog.sibling, { key: "sibling" }, { priority: SIBLING_PRIORITY });

          if (sibling.kind !== "SENT") {
            assert.fail(JSON.stringify(sibling));
          }

          const siblingDue = await waitingDueAt(url, sibling.run);

          assert.ok(siblingDue < retryDue, `the sibling is due ${String(siblingDue)}, the retry ${String(retryDue)}`);
          await harness.waitUntil(
            async () => (microsOf(await helpersG.databaseTime(app)) > retryDue ? true : undefined),
            { bound: STEP_BOUND, what: "the due time of the retry passed" },
          );

          // The worker claims on: a later run on the default queue, with a priority after the one of the step, completes.
          const unrouted = await app.send(prog.unrouted, { key: "unrouted" });

          if (unrouted.kind !== "SENT") {
            assert.fail(JSON.stringify(unrouted));
          }

          const unroutedEnd = await app.wait(unrouted.run, { maxWait: STEP_BOUND });

          assert.deepEqual(unroutedEnd, { kind: "COMPLETED", value: { key: "unrouted" } }, JSON.stringify(unroutedEnd));
          const routedStarts = await ledger.bodyStarts(url, "routed");

          // guarantee: R2
          assert.deepEqual(
            routedStarts.map((start) => start.attempt),
            [1],
            `the retry left the paused queue ${ROUTED.name}: ${JSON.stringify(routedStarts)}`,
          );

          const resume = await app.queues.resume(ROUTED.name, { reason: "scenario" });

          assert.equal(resume.kind, "APPLIED", JSON.stringify(resume));
          const end = await app.wait(run, { maxWait: STEP_BOUND });

          assert.deepEqual(
            end,
            { kind: "COMPLETED", value: { key: KEY } },
            `${JSON.stringify(end)}: ${await helpers.describeRun(app, run)}`,
          );
          const siblingEnd = await app.wait(sibling.run, { maxWait: STEP_BOUND });

          assert.deepEqual(siblingEnd, { kind: "COMPLETED", value: { key: "sibling" } }, JSON.stringify(siblingEnd));
          const starts = await ledger.bodyStarts(url);

          // guarantee: R2
          assert.deepEqual(
            starts.map((start) => [start.body, start.attempt]),
            [["routed", 1], ["unrouted", 1], ["routed", 2], ["sibling", 1]],
            `the retry of priority ${String(STEP_PRIORITY)} went after the sibling of priority ${String(SIBLING_PRIORITY)}: ${JSON.stringify(starts)}`,
          );
          const sharedChild = helpersH.must(starts[1], "no unrouted start").pid;

          assert.ok(worker.descendants().includes(sharedChild), JSON.stringify(starts));
          // guarantee: R2
          assert.equal(
            helpersH.must(starts[2], "no second attempt").pid,
            sharedChild,
            `the retry left its shared seat (process ${String(sharedChild)}): ${JSON.stringify(starts)}`,
          );

          const attempts = await helpersJ.attemptsOfRun(app, step);

          assert.deepEqual(attempts.map((attempt) => attempt.number), [1, 2], JSON.stringify(attempts));
          assert.equal(attempts[1]?.end.kind, "ATTEMPT_COMPLETED", JSON.stringify(attempts));
          await invariants.checkEffectsOnce(url, {
            routed: new Set([KEY]),
            sibling: new Set(["sibling"]),
            unrouted: new Set(["unrouted"]),
          });
          await invariants.checkWorkflowEnd(app, run, "COMPLETED", end);
          await invariants.checkNoStuckRun(app);
        });
      });
    }, 300_000);
  }
});
