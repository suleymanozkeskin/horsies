// Scenario DUR-03, the places of a per-creating-run limit: a free place goes to the member that has waited longest, and an
// admission wakes nobody: only the end of a member wakes the creating run, once, whether it admits another member or not.

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import * as H from "../../../perennial/src/index.ts";

import * as harness from "./harness.ts";
import * as helpers from "./helpers.ts";
import * as helpersG from "./helpers_g.ts";
import * as helpersH from "./helpers_h.ts";
import * as invariants from "./invariants.ts";
import * as ledger from "./ledger.ts";
import { LIMIT_NAME, MEMBERS, PLACES, memberGate, program } from "./programs/member_places.ts";

const STEP_BOUND = harness.STEP_BOUND;

/** The raised bound: two members begin with no end of another member. */
const MORE_PLACES = PLACES + 2;

/** The members that end while others wait: not in the order of their numbers, so the member that ends does not name the
 * member that begins. */
const ENDS = [2, 1, 5] as const;

/** The members that end when no other waits, before the last one. */
const LAST_ENDS = [3, 4, 6, 7] as const;

/** How long the count of wake-ups must stand. While a member waits for a place, a wake-up begins 0.03 to 0.06 s
 * after the end that starts it, and it is 0.06 s long (Python client, 16 cores, three test processes at once). */
const ONE_MORE_WAKE_UP_WITHIN = H.Duration.seconds(2);

function numbersFrom(first: number, last: number): number[] {
  return Array.from({ length: last - first + 1 }, (_, index) => first + index);
}

/** The numbers of the members whose bodies began, in the order of their starts, once `count` of them began. */
async function waitBegun(url: string, count: number): Promise<number[]> {
  return await harness.waitUntil(
    async () => {
      const begun = (await ledger.bodyStarts(url, "member")).map((start) => Number(start.key));

      return begun.length >= count ? begun : undefined;
    },
    { bound: STEP_BOUND, what: `${String(count)} members begun` },
  );
}

/** The number of ended wake-ups of `run`: it reaches `count`, and then stands for `ONE_MORE_WAKE_UP_WITHIN`. */
async function wakeUpsAfter(
  app: H.Perennial,
  run: invariants.AnyWorkflowRunRef,
  count: number,
  what: string,
): Promise<number> {
  const ended = async (): Promise<number> =>
    invariants.eventsOf(await invariants.history(app, run), "WAKE_UP_ENDED_EVENT").length;

  await harness.waitUntil(
    async () => (await ended() >= count ? true : undefined),
    { bound: STEP_BOUND, what: `${String(count)} ended wake-ups after ${what}` },
  );
  await helpersG.passDatabaseTime(app, ONE_MORE_WAKE_UP_WITHIN, what);

  return await ended();
}

describe("DUR-03 the places of a per-creating-run limit", () => {
  test("dur_03_a_free_place_goes_to_the_longest_waiting_member_and_an_admission_wakes_nobody", async () => {
    await harness.withScenario("dur03_member_places", async ({ url, workers }) => {
      const prog = program();
      const worker = workers.start("member_places:isolated", { name: "w1" });

      await harness.openApp(prog.definitions, url, async (app) => {
        await helpersH.liveWorkerId(app, worker.pid);
        const run = await helpersH.startWorkflow(app, prog.startMembers, { members: MEMBERS });

        assert.deepEqual((await waitBegun(url, PLACES)).sort(), [1, 2, 3]);
        assert.equal(await wakeUpsAfter(app, run, 1, "the start of the members"), 1);

        // Two more places: the two members that have waited longest begin, and no member ended.
        const raised = await app.limits.setMaxOpen(LIMIT_NAME, { maxOpen: MORE_PLACES, reason: "scenario" });

        assert.equal(raised.kind, "MAX_OPEN_CHANGED", JSON.stringify(raised));
        const admitted = (await waitBegun(url, MORE_PLACES)).slice(PLACES).sort();

        // guarantee: D17p
        assert.deepEqual(
          admitted,
          [4, 5],
          `the members ${JSON.stringify(admitted)} got the two new places, 4 and 5 had waited longest`,
        );
        const afterAdmission = await wakeUpsAfter(app, run, 1, "the admission of two members");

        // guarantee: D17p
        assert.equal(
          afterAdmission,
          1,
          `the admission of two members made ${String(afterAdmission - 1)} wake-ups of the creating run`,
        );

        // Each end gives its place to the member that has waited longest, and wakes the run once.
        for (const [position, ending] of ENDS.entries()) {
          await ledger.openGate(url, memberGate(ending));
          const longestWaiting = MORE_PLACES + position + 1;
          const begun = await waitBegun(url, longestWaiting);

          // guarantee: D17p
          assert.deepEqual(
            begun.slice(MORE_PLACES),
            numbersFrom(MORE_PLACES + 1, longestWaiting),
            `the end of member ${String(ending)} admitted ${String(begun.at(-1))}, member ${String(longestWaiting)} had waited longest`,
          );
          const wakeUps = await wakeUpsAfter(app, run, 2 + position, `the end of member ${String(ending)}`);

          // guarantee: D17p
          assert.equal(
            wakeUps,
            2 + position,
            `an end that admits a member made more than one wake-up: ${String(wakeUps)}`,
          );
        }

        for (const [index, ending] of LAST_ENDS.entries()) {
          const position = ENDS.length + index;

          await ledger.openGate(url, memberGate(ending));
          const wakeUps = await wakeUpsAfter(app, run, 2 + position, `the end of member ${String(ending)}`);

          assert.equal(
            wakeUps,
            2 + position,
            `an end that admits no member made more than one wake-up: ${String(wakeUps)}`,
          );
        }

        await ledger.openGate(url, memberGate(MEMBERS));
        const numbers = numbersFrom(1, MEMBERS);
        const end = await app.wait(run, { maxWait: STEP_BOUND });

        assert.deepEqual(
          end,
          { kind: "COMPLETED", value: { numbers } },
          `${JSON.stringify(end)}: ${await helpers.describeRun(app, run)}`,
        );
        await invariants.checkWorkflowEnd(app, run, "COMPLETED", end);
        await invariants.checkEffectsOnce(url, { member: new Set(numbers.map(String)) });
        await invariants.checkBodyStarts(
          url,
          Object.fromEntries(numbers.map((number) => [invariants.pairKey("member", String(number)), 1])),
        );
        await invariants.checkNoStuckRun(app);
      });
    });
  }, 300_000);
});
