// Scenario LIM-05 (limits): the limit key of a whole-value graph node comes from the real upstream value.
//
// A graph node whose whole input is `resolve.value()` has no key at the build. The core reads the key from the value that
// `resolve` ended with: two graph runs whose accounts have the same tenant share the one place of that tenant (the second
// node waits and takes the place when the first ends); a run whose account has another tenant holds a place of its own;
// `limits.listRuns` finds the node runs under the tenant text, and no run under the account text.

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import * as H from "../../../perennial/src/index.ts";

import * as helpers from "./helpers.ts";
import * as harness from "./harness.ts";
import * as invariants from "./invariants.ts";
import * as ledger from "./ledger.ts";
import { LIMIT_NAME, program, workGate, type AccountIn } from "./programs/whole_key.ts";

const STEP_BOUND = harness.STEP_BOUND;
const TENANT = "acme";
const OTHER_TENANT = "globex";
const EAST: AccountIn = { account: "acme-east", ref: "east" };
const WEST: AccountIn = { account: "acme-west", ref: "west" };
const HEADQUARTERS: AccountIn = { account: "globex-hq", ref: "hq" };

type Role = "HOLDS_PLACE" | "WAITS_FOR_PLACE";

/** The ids of the runs that hold or wait for a place of the key `key`, in list order, as text. */
async function runsAt(app: H.Perennial, role: Role, key: string): Promise<string[]> {
  const found = await app.limits.listRuns(LIMIT_NAME, { role, key, pageSize: invariants.PAGE_SIZE });

  // guarantee: R08p
  assert.equal(found.kind, "FOUND", JSON.stringify(found));

  return found.kind === "FOUND" ? found.value.items.map((item) => item.runId.toText()) : [];
}

async function bodyBegun(url: string, ref: string): Promise<boolean> {
  return (await ledger.bodyStarts(url, "work")).some((start) => start.key === ref);
}

async function waitBegan(url: string, ref: string, what: string): Promise<void> {
  await harness.waitUntil(async () => ((await bodyBegun(url, ref)) ? true : undefined), { bound: STEP_BOUND, what });
}

async function begun(url: string): Promise<string[]> {
  return [...new Set((await ledger.bodyStarts(url, "work")).map((start) => start.key))].sort();
}

/** The id of the task run that the node `work` of `graph` made, as text, once it made it. */
async function nodeRun(
  app: H.Perennial,
  graph: invariants.AnyWorkflowRunRef,
  definition: unknown,
  what: string,
): Promise<string> {
  return await harness.waitUntil(
    async () => (await invariants.stepRunId(app, graph, "work", definition))?.toText(),
    { bound: STEP_BOUND, what },
  );
}

describe("LIM-05 a whole-value graph node takes its limit key from the upstream value", () => {
  test("lim_05_a_whole_value_node_takes_its_limit_key_from_the_upstream_value", async () => {
    await harness.withScenario("lim05_whole_key", async ({ url, workers }) => {
      const prog = program("shared_async");
      const worker = workers.start("whole_key:shared_async", { name: "w1" });

      await harness.openApp(prog.definitions, url, async (app) => {
        await harness.liveWorkerId(app, worker.pid);

        // limit_where per_key|graph_child_node: the first node of the tenant takes the one place of its key.
        const east = await app.start(prog.accountFlow, EAST);

        // guarantee: R09p
        assert.equal(east.kind, "STARTED", JSON.stringify(east));

        if (east.kind !== "STARTED") {
          return;
        }

        await waitBegan(url, "east", "the node of the first acme account at its gate");
        const eastRun = await nodeRun(app, east.run, prog.work, "the work node of the first acme account made its run");

        // A second account of the same tenant: its node waits for the place of the tenant text, not of its account text.
        const west = await app.start(prog.accountFlow, WEST);

        // guarantee: R10p
        assert.equal(west.kind, "STARTED", JSON.stringify(west));

        if (west.kind !== "STARTED") {
          return;
        }

        const westRun = await nodeRun(app, west.run, prog.work, "the work node of the second acme account made its run");

        const waiting = await harness.waitUntil(
          async () => {
            const found = await runsAt(app, "WAITS_FOR_PLACE", TENANT);

            return found.length === 1 ? found : undefined;
          },
          { bound: STEP_BOUND, what: "the second acme node waits for the place" },
        );

        assert.deepEqual(waiting, [westRun]);

        // An account of another tenant holds a place of its own.
        const headquarters = await app.start(prog.accountFlow, HEADQUARTERS);

        assert.equal(headquarters.kind, "STARTED", JSON.stringify(headquarters));

        if (headquarters.kind !== "STARTED") {
          return;
        }

        await waitBegan(url, "hq", "the node of the other tenant at its gate");
        const headquartersRun = await nodeRun(app, headquarters.run, prog.work, "the work node of the other tenant made its run");

        assert.deepEqual(await runsAt(app, "HOLDS_PLACE", TENANT), [eastRun]);
        assert.deepEqual(await runsAt(app, "WAITS_FOR_PLACE", TENANT), [westRun]);
        assert.deepEqual(await runsAt(app, "HOLDS_PLACE", OTHER_TENANT), [headquartersRun]);
        assert.deepEqual(await begun(url), ["east", "hq"], "no node of the tenant began beside its holder");

        for (const account of [EAST.account, WEST.account, HEADQUARTERS.account]) {
          for (const role of ["HOLDS_PLACE", "WAITS_FOR_PLACE"] as const) {
            assert.deepEqual(await runsAt(app, role, account), [], `a run is keyed by the account text ${account}`);
          }
        }

        // The gate of the holder opens: the waiting node takes the place of its tenant.
        await ledger.openGate(url, workGate("east"));
        await waitBegan(url, "west", "the second acme node begins when the first ends");
        assert.deepEqual(await runsAt(app, "HOLDS_PLACE", TENANT), [westRun]);
        assert.deepEqual(await runsAt(app, "WAITS_FOR_PLACE", TENANT), []);
        await ledger.openGate(url, workGate("west"));
        await ledger.openGate(url, workGate("hq"));

        for (const [run, ref] of [
          [east.run, "east"],
          [west.run, "west"],
          [headquarters.run, "hq"],
        ] as const) {
          const end = await helpers.waitForEnd(app, run, { bound: STEP_BOUND });
          const expected = { kind: "COMPLETED", value: { ref } };

          assert.deepEqual(end, expected, `${JSON.stringify(end)}: ${await helpers.describeRun(app, run)}`);
          await invariants.checkWorkflowEnd(app, run, "COMPLETED", end);
        }

        const starts = await ledger.startTimes(url, "work");
        const eastStart = starts.get("east")?.[0];
        const westStart = starts.get("west")?.[0];

        assert.ok(eastStart !== undefined && westStart !== undefined && eastStart < westStart, JSON.stringify([...starts]));
        const eastApplied = (await ledger.effectTimes(url, "work")).get("east");

        assert.ok(
          eastApplied !== undefined && eastApplied <= westStart,
          "the second acme node began before the first applied its effect",
        );

        await harness.waitUntil(
          async () => {
            const held = [await runsAt(app, "HOLDS_PLACE", TENANT), await runsAt(app, "HOLDS_PLACE", OTHER_TENANT)];

            return held[0]?.length === 0 && held[1]?.length === 0 ? true : undefined;
          },
          { bound: STEP_BOUND, what: "both tenants are free after their last node ended" },
        );

        const refs = new Set(["east", "west", "hq"]);

        await invariants.checkEffectsOnce(url, { resolve: refs, work: refs });
        await invariants.checkBodyStarts(url, [
          ...[...refs].map((ref) => ({ body: "resolve", key: ref, count: 1 })),
          ...[...refs].map((ref) => ({ body: "work", key: ref, count: 1 })),
        ]);
        assert.deepEqual(await ledger.repeats(url), []);
        await invariants.checkNoStuckRun(app);
      });
    });
  }, 180_000);
});
