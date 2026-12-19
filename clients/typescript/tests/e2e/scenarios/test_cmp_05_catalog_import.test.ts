// Scenario CMP-05 (composition): children that a deploy bug quarantined hold their parents visibly until a fixed build
// runs and the operator unblocks each child.

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import * as H from "../../../horsies/src/index.ts";

import * as helpers from "./helpers.ts";
import * as harness from "./harness.ts";
import * as invariants from "./invariants.ts";
import * as ledger from "./ledger.ts";
import { MODES } from "./programs/common.ts";
import {
  BUILD_FIXED,
  BUILD_VARIABLE,
  BUILD_WITH_BUG,
  CATALOG_ID,
  REBUILD_ID,
  program,
  type Normalized,
  type Rebuilt,
  type Report,
  type Sharded,
} from "./programs/catalog_import.ts";

const END_BOUND = H.Duration.seconds(120);

/** From the unblock of every child to the end of both parents: two child graphs of three shard tasks each and four
 * normalize steps, on a worker that has just started. */
const SKUS = ["A1", "X2", "X3"] as const;
const SHARDS = 3;

// The specification of CMP-05, written out from the scenario (never read from the program).
const EXPECTED_IMPORT: { readonly kind: string; readonly value: Report } = {
  kind: "COMPLETED",
  value: {
    catalogId: CATALOG_ID,
    items: SKUS.map((sku): Normalized => ({ sku, text: `normalized:${sku}` })),
    sharded: { label: "import", parts: [0, 1, 2] },
  },
};

const EXPECTED_REBUILD: { readonly kind: string; readonly value: Rebuilt } = {
  kind: "COMPLETED",
  value: {
    rebuildId: REBUILD_ID,
    sharded: { label: "rebuild", parts: [0, 1, 2] },
    item: { sku: "X4", text: "normalized:X4" },
  },
};

// The quarantine reason of each child that build 1 stops: a durable body that raises, a graph builder that raises.
const QUARANTINED: Record<string, H.QuarantineReason> = {
  "import/X2": "WORKFLOW_CODE_RAISED",
  "import/X3": "WORKFLOW_CODE_RAISED",
  "import/shards": "GRAPH_BUILD_REFUSED",
  "rebuild/shards": "GRAPH_BUILD_REFUSED",
  "rebuild/X4": "WORKFLOW_CODE_RAISED",
};

async function quarantineOf(app: H.Horsies, run: invariants.AnyWorkflowRunRef): Promise<H.Quarantine | undefined> {
  const state = await app.state(run);

  assert.equal(state.kind, "FOUND", JSON.stringify(state));

  if (state.kind !== "FOUND") {
    return undefined;
  }

  const held = state.value.state;

  return held.kind === "QUARANTINED" ? held.quarantine : undefined;
}

function childOf(
  children: ReadonlyMap<string, invariants.AnyWorkflowRunRef>,
  name: string,
): invariants.AnyWorkflowRunRef {
  const child = children.get(name);

  assert.ok(child !== undefined, `missing child ${name}`);

  return child;
}

function sortedIds(ids: Iterable<string>): string[] {
  return [...ids].sort();
}

describe("CMP-05 children quarantined by a deploy bug hold their parents until a bulk unblock", () => {
  for (const mode of MODES) {
    test(`cmp_05_children_quarantined_by_a_deploy_bug_hold_their_parents_until_a_bulk_unblock [${mode}]`, async () => {
      await harness.withScenario("cmp05_catalog_import", async ({ url, workers }) => {
        const prog = program(mode);
        const locator = `catalog_import:${mode}`;

        const first = workers.start(locator, {
          name: "build1",
          env: { [BUILD_VARIABLE]: BUILD_WITH_BUG },
        });

        await harness.openApp(prog.definitions, url, async (app) => {
          await harness.liveWorkerId(app, first.pid);

          const imported = await harness.whenRangeOpen(() =>
            app.start(prog.importCatalog, { catalogId: CATALOG_ID, skus: SKUS, shards: SHARDS })
          );

          const rebuilt = await harness.whenRangeOpen(() =>
            app.start(prog.rebuildIndex, { rebuildId: REBUILD_ID, sku: "X4", shards: SHARDS })
          );

          assert.equal(imported.kind, "STARTED", JSON.stringify(imported));
          assert.equal(rebuilt.kind, "STARTED", JSON.stringify(rebuilt));

          if (imported.kind !== "STARTED" || rebuilt.kind !== "STARTED") {
            return;
          }

          const importRun = imported.run;
          const rebuildRun = rebuilt.run;
          const children: Map<string, invariants.AnyWorkflowRunRef> = new Map();

          children.set("import/A1", await helpers.childRun(app, importRun, "n_A1", prog.normalizeItem, { what: "the run of n_A1" }));
          children.set("import/X2", await helpers.childRun(app, importRun, "n_X2", prog.normalizeItem, { what: "the run of n_X2" }));
          children.set("import/X3", await helpers.childRun(app, importRun, "n_X3", prog.normalizeItem, { what: "the run of n_X3" }));
          children.set("import/shards", await helpers.childRun(app, importRun, "shards", prog.shardIndex, { what: "the run of shards" }));
          children.set("rebuild/shards", await helpers.childRun(app, rebuildRun, 1, prog.shardIndex, { what: "the shard child of rebuild" }));
          children.set("rebuild/X4", await helpers.childRun(app, rebuildRun, 2, prog.normalizeItem, { what: "the item child of rebuild" }));

          await harness.waitUntil(
            async () => {
              for (const name of Object.keys(QUARANTINED)) {
                if (await quarantineOf(app, childOf(children, name)) === undefined) {
                  return undefined;
                }
              }

              return true;
            },
            { bound: harness.STEP_BOUND, what: "the five children quarantined by build 1" },
          );

          const ids = new Map<string, H.QuarantineId>();

          for (const [name, reason] of Object.entries(QUARANTINED)) {
            const held = await quarantineOf(app, childOf(children, name));

            assert.ok(held !== undefined, `${name}: no quarantine`);
            assert.equal(held.reason, reason, `${name}: quarantine ${JSON.stringify(held)}, expected ${reason}`);
            ids.set(name, held.id);
          }

          // The quarantined list names exactly those five runs; the parents stay open; no step of a quarantined child
          // ran.
          const listed = await app.ops.listRuns(H.RunFilter.quarantined(), { pageSize: invariants.PAGE_SIZE });

          assert.equal(listed.kind, "FOUND", JSON.stringify(listed));

          if (listed.kind === "FOUND") {
            invariants.assertSameIds(
              listed.value.items.map((row) => row.run),
              Object.keys(QUARANTINED).map((name) => childOf(children, name).id),
              "quarantined runs",
            );
          }

          for (const parent of [importRun, rebuildRun]) {
            const state = await app.state(parent);

            assert.equal(state.kind, "FOUND", JSON.stringify(state));

            if (state.kind === "FOUND") {
              assert.ok(
                state.value.state.kind === "OPEN" && state.value.state.code === "ACTIVE",
                `${parent.id.toText()}: ${JSON.stringify(state.value.state)}`,
              );
            }

            const waited = await invariants.waitWorkflow(app, parent, H.Duration.microseconds(0));

            assert.equal(waited.kind, "STILL_OPEN", JSON.stringify(waited));
          }

          await invariants.checkEffectsOnce(url, { normalize: new Set(["A1"]) });

          const startsBefore = await ledger.bodyStarts(url);

          assert.deepEqual(
            new Set(startsBefore.map((start) => start.key)),
            new Set(["A1"]),
            JSON.stringify(startsBefore),
          );

          for (const name of Object.keys(QUARANTINED)) {
            assert.deepEqual(await invariants.steps(app, childOf(children, name)), [], `${name}: a step ran before the unblock`);
          }

          // Deploy build 2; unblock each child with its current id; a second unblock with the old id is refused: the run
          // is not quarantined any more (NotQuarantined; QuarantineNotCurrent is for a run that is quarantined again).
          await first.terminate();

          const second = workers.start(locator, {
            name: "build2",
            env: { [BUILD_VARIABLE]: BUILD_FIXED },
          });

          await harness.liveWorkerId(app, second.pid);

          for (const name of Object.keys(QUARANTINED)) {
            const child = childOf(children, name);
            const quarantine = ids.get(name);

            assert.ok(quarantine !== undefined, `${name}: no quarantine id`);

            const unblocked = await app.unblock(child, {
              quarantine,
              reason: `deploy fixed: unblock ${name}`,
            });

            assert.equal(unblocked.kind, "APPLIED", `${name}: ${JSON.stringify(unblocked)}`);

            const again = await app.unblock(child, {
              quarantine,
              reason: `again ${name}`,
            });

            assert.equal(again.kind, "NOT_APPLIED", `${name}: ${JSON.stringify(again)}`);

            if (again.kind === "NOT_APPLIED") {
              assert.equal(again.reason.kind, "NOT_QUARANTINED", `${name}: ${JSON.stringify(again)}`);
            }
          }

          const importEnd = await helpers.waitForEnd(app, importRun, { bound: END_BOUND });
          const rebuildEnd = await helpers.waitForEnd(app, rebuildRun, { bound: END_BOUND });

          assert.deepEqual(importEnd, EXPECTED_IMPORT);
          assert.deepEqual(rebuildEnd, EXPECTED_REBUILD);

          // outcome_everywhere: both parents and every child, through wait, state, end event, and a fresh app.
          await invariants.checkWorkflowEnd(app, importRun, "COMPLETED", importEnd);
          await invariants.checkWorkflowEnd(app, rebuildRun, "COMPLETED", rebuildEnd);

          const endings: [invariants.AnyWorkflowRunRef, unknown][] = [
            [importRun, importEnd],
            [rebuildRun, rebuildEnd],
          ];

          for (const [name, child] of children) {
            const waited = await invariants.waitWorkflow(app, child, H.Duration.microseconds(0));

            assert.equal(waited.kind, "COMPLETED", `${name}: ${JSON.stringify(waited)}`);
            await invariants.checkWorkflowEnd(app, child, "COMPLETED", waited);
            endings.push([child, waited]);
          }

          const node = await app.step(importRun, "n_X2", prog.normalizeItem);

          assert.equal(node.kind, "FOUND", JSON.stringify(node));

          if (node.kind === "FOUND") {
            assert.deepEqual(node.value.outcome, {
              kind: "COMPLETED",
              value: { sku: "X2", text: "normalized:X2" },
            });
          }

          await helpers.checkFreshAppReads(prog.definitions, url, endings);

          // history: each quarantined child records its quarantine with the reason, then the operator's unblock, then
          // ends.
          for (const [name, reason] of Object.entries(QUARANTINED)) {
            const child = childOf(children, name);
            const events = await invariants.history(app, child);
            const quarantined = invariants.eventsOf(events, "WORKFLOW_RUN_QUARANTINED_EVENT");
            const id = ids.get(name);

            assert.ok(id !== undefined, `${name}: no quarantine id`);
            assert.equal(quarantined.length, 1, `${name}: ${JSON.stringify(quarantined)}`);
            assert.equal(quarantined[0]?.reason, reason, `${name}: ${JSON.stringify(quarantined)}`);
            assert.ok(
              quarantined[0] !== undefined && invariants.isSameId(quarantined[0].quarantineId, id),
              `${name}: ${JSON.stringify(quarantined)}`,
            );
            const causes = await invariants.stateCauses(app, child);

            assert.ok(causes.includes("UNBLOCKED_BY_OPERATOR"), `${name}: ${JSON.stringify(causes)}`);
            assert.equal(
              causes.filter((cause) => cause === "UNBLOCKED_BY_OPERATOR").length,
              1,
              `${name}: ${JSON.stringify(causes)}`,
            );
            assert.deepEqual(
              invariants.eventsOf(events, "COMMAND_APPLIED_EVENT"),
              [],
              `${name}: an unblock changes state and is recorded as WorkflowRunStateChanged UNBLOCKED_BY_OPERATOR`,
            );
            const kinds = events.map((entry) => entry.event.kind);
            const quarantinedAt = kinds.indexOf("WORKFLOW_RUN_QUARANTINED_EVENT");
            const endedAt = kinds.indexOf("WORKFLOW_RUN_ENDED_EVENT");

            assert.ok(quarantinedAt >= 0 && endedAt >= 0 && quarantinedAt < endedAt, `${name}: ${JSON.stringify(kinds)}`);
          }

          const a1Causes = await invariants.stateCauses(app, childOf(children, "import/A1"));

          assert.ok(!a1Causes.includes("UNBLOCKED_BY_OPERATOR"), JSON.stringify(a1Causes));

          // effects_once and bodies_bounded: every normalize and shard step ran once, none before the unblock.
          const shardKeys = new Set(
            ["import", "rebuild"].flatMap((label) =>
              Array.from({ length: SHARDS }, (_, n) => `${label}:${String(n)}`),
            ),
          );

          await invariants.checkEffectsOnce(url, {
            normalize: new Set(["A1", "X2", "X3", "X4"]),
            shard: shardKeys,
            collect: new Set(["import", "rebuild"]),
            report: new Set([CATALOG_ID]),
          });

          const expectedStarts: Record<string, number> = {};

          for (const sku of ["A1", "X2", "X3", "X4"]) {
            expectedStarts[invariants.pairKey("normalize", sku)] = 1;
          }

          for (const key of shardKeys) {
            expectedStarts[invariants.pairKey("shard", key)] = 1;
          }

          expectedStarts[invariants.pairKey("collect", "import")] = 1;
          expectedStarts[invariants.pairKey("collect", "rebuild")] = 1;
          expectedStarts[invariants.pairKey("report", CATALOG_ID)] = 1;
          await invariants.checkBodyStarts(url, expectedStarts);

          // lineage: each child names the node or step of its parent.
          await invariants.checkOrigin(app, importRun, { kind: "SENT_BY_CALLER" });
          await invariants.checkOrigin(app, rebuildRun, { kind: "SENT_BY_CALLER" });

          const importPositions: Record<string, number> = { A1: 1, X2: 2, X3: 3, shards: 4 };
          const rebuildPositions: Record<string, number> = { shards: 1, X4: 2 };

          for (const [name, child] of children) {
            const separator = name.indexOf("/");
            const parent = name.slice(0, separator);
            const label = name.slice(separator + 1);

            if (parent === "import") {
              const position = importPositions[label];

              assert.ok(position !== undefined, `no position of ${name}`);
              await invariants.checkOrigin(app, child, { kind: "SENT_BY_RUN", run: importRun.id, step: position });
            } else {
              const position = rebuildPositions[label];

              assert.ok(position !== undefined, `no position of ${name}`);
              await invariants.checkOrigin(app, child, { kind: "SENT_BY_RUN", run: rebuildRun.id, step: position });
            }
          }

          await invariants.checkNoStuckRun(app);
        });
      });
    }, 420_000);
  }
});
