// Scenario CMP-05 (composition): children that a deploy bug quarantined hold their parents visibly until a fixed build
// runs and the operator unblocks each child.

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import * as H from "../../../perennial/src/index.ts";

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
  EXPLODE_SHARDS,
  FrontierSignal,
  REBUILD_ID,
  program,
  type Item,
  type Normalized,
  type Rebuilt,
  type Report,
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
  "import/explode": "WORKFLOW_CODE_RAISED",
  "rebuild/shards": "GRAPH_BUILD_REFUSED",
  "rebuild/X4": "WORKFLOW_CODE_RAISED",
};

async function quarantineOf(app: H.Perennial, run: invariants.AnyWorkflowRunRef): Promise<H.Quarantine | undefined> {
  const state = await app.state(run);

  // guarantee: R44p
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

  // guarantee: R45p
  assert.ok(child !== undefined, `missing child ${name}`);

  return child;
}

async function readStep(
  app: H.Perennial,
  run: invariants.AnyWorkflowRunRef,
  node: string | number,
  definition: unknown,
): Promise<unknown> {
  const step = app.step as unknown as (
    run: invariants.AnyWorkflowRunRef,
    node: string | number,
    definition: unknown,
  ) => Promise<unknown>;

  return await step.call(app, run, node, definition);
}

function stepRunOf(read: unknown, subject: string): { readonly run: H.TaskRunId; readonly number: number } {
  const value = read as {
    readonly kind: string;
    readonly value?: { readonly facts?: H.StepFacts };
  };

  // guarantee: R49p
  assert.equal(value.kind, "FOUND", `${subject}: ${JSON.stringify(read)}`);

  if (value.kind !== "FOUND" || value.value?.facts === undefined) {
    throw new Error(`${subject}: ${JSON.stringify(read)}`);
  }

  const facts = value.value.facts;

  // guarantee: W10
  assert.ok("run" in facts, `${subject}: ${JSON.stringify(facts)}`);

  if (!("run" in facts)) {
    throw new Error(`${subject}: ${JSON.stringify(facts)}`);
  }

  // guarantee: G10p
  assert.equal(facts.run.kind, "RUN", `${subject}: ${JSON.stringify(facts)}`);

  if (facts.run.kind !== "RUN") {
    throw new Error(`${subject}: ${JSON.stringify(facts)}`);
  }

  return { run: facts.run.runId as H.TaskRunId, number: facts.number };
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

          // guarantee: D34p
          assert.equal(imported.kind, "STARTED", JSON.stringify(imported));
          // guarantee: R41p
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
          children.set("import/explode", await helpers.childRun(app, importRun, "explode", prog.explodeIndex, { what: "the run of explode" }));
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
            { bound: harness.STEP_BOUND, what: "the six children quarantined by build 1" },
          );

          const ids = new Map<string, H.QuarantineId>();

          for (const [name, reason] of Object.entries(QUARANTINED)) {
            const held = await quarantineOf(app, childOf(children, name));

            // guarantee: R47p
            assert.ok(held !== undefined, `${name}: no quarantine`);
            // guarantee: G11p
            // guarantee: G10p
            assert.equal(held.reason, reason, `quarantine of the raising builder: ${name}: quarantine ${JSON.stringify(held)}, expected ${reason}`);

            if (name === "import/explode") {
              // guarantee: G10p
              assert.ok(held.detail.includes("the bug of build 1"), `quarantine of the raising builder: ${name}: ${held.detail}`);
            }

            ids.set(name, held.id);
          }

          // The quarantined list names exactly those five runs; the parents stay open; no step of a quarantined child
          // ran.
          const listed = await app.ops.listRuns(H.RunFilter.quarantinedWorkflowRuns(), { pageSize: invariants.PAGE_SIZE });

          // guarantee: G09p
          assert.equal(listed.kind, "FOUND", JSON.stringify(listed));

          if (listed.kind === "FOUND") {
            invariants.assertSameIds(
              listed.value.items.map((row) => row.runId),
              Object.keys(QUARANTINED).map((name) => childOf(children, name).id),
              "quarantined runs",
            );
          }

          const quarantinedRuns = async (filter: H.RunFilter): Promise<string[]> => {
            const found = await app.ops.listRuns(filter, { pageSize: invariants.PAGE_SIZE });

            assert.equal(found.kind, "FOUND", JSON.stringify(found));

            if (found.kind !== "FOUND") {
              throw new Error(JSON.stringify(found));
            }

            return found.value.items.map((row) => row.runId.toText()).sort();
          };

          const refused = Object.keys(QUARANTINED)
            .filter((name) => QUARANTINED[name] === "GRAPH_BUILD_REFUSED")
            .map((name) => childOf(children, name).id.toText())
            .sort();

          // guarantee: E01p
          assert.deepEqual(await quarantinedRuns(H.RunFilter.quarantinedWorkflowRuns({ reasons: ["GRAPH_BUILD_REFUSED"] })), refused, "quarantined run list by a filter");
          const shardChildren = ["import/shards", "rebuild/shards"].map((name) => childOf(children, name).id.toText()).sort();

          // guarantee: E01p
          assert.deepEqual(await quarantinedRuns(H.RunFilter.quarantinedWorkflowRuns({ workflow: prog.shardIndex })), shardChildren, "quarantined run list by a filter");
          // guarantee: E01p
          assert.deepEqual(await quarantinedRuns(H.RunFilter.quarantinedWorkflowRuns({ reasons: ["JOURNAL_MISMATCH"] })), [], "quarantined run list by a filter");

          for (const parent of [importRun, rebuildRun]) {
            const state = await app.state(parent);

            // guarantee: R01p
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

          await harness.waitUntil(
            async () => ((await ledger.effects(url)).length > 0 ? true : undefined),
            { bound: harness.STEP_BOUND, what: "the effect of A1, the child that build 1 serves" },
          );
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

          const expectedNodes: Record<string, readonly [unknown, unknown]> = {
            n_A1: [
              prog.normalizeItem,
              { kind: "COMPLETED", value: { sku: "A1", text: "normalized:A1" } },
            ],
            n_X2: [
              prog.normalizeItem,
              { kind: "COMPLETED", value: { sku: "X2", text: "normalized:X2" } },
            ],
            n_X3: [
              prog.normalizeItem,
              { kind: "COMPLETED", value: { sku: "X3", text: "normalized:X3" } },
            ],
            shards: [
              prog.shardIndex,
              { kind: "COMPLETED", value: { label: "import", parts: [0, 1, 2] } },
            ],
          };

          for (const [nodeId, [definition, expected]] of Object.entries(expectedNodes)) {
            const node = await readStep(app, importRun, nodeId, definition) as {
              readonly kind: string;
              readonly value?: { readonly outcome?: unknown };
            };

            assert.equal(node.kind, "FOUND", `${nodeId}: ${JSON.stringify(node)}`);
            assert.deepEqual(node.value?.outcome, expected, `${nodeId}: ${JSON.stringify(node)}`);
          }

          const shardStep = await app.step(rebuildRun, 1, prog.shardIndex);

          assert.equal(shardStep.kind, "FOUND", JSON.stringify(shardStep));

          if (shardStep.kind !== "FOUND") {
            throw new Error(JSON.stringify(shardStep));
          }

          assert.deepEqual(
            shardStep.value.outcome,
            { kind: "COMPLETED", value: { label: "rebuild", parts: [0, 1, 2] } },
            JSON.stringify(shardStep),
          );
          const itemStep = await app.step(rebuildRun, 2, prog.normalizeItem);

          assert.equal(itemStep.kind, "FOUND", JSON.stringify(itemStep));

          if (itemStep.kind !== "FOUND") {
            throw new Error(JSON.stringify(itemStep));
          }

          assert.deepEqual(
            itemStep.value.outcome,
            { kind: "COMPLETED", value: { sku: "X4", text: "normalized:X4" } },
            JSON.stringify(itemStep),
          );

          // history_matches_effects: every task run of the shape has one completed attempt and its origin, and its
          // body start and effect count.
          const K = invariants.pairKey;
          const taskRuns = new Map<string, invariants.AnyTaskRunRef>();
          const taskOutcomes: [invariants.AnyTaskRunRef, unknown][] = [];
          const taskOrigins: [invariants.AnyTaskRunRef, H.Origin][] = [];

          for (const [name, sku] of [
            ["import/A1", "A1"],
            ["import/X2", "X2"],
            ["import/X3", "X3"],
            ["rebuild/X4", "X4"],
          ] as const) {
            const child = childOf(children, name);

            const made = stepRunOf(
              await readStep(app, child, 1, prog.normalizeStep),
              `${name} normalize step`,
            );

            const ref = prog.normalizeStep.ref(made.run);

            taskRuns.set(K("normalize", sku), ref);
            taskOutcomes.push([
              ref,
              { kind: "COMPLETED", value: { sku, text: `normalized:${sku}` } },
            ]);
            taskOrigins.push([ref, { kind: "SENT_BY_RUN", runId: child.id, step: 1 }]);
          }

          for (const [graphName, label, count] of [
            ["import/shards", "import", SHARDS],
            ["import/explode", "explode", EXPLODE_SHARDS],
            ["rebuild/shards", "rebuild", SHARDS],
          ] as const) {
            const graph = childOf(children, graphName);

            for (let number = 0; number < count; number += 1) {
              const nodeId = `shard_${String(number)}`;

              const made = stepRunOf(
                await readStep(app, graph, nodeId, prog.shardTask),
                `${graphName} ${nodeId}`,
              );

              const ref = prog.shardTask.ref(made.run);
              const key = `${label}:${String(number)}`;

              taskRuns.set(K("shard", key), ref);
              taskOutcomes.push([ref, { kind: "COMPLETED", value: { label, number } }]);
              taskOrigins.push([ref, { kind: "SENT_BY_RUN", runId: graph.id, step: made.number }]);
            }

            const collectMade = stepRunOf(
              await readStep(app, graph, "collect", prog.collectTask),
              `${graphName} collect`,
            );

            const collectRef = prog.collectTask.ref(collectMade.run);

            taskRuns.set(K("collect", label), collectRef);
            taskOutcomes.push([
              collectRef,
              { kind: "COMPLETED", value: { label, parts: Array.from({ length: count }, (_, index) => index) } },
            ]);
            taskOrigins.push([collectRef, { kind: "SENT_BY_RUN", runId: graph.id, step: collectMade.number }]);
          }

          const reportMade = stepRunOf(
            await readStep(app, importRun, "report", prog.reportTask),
            "report step",
          );

          const reportRef = prog.reportTask.ref(reportMade.run);

          taskRuns.set(K("report", CATALOG_ID), reportRef);
          taskOutcomes.push([reportRef, EXPECTED_IMPORT]);
          taskOrigins.push([reportRef, { kind: "SENT_BY_RUN", runId: importRun.id, step: reportMade.number }]);
          await helpers.checkAttemptsMatchLedger(app, url, taskRuns);

          for (const [ref, outcome] of taskOutcomes) {
            const waitedTask = await invariants.waitWorkflow(app, ref, H.Duration.microseconds(0));

            assert.deepEqual(
              waitedTask,
              outcome,
              `${ref.id.toText()}: ${JSON.stringify(waitedTask)}, expected ${JSON.stringify(outcome)}`,
            );
          }

          for (const [ref, origin] of taskOrigins) {
            await invariants.checkOrigin(app, ref, origin);
          }

          const allReads: [invariants.AnyWorkflowRunRef | invariants.AnyTaskRunRef, unknown][] = [
            ...endings,
            ...taskOutcomes,
          ];

          await helpers.checkFreshAppReads(prog.definitions, url, allReads);

          // history: each quarantined child records its quarantine with the reason, then the operator's unblock, then
          // ends.
          for (const [name, reason] of Object.entries(QUARANTINED)) {
            const child = childOf(children, name);
            const events = await invariants.history(app, child);
            const quarantined = invariants.eventsOf(events, "WORKFLOW_RUN_QUARANTINED_EVENT");
            const id = ids.get(name);

            assert.ok(id !== undefined, `${name}: no quarantine id`);
            // guarantee: G21
            assert.equal(quarantined.length, 1, `${name}: ${JSON.stringify(quarantined)}`);
            assert.equal(quarantined[0]?.reason, reason, `${name}: ${JSON.stringify(quarantined)}`);
            assert.ok(
              quarantined[0] !== undefined && invariants.isSameId(quarantined[0].quarantineId, id),
              `${name}: ${JSON.stringify(quarantined)}`,
            );
            const causes = await invariants.stateCauses(app, child);

            // guarantee: G21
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
          const shardKeys = new Set([
            ...["import", "rebuild"].flatMap((label) =>
              Array.from({ length: SHARDS }, (_, n) => `${label}:${String(n)}`),
            ),
            ...Array.from({ length: EXPLODE_SHARDS }, (_, n) => `explode:${String(n)}`),
          ]);

          await invariants.checkEffectsOnce(url, {
            normalize: new Set(["A1", "X2", "X3", "X4"]),
            shard: shardKeys,
            collect: new Set(["import", "explode", "rebuild"]),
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
          expectedStarts[invariants.pairKey("collect", "explode")] = 1;
          expectedStarts[invariants.pairKey("report", CATALOG_ID)] = 1;
          await invariants.checkBodyStarts(url, expectedStarts);

          // lineage: each child names the node or step of its parent.
          await invariants.checkOrigin(app, importRun, { kind: "SENT_BY_CALLER" });
          await invariants.checkOrigin(app, rebuildRun, { kind: "SENT_BY_CALLER" });

          const importPositions: Record<string, number> = { A1: 1, X2: 2, X3: 3, shards: 4, explode: 5 };
          const rebuildPositions: Record<string, number> = { shards: 1, X4: 2 };

          for (const [name, child] of children) {
            const separator = name.indexOf("/");
            const parent = name.slice(0, separator);
            const label = name.slice(separator + 1);

            if (parent === "import") {
              const position = importPositions[label];

              assert.ok(position !== undefined, `no position of ${name}`);
              await invariants.checkOrigin(app, child, { kind: "SENT_BY_RUN", runId: importRun.id, step: position });
            } else {
              const position = rebuildPositions[label];

              assert.ok(position !== undefined, `no position of ${name}`);
              await invariants.checkOrigin(app, child, { kind: "SENT_BY_RUN", runId: rebuildRun.id, step: position });
            }
          }

          await invariants.checkNoStuckRun(app);
        });
      });
    }, 420_000);
  }
});

describe("CMP-05 an escaping exception keeps open steps and children until a later cancel", () => {
  for (const mode of MODES) {
    test(`cmp_05_an_escaping_exception_keeps_open_steps_and_children_until_a_later_cancel [${mode}]`, async () => {
      await harness.withScenario("cmp05_frontier", async ({ url, workers }) => {
        const prog = program(mode);

        const worker = workers.start(`catalog_import:${mode}`, {
          name: "frontier",
          env: { [BUILD_VARIABLE]: BUILD_FIXED },
        });

        await harness.openApp(prog.definitions, url, async (app) => {
          await harness.liveWorkerId(app, worker.pid);
          const labels = ["f1", "f2"] as const;
          const runs = new Map<string, H.DurableRunRef<Item, Normalized, never>>();
          const kids = new Map<string, H.DurableRunRef<Item, Normalized, never>>();

          const runOf = (label: string): H.DurableRunRef<Item, Normalized, never> => {
            const run = runs.get(label);

            assert.ok(run !== undefined, `missing run ${label}`);

            return run;
          };

          for (const label of labels) {
            const started = await harness.whenRangeOpen(() => app.start(prog.frontier, { sku: label }));

            assert.equal(started.kind, "STARTED", JSON.stringify(started));

            if (started.kind !== "STARTED") {
              return;
            }

            runs.set(label, started.run);
            kids.set(label, await helpers.childRun(app, started.run, 2, prog.frontierKid, { what: `kid of ${label}` }));
          }

          await helpers.waitBodyKeys(url, "frontier_step", new Set(labels));

          for (const label of labels) {
            const sent = await app.signal(runOf(label), FrontierSignal, { label }, { matchKey: label });

            assert.equal(sent.kind, "SIGNALED", JSON.stringify(sent));
          }

          await harness.waitUntil(
            async () => {
              for (const label of labels) {
                if ((await quarantineOf(app, runOf(label))) === undefined) {
                  return undefined;
                }
              }

              return true;
            },
            { bound: harness.STEP_BOUND, what: "both frontier runs quarantined" },
          );
          // 2 s: time in which a product that stops the open work at the quarantine would have done it.
          await new Promise((resolve) => setTimeout(resolve, 2_000));

          const attemptsOfStep = async (label: string) => {
            const read = (await readStep(app, runOf(label), 1, prog.frontierStep)) as {
              readonly kind: string;
              readonly value?: { readonly facts?: H.StepFacts };
            };

            const facts = read.value?.facts;

            assert.ok(facts !== undefined && "run" in facts && facts.run.kind === "RUN", `${label}: ${JSON.stringify(read)}`);

            if (facts === undefined || !("run" in facts) || facts.run.kind !== "RUN") {
              throw new Error(JSON.stringify(read));
            }

            const ref = prog.frontierStep.ref(facts.run.runId as H.TaskRunId);

            return { facts, ref, attempts: await invariants.attempts(app, ref) };
          };

          for (const label of labels) {
            const step = await attemptsOfStep(label);

            // guarantee: D34p
            assert.equal(step.facts.state, "STARTED", `open step of the quarantined run: ${label}: ${JSON.stringify(step.facts)}`);
            const task = await app.state(step.ref);

            // guarantee: D34p
            assert.ok(
              task.kind === "FOUND" && task.value.state.kind === "OPEN" && task.value.state.code === "RUNNING",
              `open step of the quarantined run: ${label}: ${JSON.stringify(task)}`,
            );
            // guarantee: D34p
            assert.ok(step.attempts.length === 1 && step.attempts[0]?.kind === "OPEN", `open step of the quarantined run: ${JSON.stringify(step.attempts)}`);
            const kid = await app.state(childOf(kids, label));

            // guarantee: D34p
            assert.ok(
              kid.kind === "FOUND" && kid.value.state.kind === "OPEN" && kid.value.state.code === "ACTIVE",
              `child of the quarantined run: ${label}: ${JSON.stringify(kid)}`,
            );
          }

          // f1 stops its running steps; f2 lets them finish.
          const stop = await app.cancel(runOf("f1"), {
            runningSteps: "STOP_RUNNING_STEPS",
            reason: "stop frontier",
          });

          assert.equal(stop.kind, "APPLIED", JSON.stringify(stop));

          const finish = await app.cancel(runOf("f2"), {
            runningSteps: "LET_RUNNING_STEPS_FINISH",
            reason: "finish frontier",
          });

          assert.equal(finish.kind, "APPLIED", JSON.stringify(finish));
          await ledger.openGate(url, "frontier_step:f2");

          for (const label of labels) {
            const end = (await helpers.waitForEnd(app, runOf(label), { bound: END_BOUND })) as {
              readonly kind: string;
              readonly reason?: { readonly kind: string };
            };

            // guarantee: D34p
            assert.ok(end.kind === "NOT_COMPLETED" && end.reason?.kind === "CANCELLED", `cancel of the quarantined run: ${JSON.stringify(end)}`);

            const kidEnd = (await helpers.waitForEnd(app, childOf(kids, label), { bound: END_BOUND })) as {
              readonly kind: string;
              readonly reason?: { readonly kind: string; readonly code?: string };
            };

            // guarantee: D34p
            assert.ok(kidEnd.reason?.code === "CANCELLED_BY_PARENT", `cancel of the quarantined run: ${label}: ${JSON.stringify(kidEnd)}`);
          }

          const stopped = await attemptsOfStep("f1");
          const first = stopped.attempts[0];

          // guarantee: D34p
          assert.ok(first?.kind === "ENDED" && first.end.kind === "ATTEMPT_CANCELLED", `cancel of the quarantined run: ${JSON.stringify(stopped.attempts)}`);
          const finished = (await ledger.effects(url)).filter((effect) => effect.effect === "frontier_step");

          // guarantee: D34p
          assert.deepEqual(finished.map((effect) => effect.key), ["f2"], `cancel of the quarantined run: ${JSON.stringify(finished)}`);
          await invariants.checkEffectsOnce(url, { frontier_step: new Set(["f2"]) });
          await invariants.checkBodyStarts(url, {
            [invariants.pairKey("frontier_step", "f1")]: 1,
            [invariants.pairKey("frontier_step", "f2")]: 1,
          });
          await invariants.checkNoStuckRun(app);
        });
      });
    }, 240_000);
  }
});
