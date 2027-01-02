// Scenario FLT-03: database outages during a composed program (short: nothing is lost; long: every worker stops).

import assert from "node:assert/strict";
import { performance } from "node:perf_hooks";
import { describe, test } from "bun:test";

import * as H from "../../../perennial/src/index.ts";
import { withTempDatabase } from "../../support/pg.ts";

import * as helpers from "./helpers.ts";
import * as helpersH from "./helpers_h.ts";
import * as helpersI from "./helpers_i.ts";
import * as harness from "./harness.ts";
import * as invariants from "./invariants.ts";
import * as ledger from "./ledger.ts";
import * as mix from "./mix.ts";
import { BEAT_INTERVAL_SECONDS, MODES } from "./programs/common.ts";
import {
  DURABLE_LEAF_KEY,
  FIRST_WAVE_KEYS,
  GRAPH_IN_DURABLE_KEY,
  GRAPH_LEAF_KEY,
  REGION_A_KEY,
  REGION_B_KEY,
  ROOT_KEY,
  STEP_KEYS,
  SYNC_GATE,
  program,
  type Program,
  type RegionDone,
  type Synced,
} from "./programs/region_sync.ts";
import { WorkerOutage } from "./worker_outage.ts";

const REGION = "region-1";
const SHORT_OUTAGE_MS = BEAT_INTERVAL_SECONDS * 1_000;
/** The short outage: one beat interval, so it always meets a beat, and the liveness of a worker survives it. */

const OUTAGE_AFTER_BEAT_MS = 300;
/** The short outage begins this long after the scenario saw a beat of W1, so between two beats. The next beat, 1 s after that one,
 * and its retry 250 ms later (`BEAT_RETRY_FIRST_DELAY` of core/worker/src/worker/runner_beats.rs, doubled each time) meet the
 * outage. The next retries come 1.75 s and 2.75 s after the beat, both before the self-stop (3 s): the first one lands
 * with more than 1 s left, and on a slow machine the second one is still in time. */

const LONG_OUTAGE_MS = 8000;
const SELF_STOPPED_BY_LIVENESS_EXIT = 5;

const EXPECTED_REGION: RegionDone = {
  regionId: REGION,
  keys: [REGION_A_KEY, DURABLE_LEAF_KEY, GRAPH_IN_DURABLE_KEY, REGION_B_KEY],
};

function sleepMs(ms: number): Promise<void> {
  return new Promise<void>((resolve) => setTimeout(resolve, ms));
}

async function waitMade(
  app: H.Perennial,
  run: invariants.AnyWorkflowRunRef,
  node: string | number,
  definition: unknown,
): Promise<H.TaskRunId | H.WorkflowRunId> {
  return await harness.waitUntil(
    async () => await invariants.stepRunId(app, run, node, definition),
    { bound: harness.STEP_BOUND, what: `the run of node ${String(node)} of ${run.id.toText()}` },
  );
}

function stepRunIdOf(step: H.StepFacts, subject: string): H.TaskRunId | H.WorkflowRunId {
  if (!("run" in step)) {
    assert.fail(`${subject}: step has no run`);
  }

  assert.equal(step.run.kind, "RUN", `${subject}: step has no run: ${JSON.stringify(step)}`);

  if (step.run.kind !== "RUN") {
    throw new Error(`${subject}: step has no run: ${JSON.stringify(step)}`);
  }

  return step.run.runId;
}

async function regionRuns(
  app: H.Perennial,
  prog: Program,
  root: H.GraphRunRef<{ readonly regionId: string }, RegionDone>,
): Promise<{
  readonly rootSync: H.TaskRunRef<{ readonly key: string }, Synced, never>;
  readonly gChild: H.GraphRunRef<{ readonly key: string }, Synced>;
  readonly gLeaf: H.TaskRunRef<{ readonly key: string }, Synced, never>;
  readonly dChild: H.DurableRunRef<{ readonly regionId: string }, RegionDone, never>;
  readonly regionA: H.TaskRunRef<{ readonly key: string }, Synced, never>;
  readonly dLeaf: H.DurableRunRef<{ readonly key: string }, Synced, never>;
  readonly gInD: H.GraphRunRef<{ readonly key: string }, Synced>;
  readonly dLeafSync: H.TaskRunRef<{ readonly key: string }, Synced, never>;
  readonly gInDSync: H.TaskRunRef<{ readonly key: string }, Synced, never>;
}> {
  const rootSyncId = await waitMade(app, root, "root_sync", prog.sync);
  const gChildId = await waitMade(app, root, "g_child", prog.leafGraph);
  const gChild = prog.leafGraph.ref(gChildId as H.WorkflowRunId);
  const gLeafId = await waitMade(app, gChild, "sync", prog.sync);
  const dChildId = await waitMade(app, root, "d_child", prog.regionDurable);
  const dChild = prog.regionDurable.ref(dChildId as H.WorkflowRunId);

  const facts = await harness.waitUntil(
    async () => {
      const all = (await invariants.steps(app, dChild)).filter(
        (step) => step.kind === "TASK" || step.kind === "CHILD",
      );

      const made = all.every((step) => "run" in step && step.run.kind === "RUN");

      return all.length >= 3 && made ? all : undefined;
    },
    { bound: harness.STEP_BOUND, what: "the task step and the two child steps of the region" },
  );

  const tasks = facts.filter((step) => step.kind === "TASK");
  const children = facts.filter((step) => step.kind === "CHILD");

  assert.equal(tasks.length, 1, `region steps: ${JSON.stringify(facts)}`);
  assert.equal(children.length, 2, `region steps: ${JSON.stringify(facts)}`);

  const taskStep = helpersH.must(tasks[0], "missing region task step");
  const durableChildStep = helpersH.must(children[0], "missing region durable child step");
  const graphChildStep = helpersH.must(children[1], "missing region graph child step");
  const regionA = prog.sync.ref(stepRunIdOf(taskStep, "region task step") as H.TaskRunId);
  const dLeaf = prog.leafDurable.ref(stepRunIdOf(durableChildStep, "region durable child") as H.WorkflowRunId);
  const gInD = prog.leafGraph.ref(stepRunIdOf(graphChildStep, "region graph child") as H.WorkflowRunId);
  const dLeafSyncId = await waitMade(app, dLeaf, 1, prog.sync);
  const gInDSyncId = await waitMade(app, gInD, "sync", prog.sync);

  return {
    rootSync: prog.sync.ref(rootSyncId as H.TaskRunId),
    gChild,
    gLeaf: prog.sync.ref(gLeafId as H.TaskRunId),
    dChild,
    regionA,
    dLeaf,
    gInD,
    dLeafSync: prog.sync.ref(dLeafSyncId as H.TaskRunId),
    gInDSync: prog.sync.ref(gInDSyncId as H.TaskRunId),
  };
}

describe("FLT-03 outages", () => {
  for (const mode of MODES) {
    test(`flt_03_outages_a_short_one_loses_nothing_and_a_long_one_stops_every_worker [${mode}]`, async () => {
      await withTempDatabase("flt03_control", async (controlUrl) => {
        await harness.withScenario(`flt03_${mode}`, async ({ url, workers }) => {
          const prog = program(mode);
          const locator = `region_sync:${mode}`;
          const outage = new helpersI.DatabaseOutage(controlUrl, helpersI.databaseNameOf(url));
          await using shortOutage = await WorkerOutage.create(url);
          const first = workers.start(locator, { name: "w1", databaseUrl: shortOutage.url });

          await harness.openApp(prog.definitions, url, async (app) => {
            const killed = await helpersH.liveWorkerId(app, first.pid);
            const root = await helpersH.startWorkflow(app, prog.regionSync, { regionId: REGION });

            for (const key of FIRST_WAVE_KEYS) {
              await mix.waitBodyStarts(url, "sync", key, 1);
            }

            const runs = await regionRuns(app, prog, root);

            const firstWave = new Map<string, H.TaskRunRef<{ readonly key: string }, Synced, never>>([
              [ROOT_KEY, runs.rootSync],
              [GRAPH_LEAF_KEY, runs.gLeaf],
              [REGION_A_KEY, runs.regionA],
              [DURABLE_LEAF_KEY, runs.dLeafSync],
              [GRAPH_IN_DURABLE_KEY, runs.gInDSync],
            ]);

            // Step 1: a short outage of W1 alone. A peer keeps its connections and watches the beats of W1. W1 keeps its
            // process, the peer does not recover it, and every attempt stays open on W1.
            const peer = workers.start(locator, { name: "peer" });

            await helpersH.liveWorkerId(app, peer.pid);
            const workflows = [root, runs.gChild, runs.dChild, runs.dLeaf, runs.gInD];

            await harness.waitUntil(
              async () => {
                const waits: boolean[] = [];

                for (const run of workflows) {
                  waits.push(await helpers.lastWakeUpSuspended(app, run));
                }

                return waits.every(Boolean) ? true : undefined;
              },
              { bound: harness.STEP_BOUND, what: "no wake-up of the region runs" },
            );
            await helpersI.stateAtNextBeat(app, killed, (await helpersI.workerFacts(app, killed)).lastBeatAt);
            await sleepMs(OUTAGE_AFTER_BEAT_MS);
            shortOutage.begin();
            const lastBeat = (await helpersI.workerFacts(app, killed)).lastBeatAt;

            await sleepMs(SHORT_OUTAGE_MS); // the fault's duration, not a wait for a state
            assert.deepEqual(
              (await helpersI.workerFacts(app, killed)).lastBeatAt,
              lastBeat,
              "W1 reached the database in its outage",
            );
            shortOutage.end();
            const stateAfter = await helpersI.stateAtNextBeat(app, killed, lastBeat);

            // guarantee: L4
            assert.equal(stateAfter, "LIVE", `a peer read ${stateAfter} of W1 after ${String(SHORT_OUTAGE_MS)} ms`);
            // A peer that counted the outage as the start of a death span would act by the end of this wait.
            await sleepMs(helpersI.DEATH_WATCH_BOUND_MS);
            const stateLater = (await helpersI.workerFacts(app, killed)).state;

            // guarantee: L4
            assert.equal(stateLater, "LIVE", `a peer read ${stateLater} of W1 after its death span`);
            // guarantee: L5
            assert.ok(first.alive(), `the worker stopped in an outage of ${String(SHORT_OUTAGE_MS)} ms: ${first.logTail()}`);

            for (const key of FIRST_WAVE_KEYS) {
              const run = helpersH.must(firstWave.get(key), `missing ${key}`);
              const facts = await invariants.attempts(app, run);

              // guarantee: RR5
              assert.equal(facts.length, 1, `${key} after the short outage: ${JSON.stringify(facts)}`);
              const attempt = helpersH.must(facts[0], `${key}: no attempt`);

              assert.equal(attempt.kind, "OPEN", `${key}: ${JSON.stringify(facts)}`);
              // guarantee: L4
              assert.ok(invariants.isSameId(attempt.worker, killed), `${key} after the short outage: ${JSON.stringify(facts)}`);
              const state = await app.state(run);

              assert.equal(state.kind, "FOUND", `${key} after the short outage: ${JSON.stringify(state)}`);

              if (state.kind === "FOUND") {
                // guarantee: W8
                assert.equal(state.value.state.kind, "OPEN", `${key} after the short outage: ${JSON.stringify(state)}`);
              }
            }

            await helpersH.checkBodyStarts(
              url,
              FIRST_WAVE_KEYS.map((key) => ({ body: "sync", key, count: 1 })),
            );
            const peerExit = await peer.terminate();

            assert.equal(peerExit, 0, `the peer: exit code ${String(peerExit)}: ${peer.logTail()}`);

            // Step 2: a long outage. The worker stops itself; its child processes go with it.
            const began = performance.now();

            await outage.begin();
            await harness.waitUntil(
              async () => (first.alive() ? undefined : true),
              { bound: H.Duration.milliseconds(LONG_OUTAGE_MS), what: "the worker to stop itself in the long outage" },
            );
            const exitCode = await first.waitForExit(1000);

            // guarantee: D01p
            assert.equal(exitCode, SELF_STOPPED_BY_LIVENESS_EXIT, `worker exit code ${String(exitCode)}: ${first.logTail()}`);
            await sleepMs(Math.max(0, LONG_OUTAGE_MS - (performance.now() - began)));
            await outage.end();
            // guarantee: C21
            assert.deepEqual(await first.leakedChildren(), [], "child processes of the stopped worker are still running");

            const second = workers.start(locator, { name: "w2" });

            await helpersH.liveWorkerId(app, second.pid);

            for (const key of FIRST_WAVE_KEYS) {
              await mix.waitBodyStarts(url, "sync", key, 2);
            }

            await ledger.openGate(url, SYNC_GATE);
            const end = await helpersH.waitForEnd(app, root, { bound: helpersI.RECOVERED_WORK_BOUND });

            assert.deepEqual(
              end,
              { kind: "COMPLETED", value: EXPECTED_REGION },
              `${JSON.stringify(end)}: ${await helpers.describeRun(app, root)}`,
            );
            await invariants.checkWorkflowEnd(app, root, "COMPLETED", end);

            const children = {
              g_child: {
                run: runs.gChild,
                outcome: { kind: "COMPLETED", value: { key: GRAPH_LEAF_KEY } },
              },
              d_child: {
                run: runs.dChild,
                outcome: { kind: "COMPLETED", value: EXPECTED_REGION },
              },
              d_leaf: {
                run: runs.dLeaf,
                outcome: { kind: "COMPLETED", value: { key: DURABLE_LEAF_KEY } },
              },
              g_in_d: {
                run: runs.gInD,
                outcome: { kind: "COMPLETED", value: { key: GRAPH_IN_DURABLE_KEY } },
              },
            };

            for (const child of Object.values(children)) {
              await invariants.checkWorkflowEnd(app, child.run, "COMPLETED", child.outcome);
            }

            const graphNode = await app.step(root, "g_child", prog.leafGraph);

            assert.equal(graphNode.kind, "FOUND", JSON.stringify(graphNode));

            if (graphNode.kind === "FOUND") {
              assert.deepEqual(graphNode.value.outcome, children.g_child.outcome, JSON.stringify(graphNode));
            }

            const durableNode = await app.step(root, "d_child", prog.regionDurable);

            assert.equal(durableNode.kind, "FOUND", JSON.stringify(durableNode));

            if (durableNode.kind === "FOUND") {
              assert.deepEqual(durableNode.value.outcome, children.d_child.outcome, JSON.stringify(durableNode));
            }

            await invariants.checkEffectsOnce(url, { sync: new Set(STEP_KEYS) });
            await helpersH.checkBodyStarts(url, [
              ...FIRST_WAVE_KEYS.map((key) => ({ body: "sync", key, count: 2 })),
              { body: "sync", key: REGION_B_KEY, count: 1 },
            ]);

            const regionTaskSteps = (await invariants.steps(app, runs.dChild))
              .filter((step) => step.kind === "TASK")
              .sort((left, right) => left.number - right.number);

            assert.equal(regionTaskSteps.length, 2, JSON.stringify(regionTaskSteps));
            const regionBStep = helpersH.must(regionTaskSteps[1], "missing region-b step");
            const regionB = prog.sync.ref(stepRunIdOf(regionBStep, "region-b step") as H.TaskRunId);

            for (const key of FIRST_WAVE_KEYS) {
              const run = helpersH.must(firstWave.get(key), `missing ${key}`);
              const facts = await invariants.attempts(app, run);

              assert.equal(
                invariants.checkLostThenRetried(facts, { worker: killed, subject: key }),
                1,
                `${key}: ${JSON.stringify(facts)}`,
              );

              const firstAttempt = helpersH.must(facts[0], `${key}: no first attempt`);
              const retryAttempt = helpersH.must(facts[1], `${key}: no retry attempt`);
              const firstEnd = helpersI.attemptInterval(firstAttempt)[1];
              const retryBegan = helpersI.attemptInterval(retryAttempt)[0];

              assert.ok(
                retryBegan.toDate().getTime() >= firstEnd.toDate().getTime(),
                `${key}: the retry began before the loss ended: ${JSON.stringify(facts)}`,
              );
            }

            assert.equal((await invariants.attempts(app, regionB)).length, 1);
            await invariants.checkTokensGrow(url, "sync");
            await helpersH.checkAttemptsMatchLedger(app, url, [
              ...FIRST_WAVE_KEYS.map((key) => ({
                body: "sync",
                key,
                run: helpersH.must(firstWave.get(key), `missing ${key}`),
              })),
              { body: "sync", key: REGION_B_KEY, run: regionB },
            ]);

            for (const name of ["g_child", "d_child", "d_leaf", "g_in_d"] as const) {
              const child = children[name];

              await invariants.checkLostWakeUps(app, child.run, killed, { requireLoss: false });
            }

            await invariants.checkLostWakeUps(app, root, killed, { requireLoss: false });
            await invariants.checkNoStuckRun(app);
            await helpers.checkFreshAppReads(prog.definitions, url, [
              [root, end],
              ...Object.values(children).map((child) => [child.run, child.outcome] as const),
            ]);
          });
        });
      });
    }, 240_000);
  }
});
