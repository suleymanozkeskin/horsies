// Scenario FLT-05: a rolling restart (a remote drain, then a SIGTERM drain) under a durable run.

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import * as H from "../../../perennial/src/index.ts";

import * as helpers from "./helpers.ts";
import * as helpersG from "./helpers_g.ts";
import * as helpersH from "./helpers_h.ts";
import * as helpersI from "./helpers_i.ts";
import * as harness from "./harness.ts";
import * as invariants from "./invariants.ts";
import * as ledger from "./ledger.ts";
import * as mix from "./mix.ts";
import { BEAT_INTERVAL, MODES, SHUTDOWN_WAIT_LIMIT } from "./programs/common.ts";
import {
  DRAIN_KEY,
  HELD_KEYS,
  LONG_KEY,
  QUICK_KEYS,
  STEP_ORDER,
  holdGate,
  program,
  type BatchDone,
  type Program,
  type StepDone,
  type StepIn,
} from "./programs/rolling_restart.ts";

const BATCH = "batch-1";
const CLEAN_EXIT = 0;

/** Longer than one claim poll of a worker (5 s): a worker that still claims takes a waiting run within it. */
const NEW_WORK_WAIT_MS = 6_000;

/** The bound that a worker waits for killed child processes to exit: `CHILD_KILL_WAIT_MICROS` of
 * core/model/src/core/defaults.rs. */
const CHILD_KILL_WAIT_MS = 5_000;

const NOT_LOST_WAKE_UP_ENDS: ReadonlySet<H.WakeUpEndCode> = new Set([
  "SUSPENDED",
  "RE_ARMED",
  "YIELDED",
  "WORKFLOW_RUN_ENDED",
  "WORKER_SHUTDOWN_DRAIN_BOUND",
]);

const EXPECTED_DONE: BatchDone = { batchId: BATCH, keys: [...STEP_ORDER] };

/** How many different beats of a worker prove that it has read a drain request that is already committed. The first beat
 * may be older than the request. The worker reads the request from the answer of the second beat, and it sends the third
 * beat only when it has handled that answer. So the third beat proves that its claim gate is closed. */
const BEATS_THAT_PROVE_A_READ_DRAIN = 3;

/** Wait until the worker `pid` has read a drain request that is already committed. `DRAIN_REQUESTED` in `ops.health()`
 * proves only the commit: until its next beat the worker may still claim. */
async function waitDrainRead(app: H.Perennial, pid: number): Promise<void> {
  const beats = new Set<number>();

  await harness.waitUntil(
    async () => {
      const health = await app.ops.health();

      if (health.kind !== "FOUND") {
        return undefined;
      }

      for (const facts of harness.liveWorkerFacts(health.value)) {
        if (facts.pid === pid) {
          beats.add(facts.lastBeatAt.toDate().getTime());
        }
      }

      return beats.size >= BEATS_THAT_PROVE_A_READ_DRAIN ? true : undefined;
    },
    { bound: harness.STEP_BOUND, what: `the beats of worker ${String(pid)} that read its drain request` },
  );
}

function isHeldKey(key: string): boolean {
  return key === DRAIN_KEY || key === LONG_KEY;
}

function stepRunIdOf(step: H.StepFacts, subject: string): H.TaskRunId {
  if (!("run" in step)) {
    // guarantee: L12
    assert.fail(`${subject}: step has no run`);
  }

  // guarantee: D54p
  assert.equal(step.run.kind, "RUN", `${subject}: step has no run: ${JSON.stringify(step)}`);

  if (step.run.kind !== "RUN") {
    throw new Error(`${subject}: step has no run: ${JSON.stringify(step)}`);
  }

  const runId = step.run.runId;

  // guarantee: D55p
  assert.equal(runId.kind, "TASK_RUN_ID", `${subject}: run id is not a TaskRunId: ${JSON.stringify(step)}`);

  if (runId.kind !== "TASK_RUN_ID") {
    throw new Error(`${subject}: run id is not a TaskRunId: ${JSON.stringify(step)}`);
  }

  return runId;
}

async function stepRefs(
  app: H.Perennial,
  prog: Program,
  run: H.DurableRunRef<{ readonly batchId: string }, BatchDone, never>,
): Promise<Map<string, H.TaskRunRef<StepIn, StepDone, never>>> {
  const tasks = (await invariants.steps(app, run))
    .filter((step) => step.kind === "TASK")
    .sort((left, right) => left.number - right.number);

  // guarantee: R10
  assert.equal(tasks.length, STEP_ORDER.length, `${String(tasks.length)} task steps: ${JSON.stringify(tasks)}`);
  const refs = new Map<string, H.TaskRunRef<StepIn, StepDone, never>>();

  for (const [index, key] of STEP_ORDER.entries()) {
    const step = helpersH.must(tasks[index], `missing step ${key}`);
    const definition = isHeldKey(key) ? prog.held : prog.quick;
    const id = stepRunIdOf(step, `step of ${key}`);

    refs.set(key, definition.ref(id));
  }

  return refs;
}

function workersOf(facts: readonly H.AttemptFacts[]): H.WorkerId[] {
  return facts.map((attempt) => attempt.worker);
}

function workersEqual(actual: readonly H.WorkerId[], expected: readonly H.WorkerId[]): boolean {
  return actual.length === expected.length
    && expected.every((worker, index) => {
      const found = actual[index];

      return found !== undefined && invariants.isSameId(found, worker);
    });
}

describe("FLT-05 rolling restart", () => {
  for (const mode of MODES) {
    test(`flt_05_a_remote_drain_and_a_sigterm_drain_lose_no_step_and_no_effect [${mode}]`, async () => {
      await harness.withScenario(`flt05_${mode}`, async ({ url, workers }) => {
        const prog = program(mode);
        const locator = `rolling_restart:${mode}`;
        const workerA = workers.start(locator, { name: "wA" });

        await harness.openApp(prog.definitions, url, async (app) => {
          const idA = await helpersH.liveWorkerId(app, workerA.pid);
          const run = await helpersH.startWorkflow(app, prog.onboardingBatch, { batchId: BATCH });

          await mix.waitBodyStarts(url, "held", DRAIN_KEY, 1);

          // Step 1: the remote drain of A. Its running step is let finish; it claims nothing new; B takes the rest.
          const drained = await app.ops.drainWorker(idA, { reason: "flt05: rolling restart" });

          // guarantee: P4
          assert.equal(drained.kind, "APPLIED", JSON.stringify(drained));

          if (drained.kind !== "APPLIED") {
            throw new Error(JSON.stringify(drained));
          }

          const workerB = workers.start(locator, { name: "wB" });
          const idB = await helpersH.liveWorkerId(app, workerB.pid);

          await helpersI.waitWorkerState(app, workerA.pid, "DRAIN_REQUESTED", { what: "A in DRAIN_REQUESTED" });
          await waitDrainRead(app, workerA.pid);
          assert.ok(
            !(await ledger.effects(url)).some((effect) => effect.effect === "held"),
            "the step of A ended before its gate opened",
          );
          await ledger.openGate(url, holdGate(DRAIN_KEY));

          const aExit = await harness.waitUntil(
            async () => (workerA.alive() ? undefined : await workerA.waitForExit(1000)),
            { bound: harness.WORKER_STOP_BOUND, what: "worker A to stop after its drain" },
          );

          assert.equal(aExit, CLEAN_EXIT, `worker A exit code ${String(aExit)}: ${workerA.logTail()}`);
          await helpersI.waitWorkerState(app, workerA.pid, "STOPPED", { what: "A in STOPPED" });

          // Step 2: B runs the steps after the drain and holds the long step; A2 starts; B gets SIGTERM with the step
          // still at its gate, longer than its shutdown_wait_limit: the attempt is lost at the shutdown and runs on A2.
          await mix.waitBodyStarts(url, "held", LONG_KEY, 1);
          const workerA2 = workers.start(locator, { name: "wA2" });
          const idA2 = await helpersH.liveWorkerId(app, workerA2.pid);
          const bExit = await workerB.terminate();

          assert.equal(bExit, CLEAN_EXIT, `worker B exit code ${String(bExit)}: ${workerB.logTail()}`);
          await mix.waitBodyStarts(url, "held", LONG_KEY, 2);
          await ledger.openGate(url, holdGate(LONG_KEY));
          const end = await helpersH.waitForEnd(app, run, { bound: helpersI.RECOVERED_WORK_BOUND });

          assert.deepEqual(
            end,
            { kind: "COMPLETED", value: EXPECTED_DONE },
            `${JSON.stringify(end)}: ${await helpers.describeRun(app, run)}`,
          );
          await invariants.checkWorkflowEnd(app, run, "COMPLETED", end);
          await invariants.checkEffectsOnce(url, {
            quick: new Set(QUICK_KEYS),
            held: new Set(HELD_KEYS),
          });
          await helpersH.checkBodyStarts(url, [
            ...QUICK_KEYS.map((key) => ({ body: "quick", key, count: 1 })),
            { body: "held", key: DRAIN_KEY, count: 1 },
            { body: "held", key: LONG_KEY, count: 2 },
          ]);

          const refs = await stepRefs(app, prog, run);
          const attempts = new Map<string, readonly H.AttemptFacts[]>();

          for (const [key, ref] of refs) {
            attempts.set(key, await invariants.attempts(app, ref));
          }

          const attemptOf = (key: string): readonly H.AttemptFacts[] =>
            helpersH.must(attempts.get(key), `missing attempts of ${key}`);

          assert.ok(workersEqual(workersOf(attemptOf("k1")), [idA]), JSON.stringify(workersOf(attemptOf("k1"))));
          assert.ok(workersEqual(workersOf(attemptOf("k2")), [idA]), JSON.stringify(workersOf(attemptOf("k2"))));
          assert.ok(
            workersEqual(workersOf(attemptOf(DRAIN_KEY)), [idA]),
            `the step that A held at the drain did not finish on A: ${JSON.stringify(workersOf(attemptOf(DRAIN_KEY)))}`,
          );

          for (const key of ["k4", "k5"] as const) {
            assert.ok(
              workersEqual(workersOf(attemptOf(key)), [idB]),
              `${key} ran on ${JSON.stringify(workersOf(attemptOf(key)))}, not on B: A claimed work after its drain`,
            );
          }

          assert.ok(
            workersEqual(workersOf(attemptOf(LONG_KEY)), [idB, idA2]),
            JSON.stringify(workersOf(attemptOf(LONG_KEY))),
          );

          for (const key of ["k7", "k8"] as const) {
            assert.ok(workersEqual(workersOf(attemptOf(key)), [idA2]), `${key}: ${JSON.stringify(workersOf(attemptOf(key)))}`);
          }

          const longAttempts = attemptOf(LONG_KEY);
          const firstLong = helpersH.must(longAttempts[0], "missing first long attempt");
          const secondLong = helpersH.must(longAttempts[1], "missing second long attempt");

          assert.equal(firstLong.kind, "ENDED", JSON.stringify(firstLong));
          assert.equal(secondLong.kind, "ENDED", JSON.stringify(secondLong));

          if (firstLong.kind !== "ENDED" || secondLong.kind !== "ENDED") {
            throw new Error(JSON.stringify(longAttempts));
          }

          assert.equal(firstLong.end.kind, "ATTEMPT_ENDED_BY_ENGINE", JSON.stringify(firstLong));

          if (firstLong.end.kind !== "ATTEMPT_ENDED_BY_ENGINE") {
            throw new Error(JSON.stringify(firstLong));
          }

          assert.equal(firstLong.end.code, "ATTEMPT_LOST_AT_WORKER_SHUTDOWN", JSON.stringify(firstLong));
          assert.equal(secondLong.end.kind, "ATTEMPT_COMPLETED", JSON.stringify(secondLong));
          const retryBegan = helpersI.attemptInterval(secondLong)[0];

          assert.ok(
            retryBegan.toDate().getTime() >= firstLong.end.endedAt.toDate().getTime(),
            "the retry began before the shutdown loss ended",
          );

          for (const key of [...QUICK_KEYS, DRAIN_KEY]) {
            const facts = attemptOf(key);

            assert.equal(facts.length, 1, `${key}: ${JSON.stringify(facts)}`);
            const only = helpersH.must(facts[0], `${key}: no attempt`);

            assert.equal(only.kind, "ENDED", `${key}: ${JSON.stringify(facts)}`);
            assert.equal(only.kind === "ENDED" ? only.end.kind : undefined, "ATTEMPT_COMPLETED", `${key}: ${JSON.stringify(facts)}`);
          }

          await invariants.checkTokensGrow(url, "held");
          await helpersH.checkAttemptsMatchLedger(app, url, [
            ...QUICK_KEYS.map((key) => ({
              body: "quick",
              key,
              run: helpersH.must(refs.get(key), `missing ref ${key}`),
            })),
            ...HELD_KEYS.map((key) => ({
              body: "held",
              key,
              run: helpersH.must(refs.get(key), `missing ref ${key}`),
            })),
          ]);

          // The wake-ups: none was lost; each ended by a suspend or the end of the run, or by the drain bound.
          const events = await invariants.history(app, run);

          assert.deepEqual(mix.lostWakeUpCodes(events), [], `a wake-up was lost: ${JSON.stringify(mix.lostWakeUpCodes(events))}`);

          const wakeUps = invariants.eventsOf(events, "WAKE_UP_ENDED_EVENT");
          const ends = wakeUps.map((event) => event.endedHow);

          assert.ok(ends.every((code) => NOT_LOST_WAKE_UP_ENDS.has(code)), `wake-up ends ${JSON.stringify(ends)}`);

          const onA = wakeUps.filter((event) => invariants.isSameId(event.worker, idA));

          assert.ok(onA.length > 0, "no wake-up ran on A");
          assert.ok(
            onA.every((event) => event.beganAt.toDate().getTime() <= drained.appliedAt.toDate().getTime()),
            `A began a wake-up after its drain request at ${drained.appliedAt.toDate().toISOString()}: ${JSON.stringify(onA)}`,
          );

          const lastOnA = helpersH.must(onA[onA.length - 1], "missing last wake-up on A");

          assert.ok(
            lastOnA.endedHow === "SUSPENDED" || lastOnA.endedHow === "WORKER_SHUTDOWN_DRAIN_BOUND",
            JSON.stringify(onA),
          );

          const wakeWorkers: H.WorkerId[] = [];

          for (const event of wakeUps) {
            if (!wakeWorkers.some((worker) => invariants.isSameId(worker, event.worker))) {
              wakeWorkers.push(event.worker);
            }
          }

          assert.ok(
            helpersH.sameIdSet(wakeWorkers, [idA, idB, idA2]),
            `wake-ups ran on ${JSON.stringify(wakeUps.map((event) => event.worker.toText()))}`,
          );
          await invariants.checkNoStuckRun(app);
          await helpers.checkFreshAppReads(prog.definitions, url, [[run, end]]);
        });
      });
    }, 240_000);
  }
});

/**
 * A worker learns of a remote drain from its next beat; `ops.health` shows DRAIN_REQUESTED before that. A beat after the
 * request carries it, and the beat after that one shows that the worker ran with it.
 */
async function waitUntilWorkerReadDrain(app: H.Perennial, worker: H.WorkerId, requestedAt: H.Instant): Promise<void> {
  let seen = requestedAt;

  for (let beatNumber = 0; beatNumber < 2; beatNumber += 1) {
    const after = seen;

    seen = await harness.waitUntil(
      async () => {
        const beat = (await helpersI.workerFacts(app, worker)).lastBeatAt;

        return beat.toDate().getTime() > after.toDate().getTime() ? beat : undefined;
      },
      { bound: harness.STEP_BOUND, what: `a beat of the worker after ${after.toDate().toISOString()}` },
    );
  }
}

for (const stop of ["sigterm", "remote_drain"] as const) {
  test(`flt_05_a_stopping_worker_claims_nothing_and_ends_within_its_shutdown_wait_limit [${stop}]`, async () => {
    await harness.withScenario(`flt05_stop_${stop}`, async ({ url, workers }) => {
      const prog = program("shared_async");
      const locator = "rolling_restart:shared_async";
      const worker = workers.start(locator, { name: "w1" });

      await harness.openApp(prog.definitions, url, async (app) => {
        const workerId = await helpersH.liveWorkerId(app, worker.pid);
        const held = await harness.whenRangeOpen(() => app.send(prog.held, { batchId: BATCH, key: "stop-held" }));

        assert.equal(held.kind, "SENT", JSON.stringify(held));

        if (held.kind !== "SENT") {
          throw new Error(JSON.stringify(held));
        }

        // The gate stays closed: only the limit ends the body.
        await mix.waitBodyStarts(url, "held", "stop-held", 1);
        let stoppedAt: H.Instant;

        switch (stop) {
          case "sigterm":
            stoppedAt = await helpersG.databaseTime(app);
            worker.child.kill("SIGTERM");
            break;
          case "remote_drain": {
            const drained = await app.ops.drainWorker(workerId, { reason: "flt05: drain with a body at its gate" });

            assert.equal(drained.kind, "APPLIED", JSON.stringify(drained));

            if (drained.kind !== "APPLIED") {
              throw new Error(JSON.stringify(drained));
            }

            stoppedAt = drained.appliedAt;
            await helpersI.waitWorkerState(app, worker.pid, "DRAIN_REQUESTED", { what: "draining" });
            await waitUntilWorkerReadDrain(app, workerId, drained.appliedAt);
            break;
          }

          default:
            stop satisfies never;
            throw new Error(String(stop));
        }

        // The only worker is stopping and still alive, so a run that is sent now has no other worker.
        const quick = await app.send(prog.quick, { batchId: BATCH, key: "stop-quick" });

        assert.equal(quick.kind, "SENT", JSON.stringify(quick));

        if (quick.kind !== "SENT") {
          throw new Error(JSON.stringify(quick));
        }

        await harness.sleepMs(NEW_WORK_WAIT_MS);
        assert.ok(worker.alive(), `the worker stopped before its limit: ${worker.logTail()}`);
        const state = await app.state(quick.run);
        const quickAttempts = await invariants.attempts(app, quick.run);

        // guarantee: L12
        assert.ok(
          state.kind === "FOUND" && state.value.state.kind === "OPEN" && state.value.state.code === "WAITING"
            && quickAttempts.length === 0,
          `new run during the stop: ${JSON.stringify([state, quickAttempts])}`,
        );
        const exitCode = await worker.waitForExit();

        assert.equal(exitCode, CLEAN_EXIT, `worker exit code ${String(exitCode)}: ${worker.logTail()}`);
        const first = helpersH.must((await invariants.attempts(app, held.run))[0], "no attempt of the held run");

        assert.ok(
          first.kind === "ENDED" && first.end.kind === "ATTEMPT_ENDED_BY_ENGINE"
            && first.end.code === "ATTEMPT_LOST_AT_WORKER_SHUTDOWN",
          JSON.stringify(first),
        );

        if (first.kind !== "ENDED") {
          throw new Error(JSON.stringify(first));
        }

        assert.ok(first.end.kind === "ATTEMPT_ENDED_BY_ENGINE", JSON.stringify(first));
        const drainTook = first.end.endedAt.toDate().getTime() - stoppedAt.toDate().getTime();
        const limit = harness.durationMs(SHUTDOWN_WAIT_LIMIT);

        // The killed child may take CHILD_KILL_WAIT to exit, and the end is written within one beat.
        // guarantee: L12
        assert.ok(
          limit <= drainTook && drainTook <= limit + CHILD_KILL_WAIT_MS + harness.durationMs(BEAT_INTERVAL),
          `drain within the wait limit: the drain took ${String(drainTook)} ms`,
        );
        workers.start(locator, { name: "w2" });
        await ledger.openGate(url, holdGate("stop-held"));

        for (const [run, key] of [[quick.run, "stop-quick"], [held.run, "stop-held"]] as const) {
          const end = await app.wait(run, { maxWait: helpersI.RECOVERED_WORK_BOUND });

          assert.deepEqual(end, { kind: "COMPLETED", value: { key } }, JSON.stringify(end));
        }

        await invariants.checkNoStuckRun(app);
      });
    });
  }, 240_000);
}
