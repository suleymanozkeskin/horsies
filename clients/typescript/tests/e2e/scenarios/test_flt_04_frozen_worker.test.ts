// Scenario FLT-04: a SIGSTOPped worker with durable steps in flight is declared dead, its steps retry on another
// worker, and it writes nothing when it continues.
//
// The second test reads the state of the frozen worker from `ops.health` after its declaration: the declared-dead
// worker stays readable (it was absent once, because the reaper reaped it in the pass that declared it dead).

import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { performance } from "node:perf_hooks";
import { describe, test } from "bun:test";

import * as H from "../../../horsies/src/index.ts";

import * as helpers from "./helpers.ts";
import * as helpersH from "./helpers_h.ts";
import * as harness from "./harness.ts";
import * as invariants from "./invariants.ts";
import * as ledger from "./ledger.ts";
import * as mix from "./mix.ts";
import { DEATH_SPAN_MS, type Mode } from "./programs/common.ts";
import {
  BATCH_ID,
  IMPORT_GATE,
  ITEMS,
  itemKey,
  program,
  type BatchIn,
  type ImportIn,
  type Imported,
} from "./programs/batch_import.ts";

const REAPER_PASS_INTERVAL_MS = harness.REAPER_PASS_INTERVAL_MS;

/** The default `check_interval` of a worker's recovery pass (`core/src/core/config/recovery.rs`, 30 s). */
const DEATH_SPAN_MS_PROFILE = DEATH_SPAN_MS;

/** `WorkerLivenessTiming::death_span` of `core/src/worker/liveness.rs`: 3 + 1 + 5 + 1 = 10 s. */
const RECOVERY_BOUND_MS =
  DEATH_SPAN_MS_PROFILE + 3 * REAPER_PASS_INTERVAL_MS + harness.durationMs(harness.STEP_BOUND);

const RECOVERY_BOUND = H.Duration.milliseconds(RECOVERY_BOUND_MS);

/** From SIGSTOP to the recovered attempts: the 10 s death span, three recovery passes, and the boot of W2. */
const MODE_PARAMS: readonly Mode[] = ["shared_async", "isolated"];
const KEYS: readonly string[] = ITEMS.map((item) => itemKey(item));
const SELF_STOPPED_BY_LIVENESS_EXIT = 5;
const STOPPED_EXIT = 0;

function workerTreePids(worker: harness.WorkerProcess): Set<number> {
  return new Set([worker.pid, ...worker.descendants()]);
}

function processStopped(pid: number): boolean {
  /** True while the OS process `pid` is in the stopped state (`ps` stat `T`). */
  const listing = spawnSync("ps", ["-o", "stat=", "-p", String(pid)], { encoding: "utf8" });

  return listing.status === 0 && listing.stdout.trim().startsWith("T");
}

async function readWorkerState(app: H.Horsies, workerId: H.WorkerId): Promise<H.WorkerStateCode | undefined> {
  const health = await app.ops.health();

  if (health.kind !== "FOUND") {
    return undefined;
  }

  for (const facts of harness.liveWorkerFacts(health.value)) {
    if (invariants.isSameId(facts.id, workerId)) {
      return facts.state;
    }
  }

  return undefined;
}

async function waitWorkerStateById(
  app: H.Horsies,
  workerId: H.WorkerId,
  target: H.WorkerStateCode,
  options: { readonly bound: H.Duration; readonly what: string },
): Promise<H.WorkerStateCode> {
  return await harness.waitUntil(
    async () => {
      const state = await readWorkerState(app, workerId);

      return state === target ? state : undefined;
    },
    { bound: options.bound, what: options.what },
  );
}

async function waitStarts(
  url: string,
  options: { readonly prior: number; readonly pids: ReadonlySet<number>; readonly what: string },
): Promise<ledger.BodyStart[]> {
  return await harness.waitUntil(
    async () => {
      const starts = await ledger.bodyStarts(url, "import");
      const fresh = starts.slice(options.prior);

      if (fresh.length >= KEYS.length && fresh.every((start) => options.pids.has(start.pid))) {
        return starts;
      }

      return undefined;
    },
    { bound: harness.STEP_BOUND, what: options.what },
  );
}

function sameCounts(left: readonly string[], right: readonly string[]): boolean {
  return JSON.stringify([...left].sort()) === JSON.stringify([...right].sort());
}

async function checkStepAttempts(
  app: H.Horsies,
  stepRuns: ReadonlyMap<string, H.TaskRunRef<ImportIn, Imported, never>>,
  options: { readonly w1: H.WorkerId; readonly w2: H.WorkerId },
): Promise<void> {
  for (const [key, run] of stepRuns) {
    const facts = await invariants.attempts(app, run);

    // guarantee: L3
    assert.equal(facts.length, 2, `${key}: ${JSON.stringify(facts)}`);
    const first = facts[0];
    const second = facts[1];

    // guarantee: L16
    assert.ok(first !== undefined && second !== undefined, `${key}: missing attempt`);

    if (first === undefined || second === undefined) {
      continue;
    }

    // guarantee: RR5
    assert.equal(first.kind, "ENDED", `${key}: ${JSON.stringify(first)}`);
    // guarantee: C20
    assert.equal(second.kind, "ENDED", `${key}: ${JSON.stringify(second)}`);

    if (first.kind !== "ENDED" || second.kind !== "ENDED") {
      continue;
    }

    // guarantee: E1
    assert.ok(invariants.isSameId(first.worker, options.w1), `${key}: ${JSON.stringify(first)}`);
    // guarantee: L1
    assert.equal(first.end.kind, "ATTEMPT_ENDED_BY_HORSIES", `${key}: ${JSON.stringify(first.end)}`);

    if (first.end.kind === "ATTEMPT_ENDED_BY_HORSIES") {
      // guarantee: L6
      assert.equal(first.end.code, "ATTEMPT_LOST_WITH_WORKER", `${key}: ${JSON.stringify(first.end)}`);
      // guarantee: L9
      assert.equal(first.end.endedBy, "RECOVERY", `${key}: ${JSON.stringify(first.end)}`);
    }

    assert.ok(invariants.isSameId(second.worker, options.w2), `${key}: ${JSON.stringify(second)}`);
    assert.equal(second.end.kind, "ATTEMPT_COMPLETED", `${key}: ${JSON.stringify(second.end)}`);
  }
}

function plainAttempts(facts: readonly H.AttemptFacts[]): unknown {
  /** The value of the attempt facts as plain data, for equality across two reads: IDs compare by their text and no
   * method function takes part. */
  return JSON.parse(JSON.stringify(facts, (_key, value: unknown) => {
    if (value !== null && typeof value === "object" && typeof (value as { readonly toText?: unknown }).toText === "function") {
      return (value as { toText(): string }).toText();
    }

    return value;
  })) as unknown;
}

async function taskSnapshot(
  app: H.Horsies,
  stepRuns: ReadonlyMap<string, H.TaskRunRef<ImportIn, Imported, never>>,
): Promise<Record<string, unknown>> {
  const snapshot: Record<string, unknown> = {};

  for (const [key, run] of stepRuns) {
    snapshot[key] = plainAttempts(await invariants.attempts(app, run));
  }

  return snapshot;
}

async function runFrozenWorker(scenario: harness.Scenario, mode: Mode): Promise<void> {
  const prog = program(mode);
  const locator = `batch_import:${mode}`;
  const w1 = scenario.workers.start(locator, { name: "w1" });

  await harness.openApp(prog.definitions, scenario.url, async (app) => {
    const w1Id = await helpersH.liveWorkerId(app, w1.pid);
    const batch: BatchIn = { batchId: BATCH_ID, items: ITEMS };
    const started = await harness.whenRangeOpen(() => app.start(prog.batchImport, batch));

    assert.equal(started.kind, "STARTED", JSON.stringify(started));

    if (started.kind !== "STARTED") {
      throw new Error(JSON.stringify(started));
    }

    const root = started.run;
    const w1Pids = workerTreePids(w1);

    const startsW1 = await waitStarts(scenario.url, {
      prior: 0,
      pids: w1Pids,
      what: "six import bodies of W1 at the gate",
    });

    assert.equal(startsW1.length, KEYS.length, JSON.stringify(startsW1));

    const w2 = scenario.workers.start(locator, { name: "w2" });
    const w2Id = await helpersH.liveWorkerId(app, w2.pid);
    const w2Pids = workerTreePids(w2);

    const stoppedAt = performance.now();

    w1.stopSignal("SIGSTOP");

    const startsBoth = await waitStarts(scenario.url, {
      prior: KEYS.length,
      pids: w2Pids,
      what: "six retried import bodies of W2 at the gate",
    });

    assert.ok(
      performance.now() - stoppedAt >= DEATH_SPAN_MS_PROFILE,
      `W1 was declared dead before its death span (${String(performance.now() - stoppedAt)} ms)`,
    );
    assert.ok(processStopped(w1.pid), "W1 was not frozen at the recovery");
    assert.ok(
      sameCounts(startsBoth.slice(0, KEYS.length).map((start) => start.key), KEYS),
      JSON.stringify(startsBoth),
    );
    assert.ok(
      sameCounts(startsBoth.slice(KEYS.length).map((start) => start.key), KEYS),
      JSON.stringify(startsBoth),
    );

    await ledger.openGate(scenario.url, IMPORT_GATE);
    const end = await helpersH.waitForEnd(app, root, { bound: RECOVERY_BOUND });

    assert.deepEqual(end, { kind: "COMPLETED", value: { count: KEYS.length } }, JSON.stringify(end));
    await invariants.checkWorkflowEnd(app, root, "COMPLETED", end);
    await helpers.checkFreshAppReads(prog.definitions, scenario.url, [[root, end]]);

    const stepRuns = new Map<string, H.TaskRunRef<ImportIn, Imported, never>>();

    for (const [index, key] of KEYS.entries()) {
      const run = await mix.taskStepRun(app, root, index + 1, prog.importItem);

      stepRuns.set(key, run as H.TaskRunRef<ImportIn, Imported, never>);
    }

    await checkStepAttempts(app, stepRuns, { w1: w1Id, w2: w2Id });
    await invariants.checkEffectsOnce(scenario.url, { import: new Set(KEYS) });
    await invariants.checkBodyStarts(
      scenario.url,
      KEYS.map((key) => ({ body: "import", key, count: 2 })),
    );
    await invariants.checkTokensGrow(scenario.url, "import");
    await helpers.checkAttemptsMatchLedger(
      app,
      scenario.url,
      KEYS.map((key) => ({
        body: "import",
        key,
        run: helpersH.must(stepRuns.get(key), `missing run for ${key}`),
      })),
    );
    // Make the late write of each frozen attempt with the exact attempt facts it recorded: the retry holds the fence
    // of the operation key, so the effect ledger refuses the stale write and keeps it as a refusal (C20, E1).
    for (const start of startsW1) {
      await ledger.applyEffectAt(scenario.url, "import", start.key, {
        operationKey: start.operationKey,
        attempt: start.attempt,
        fencingToken: start.fencingToken,
      });
    }
    await invariants.checkRefusals(scenario.url, KEYS.map((key) => ["import", key, 1] as const));
    const attemptFacts = await Promise.all([...stepRuns.values()].map((run) => invariants.attempts(app, run)));

    await invariants.checkLostWakeUps(app, root, w1Id, { attempts: attemptFacts });
    await invariants.checkNoStuckRun(app);

    const attemptsBefore = await taskSnapshot(app, stepRuns);
    const effectsBefore = await ledger.effects(scenario.url);
    const startsBefore = await ledger.bodyStarts(scenario.url, "import");

    w1.stopSignal("SIGCONT");
    const exitCode = await w1.waitForExit(harness.durationMs(harness.WORKER_STOP_BOUND));

    assert.equal(exitCode, SELF_STOPPED_BY_LIVENESS_EXIT, `${String(exitCode)}: ${w1.logTail()}`);
    assert.deepEqual(await w1.leakedChildren(), []);
    const state = await readWorkerState(app, w1Id);

    assert.ok(state === undefined || state === "DECLARED_DEAD", String(state));
    assert.deepEqual(await taskSnapshot(app, stepRuns), attemptsBefore, "W1 changed an attempt after it resumed");
    assert.deepEqual(await ledger.effects(scenario.url), effectsBefore, "W1 applied an effect after it resumed");
    assert.deepEqual(await ledger.bodyStarts(scenario.url, "import"), startsBefore, "W1 started a body after it resumed");
    await invariants.checkRefusals(scenario.url, KEYS.map((key) => ["import", key, 1] as const));
    await invariants.checkEffectsOnce(scenario.url, { import: new Set(KEYS) });
    await invariants.checkNoStuckRun(app);

    const w2Exit = await w2.terminate();

    assert.equal(w2Exit, STOPPED_EXIT, `${String(w2Exit)}: ${w2.logTail()}`);
    assert.deepEqual(await w2.leakedChildren(), []);
    await waitWorkerStateById(app, w2Id, "STOPPED", {
      bound: harness.STEP_BOUND,
      what: "W2 STOPPED after a clean stop",
    });
  });
}

describe("FLT-04 frozen worker", () => {
  for (const mode of MODE_PARAMS) {
    test(`flt_04_frozen_worker_declared_dead_recovers_and_writes_nothing_on_resume [${mode}]`, async () => {
      await harness.withScenario(`flt04_${mode}`, async (scenario) => {
        await runFrozenWorker(scenario, mode);
      });
    }, 240_000);
  }

  test("flt_04_health_reads_the_frozen_worker_declared_dead", async () => {
    const prog = program("shared_async");
    const locator = "batch_import:shared_async";

    await harness.withScenario("flt04_health", async (scenario) => {
      const w1 = scenario.workers.start(locator, { name: "w1" });

      await harness.openApp(prog.definitions, scenario.url, async (app) => {
        const w1Id = await helpersH.liveWorkerId(app, w1.pid);

        scenario.workers.start(locator, { name: "w2" });
        w1.stopSignal("SIGSTOP");

        try {
          type Seen =
            | { readonly kind: "ABSENT" }
            | { readonly kind: "STATE"; readonly state: H.WorkerStateCode };

          const seen = await harness.waitUntil(
            async (): Promise<Seen | undefined> => {
              const health = await app.ops.health();

              if (health.kind !== "FOUND") {
                return undefined;
              }

              const found = harness.liveWorkerFacts(health.value).filter((facts) => invariants.isSameId(facts.id, w1Id));

              if (found.length === 0) {
                return { kind: "ABSENT" };
              }

              const state = found[0]?.state;

              return state !== undefined && state !== "LIVE" ? { kind: "STATE", state } : undefined;
            },
            { bound: RECOVERY_BOUND, what: "the health read of frozen W1 after its declaration" },
          );

          assert.ok(
            seen.kind === "STATE" && seen.state === "DECLARED_DEAD",
            `ops.health read ${JSON.stringify(seen)} of frozen W1 after its declaration, expected DECLARED_DEAD`,
          );
        } finally {
          if (w1.alive()) {
            w1.stopSignal("SIGCONT");
          }

          await w1.waitForExit(harness.durationMs(harness.WORKER_STOP_BOUND));
        }
      });
    });
  }, 240_000);
});
