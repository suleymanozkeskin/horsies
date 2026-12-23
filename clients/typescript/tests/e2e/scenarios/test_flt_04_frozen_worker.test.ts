// Scenario FLT-04: a SIGSTOPped worker with durable steps in flight is declared dead, its steps retry on another
// worker, and it writes nothing when it continues.
//
// The second test reads the state of the frozen worker from `ops.health` after its declaration: the declared-dead
// worker stays readable (it was absent once, because the reaper reaped it in the pass that declared it dead).

import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { Client } from "pg";
import { performance } from "node:perf_hooks";
import { describe, test } from "bun:test";

import * as H from "../../../horsies/src/index.ts";

import {
  attemptClaim,
  endAttempt,
  endInlineAttempt,
  endWakeUp,
  inlineAttempt,
  wakeUpClaim,
  type AttemptClaim,
  type WriteAnswer,
} from "./claim_writes.ts";
import { ExitWatch } from "./exit_watch.ts";
import * as helpers from "./helpers.ts";
import * as helpersH from "./helpers_h.ts";
import * as harness from "./harness.ts";
import * as invariants from "./invariants.ts";
import * as ledger from "./ledger.ts";
import * as mix from "./mix.ts";
import { DEATH_SPAN_MS, SETTLE_SPAN_MS, type Mode } from "./programs/common.ts";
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
import * as lp from "./programs/ledger_posting.ts";
import { microsText } from "./time.ts";

const REAPER_PASS_INTERVAL_MS = harness.REAPER_PASS_INTERVAL_MS;

/** The default `check_interval` of a worker's recovery pass (`core/src/core/config/recovery.rs`, 30 s). */
const DEATH_SPAN_MS_PROFILE = DEATH_SPAN_MS;

/** From the last beat of W1 to the first retry of its attempts at the earliest: the death span and the settle span. */
const RECOVERY_SPAN_MS = DEATH_SPAN_MS + SETTLE_SPAN_MS;

/** `WorkerLivenessTiming::death_span` of `core/src/worker/liveness.rs`: 3 + 1 + 5 + 1 = 10 s. */
const RECOVERY_BOUND_MS =
  RECOVERY_SPAN_MS + 3 * REAPER_PASS_INTERVAL_MS + harness.durationMs(harness.STEP_BOUND);

const RECOVERY_BOUND = H.Duration.milliseconds(RECOVERY_BOUND_MS);

/** From SIGSTOP to the recovered attempts: the 10 s death span, the 6 s settle span, three recovery passes, and the boot of W2. */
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

/** Waits until every body start after the first `prior` ones is in a process of `worker`, and there are enough of them.
 * The process tree is read at each look: a child process that starts later belongs to the worker too. */
async function waitStarts(
  url: string,
  options: { readonly prior: number; readonly worker: harness.WorkerProcess; readonly what: string },
): Promise<ledger.BodyStart[]> {
  return await harness.waitUntil(
    async () => {
      const starts = await ledger.bodyStarts(url, "import");
      const fresh = starts.slice(options.prior);
      const pids = workerTreePids(options.worker);

      if (fresh.length >= KEYS.length && fresh.every((start) => pids.has(start.pid))) {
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

function plainAttempts(facts: readonly unknown[]): unknown {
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

/** The task runs of the six import steps of `root`, by the key of their item, once each step made its run. */
async function importStepRuns(
  app: H.Horsies,
  prog: ReturnType<typeof program>,
  root: invariants.AnyWorkflowRunRef,
): Promise<Map<string, H.TaskRunRef<ImportIn, Imported, never>>> {
  const stepRuns = new Map<string, H.TaskRunRef<ImportIn, Imported, never>>();

  for (const [index, key] of KEYS.entries()) {
    const run = await mix.taskStepRun(app, root, index + 1, prog.importItem);

    stepRuns.set(key, run as H.TaskRunRef<ImportIn, Imported, never>);
  }

  return stepRuns;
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

    const startsW1 = await waitStarts(scenario.url, {
      prior: 0,
      worker: w1,
      what: "six import bodies of W1 at the gate",
    });

    assert.equal(startsW1.length, KEYS.length, JSON.stringify(startsW1));

    const w2 = scenario.workers.start(locator, { name: "w2" });
    const w2Id = await helpersH.liveWorkerId(app, w2.pid);

    const stepRuns = await importStepRuns(app, prog, root);
    const claimsOfW1: AttemptClaim[] = [];

    for (const run of stepRuns.values()) {
      claimsOfW1.push(await attemptClaim(scenario.url, run));
    }

    const stoppedAt = performance.now();

    w1.stopSignal("SIGSTOP");

    const startsBoth = await waitStarts(scenario.url, {
      prior: KEYS.length,
      worker: w2,
      what: "six retried import bodies of W2 at the gate",
    });

    assert.ok(
      performance.now() - stoppedAt >= RECOVERY_SPAN_MS,
      `an attempt of W1 was retried before the settle span (${String(performance.now() - stoppedAt)} ms)`,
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

    // The end write of each frozen attempt of W1, while W2 holds the claim of the retry at its gate: the row is there and
    // it is begun, so only the claim fence of horsies can refuse the write.
    const attemptsAtGate = await taskSnapshot(app, stepRuns);
    const historyAtGate = plainAttempts(await invariants.history(app, root));
    const answers: WriteAnswer[] = [];

    for (const claim of claimsOfW1) {
      answers.push(await endAttempt(scenario.url, claim));
    }

    // guarantee: C20
    // guarantee: E1
    // guarantee: RR5
    assert.deepEqual(
      answers,
      KEYS.map(() => "LOST_CLAIM"),
      `the end write of a frozen attempt was not refused: ${JSON.stringify(answers)}`,
    );
    // guarantee: C20
    // guarantee: E1
    // guarantee: RR5
    assert.deepEqual(await taskSnapshot(app, stepRuns), attemptsAtGate, "the refused end write changed an attempt");
    assert.deepEqual(
      plainAttempts(await invariants.history(app, root)),
      historyAtGate,
      "the refused end write changed the history of the run",
    );

    await ledger.openGate(scenario.url, IMPORT_GATE);
    const end = await helpersH.waitForEnd(app, root, { bound: RECOVERY_BOUND });

    assert.deepEqual(end, { kind: "COMPLETED", value: { count: KEYS.length } }, JSON.stringify(end));
    await invariants.checkWorkflowEnd(app, root, "COMPLETED", end);
    await helpers.checkFreshAppReads(prog.definitions, scenario.url, [[root, end]]);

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
    assert.match(w1.logTail(), /worker self-stopping via liveness watchdog/u);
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

const DB_STEP_BACKEND_QUERY = `SELECT a.pid FROM pg_stat_activity a
JOIN pg_locks l ON l.pid = a.pid JOIN pg_class c ON c.oid = l.relation
WHERE a.datname = current_database() AND a.pid <> pg_backend_pid()
  AND a.state = 'idle in transaction' AND l.locktype = 'relation' AND l.granted
  AND c.relname = 'e2e_ledger_rows' AND l.mode = 'RowExclusiveLock' ORDER BY a.pid LIMIT 1`;

async function waitDbStepBackend(url: string, what: string): Promise<number> {
  const client = new Client({ connectionString: url });

  await client.connect();

  try {
    return await harness.waitUntil(
      async () => {
        const picked = await client.query(DB_STEP_BACKEND_QUERY);
        const row = picked.rows[0] as { readonly pid?: number } | undefined;

        return row?.pid === undefined ? undefined : Number(row.pid);
      },
      { bound: harness.RECOVERY_BOUND, what },
    );
  } finally {
    await client.end();
  }
}

async function waitBackendGone(url: string, backendPid: number, what: string): Promise<void> {
  const client = new Client({ connectionString: url });

  await client.connect();

  try {
    await harness.waitUntil(
      async () => {
        const picked = await client.query("SELECT pid FROM pg_stat_activity WHERE pid = $1", [backendPid]);

        return picked.rows.length === 0 ? true : undefined;
      },
      { bound: H.Duration.milliseconds(DEATH_SPAN_MS), what },
    );
  } finally {
    await client.end();
  }
}

const FROZEN_ENTRY = "frozen-inline";

const FROZEN_POSTED = {
  entryId: FROZEN_ENTRY,
  fee: "COMPLETED Fee",
  fx: "COMPLETED FxQuote",
  limits: "FEE_SERVICE_BUSY",
  sign: "COMPLETED Signed",
  stamp: "COMPLETED Stamped",
  entry: "COMPLETED EntryPosted",
  reject: "ENTRY_REJECTED",
  flaky: "COMPLETED EntryFlaked",
  bad: "UNHANDLED_EXCEPTION",
};

describe("FLT-04 frozen inline and database steps", () => {
  test("flt_04_frozen_wake_up_inside_inline_step_is_replaced_and_late_writes_are_fenced", async () => {
    await harness.withScenario("flt04_inline", async ({ url, workers }) => {
      const prog = lp.program("shared_async");
      const locator = "ledger_posting:shared_async";

      await lp.installRows(url);
      await ledger.openGate(url, lp.GATE_SIGN);
      await ledger.openGate(url, lp.GATE_POST_ENTRY);
      const w1 = workers.start(locator, { name: "w1" });

      await harness.openApp(prog.definitions, url, async (app) => {
        const w1Id = await harness.liveWorkerId(app, w1.pid);
        const started = await harness.whenRangeOpen(() => app.start(prog.postLedger, { entryId: FROZEN_ENTRY }));

        assert.equal(started.kind, "STARTED", JSON.stringify(started));

        if (started.kind !== "STARTED") {
          return;
        }

        const run = started.run;

        const first = await harness.waitUntil(
          async () => {
            const starts = await ledger.bodyStarts(url, "stamp");

            return starts.length >= 1 ? starts : undefined;
          },
          { bound: harness.RECOVERY_BOUND, what: "the stamp body of W1 at its gate" },
        );

        // guarantee: D09p
        assert.ok(first[0] !== undefined && first[0].attempt === 1 && workerTreePids(w1).has(first[0].pid));
        const wakeUpOfW1 = await wakeUpClaim(url, run);
        const stampOfW1 = await inlineAttempt(url, wakeUpOfW1, first[0].attempt);

        const stoppedAt = performance.now();
        const w1Pids = workerTreePids(w1);

        w1.stopSignal("SIGSTOP");
        const w2 = workers.start(locator, { name: "w2" });

        const second = await harness.waitUntil(
          async () => {
            const starts = await ledger.bodyStarts(url, "stamp");
            const live = workerTreePids(w2);
            const mine = starts.filter((start) => live.has(start.pid));

            return starts.length >= 2 && mine[0] !== undefined ? mine[0] : undefined;
          },
          { bound: harness.RECOVERY_BOUND, what: "the retried stamp body of W2 at its gate" },
        );

        assert.ok(performance.now() - stoppedAt >= RECOVERY_SPAN_MS, "an attempt of W1 was retried before the settle span");
        assert.ok(processStopped(w1.pid), "W1 was not frozen at the recovery");
        // The late writes of the frozen wake-up, while W2 holds the wake-up claim inside the retried step: the end of its
        // inline attempt, then the end of the wake-up itself.
        const historyAtGate = plainAttempts(await invariants.history(app, run));
        const claimOfW2 = await wakeUpClaim(url, run);
        const attemptAnswer = await endInlineAttempt(url, stampOfW1);

        // guarantee: C20
        // guarantee: RR5
        assert.equal(attemptAnswer, "LOST_CLAIM", `the end of the lost inline attempt was not refused: ${attemptAnswer}`);
        const wakeUpAnswer = await endWakeUp(url, wakeUpOfW1);

        // guarantee: E1
        // guarantee: RR5
        assert.equal(wakeUpAnswer, "LOST_CLAIM", `the end of the lost wake-up was not refused: ${wakeUpAnswer}`);
        // guarantee: E1
        assert.deepEqual(await wakeUpClaim(url, run), claimOfW2, "the refused wake-up end changed the claim of W2");
        assert.deepEqual(
          plainAttempts(await invariants.history(app, run)),
          historyAtGate,
          "a refused late write changed the history of the run",
        );
        // guarantee: D10p
        assert.equal(second.operationKey, first[0]?.operationKey);
        const w2Id = await harness.liveWorkerId(app, w2.pid);

        await ledger.openGate(url, lp.GATE_STAMP);
        const end = await helpersH.waitForEnd(app, run, { bound: harness.RECOVERY_BOUND });

        assert.deepEqual(end, { kind: "COMPLETED", value: FROZEN_POSTED }, JSON.stringify(end));
        await invariants.checkWorkflowEnd(app, run, "COMPLETED", end);
        await helpers.checkFreshAppReads(prog.definitions, url, [[run, end]]);
        await invariants.checkEffectsOnce(url, {
          fee: new Set([FROZEN_ENTRY]), fx: new Set([FROZEN_ENTRY]), sign: new Set([FROZEN_ENTRY]),
          stamp: new Set([FROZEN_ENTRY]), notify: new Set([FROZEN_ENTRY]), reconcile: new Set([FROZEN_ENTRY]),
        });
        await invariants.checkBodyStarts(url, {
          [invariants.pairKey("compute_fee", FROZEN_ENTRY)]: 3,
          [invariants.pairKey("quote_fx", FROZEN_ENTRY)]: 2,
          [invariants.pairKey("check_limits", FROZEN_ENTRY)]: 2,
          [invariants.pairKey("sign", FROZEN_ENTRY)]: 1,
          [invariants.pairKey("stamp", FROZEN_ENTRY)]: 2,
          [invariants.pairKey("notify", FROZEN_ENTRY)]: 1,
          [invariants.pairKey("reconcile", FROZEN_ENTRY)]: 1,
          [invariants.pairKey(lp.POST_ENTRY_OPEN, FROZEN_ENTRY)]: 1,
        });
        const stableKey = await invariants.checkOperationKeyStable(url, "stamp", FROZEN_ENTRY);

        // guarantee: D10p
        assert.ok(stableKey.length > 0, "the stamp operation key is empty");
        const inlineNumbers = await helpers.stepNumbersOfKind(app, run, "INLINE_TASK");

        assert.equal(inlineNumbers.length, 5, JSON.stringify(inlineNumbers));
        const made = await invariants.stepRunId(app, run, inlineNumbers[4] ?? -1, prog.stamp);

        assert.notEqual(made, undefined, "the stamp step made no run");
        const stampRef = prog.stamp.ref(made as H.TaskRunId);
        const attempts = await invariants.attempts(app, stampRef);

        assert.equal(attempts.length, 2, JSON.stringify(attempts));
        const firstEnd = attempts[0];

        assert.ok(firstEnd !== undefined && firstEnd.kind === "ENDED", JSON.stringify(attempts));
        assert.equal(firstEnd.end.kind, "ATTEMPT_ENDED_BY_HORSIES", JSON.stringify(firstEnd));

        if (firstEnd.end.kind === "ATTEMPT_ENDED_BY_HORSIES") {
          assert.equal(firstEnd.end.code, "ATTEMPT_LOST_WITH_WORKER", JSON.stringify(firstEnd));
          assert.equal(firstEnd.end.endedBy, "RECOVERY", JSON.stringify(firstEnd));
        }

        assert.ok(invariants.isSameId(firstEnd.worker, w1Id), JSON.stringify(firstEnd));
        const secondAttempt = attempts[1];

        assert.ok(secondAttempt !== undefined && secondAttempt.kind === "ENDED", JSON.stringify(attempts));
        // guarantee: D59p
        assert.ok(secondAttempt.kind === "ENDED" && secondAttempt.end.kind === "ATTEMPT_COMPLETED", JSON.stringify(attempts));

        if (secondAttempt.kind === "ENDED") {
          // guarantee: D59p
          assert.ok(invariants.isSameId(secondAttempt.worker, w2Id), JSON.stringify(secondAttempt));
        }

        const wakeUpsBefore = invariants.checkWakeUpsSerial(await invariants.history(app, run));

        assert.ok(wakeUpsBefore.length > 0, "the run has no end wake-up");
        const lost = await invariants.checkLostWakeUps(app, run, w1Id);

        assert.equal(lost, 1, `the frozen run lost ${String(lost)} wake-ups on W1, expected 1`);
        await helpers.checkAttemptsMatchLedger(app, url, [{ body: "stamp", key: FROZEN_ENTRY, run: stampRef }]);
        await invariants.checkNoStuckRun(app);
        const effectsBefore = await ledger.effects(url);
        const startsBefore = await ledger.bodyStarts(url);
        const attemptsBefore = plainAttempts(await invariants.attempts(app, stampRef));
        const eventsBefore = plainAttempts(await invariants.history(app, run));

        w1.stopSignal("SIGCONT");
        const exitCode = await w1.waitForExit(harness.durationMs(harness.WORKER_STOP_BOUND));

        assert.equal(exitCode, SELF_STOPPED_BY_LIVENESS_EXIT, `${String(exitCode)}: ${w1.logTail()}`);
        assert.deepEqual(await w1.leakedChildren(), []);
        const state = await readWorkerState(app, w1Id);

        assert.ok(state === undefined || state === "DECLARED_DEAD", String(state));
        assert.deepEqual(await ledger.effects(url), effectsBefore, "W1 applied an effect after it resumed");
        assert.deepEqual(await ledger.bodyStarts(url), startsBefore, "W1 started a body after it resumed");
        // guarantee: C20
        assert.deepEqual(plainAttempts(await invariants.attempts(app, stampRef)), attemptsBefore, "W1 changed the stamp attempts after it resumed");
        // guarantee: E1
        assert.deepEqual(plainAttempts(await invariants.history(app, run)), eventsBefore, "W1 committed a late event after it resumed");
        assert.deepEqual(await ledger.repeats(url), []);
        await invariants.checkEffectsOnce(url, {
          fee: new Set([FROZEN_ENTRY]), fx: new Set([FROZEN_ENTRY]), sign: new Set([FROZEN_ENTRY]),
          stamp: new Set([FROZEN_ENTRY]), notify: new Set([FROZEN_ENTRY]), reconcile: new Set([FROZEN_ENTRY]),
        });
        const w2Exit = await w2.terminate();

        assert.equal(w2Exit, STOPPED_EXIT, `${String(w2Exit)}: ${w2.logTail()}`);
        assert.deepEqual(await w2.leakedChildren(), []);
        await waitWorkerStateById(app, w2Id, "STOPPED", { bound: harness.STEP_BOUND, what: "W2 STOPPED after a clean stop" });
        void w1Pids;
      });
    });
  }, 360_000);

  test("flt_04_frozen_worker_holding_database_step_transaction_recovers_after_server_ends_its_session", async () => {
    await harness.withScenario("flt04_dbstep", async ({ url, workers }) => {
      const prog = lp.program("shared_async");
      const locator = "ledger_posting:shared_async";

      await lp.installRows(url);
      await ledger.openGate(url, lp.GATE_SIGN);
      await ledger.openGate(url, lp.GATE_STAMP);
      const w1 = workers.start(locator, { name: "w1" });

      await harness.openApp(prog.definitions, url, async (app) => {
        const w1Id = await harness.liveWorkerId(app, w1.pid);
        const started = await harness.whenRangeOpen(() => app.start(prog.postLedger, { entryId: FROZEN_ENTRY }));

        assert.equal(started.kind, "STARTED", JSON.stringify(started));

        if (started.kind !== "STARTED") {
          return;
        }

        const run = started.run;

        const firstOpen = await harness.waitUntil(
          async () => {
            const starts = await ledger.bodyStarts(url, lp.POST_ENTRY_OPEN);

            return starts.length >= 1 ? starts : undefined;
          },
          { bound: harness.RECOVERY_BOUND, what: "post_entry holding its transaction open" },
        );

        assert.ok(firstOpen[0] !== undefined && workerTreePids(w1).has(firstOpen[0].pid), JSON.stringify(firstOpen));
        const backendPid = await waitDbStepBackend(url, "the database-step transaction open");
        const stoppedAt = performance.now();

        w1.stopSignal("SIGSTOP");
        const w2 = workers.start(locator, { name: "w2" });

        await waitBackendGone(url, backendPid, "the server ends the frozen W1 session of the open database step");

        const startsCount = await harness.waitUntil(
          async () => {
            const count = (await lp.dbStepStarts(url))["post_entry"] ?? 0;

            return count >= 2 ? count : undefined;
          },
          { bound: harness.RECOVERY_BOUND, what: "the retried post_entry body of W2 in its transaction" },
        );

        assert.equal(startsCount, 2, String(startsCount));
        assert.ok(performance.now() - stoppedAt >= RECOVERY_SPAN_MS, "an attempt of W1 was retried before the settle span");
        assert.ok(processStopped(w1.pid), "W1 was not frozen at the recovery");
        assert.deepEqual(await lp.ledgerRows(url), [], "a database step row committed while its gate stayed closed");
        const w2Id = await harness.liveWorkerId(app, w2.pid);

        await ledger.openGate(url, lp.GATE_POST_ENTRY);
        const end = await helpersH.waitForEnd(app, run, { bound: harness.RECOVERY_BOUND });

        assert.deepEqual(end, { kind: "COMPLETED", value: FROZEN_POSTED }, JSON.stringify(end));
        await invariants.checkWorkflowEnd(app, run, "COMPLETED", end);
        await helpers.checkFreshAppReads(prog.definitions, url, [[run, end]]);
        const rows = await lp.ledgerRows(url);

        // guarantee: O13p
        assert.deepEqual(rows, [
          [FROZEN_ENTRY, "flaky", 2],
          [FROZEN_ENTRY, "post", 2],
        ], JSON.stringify(rows));
        // guarantee: O13p
        assert.deepEqual(await lp.dbStepStarts(url), {
          post_entry: 2, reject_entry: 1, flaky_entry: 2, bad_entry: 1,
        });
        await invariants.checkEffectsOnce(url, {
          fee: new Set([FROZEN_ENTRY]), fx: new Set([FROZEN_ENTRY]), sign: new Set([FROZEN_ENTRY]),
          stamp: new Set([FROZEN_ENTRY]), notify: new Set([FROZEN_ENTRY]), reconcile: new Set([FROZEN_ENTRY]),
        });
        await invariants.checkBodyStarts(url, {
          [invariants.pairKey("compute_fee", FROZEN_ENTRY)]: 3,
          [invariants.pairKey("quote_fx", FROZEN_ENTRY)]: 2,
          [invariants.pairKey("check_limits", FROZEN_ENTRY)]: 2,
          [invariants.pairKey("sign", FROZEN_ENTRY)]: 1,
          [invariants.pairKey("stamp", FROZEN_ENTRY)]: 1,
          [invariants.pairKey("notify", FROZEN_ENTRY)]: 1,
          [invariants.pairKey("reconcile", FROZEN_ENTRY)]: 1,
          [invariants.pairKey(lp.POST_ENTRY_OPEN, FROZEN_ENTRY)]: 2,
        });
        const dbNumbers = await helpers.stepNumbersOfKind(app, run, "DATABASE_STEP");

        assert.equal(dbNumbers.length, 4, JSON.stringify(dbNumbers));
        const postMade = await invariants.stepRunId(app, run, dbNumbers[0] ?? -1, prog.postEntry);

        assert.notEqual(postMade, undefined, "the post_entry step made no run");
        const postRef = H.TaskRunRef.ofId(postMade as H.TaskRunId);
        const postAttempts = await invariants.attempts(app, postRef);

        assert.equal(postAttempts.length, 1, JSON.stringify(postAttempts));
        const postAttempt = postAttempts[0];

        assert.ok(postAttempt !== undefined && postAttempt.kind === "ENDED", JSON.stringify(postAttempts));
        assert.equal(postAttempt.end.kind, "ATTEMPT_COMPLETED", JSON.stringify(postAttempt));
        // guarantee: O13p
        // guarantee: D59p
        assert.ok(invariants.isSameId(postAttempt.worker, w2Id), JSON.stringify(postAttempt));
        const wakeUpsBefore = invariants.checkWakeUpsSerial(await invariants.history(app, run));

        assert.ok(wakeUpsBefore.length > 0);
        const lost = await invariants.checkLostWakeUps(app, run, w1Id);

        assert.equal(lost, 1, `the frozen run lost ${String(lost)} wake-ups on W1, expected 1`);
        await invariants.checkNoStuckRun(app);
        const rowsBefore = await lp.ledgerRows(url);
        const dbStartsBefore = await lp.dbStepStarts(url);
        const bodyBefore = await ledger.bodyStarts(url);
        const effectsBefore = await ledger.effects(url);
        const attemptsBefore = plainAttempts(await invariants.attempts(app, postRef));
        const eventsBefore = plainAttempts(await invariants.history(app, run));

        w1.stopSignal("SIGCONT");
        const exitCode = await w1.waitForExit(harness.durationMs(harness.WORKER_STOP_BOUND));

        assert.equal(exitCode, SELF_STOPPED_BY_LIVENESS_EXIT, `${String(exitCode)}: ${w1.logTail()}`);
        assert.deepEqual(await w1.leakedChildren(), []);
        const state = await readWorkerState(app, w1Id);

        assert.ok(state === undefined || state === "DECLARED_DEAD", String(state));
        assert.deepEqual(await lp.ledgerRows(url), rowsBefore, "W1 committed a database step row after it resumed");
        assert.deepEqual(await lp.dbStepStarts(url), dbStartsBefore, "W1 started a database step after it resumed");
        assert.deepEqual(await ledger.bodyStarts(url), bodyBefore, "W1 started a body after it resumed");
        assert.deepEqual(await ledger.effects(url), effectsBefore, "W1 applied an effect after it resumed");
        assert.deepEqual(plainAttempts(await invariants.attempts(app, postRef)), attemptsBefore, "W1 changed the post_entry attempts after resume");
        assert.deepEqual(plainAttempts(await invariants.history(app, run)), eventsBefore, "W1 committed a late event after it resumed");
        const w2Exit = await w2.terminate();

        assert.equal(w2Exit, STOPPED_EXIT, `${String(w2Exit)}: ${w2.logTail()}`);
        assert.deepEqual(await w2.leakedChildren(), []);
        await waitWorkerStateById(app, w2Id, "STOPPED", { bound: harness.STEP_BOUND, what: "W2 STOPPED after a clean stop" });
      });
    });
  }, 360_000);

  test("flt_04_the_task_children_of_a_frozen_worker_stop_before_a_peer_retries_their_work", async () => {
    await harness.withScenario("flt04_frozen_parent", async (scenario) => {
      // SIGSTOP the worker process alone. Its task children run on with no word from it, so each must stop by itself.
      const prog = program("isolated");
      const locator = "batch_import:isolated";
      const w1 = scenario.workers.start(locator, { name: "w1" });

      await harness.openApp(prog.definitions, scenario.url, async (app) => {
        const w1Id = await helpersH.liveWorkerId(app, w1.pid);
        const started = await harness.whenRangeOpen(() => app.start(prog.batchImport, { batchId: BATCH_ID, items: ITEMS }));

        assert.equal(started.kind, "STARTED", JSON.stringify(started));

        if (started.kind !== "STARTED") {
          return;
        }

        const root = started.run;

        const startsW1 = await waitStarts(scenario.url, {
          prior: 0,
          worker: w1,
          what: "six import bodies of W1 at the gate",
        });

        const taskChildren = new Set(startsW1.map((start) => start.pid));

        assert.equal(taskChildren.size, KEYS.length, JSON.stringify(startsW1));
        assert.ok(!taskChildren.has(w1.pid), JSON.stringify(startsW1));
        const w2 = scenario.workers.start(locator, { name: "w2" });
        const w2Id = await helpersH.liveWorkerId(app, w2.pid);
        const children = await ExitWatch.start(scenario.url, taskChildren);
        let starts: ledger.BodyStart[];
        let running: number[];

        try {
          process.kill(w1.pid, "SIGSTOP");
          starts = await waitStarts(scenario.url, {
            prior: KEYS.length,
            worker: w2,
            what: "six retried import bodies of W2 at the gate",
          });
          running = children.stillRunning();
        } finally {
          await children.stop();
        }

        assert.ok(processStopped(w1.pid), "W1 was not frozen at the retry");
        // guarantee: L3
        assert.deepEqual(running, [], "task children of the frozen W1 ran beside the retry of their work");
        const firstRetryAt = Math.min(...starts.slice(KEYS.length).map((start) => start.startedAt));

        // guarantee: L3
        assert.ok(
          children.allGoneBy() <= firstRetryAt,
          `the last child was gone at ${microsText(children.allGoneBy())}, the first retry began at ${microsText(firstRetryAt)}`,
        );

        await ledger.openGate(scenario.url, IMPORT_GATE);
        const end = await helpersH.waitForEnd(app, root, { bound: RECOVERY_BOUND });

        assert.deepEqual(end, { kind: "COMPLETED", value: { count: KEYS.length } }, JSON.stringify(end));
        await checkStepAttempts(app, await importStepRuns(app, prog, root), { w1: w1Id, w2: w2Id });
        await invariants.checkEffectsOnce(scenario.url, { import: new Set(KEYS) });
        await invariants.checkBodyStarts(
          scenario.url,
          Object.fromEntries(KEYS.map((key) => [invariants.pairKey("import", key), 2])),
        );
        assert.deepEqual(await ledger.refusals(scenario.url), [], "a child of W1 applied an effect after the gate opened");

        w1.stopSignal("SIGCONT");
        const exitCode = await w1.waitForExit(harness.durationMs(harness.WORKER_STOP_BOUND));

        assert.equal(exitCode, SELF_STOPPED_BY_LIVENESS_EXIT, `${String(exitCode)}: ${w1.logTail()}`);
        assert.deepEqual(await w1.leakedChildren(), [], "W1 left child processes");
        assert.equal(await w2.terminate(), STOPPED_EXIT, w2.logTail());
      });
    });
  }, 240_000);
});
