// Scenario MOD-06: boot faults of child processes while a durable run and a task wait for their first seat.

import assert from "node:assert/strict";
import { readFileSync, writeFileSync } from "node:fs";
import path from "node:path";
import { performance } from "node:perf_hooks";
import { describe, test } from "bun:test";

import * as H from "../../../horsies/src/index.ts";

import * as helpers from "./helpers.ts";
import * as helpersH from "./helpers_h.ts";
import * as helpersJ from "./helpers_j.ts";
import * as harness from "./harness.ts";
import * as invariants from "./invariants.ts";
import * as ledger from "./ledger.ts";
import * as mix from "./mix.ts";
import { BEAT_INTERVAL, MODES } from "./programs/common.ts";
import {
  BUDGET_VARIABLE,
  FAULT_VARIABLE,
  HANG_SECONDS,
  HOOK_PID_FILE,
  program,
  type BootFault,
  type Program,
} from "./programs/boot_faults.ts";

const CHILD_BOOT_ATTEMPTS = 3;

/** The counted failed boots after which a worker with no other slot that can serve stops: the constant
 * `CHILD_BOOT_ATTEMPTS` of core/src/worker/executor/supervisor/boot.rs. */
const EVERY_BOOT_FAILS = 100;

/** A budget far above `CHILD_BOOT_ATTEMPTS`: every boot of the worker fails. */
const WORKER_EXIT_BOUND = harness.WORKER_BOOT_BOUND;
const DEPLOYMENT_PROBLEM_EXIT_CODE = 3;
/** The public worker exit code `DEPLOYMENT_PROBLEM` (core/src/worker/run_end.rs; executor design, exit code partition). */

type AnyRunRef = invariants.AnyTaskRunRef | invariants.AnyWorkflowRunRef;

interface Pair {
  readonly tag: string;
  readonly task: invariants.AnyTaskRunRef;
  readonly durable: invariants.AnyWorkflowRunRef;
  readonly keys: readonly [string, string];
  readonly runs: readonly [AnyRunRef, AnyRunRef];
}

function workerEnv(budget: string, fault: BootFault, failures: number): Record<string, string> {
  writeFileSync(budget, String(failures), { encoding: "ascii" });

  return { [FAULT_VARIABLE]: fault, [BUDGET_VARIABLE]: budget };
}

async function sendPair(app: H.Horsies, prog: Program, tag: string): Promise<Pair> {
  const taskKey = `${tag}-task`;
  const durableKey = `${tag}-durable`;
  const task = await mix.sendTask(app, prog.bootTask, { key: taskKey });
  const durable = await helpersH.startWorkflow(app, prog.bootDurable, { key: durableKey });

  return {
    tag,
    task,
    durable,
    keys: [taskKey, durableKey],
    runs: [task, durable],
  };
}

/** The message of a log line: the TypeScript worker writes `<time> <level> <logger> <message>` for core records, and
 * the CLI writes its refusal lines without that prefix. */
function logMessage(line: string): string {
  const match = /^\S+\s+(?:TRACE|DEBUG|INFO|WARNING|ERROR|CRITICAL)\s+\S+\s+(.*)$/u.exec(line);

  return match?.[1] ?? line;
}

function workerLines(worker: harness.WorkerProcess): string[] {
  const text = readFileSync(worker.logPath, "utf8");

  return text.split(/\r?\n/u).filter((line) => !line.startsWith("  ") && !line.startsWith("Traceback"));
}

async function waitForExit(worker: harness.WorkerProcess): Promise<{ readonly code: number | null; readonly seconds: number }> {
  const began = performance.now();
  let code: number | null;

  try {
    code = await worker.waitForExit(harness.WORKER_BOOT_BOUND_MS);
  } catch {
    // guarantee: X13
    assert.fail(`${worker.name} did not stop within ${String(WORKER_EXIT_BOUND.microseconds / 1_000_000)} s: ${workerLines(worker).join("\n")}`);
  }

  return { code, seconds: (performance.now() - began) / 1000 };
}

async function checkNothingClaimed(app: H.Horsies, url: string, pair: Pair): Promise<void> {
  const state = await app.state(pair.task);

  // guarantee: L13
  assert.equal(state.kind, "FOUND", JSON.stringify(state));

  if (state.kind === "FOUND") {
    assert.equal(state.value.state.kind, "OPEN", JSON.stringify(state));

    if (state.value.state.kind === "OPEN") {
      assert.equal(state.value.state.code, "WAITING", JSON.stringify(state));
    }
  }

  assert.deepEqual(await invariants.attempts(app, pair.task), [], `${pair.tag}: the task run was claimed`);
  const wakeUps = invariants.eventsOf(await invariants.history(app, pair.durable), "WAKE_UP_ENDED_EVENT");

  assert.deepEqual(wakeUps, [], `${pair.tag}: the durable run had a wake-up: ${JSON.stringify(wakeUps)}`);
  const waited = await invariants.waitWorkflow(app, pair.durable, H.Duration.microseconds(0));

  assert.equal(waited.kind, "STILL_OPEN", JSON.stringify(waited));

  const started = (await ledger.bodyStarts(url)).filter((start) => pair.keys.includes(start.key));

  assert.deepEqual(started, [], `${pair.tag}: a body started`);
}

async function checkServedWithOneAttempt(app: H.Horsies, pair: Pair): Promise<[AnyRunRef, unknown][]> {
  /** Both runs end Completed, and the task run has exactly one attempt: the failed boots charged none. */
  const outcomes: [AnyRunRef, unknown][] = [];

  for (let index = 0; index < 2; index += 1) {
    const key = helpersH.must(pair.keys[index], `${pair.tag}: missing key ${String(index)}`);
    const run = helpersH.must(pair.runs[index], `${pair.tag}: missing run ${String(index)}`);
    const end = await invariants.waitWorkflow(app, run, helpersJ.DEATH_BOUND);

    assert.deepEqual(end, { kind: "COMPLETED", value: { key } }, `${key}: ${JSON.stringify(end)}`);
    outcomes.push([run, end]);
  }

  const attempts = await helpersJ.attemptsOfRun(app, pair.task);

  assert.equal(attempts.length, 1, `${pair.tag}: ${JSON.stringify(attempts)}`);
  const attempt = helpersH.must(attempts[0], `${pair.tag}: missing attempt`);

  assert.equal(attempt.number, 1, `${pair.tag}: ${JSON.stringify(attempt)}`);
  assert.equal(attempt.claims, 1, `${pair.tag}: ${JSON.stringify(attempt)}`);
  assert.equal(attempt.end.kind, "ATTEMPT_COMPLETED", `${pair.tag}: ${JSON.stringify(attempt)}`);

  return outcomes;
}

async function sendFaultPair(
  app: H.Horsies,
  prog: Program,
  tag: string,
  budget: string,
  fault: BootFault,
  failures: number,
  workers: harness.Workers,
  locator: string,
): Promise<{ readonly pair: Pair; readonly worker: harness.WorkerProcess }> {
  const pair = await sendPair(app, prog, tag);
  const worker = workers.start(locator, { name: tag, env: workerEnv(budget, fault, failures) });

  return { pair, worker };
}

describe("MOD-06 boot faults", () => {
  for (const mode of MODES) {
    test(`mod_06_boot_faults_cost_no_attempt_and_a_worker_whose_children_cannot_boot_stops_before_any_claim [${mode}]`, async () => {
      await harness.withScenario(`mod06_${mode}`, async ({ url, workers }) => {
        const prog = program(mode);
        const locator = `boot_faults:${mode}`;
        const budget = path.join(workers.logFolder, "budget");
        const pairs: Record<string, Pair> = {};
        const outcomes: [AnyRunRef, unknown][] = [];

        await harness.openApp(prog.definitions, url, async (app) => {
          // A healthy worker opens the id range of the fresh database and stops: the next runs wait for no worker.
          const primer = workers.start(locator, { name: "primer", env: workerEnv(budget, "none", 0) });

          await helpersH.liveWorkerId(app, primer.pid);
          await helpersJ.stopWorker(app, primer);

          // A start hook that raises, and one that runs past its bound: the worker refuses to serve and stops, at the
          // bound of the hook (not after its sleep), before it claims anything.
          for (const [tag, fault] of [["raise", "raise"], ["hang", "hang"]] as const) {
            const started = await sendFaultPair(app, prog, tag, budget, fault, 1, workers, locator);

            pairs[tag] = started.pair;
            const { code, seconds } = await waitForExit(started.worker);

            assert.notEqual(code, 0, `${tag}: the worker stopped with exit code 0`);
            const lines = workerLines(started.worker).map(logMessage);
            const refusal = "horsies worker refused [CHILD_START_HOOK_FAILED]";

            assert.ok(
              lines.some((line) => line.startsWith(refusal)),
              lines.join("\n"),
            );
            assert.equal(readFileSync(budget, "ascii"), "0", `${tag}: the hook did not run`);
            assert.ok(
              seconds < HANG_SECONDS / 2,
              `${tag}: the worker waited ${seconds.toFixed(1)} s: the hook was not cut at its bound`,
            );
            const hookPid = Number(readFileSync(path.join(path.dirname(budget), HOOK_PID_FILE), "ascii"));

            // The docs give no order between the exit of the worker and the end of the child. On Linux the kernel kills
            // a child when its worker ends (PR_SET_PDEATHSIG); one beat interval covers the delivery on a loaded host.
            await new Promise<void>((resolve) => setTimeout(resolve, BEAT_INTERVAL.microseconds / 1_000));
            // guarantee: L13
            assert.equal(helpers.processAlive(hookPid), false, `${tag}: the child of the failed start hook ${String(hookPid)}`);
            // guarantee: L13
            assert.equal(code, DEPLOYMENT_PROBLEM_EXIT_CODE, `${tag}: ${lines.join("\n")}`);
            await checkNothingClaimed(app, url, pairs[tag]);
          }

          // A loop that fails once at the boot of a child: the boot is counted and repeated, the runs are served.
          {
            const started = await sendFaultPair(app, prog, "loop1", budget, "loop", 1, workers, locator);

            pairs["loop1"] = started.pair;
            outcomes.push(...await checkServedWithOneAttempt(app, started.pair));
            assert.ok(started.worker.alive(), `loop1: the worker stopped: ${workerLines(started.worker).join("\n")}`);
            assert.equal(readFileSync(budget, "ascii"), "0", "loop1: the loop did not fail");

            const failed = workerLines(started.worker)
              .map(logMessage)
              .filter((line) => line.startsWith("Child boot attempt"));

            assert.equal(failed.length, 1, JSON.stringify(failed));
            assert.ok(
              helpersH.must(failed[0], "loop1: missing boot failure line")
                .startsWith(`Child boot attempt 1/${String(CHILD_BOOT_ATTEMPTS)} failed on slot 0`),
              JSON.stringify(failed),
            );
            await helpersJ.drainWorker(started.worker);
          }

          // A loop that fails at every boot: after CHILD_BOOT_ATTEMPTS counted boots the worker stops, before any
          // claim.
          {
            const started = await sendFaultPair(
              app,
              prog,
              "loopall",
              budget,
              "loop",
              EVERY_BOOT_FAILS,
              workers,
              locator,
            );

            pairs["loopall"] = started.pair;
            const { code } = await waitForExit(started.worker);

            assert.notEqual(code, 0, "loopall: the worker stopped with exit code 0");
            const lines = workerLines(started.worker).map(logMessage);
            const refusal = `horsies worker refused [CHILD_BOOT_ATTEMPTS_EXHAUSTED]: ${String(CHILD_BOOT_ATTEMPTS)} child boot attempts failed`;

            assert.ok(lines.some((line) => line.startsWith(refusal)), lines.join("\n"));
            const boots = lines.filter((line) => line.startsWith("Child boot attempt"));

            assert.deepEqual(
              boots.map((line) => line.split(" failed")[0]),
              Array.from(
                { length: CHILD_BOOT_ATTEMPTS },
                (_, index) => `Child boot attempt ${String(index + 1)}/${String(CHILD_BOOT_ATTEMPTS)}`,
              ),
              JSON.stringify(boots),
            );
            assert.equal(
              readFileSync(budget, "ascii"),
              String(EVERY_BOOT_FAILS - CHILD_BOOT_ATTEMPTS),
              "a boot that was not counted",
            );
            await checkNothingClaimed(app, url, pairs["loopall"]);
          }

          // A healthy worker serves every run that waited: no attempt was charged to any of them.
          const final = workers.start(locator, { name: "final", env: workerEnv(budget, "none", 0) });

          await helpersH.liveWorkerId(app, final.pid);

          for (const tag of ["raise", "hang", "loopall"] as const) {
            outcomes.push(...await checkServedWithOneAttempt(app, helpersH.must(pairs[tag], `missing pair ${tag}`)));
          }

          // outcome_everywhere, effects_once, bodies_bounded, history_matches_effects, no_stuck_run
          await helpers.checkFreshAppReads(prog.definitions, url, outcomes);
          const everyKey = new Set<string>();

          for (const pair of Object.values(pairs)) {
            for (const key of pair.keys) {
              everyKey.add(key);
            }
          }

          await invariants.checkEffectsOnce(url, { boot: everyKey });
          await invariants.checkBodyStarts(
            url,
            Object.fromEntries([...everyKey].map((key) => [invariants.pairKey("boot", key), 1])),
          );
          await helpersH.checkAttemptsMatchLedger(
            app,
            url,
            Object.values(pairs).map((pair) => ({
              body: "boot",
              key: helpersH.must(pair.keys[0], `${pair.tag}: missing task key`),
              run: pair.task,
            })),
          );

          for (const pair of Object.values(pairs)) {
            const codes = invariants
              .eventsOf(await invariants.history(app, pair.durable), "WAKE_UP_ENDED_EVENT")
              .map((event) => event.endedHow);

            assert.ok(
              !codes.includes("WORKER_LOST") && !codes.includes("SEAT_DEFECT"),
              JSON.stringify(codes),
            );
          }

          await invariants.checkNoStuckRun(app);
        });
      });
    }, 240_000);
  }

  for (const mode of MODES) {
    test(`mod_06_a_worker_whose_start_hook_fails_exits_deployment_problem [${mode}]`, async () => {
      await harness.withScenario(`mod06_hook_exit_${mode}`, async ({ workers }) => {
        const locator = `boot_faults:${mode}`;
        const budget = path.join(workers.logFolder, "budget");

        const worker = workers.start(locator, {
          name: "raise",
          env: workerEnv(budget, "raise", 1),
        });

        const { code } = await waitForExit(worker);

        assert.equal(code, DEPLOYMENT_PROBLEM_EXIT_CODE, `exit code ${String(code)}: ${workerLines(worker).join("\n")}`);
      });
    }, 120_000);
  }

  for (const mode of MODES) {
    // Python strict xfail, kept failing in TypeScript for the same limitation: a child whose module import throws
    // EMFILE ends before it is ready with exit code 1, and the worker reports only `the child ended before it was
    // ready: child died: exit code 1`; the boot failure line does not name EMFILE or the task event loop (open item:
    // Python item 7 of items-open-after-train5.md; the lines seen are "Child boot attempt N/3 failed on slot 0: the child
    // ended before it was ready: child died: exit code 1"; fails 5 of 5 runs).
    test.failing(`mod_06_a_child_that_cannot_create_its_loop_reports_the_loop_as_the_cause [${mode}]`, async () => {
      await harness.withScenario(`mod06_loop_cause_${mode}`, async ({ workers }) => {
        const locator = `boot_faults:${mode}`;
        const budget = path.join(workers.logFolder, "budget");

        const worker = workers.start(locator, {
          name: "loop",
          env: workerEnv(budget, "loop", EVERY_BOOT_FAILS),
        });

        await waitForExit(worker);

        const boots = workerLines(worker)
          .map(logMessage)
          .filter((line) => line.startsWith("Child boot attempt"));

        assert.equal(boots.length, CHILD_BOOT_ATTEMPTS, JSON.stringify(boots));
        const causes = ["EMFILE", "event loop for async tasks"];

        assert.ok(
          boots.every((line) => causes.some((cause) => line.includes(cause))),
          JSON.stringify(boots),
        );
      });
    }, 120_000);
  }
});
