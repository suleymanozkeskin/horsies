// Scenario VER-01: a patch keeps runs that began before the deploy on their old path and puts new runs on the new one;
// `replayTest` of the new build is clean before the deploy.
// Python reads `report.groups == ()` of the clean replay. In TypeScript the quarantine groups are a fact of
// `REPLAY_FOUND_PROBLEMS` only (the model and the TypeScript and Rust specifications: `ReplayReport` holds `tested`,
// `notTested` and `couldNotTest`), so a clean report holds exactly those three facts: no quarantine group can be in it.

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import * as H from "../../../perennial/src/index.ts";

import * as helpers from "./helpers.ts";
import * as helpersH from "./helpers_h.ts";
import * as harness from "./harness.ts";
import * as invariants from "./invariants.ts";
import {
  Approval,
  PATCHED_BUILD,
  UNPATCHED_BUILD,
  BUILD_VARIABLE,
  program,
} from "./programs/loans.ts";

const MODES = ["isolated", "shared_async"] as const;
const END_BOUND = H.Duration.seconds(60);
const OLD_LOANS = ["L1", "L2"] as const;
const NEW_LOAN = "L3";
const ALL_LOANS = [...OLD_LOANS, NEW_LOAN] as const;

describe("VER-01 a patch keeps old runs on the old path and new runs on the new one", () => {
  for (const mode of MODES) {
    test(`ver_01_a_patch_keeps_old_runs_on_the_old_path_and_new_runs_on_the_new_one [${mode}]`, async () => {
      await harness.withScenario("ver01_loans", async ({ url, workers }) => {
        const old = program(mode, UNPATCHED_BUILD);
        const next = program(mode, PATCHED_BUILD);
        const locator = `loans:${mode}`;

        const build1 = workers.start(locator, {
          name: "build1",
          env: { [BUILD_VARIABLE]: String(UNPATCHED_BUILD) },
        });

        await harness.openApp(old.definitions, url, async (appOld) => {
          await harness.openApp(next.definitions, url, async (appNew) => {
            const build1Id = await helpersH.liveWorkerId(appOld, build1.pid);
            const runs = new Map<string, H.DurableRunRef<any, any, any>>();

            for (const loan of OLD_LOANS) {
              const started = await helpersH.startWorkflow(appOld, old.loanApplication, { loanId: loan });

              runs.set(loan, next.loanApplication.ref(started.id));
            }

            for (const loan of OLD_LOANS) {
              await helpersH.waitSuspendedIn(appOld, helpersH.must(runs.get(loan), `missing run ${loan}`), "WAIT_FOR_FIRST", {
                what: `${loan} waiting for its approval on build 1`,
              });
            }

            // replayTest of build 2, run in a process that is no worker, answers clean: it tested both open runs.
            const replay = await appNew.ops.replayTest({ maxRuns: 100 });

            // guarantee: D43p
            assert.equal(replay.kind, "REPLAY_CLEAN", JSON.stringify(replay));

            if (replay.kind !== "REPLAY_CLEAN") {
              throw new Error(`replayTest was not clean: ${JSON.stringify(replay)}`);
            }

            // guarantee: C25p
            assert.equal(replay.report.tested, OLD_LOANS.length, JSON.stringify(replay.report));
            // guarantee: C27p
            assert.equal(replay.report.notTested, 0, JSON.stringify(replay.report));
            // guarantee: D30p
            assert.deepEqual(replay.report.couldNotTest, [], JSON.stringify(replay.report));

            // The deploy: build 1 drains, build 2 starts; the third loan begins on build 2.
            await build1.terminate();

            const build2 = workers.start(locator, {
              name: "build2",
              env: { [BUILD_VARIABLE]: String(PATCHED_BUILD) },
            });

            const build2Id = await helpersH.liveWorkerId(appNew, build2.pid);
            const startedNew = await helpersH.startWorkflow(appNew, next.loanApplication, { loanId: NEW_LOAN });

            runs.set(NEW_LOAN, startedNew);
            await helpersH.waitSuspendedIn(appNew, startedNew, "WAIT_FOR_FIRST", {
              what: `${NEW_LOAN} waiting for its approval on build 2`,
            });

            for (const loan of ALL_LOANS) {
              const sent = await appNew.signal(
                helpersH.must(runs.get(loan), `missing run ${loan}`),
                Approval,
                { approver: `approver-${loan}` },
                { matchKey: loan },
              );

              // guarantee: D57p
              assert.equal(sent.kind, "SIGNALED", `${loan}: ${JSON.stringify(sent)}`);
            }

            const ends: [invariants.AnyWorkflowRunRef, unknown][] = [];

            for (const loan of ALL_LOANS) {
              const run = helpersH.must(runs.get(loan), `missing run ${loan}`);
              const end = await helpersH.waitForEnd(appNew, run, { bound: END_BOUND });

              assert.deepEqual(end, {
                kind: "COMPLETED",
                value: { loanId: loan, approver: `approver-${loan}` },
              }, `${loan}: ${JSON.stringify(end)}`);
              await invariants.checkWorkflowEnd(appNew, run, "COMPLETED", end);
              ends.push([run, end]);
            }

            await helpers.checkFreshAppReads(next.definitions, url, ends);

            // The path of each run: the runs that began on build 1 ran no fraud check and recorded no patch value; the
            // run that began on build 2 recorded the patch value and ran the fraud check between credit and wait.
            const oldPath = ["TASK", "WAIT_FOR_FIRST", "TASK"];
            const newPath = ["TASK", "RECORDED_VALUE", "TASK", "WAIT_FOR_FIRST", "TASK"];

            for (const loan of OLD_LOANS) {
              const steps = await invariants.steps(appNew, helpersH.must(runs.get(loan), `missing run ${loan}`));

              assert.deepEqual(steps.map((step) => step.kind), oldPath, loan);
            }

            const newSteps = await invariants.steps(appNew, helpersH.must(runs.get(NEW_LOAN), `missing run ${NEW_LOAN}`));

            assert.deepEqual(newSteps.map((step) => step.kind), newPath, NEW_LOAN);
            const patchStep = helpersH.must(newSteps[1], "missing patch step");

            assert.equal(patchStep.state, "ENDED", JSON.stringify(patchStep));
            assert.equal(patchStep.end, "COMPLETED", JSON.stringify(patchStep));

            // history: no run quarantined; the signal was delivered to the open wait once.
            for (const loan of ALL_LOANS) {
              const run = helpersH.must(runs.get(loan), `missing run ${loan}`);
              const events = await invariants.history(appNew, run);

              assert.deepEqual(invariants.eventsOf(events, "WORKFLOW_RUN_QUARANTINED_EVENT"), [], loan);
              await invariants.checkSignalsOnce(
                appNew,
                run,
                [["DELIVERED", invariants.SignalResolution.CONSUMED]],
              );
              await invariants.checkOrigin(appNew, run, { kind: "SENT_BY_CALLER" });
            }

            // The deploy: the old runs ran their first wake-ups on the worker of build 1 and every later one on build 2.
            for (const loan of OLD_LOANS) {
              const events = await invariants.history(appNew, helpersH.must(runs.get(loan), `missing run ${loan}`));
              const workersOn = invariants.eventsOf(events, "WAKE_UP_ENDED_EVENT").map((event) => event.worker);
              const onBuild1 = workersOn.filter((worker) => invariants.isSameId(worker, build1Id));
              const sawBuild1At = workersOn.map((worker) => invariants.isSameId(worker, build1Id));

              assert.ok(onBuild1.length > 0, `${loan}: no wake-up on build 1: ${JSON.stringify(workersOn)}`);
              assert.ok(onBuild1.length < workersOn.length, `${loan}: no wake-up on build 2: ${JSON.stringify(workersOn)}`);

              let seenBuild2 = false;

              for (const isBuild1 of sawBuild1At) {
                if (isBuild1 && seenBuild2) {
                  assert.fail(`${loan}: a build 1 wake-up followed a build 2 wake-up`);
                }

                if (!isBuild1) {
                  seenBuild2 = true;
                }
              }

              for (const worker of workersOn) {
                if (!invariants.isSameId(worker, build1Id)) {
                  assert.ok(invariants.isSameId(worker, build2Id), `${loan}: wake-up on an unknown worker`);
                }
              }
            }

            const newEvents = await invariants.history(appNew, helpersH.must(runs.get(NEW_LOAN), `missing run ${NEW_LOAN}`));
            const newWorkers = invariants.eventsOf(newEvents, "WAKE_UP_ENDED_EVENT").map((event) => event.worker);

            assert.ok(newWorkers.length > 0, "the new loan had no wake-up");
            assert.ok(
              newWorkers.every((worker) => invariants.isSameId(worker, build2Id)),
              `new loan workers: ${JSON.stringify(newWorkers.map((worker) => worker.toText()))}`,
            );

            // effects_once and bodies_bounded: each check and each disbursement ran once.
            await invariants.checkEffectsOnce(url, {
              credit: new Set(ALL_LOANS),
              fraud: new Set([NEW_LOAN]),
              disburse: new Set(ALL_LOANS),
            });

            const starts: helpersH.ExpectedBodyStart[] = [
              ...ALL_LOANS.map((loan) => ({ body: "credit", key: loan, count: 1 })),
              { body: "fraud", key: NEW_LOAN, count: 1 },
              ...ALL_LOANS.map((loan) => ({ body: "disburse", key: loan, count: 1 })),
            ];

            await helpersH.checkBodyStarts(url, starts);

            // history_matches_effects: one attempt for each body start, completed.
            const attempts: helpersH.ExpectedAttemptRun[] = [];

            for (const loan of OLD_LOANS) {
              const credit = await helpersH.taskRunRefs(appNew, helpersH.must(runs.get(loan), `missing run ${loan}`), next.check, [1]);
              const disburse = await helpersH.taskRunRefs(appNew, helpersH.must(runs.get(loan), `missing run ${loan}`), next.disburse, [3]);

              attempts.push({ body: "credit", key: loan, run: helpersH.must(credit[0], `missing credit run of ${loan}`) });
              attempts.push({ body: "disburse", key: loan, run: helpersH.must(disburse[0], `missing disburse run of ${loan}`) });
            }

            const newRun = helpersH.must(runs.get(NEW_LOAN), `missing run ${NEW_LOAN}`);
            const credit = await helpersH.taskRunRefs(appNew, newRun, next.check, [1]);
            const fraud = await helpersH.taskRunRefs(appNew, newRun, next.check, [3]);
            const disburse = await helpersH.taskRunRefs(appNew, newRun, next.disburse, [5]);

            attempts.push({ body: "credit", key: NEW_LOAN, run: helpersH.must(credit[0], "missing new credit run") });
            attempts.push({ body: "fraud", key: NEW_LOAN, run: helpersH.must(fraud[0], "missing new fraud run") });
            attempts.push({ body: "disburse", key: NEW_LOAN, run: helpersH.must(disburse[0], "missing new disburse run") });
            await helpersH.checkAttemptsMatchLedger(appNew, url, attempts);
            await invariants.checkNoStuckRun(appNew);

            // The clean report holds the three facts of a replay report and no group (Python: `groups == ()`).
            assert.deepEqual(Object.keys(replay.report).sort(), ["couldNotTest", "notTested", "tested"], JSON.stringify(replay.report));
          });
        });
      });
    }, 240_000);
  }
});
