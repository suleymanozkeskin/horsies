// Scenario VER-02: an unsafe deploy of a claims flow. `replayTest` names the runs that a reorder breaks, they
// quarantine, a fixed build and the operator's unblock restore them, a changed step input quarantines too, and a run
// that stays quarantined reaches its deadline.
// ReplayFoundProblems carries its report (regression test: test_ts_bug_replay_report.test.ts).

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import * as H from "../../../horsies/src/index.ts";

import * as helpers from "./helpers.ts";
import * as helpersH from "./helpers_h.ts";
import * as harness from "./harness.ts";
import * as invariants from "./invariants.ts";
import * as ledger from "./ledger.ts";
import * as bodyGuards from "./programs/body_guards.ts";
import {
  BAD_RUN_INPUT_BUILD,
  BAD_STEP_INPUT_BUILD,
  BUILD_VARIABLE,
  CHANGED_INPUT_BUILD,
  COMPATIBLE_OUTPUT_BUILD,
  DEFAULT_NOTE,
  Decision,
  EARLY_RETURN_BUILD,
  FIRST_BUILD,
  FIXED_BUILD,
  INTAKE_QUEUE_NAME,
  OUTPUT_CHANGED_BUILD,
  REORDERED_BUILD,
  program,
  type Claim,
  type Paid,
} from "./programs/claim_flow.ts";
import * as endingPoison from "./programs/ending_poison.ts";

const MODES = ["isolated", "shared_async"] as const;
const END_BOUND = H.Duration.seconds(60);
const DEADLINE_OF_R4 = H.Duration.seconds(30);

/** The deadline of R4: above the time from its start to its quarantine by build 2, so that it is quarantined first and
 * reaches the deadline after. */
const R1 = "R1";
const R2 = "R2";
const R3 = "R3";
const R4 = "R4";
const R5 = "R5";
const R6 = "R6";
const PAST_BOTH_STEPS = [R1, R2, R4] as const;

describe("VER-02 a reorder quarantines the runs past it and a fixed build and an unblock restore them", () => {
  for (const mode of MODES) {
    test(`ver_02_a_reorder_quarantines_the_runs_past_it_and_a_fixed_build_and_an_unblock_restores_them [${mode}]`, async () => {
      await harness.withScenario("ver02_claims", async ({ url, workers: manager }) => {
        const builds = new Map<number, ReturnType<typeof program>>();

        for (const build of [FIRST_BUILD, REORDERED_BUILD, FIXED_BUILD, CHANGED_INPUT_BUILD]) {
          builds.set(build, program(mode, build));
        }

        const first = helpersH.must(builds.get(FIRST_BUILD), "missing first build");
        const reordered = helpersH.must(builds.get(REORDERED_BUILD), "missing reordered build");
        const changed = helpersH.must(builds.get(CHANGED_INPUT_BUILD), "missing changed-input build");
        const locator = `claim_flow:${mode}`;

        const worker = (name: string, build: number): harness.WorkerProcess =>
          manager.start(locator, { name, env: { [BUILD_VARIABLE]: String(build) } });

        await harness.openApp(first.definitions, url, async (app) => {
          await harness.openApp(reordered.definitions, url, async (appReordered) => {
            await harness.openApp(changed.definitions, url, async (appChanged) => {
              const w1 = worker("build1", FIRST_BUILD);
              const build1Id = await helpersH.liveWorkerId(app, w1.pid);
              const runs = new Map<string, H.DurableRunRef<Claim, Paid, never>>();

              for (const claim of [R1, R2]) {
                runs.set(claim, await helpersH.startWorkflow(app, first.claimFlow, { claimId: claim }));
              }

              runs.set(
                R4,
                await helpersH.startWorkflow(app, first.claimFlow, { claimId: R4 }, { deadline: DEADLINE_OF_R4 }),
              );

              for (const claim of PAST_BOTH_STEPS) {
                await helpersH.waitSuspendedIn(app, helpersH.must(runs.get(claim), `missing ${claim}`), "WAIT_FOR_FIRST", {
                  what: `${claim} waiting for its decision`,
                });
              }

              // R3 stops in front of intake: its step is a task run that waits on the paused intake queue.
              const paused = await app.queues.pause(INTAKE_QUEUE_NAME, { reason: "hold R3 in front of intake" });

              assert.equal(paused.kind, "APPLIED", JSON.stringify(paused));
              runs.set(R3, await helpersH.startWorkflow(app, first.claimFlow, { claimId: R3 }));
              await helpersH.waitSuspendedIn(app, helpersH.must(runs.get(R3), `missing ${R3}`), "TASK", {
                what: "R3 waiting for its intake step",
              });
              // R6 also stands in front of intake: its journal ends at step 1 when replayTest reads it.
              runs.set(R6, await helpersH.startWorkflow(app, first.claimFlow, { claimId: R6 }));
              await helpersH.waitSuspendedIn(app, helpersH.must(runs.get(R6), `missing ${R6}`), "TASK", {
                what: "R6 waiting for its intake step",
              });
              await helpersH.waitBodyKeys(url, "review", new Set(PAST_BOTH_STEPS));

              // build 2 reorders steps 2 and 3: replayTest names the three runs whose journals reach step 2, with the
              // first difference, and not R3, whose journal ends in step 1.
              const replay = await appReordered.ops.replayTest({ maxRuns: 100 });

              // guarantee: D32p
              assert.equal(replay.kind, "REPLAY_FOUND_PROBLEMS", JSON.stringify(replay));

              if (replay.kind !== "REPLAY_FOUND_PROBLEMS") {
                throw new Error(`replayTest found no problem: ${JSON.stringify(replay)}`);
              }

              // guarantee: D44p
              assert.equal(replay.groups.length, 1, JSON.stringify(replay.groups));
              const group = helpersH.must(replay.groups[0], "missing replay group");

              // guarantee: C25p
              assert.equal(group.workflowName, "ver02_claim_flow", JSON.stringify(group));
              // guarantee: C27p
              assert.equal(group.workflowVersion, 1, JSON.stringify(group));
              // guarantee: R45p
              assert.equal(group.total, 3, JSON.stringify(group));
              // guarantee: R40p
              assert.ok(
                helpersH.sameIdSet(
                  group.runs,
                  PAST_BOTH_STEPS.map((claim) => helpersH.must(runs.get(claim), `missing ${claim}`).id),
                ),
                JSON.stringify(group.runs.map((run) => run.toText())),
              );
              // guarantee: C27p
              assert.ok(
                !group.runs.some((run) => invariants.isSameId(run, helpersH.must(runs.get(R6), `missing ${R6}`).id)),
                JSON.stringify(group.runs.map((run) => run.toText())),
              );
              // guarantee: R41p
              assert.ok(group.firstDifference.includes("step 2"), group.firstDifference);
              // guarantee: X12p
              assert.ok(group.firstDifference.includes("ver02_assess"), group.firstDifference);
              assert.ok(group.firstDifference.includes("ver02_review"), group.firstDifference);

              await w1.terminate();
              const w2 = worker("build2", REORDERED_BUILD);
              const build2Id = await helpersH.liveWorkerId(app, w2.pid);

              // A suspended run replays when something wakes it: the decision of the adjuster does. Build 2 replays the
              // three runs and quarantines each at step 2; the decisions stay buffered.
              for (const claim of PAST_BOTH_STEPS) {
                const sent = await app.signal(
                  helpersH.must(runs.get(claim), `missing ${claim}`),
                  Decision,
                  { adjuster: `adjuster-${claim}` },
                  { matchKey: claim },
                );

                assert.equal(sent.kind, "SIGNALED", `${claim}: ${JSON.stringify(sent)}`);
              }

              const quarantines = new Map<string, H.Quarantine>();

              for (const claim of PAST_BOTH_STEPS) {
                const quarantine = await helpersH.waitQuarantined(
                  app,
                  helpersH.must(runs.get(claim), `missing ${claim}`),
                  { what: `${claim} quarantined by build 2` },
                );

                // guarantee: D31p
                assert.equal(quarantine.reason, "JOURNAL_MISMATCH", JSON.stringify(quarantine));
                // guarantee: D31p
                assert.ok(quarantine.detail.includes("step 2"), JSON.stringify(quarantine));
                quarantines.set(claim, quarantine);
              }

              assert.equal(
                await helpersH.quarantineOf(app, helpersH.must(runs.get(R3), `missing ${R3}`)),
                undefined,
                "R3 was quarantined",
              );

              const firstDetail = helpersH.must(quarantines.get(R1), "missing R1 quarantine").detail;

              for (const claim of PAST_BOTH_STEPS) {
                assert.equal(helpersH.must(quarantines.get(claim), `missing ${claim} quarantine`).detail, firstDetail);
              }

              // deadline_where while_quarantined: R4 stays quarantined until its deadline passes and ends DEADLINE_PASSED.
              await checkDeadlineEnd(app, helpersH.must(runs.get(R4), `missing ${R4}`));

              // Hold R3 paused, so only R6 (not reported by replayTest) runs steps 2 and 3 on build 2.
              const heldR3 = await app.pause(helpersH.must(runs.get(R3), `missing ${R3}`), { reason: "hold R3 for build 3" });

              assert.equal(heldR3.kind, "APPLIED", JSON.stringify(heldR3));
              const onBuild2 = await app.queues.resume(INTAKE_QUEUE_NAME, { reason: "R6 may run on build 2" });

              assert.equal(onBuild2.kind, "APPLIED", JSON.stringify(onBuild2));
              const r6 = helpersH.must(runs.get(R6), `missing ${R6}`);

              await helpersH.waitSuspendedIn(app, r6, "WAIT_FOR_FIRST", { what: "R6 waiting for its decision on build 2" });
              const sentR6 = await app.signal(r6, Decision, { adjuster: `adjuster-${R6}` }, { matchKey: R6 });

              assert.equal(sentR6.kind, "SIGNALED", JSON.stringify(sentR6));
              const endR6 = await helpersH.waitForEnd(app, r6, { bound: END_BOUND });

              assert.deepEqual(endR6, { kind: "COMPLETED", value: { claimId: R6, adjuster: `adjuster-${R6}` } });
              const r6Events = await invariants.history(app, r6);

              // guarantee: C27p
              assert.deepEqual(invariants.eventsOf(r6Events, "WORKFLOW_RUN_QUARANTINED_EVENT"), [], `run that replay test did not report: ${R6}`);
              // guarantee: C27p
              assert.ok(
                invariants.eventsOf(r6Events, "WAKE_UP_ENDED_EVENT").some((event) => invariants.isSameId(event.worker, build2Id)),
                `run that replay test did not report: ${JSON.stringify(r6Events.map((entry) => entry.event.kind))}`,
              );

              // build 3 is the fix: the order of build 1. The operator unblocks R1 and R2 with their current quarantine
              // ids; their buffered decisions complete them. A second unblock with the same id is refused.
              await w2.terminate();
              const w3 = worker("build3", FIXED_BUILD);
              const build3Id = await helpersH.liveWorkerId(app, w3.pid);

              for (const claim of [R1, R2]) {
                const run = helpersH.must(runs.get(claim), `missing ${claim}`);
                const quarantine = helpersH.must(quarantines.get(claim), `missing ${claim} quarantine`);

                const unblocked = await app.unblock(run, {
                  quarantine: quarantine.id,
                  reason: `build 3 fixes the order: ${claim}`,
                });

                assert.equal(unblocked.kind, "APPLIED", `${claim}: ${JSON.stringify(unblocked)}`);

                const again = await app.unblock(run, {
                  quarantine: quarantine.id,
                  reason: `again ${claim}`,
                });

                assert.equal(again.kind, "NOT_APPLIED", `${claim}: ${JSON.stringify(again)}`);

                if (again.kind === "NOT_APPLIED") {
                  const reasonKind = (again.reason as { readonly kind: string }).kind;

                  assert.ok(
                    reasonKind === "NOT_QUARANTINED" || reasonKind === "RUN_ALREADY_ENDED",
                    `${claim}: ${JSON.stringify(again)}`,
                  );
                }
              }

              // R3 goes on: R3 runs its whole journal on build 3.
              const resumed = await app.resume(helpersH.must(runs.get(R3), `missing ${R3}`), { reason: "R3 may run on build 3" });

              assert.equal(resumed.kind, "APPLIED", JSON.stringify(resumed));
              runs.set(R5, await helpersH.startWorkflow(app, first.claimFlow, { claimId: R5 }));

              for (const claim of [R1, R2]) {
                const end = await helpersH.waitForEnd(app, helpersH.must(runs.get(claim), `missing ${claim}`), {
                  bound: END_BOUND,
                });

                assert.deepEqual(
                  end,
                  { kind: "COMPLETED", value: { claimId: claim, adjuster: `adjuster-${claim}` } },
                  `${claim}: ${JSON.stringify(end)}`,
                );
              }

              await helpersH.waitSuspendedIn(app, helpersH.must(runs.get(R5), `missing ${R5}`), "WAIT_FOR_FIRST", {
                what: "R5 waiting for its decision on build 3",
              });
              await helpersH.waitSuspendedIn(app, helpersH.must(runs.get(R3), `missing ${R3}`), "WAIT_FOR_FIRST", {
                what: "R3 waiting for its decision",
              });

              const sentR3 = await app.signal(
                helpersH.must(runs.get(R3), `missing ${R3}`),
                Decision,
                { adjuster: `adjuster-${R3}` },
                { matchKey: R3 },
              );

              assert.equal(sentR3.kind, "SIGNALED", JSON.stringify(sentR3));

              const endR3 = await helpersH.waitForEnd(app, helpersH.must(runs.get(R3), `missing ${R3}`), {
                bound: END_BOUND,
              });

              assert.deepEqual(
                endR3,
                { kind: "COMPLETED", value: { claimId: R3, adjuster: `adjuster-${R3}` } },
                JSON.stringify(endR3),
              );

              // build 4 changes the input of assess: replayTest names R5, and its next wake-up quarantines it
              // STEP_INPUT_CHANGED. The operator cancels it.
              const changedReplay = await appChanged.ops.replayTest({ maxRuns: 100 });

              assert.equal(changedReplay.kind, "REPLAY_FOUND_PROBLEMS", JSON.stringify(changedReplay));

              if (changedReplay.kind !== "REPLAY_FOUND_PROBLEMS") {
                throw new Error(`changed-input replayTest found no problem: ${JSON.stringify(changedReplay)}`);
              }

              assert.equal(changedReplay.groups.length, 1, JSON.stringify(changedReplay.groups));
              const changedGroup = helpersH.must(changedReplay.groups[0], "missing changed replay group");

              assert.ok(
                helpersH.sameIdSet(changedGroup.runs, [helpersH.must(runs.get(R5), `missing ${R5}`).id]),
                JSON.stringify(changedGroup.runs.map((run) => run.toText())),
              );
              assert.equal(changedGroup.total, 1, JSON.stringify(changedGroup));

              await w3.terminate();
              const w4 = worker("build4", CHANGED_INPUT_BUILD);
              const build4Id = await helpersH.liveWorkerId(app, w4.pid);

              const sentR5 = await app.signal(
                helpersH.must(runs.get(R5), `missing ${R5}`),
                Decision,
                { adjuster: `adjuster-${R5}` },
                { matchKey: R5 },
              );

              assert.equal(sentR5.kind, "SIGNALED", JSON.stringify(sentR5));

              const r5Quarantine = await helpersH.waitQuarantined(
                app,
                helpersH.must(runs.get(R5), `missing ${R5}`),
                { what: "R5 quarantined by build 4" },
              );

              assert.equal(r5Quarantine.reason, "STEP_INPUT_CHANGED", JSON.stringify(r5Quarantine));
              // The detail names the changed field, and no value of it.
              // guarantee: D31p
              assert.equal(
                r5Quarantine.detail,
                'step 2: the task step "ver02_assess" has another input than in the record. Changed: rules.',
                JSON.stringify(r5Quarantine),
              );
              const r5Run = helpersH.must(runs.get(R5), `missing ${R5}`);

              const cancelled = await app.cancel(r5Run, {
                runningSteps: "STOP_RUNNING_STEPS",
                reason: "the input changed",
              });

              assert.equal(cancelled.kind, "APPLIED", JSON.stringify(cancelled));

              const r5End = await helpersH.waitForEnd(app, r5Run, { bound: END_BOUND });

              assert.equal(r5End.kind, "NOT_COMPLETED", JSON.stringify(r5End));
              await invariants.checkWorkflowNotCompleted(app, r5Run, "CANCELLED", "CANCELLED", "CANCELLED_BY_OPERATOR");

              // outcome_everywhere.
              const ends: [invariants.AnyWorkflowRunRef, unknown][] = [];

              for (const claim of [R1, R2, R3, R6]) {
                const run = helpersH.must(runs.get(claim), `missing ${claim}`);
                const end = await invariants.waitWorkflow(app, run, H.Duration.microseconds(0));

                assert.deepEqual(
                  end,
                  { kind: "COMPLETED", value: { claimId: claim, adjuster: `adjuster-${claim}` } },
                  `${claim}: ${JSON.stringify(end)}`,
                );
                await invariants.checkWorkflowEnd(app, run, "COMPLETED", end);
                ends.push([run, end]);
              }

              await helpers.checkFreshAppReads(first.definitions, url, ends);

              // history: R1 and R2 quarantined once (JOURNAL_MISMATCH), no step record until the unblock, then unblocked
              // once; R3 never quarantined; R4 quarantined once and ended by its deadline; R5 quarantined by the changed
              // input.
              for (const claim of [R1, R2]) {
                const run = helpersH.must(runs.get(claim), `missing ${claim}`);
                const quarantine = helpersH.must(quarantines.get(claim), `missing ${claim} quarantine`);
                const events = await invariants.history(app, run);
                const held = invariants.eventsOf(events, "WORKFLOW_RUN_QUARANTINED_EVENT");

                // guarantee: G21
                assert.equal(held.length, 1, `${claim}: ${JSON.stringify(held)}`);
                const onlyHeld = helpersH.must(held[0], `missing quarantine event of ${claim}`);

                assert.equal(onlyHeld.reason, "JOURNAL_MISMATCH", `${claim}: ${JSON.stringify(onlyHeld)}`);
                assert.ok(invariants.isSameId(onlyHeld.quarantineId, quarantine.id), `${claim}: quarantine id differs`);

                const between = await helpersH.eventsBetweenQuarantineAndUnblock(app, run, quarantine.id);

                assert.ok(
                  !between.some((event) => event.kind === "STEP_RECORDED_EVENT"),
                  `${claim}: a step record stood between quarantine and unblock`,
                );

                const causes = await invariants.stateCauses(app, run);

                // guarantee: G21
                assert.equal(causes.filter((cause) => cause === "UNBLOCKED_BY_OPERATOR").length, 1, `${claim}: ${JSON.stringify(causes)}`);
                await invariants.checkSignalsOnce(
                  app,
                  run,
                  [["DELIVERED", invariants.SignalResolution.CONSUMED]],
                );
              }

              const r3Events = await invariants.history(app, helpersH.must(runs.get(R3), `missing ${R3}`));

              assert.deepEqual(invariants.eventsOf(r3Events, "WORKFLOW_RUN_QUARANTINED_EVENT"), []);
              assert.ok(
                !(await invariants.stateCauses(app, helpersH.must(runs.get(R3), `missing ${R3}`))).includes("UNBLOCKED_BY_OPERATOR"),
                "R3 was unblocked",
              );

              const r4Held = invariants.eventsOf(
                await invariants.history(app, helpersH.must(runs.get(R4), `missing ${R4}`)),
                "WORKFLOW_RUN_QUARANTINED_EVENT",
              );

              assert.deepEqual(r4Held.map((event) => event.reason), ["JOURNAL_MISMATCH"]);

              const r5Held = invariants.eventsOf(
                await invariants.history(app, helpersH.must(runs.get(R5), `missing ${R5}`)),
                "WORKFLOW_RUN_QUARANTINED_EVENT",
              );

              assert.deepEqual(r5Held.map((event) => event.reason), ["STEP_INPUT_CHANGED"]);

              // The wake-ups: build 2 quarantined R1, build 3 replayed it after the unblock, build 4 quarantined R5.
              for (const claim of [R1, R2]) {
                const events = await invariants.history(app, helpersH.must(runs.get(claim), `missing ${claim}`));
                const workersOn = invariants.eventsOf(events, "WAKE_UP_ENDED_EVENT").map((event) => event.worker);
                const last = workersOn[workersOn.length - 1];

                assert.ok(last !== undefined, `${claim}: no wake-up`);
                assert.ok(invariants.isSameId(last, build3Id), `${claim}: last wake-up is not build 3`);
                assert.ok(workersOn.some((worker) => invariants.isSameId(worker, build2Id)), `${claim}: no build 2 wake-up`);
                assert.ok(workersOn.some((worker) => invariants.isSameId(worker, build1Id)), `${claim}: no build 1 wake-up`);
              }

              const r5Workers = invariants.eventsOf(
                await invariants.history(app, helpersH.must(runs.get(R5), `missing ${R5}`)),
                "WAKE_UP_ENDED_EVENT",
              ).map((event) => event.worker);

              const r5Last = r5Workers[r5Workers.length - 1];

              assert.ok(r5Last !== undefined, "R5: no wake-up");
              assert.ok(invariants.isSameId(r5Last, build4Id), "R5: last wake-up is not build 4");

              // effects_once, bodies_bounded: every step body of every run ran once; the quarantined runs ran no body
              // again.
              const claims = [R1, R2, R3, R4, R5, R6];

              await invariants.checkEffectsOnce(url, {
                intake: new Set(claims),
                assess: new Set(claims),
                review: new Set(claims),
                pay: new Set([R1, R2, R3, R6]),
              });
              const starts: helpersH.ExpectedBodyStart[] = [];

              for (const body of ["intake", "assess", "review"]) {
                for (const claim of claims) {
                  starts.push({ body, key: claim, count: 1 });
                }
              }

              for (const claim of [R1, R2, R3, R6]) {
                starts.push({ body: "pay", key: claim, count: 1 });
              }

              await helpersH.checkBodyStarts(url, starts);
              await checkAttemptsOfEveryStep(app, url, first, runs);
              await invariants.checkNoStuckRun(app);

              const replayReport = (replay as unknown as {
                readonly report?: {
                  readonly tested: number;
                  readonly notTested: number;
                  readonly couldNotTest: readonly unknown[];
                };
              }).report;

              assert.ok(replayReport !== undefined, "ReplayFoundProblems has no report");

              if (replayReport === undefined) {
                throw new Error("ReplayFoundProblems has no report");
              }

              assert.equal(replayReport.tested, 5, JSON.stringify(replayReport));
              assert.equal(replayReport.notTested, 0, JSON.stringify(replayReport));
              assert.deepEqual(replayReport.couldNotTest, [], JSON.stringify(replayReport));
            });
          });
        });
      });
    }, 360_000);
  }
});

describe("VER-02 a body that returns over recorded steps quarantines with JOURNAL_MISMATCH", () => {
  for (const mode of MODES) {
    test(`ver_02_a_body_that_returns_over_recorded_steps_quarantines_with_journal_mismatch [${mode}]`, async () => {
      await harness.withScenario("ver02_early_return", async ({ url, workers: manager }) => {
        const first = program(mode, FIRST_BUILD);
        const early = program(mode, EARLY_RETURN_BUILD);
        const locator = `claim_flow:${mode}`;

        const worker = (name: string, build: number): harness.WorkerProcess =>
          manager.start(locator, { name, env: { [BUILD_VARIABLE]: String(build) } });

        await harness.openApp(first.definitions, url, async (app) => {
          await harness.openApp(early.definitions, url, async (appEarly) => {
            const w1 = worker("build1", FIRST_BUILD);

            await helpersH.liveWorkerId(app, w1.pid);
            const started = await harness.whenRangeOpen(() => app.start(first.claimFlow, { claimId: "R6" }));

            assert.equal(started.kind, "STARTED", JSON.stringify(started));

            if (started.kind !== "STARTED") {
              throw new Error(JSON.stringify(started));
            }

            const run = started.run;

            await helpersH.waitSuspendedIn(app, run, "WAIT_FOR_FIRST", { what: "R6 waiting for its decision" });
            await helpersH.waitBodyKeys(url, "review", new Set(["R6"]));
            await w1.terminate();
            const w2 = worker("build5", EARLY_RETURN_BUILD);

            await helpersH.liveWorkerId(app, w2.pid);
            const sent = await app.signal(run, Decision, { adjuster: "early" }, { matchKey: "R6" });

            assert.equal(sent.kind, "SIGNALED", JSON.stringify(sent));

            const held = await helpersH.waitQuarantined(app, run, {
              what: "R6 quarantined by the body that returns early",
            });

            // guarantee: D37p
            assert.equal(held.reason, "JOURNAL_MISMATCH", JSON.stringify(held));
            assert.equal(
              held.detail,
              'step 2: the code returned at step 2, where the record has the task step "ver02_assess"',
              held.detail,
            );

            const cancelled = await app.cancel(run, {
              runningSteps: "STOP_RUNNING_STEPS",
              reason: "scenario end",
            });

            assert.equal(cancelled.kind, "APPLIED", JSON.stringify(cancelled));
            const end = await helpersH.waitForEnd(app, run, { bound: END_BOUND });

            assert.equal(end.kind, "NOT_COMPLETED", JSON.stringify(end));
            await invariants.checkWorkflowNotCompleted(app, run, "CANCELLED", "CANCELLED", "CANCELLED_BY_OPERATOR");
            await invariants.checkEffectsOnce(url, {
              intake: new Set(["R6"]),
              assess: new Set(["R6"]),
              review: new Set(["R6"]),
            });
            await invariants.checkBodyStarts(url, {
              [invariants.pairKey("intake", "R6")]: 1,
              [invariants.pairKey("assess", "R6")]: 1,
              [invariants.pairKey("review", "R6")]: 1,
            });
            await invariants.checkNoStuckRun(app);
            void appEarly;
          });
        });
      });
    }, 180_000);
  }
});

async function checkDeadlineEnd(app: H.Horsies, run: invariants.AnyWorkflowRunRef): Promise<void> {
  const waited = await helpersH.waitForEnd(app, run, { bound: END_BOUND });

  assert.equal(waited.kind, "NOT_COMPLETED", JSON.stringify(waited));
  await invariants.checkWorkflowNotCompleted(
    app,
    run,
    "DEADLINE_PASSED",
    "DEADLINE_PASSED",
    "WORKFLOW_RUN_DEADLINE_PASSED",
  );
}

async function checkAttemptsOfEveryStep(
  app: H.Horsies,
  url: string,
  first: ReturnType<typeof program>,
  runs: ReadonlyMap<string, H.DurableRunRef<Claim, Paid, never>>,
): Promise<void> {
  const attempts: helpersH.ExpectedAttemptRun[] = [];


  const definitions = new Map<string, H.TaskDefinition<any, any, never>>([
    ["intake", first.intake],
    ["assess", first.assess],
    ["review", first.review],
  ]);

  for (const [claim, run] of runs) {
    // R6 ran steps 2 and 3 on the reordered build.
    const numbers = new Map<string, number>(
      claim === R6 ? [["intake", 1], ["review", 2], ["assess", 3]] : [["intake", 1], ["assess", 2], ["review", 3]],
    );

    for (const [body, number] of numbers) {
      const definition = helpersH.must(definitions.get(body), `missing definition of ${body}`);
      const refs = await helpersH.taskRunRefs(app, run, definition, [number]);

      attempts.push({ body, key: claim, run: helpersH.must(refs[0], `step ${String(number)} of ${claim} made no run`) });
    }

    if (claim === R1 || claim === R2 || claim === R3 || claim === R6) {
      const refs = await helpersH.taskRunRefs(app, run, first.pay, [5]);

      attempts.push({ body: "pay", key: claim, run: helpersH.must(refs[0], `pay step of ${claim} made no run`) });
    }
  }

  await helpersH.checkAttemptsMatchLedger(app, url, attempts);
}

async function cancelQuarantined(
  app: H.Horsies,
  run: invariants.AnyWorkflowRunRef,
  reason: string,
): Promise<void> {
  const cancelled = await app.cancel(run, { runningSteps: "STOP_RUNNING_STEPS", reason });

  assert.equal(cancelled.kind, "APPLIED", JSON.stringify(cancelled));
  const end = await helpers.waitForEnd(app, run, { bound: END_BOUND });

  assert.equal(end.kind, "NOT_COMPLETED", JSON.stringify(end));
}

describe("VER-02 a changed stored outcome type is reported by checkLive and quarantines RECORD_UNREADABLE", () => {
  for (const mode of MODES) {
    test(`ver_02_a_changed_stored_outcome_type_is_reported_by_check_live [${mode}]`, async () => {
      await harness.withScenario("ver02_stored_outcome_check_live", async ({ url, workers: manager }) => {
        const first = program(mode, FIRST_BUILD);
        const changed = program(mode, OUTPUT_CHANGED_BUILD);
        const locator = `claim_flow:${mode}`;

        const worker = (name: string, build: number): harness.WorkerProcess =>
          manager.start(locator, { name, env: { [BUILD_VARIABLE]: String(build) } });

        await harness.openApp(first.definitions, url, async (app) => {
          await harness.openApp(changed.definitions, url, async (appChanged) => {
            const w1 = worker("build1", FIRST_BUILD);

            await helpersH.liveWorkerId(app, w1.pid);
            const started = await harness.whenRangeOpen(() => app.start(first.claimFlow, { claimId: "R7" }));

            assert.equal(started.kind, "STARTED", JSON.stringify(started));

            if (started.kind !== "STARTED") {
              throw new Error(JSON.stringify(started));
            }

            const run = started.run;

            await helpersH.waitSuspendedIn(app, run, "WAIT_FOR_FIRST", { what: "R7 waiting for its decision" });
            await helpers.waitBodyKeys(url, "assess", new Set(["R7"]));
            await w1.terminate();
            const w2 = worker("build6", OUTPUT_CHANGED_BUILD);

            await helpersH.liveWorkerId(app, w2.pid);
            const live = await appChanged.ops.checkLive();
            const problems = live.kind === "LIVE_CHECK_FOUND_PROBLEMS" ? live.problems : [];
            const changedProblem = problems.find((problem) => problem.code === "STORED_OUTCOME_TYPE_CHANGED");

            // guarantee: C19p
            assert.ok(changedProblem !== undefined && changedProblem.severity === "PROBLEM", JSON.stringify(live));
            assert.equal(changedProblem.subject.text, "workflow ver02_claim_flow version 1 step ver02_assess");

            const cancelled = await app.cancel(run, {
              runningSteps: "STOP_RUNNING_STEPS",
              reason: "scenario end",
            });

            assert.equal(cancelled.kind, "APPLIED", JSON.stringify(cancelled));
            const end = await helpers.waitForEnd(app, run, { bound: END_BOUND });

            assert.equal(end.kind, "NOT_COMPLETED", JSON.stringify(end));
            await invariants.checkNoStuckRun(app);
          });
        });
      });
    }, 180_000);

    test(`ver_02_a_changed_stored_outcome_type_quarantines_record_unreadable [${mode}]`, async () => {
      await harness.withScenario("ver02_stored_outcome_unreadable", async ({ url, workers: manager }) => {
        const first = program(mode, FIRST_BUILD);
        const locator = `claim_flow:${mode}`;

        const worker = (name: string, build: number): harness.WorkerProcess =>
          manager.start(locator, { name, env: { [BUILD_VARIABLE]: String(build) } });

        await harness.openApp(first.definitions, url, async (app) => {
          const w1 = worker("build1", FIRST_BUILD);

          await helpersH.liveWorkerId(app, w1.pid);
          const started = await harness.whenRangeOpen(() => app.start(first.claimFlow, { claimId: "R7" }));

          assert.equal(started.kind, "STARTED", JSON.stringify(started));

          if (started.kind !== "STARTED") {
            throw new Error(JSON.stringify(started));
          }

          const run = started.run;

          await helpersH.waitSuspendedIn(app, run, "WAIT_FOR_FIRST", { what: "R7 waiting for its decision" });
          await helpers.waitBodyKeys(url, "assess", new Set(["R7"]));
          await w1.terminate();
          const w2 = worker("build6", OUTPUT_CHANGED_BUILD);

          await helpersH.liveWorkerId(app, w2.pid);
          const sent = await app.signal(run, Decision, { adjuster: "changed" }, { matchKey: "R7" });

          assert.equal(sent.kind, "SIGNALED", JSON.stringify(sent));

          const held = await helpersH.waitQuarantined(app, run, {
            what: "R7 quarantined by the changed stored outcome type",
          });

          assert.equal(held.reason, "RECORD_UNREADABLE", JSON.stringify(held));
          assert.ok(held.detail.includes("extra"), held.detail);

          const cancelled = await app.cancel(run, {
            runningSteps: "STOP_RUNNING_STEPS",
            reason: "scenario end",
          });

          assert.equal(cancelled.kind, "APPLIED", JSON.stringify(cancelled));
          const end = await helpers.waitForEnd(app, run, { bound: END_BOUND });

          assert.equal(end.kind, "NOT_COMPLETED", JSON.stringify(end));
          await invariants.checkNoStuckRun(app);
        });
      });
    }, 180_000);
  }
});

describe("VER-02 body guards and the cancelled run quarantined while ending", () => {
  for (const mode of MODES) {
    test(`ver_02_concurrent_journal_calls_and_a_swallowed_suspend_quarantine_the_run [${mode}]`, async () => {
      await harness.withScenario("ver02_body_guards", async ({ url, workers }) => {
        const prog = bodyGuards.program(mode);
        const locator = `body_guards:${mode}`;
        const worker = workers.start(locator, { name: "w1" });

        await harness.openApp(prog.definitions, url, async (app) => {
          await helpersH.liveWorkerId(app, worker.pid);

          const started = await harness.whenRangeOpen(() =>
            app.start(prog.concurrent, { label: "concurrent" })
          );

          assert.equal(started.kind, "STARTED", JSON.stringify(started));

          if (started.kind !== "STARTED") {
            return;
          }

          const concurrent = started.run;

          const held = await helpersH.waitQuarantined(app, concurrent, {
            what: "the concurrent journal calls quarantined the run",
          });

          assert.equal(held.reason, "WORKFLOW_CODE_RAISED", JSON.stringify(held));
          // guarantee: D38p
          assert.ok(held.detail.toLowerCase().includes("another context call"), held.detail);
          await cancelQuarantined(app, concurrent, "scenario end concurrent");
          await invariants.checkNoStuckRun(app);

          const swallowStarted = await harness.whenRangeOpen(() =>
            app.start(prog.swallow, { label: "swallow" })
          );

          assert.equal(swallowStarted.kind, "STARTED", JSON.stringify(swallowStarted));

          if (swallowStarted.kind !== "STARTED") {
            return;
          }

          const swallow = swallowStarted.run;

          const swallowHeld = await helpersH.waitQuarantined(app, swallow, {
            what: "the swallowed suspend quarantined the run",
          });

          assert.equal(swallowHeld.reason, "DURABLE_SUSPEND_SWALLOWED", JSON.stringify(swallowHeld));
          await cancelQuarantined(app, swallow, "scenario end swallow");
          await invariants.checkNoStuckRun(app);
        });
      });
    }, 180_000);

    test(`ver_02_a_dynamic_target_missing_from_the_derived_lists_quarantines_before_a_write [${mode}]`, async () => {
      await harness.withScenario("ver02_body_guards_target", async ({ url, workers }) => {
        const prog = bodyGuards.program(mode);
        const locator = `body_guards:${mode}`;
        const worker = workers.start(locator, { name: "w1" });

        await harness.openApp(prog.definitions, url, async (app) => {
          await helpersH.liveWorkerId(app, worker.pid);

          const started = await harness.whenRangeOpen(() =>
            app.start(prog.undeclared, { label: "undeclared" })
          );

          assert.equal(started.kind, "STARTED", JSON.stringify(started));

          if (started.kind !== "STARTED") {
            return;
          }

          const undeclared = started.run;

          const held = await helpersH.waitQuarantined(app, undeclared, {
            what: "the undeclared step target quarantined the run",
          });

          // guarantee: D65p
          assert.equal(held.reason, "STEP_NOT_IN_DEFINITIONS", JSON.stringify(held));
          assert.ok(held.detail.includes("ver02_guard_step"), held.detail);
          const steps = await invariants.steps(app, undeclared);

          assert.deepEqual(steps, [], JSON.stringify(steps));
          assert.deepEqual(await ledger.bodyStarts(url, "guard_step"), [], JSON.stringify(await ledger.bodyStarts(url, "guard_step")));
          await cancelQuarantined(app, undeclared, "scenario end undeclared");
          await invariants.checkNoStuckRun(app);
        });
      });
    }, 180_000);

    test(`ver_02_a_cancelled_run_quarantined_while_ending_runs_its_end_hook_after_the_final_end [${mode}]`, async () => {
      await harness.withScenario("ver02_ending_poison", async ({ url, workers }) => {
        const prog = endingPoison.program(mode);
        const locator = `ending_poison:${mode}`;
        const worker = workers.start(locator, { name: "w1" });

        await harness.openApp(prog.definitions, url, async (app) => {
          await helpersH.liveWorkerId(app, worker.pid);

          const started = await harness.whenRangeOpen(() =>
            app.start(prog.poison, { label: endingPoison.LABEL })
          );

          assert.equal(started.kind, "STARTED", JSON.stringify(started));

          if (started.kind !== "STARTED") {
            return;
          }

          const run = started.run;

          await harness.waitUntil(
            async () => {
              const starts = await ledger.bodyStarts(url, "ending_poison");

              return starts.some((start) => start.key === endingPoison.LABEL) ? true : undefined;
            },
            { bound: harness.STEP_BOUND, what: "the ending poison inline step at its gate" },
          );

          const cancelled = await app.cancel(run, {
            runningSteps: "LET_RUNNING_STEPS_FINISH",
            reason: "r29p: let the running step finish",
          });

          assert.equal(cancelled.kind, "APPLIED", JSON.stringify(cancelled));
          await harness.waitUntil(
            async () => {
              const state = await app.state(run);

              assert.equal(state.kind, "FOUND", JSON.stringify(state));

              return state.kind === "FOUND" && state.value.state.kind === "OPEN" && state.value.state.code === "ENDING"
                ? true
                : undefined;
            },
            { bound: harness.STEP_BOUND, what: "the cancelled run ENDING while its inline step runs" },
          );
          const refusedEnding = await app.signal(run, endingPoison.EndingNote, { text: "too-late" });

          // guarantee: R14p
          assert.equal(
            helpers.signalAnswer(refusedEnding),
            "SIGNAL_REFUSED_WORKFLOW_RUN_ENDING",
            `the ending run took the signal: ${JSON.stringify(refusedEnding)}`,
          );
          // guarantee: R19p
          // guarantee: D66p
          assert.deepEqual(await ledger.bodyStarts(url, "ending_hook"), [], "the run end hook started while the run was ending");
          await ledger.openGate(url, endingPoison.GATE);

          const status = await harness.waitUntil(
            async () => {
              const state = await app.state(run);

              assert.equal(state.kind, "FOUND", JSON.stringify(state));

              if (state.kind !== "FOUND") {
                return undefined;
              }

              const held = state.value.state;

              return held.kind === "QUARANTINED" && held.code === "QUARANTINED_WHILE_ENDING" ? held : undefined;
            },
            { bound: harness.STEP_BOUND, what: "the run quarantined while ending" },
          );

          // guarantee: R29p
          assert.equal(status.quarantine.reason, "WAKE_UP_CRASH_LIMIT_REACHED", JSON.stringify(status));
          assert.deepEqual(
            await ledger.bodyStarts(url, "ending_hook"),
            [],
            "the run end hook started while quarantined while ending",
          );

          const hookRunsWhileHeld = await app.ops.listRuns(H.RunFilter.taskRuns({ task: prog.hook }), {
            pageSize: invariants.PAGE_SIZE,
          });

          // A hook that starts in the quarantine transaction is a task run at once, before any body starts.
          assert.equal(hookRunsWhileHeld.kind, "FOUND", JSON.stringify(hookRunsWhileHeld));

          if (hookRunsWhileHeld.kind === "FOUND") {
            // guarantee: R29p
            assert.deepEqual(hookRunsWhileHeld.value.items, [], `end hook of the held run: ${JSON.stringify(hookRunsWhileHeld)}`);
          }

          const unblocked = await app.unblock(run, {
            quarantine: status.quarantine.id,
            reason: "r29p: unblock the ending",
          });

          assert.equal(unblocked.kind, "APPLIED", JSON.stringify(unblocked));
          const end = await helpers.waitForEnd(app, run, { bound: harness.STEP_BOUND });
          const endRead = end as { readonly kind?: string; readonly reason?: { readonly kind?: string; readonly code?: string } };

          assert.equal(endRead.kind, "NOT_COMPLETED", JSON.stringify(end));
          assert.equal(endRead.reason?.kind, "CANCELLED", JSON.stringify(end));
          assert.equal(endRead.reason?.code, "CANCELLED_BY_OPERATOR", JSON.stringify(end));
          await invariants.checkWorkflowNotCompleted(app, run, "CANCELLED", "CANCELLED", "CANCELLED_BY_OPERATOR");

          const starts = await harness.waitUntil(
            async () => {
              const found = await ledger.bodyStarts(url, "ending_hook");

              return found.length > 0 ? found : undefined;
            },
            { bound: harness.STEP_BOUND, what: "the run end hook after the final end" },
          );

          // guarantee: D66p
          assert.deepEqual(starts.map((start) => start.key), [endingPoison.LABEL], JSON.stringify(starts));

          const endEvents = (await invariants.history(app, run)).filter(
            (entry) => entry.event.kind === "WORKFLOW_RUN_ENDED_EVENT",
          );

          assert.equal(endEvents.length, 1, JSON.stringify(endEvents));
          const finalEndAt = endEvents[0]!.at;
          const hookList = await app.endHooks(run);

          assert.equal(hookList.kind, "FOUND", JSON.stringify(hookList));

          if (hookList.kind !== "FOUND") {
            throw new Error(JSON.stringify(hookList));
          }

          assert.equal(hookList.value.runs.length, 1, JSON.stringify(hookList));
          await harness.waitUntil(
            async () => {
              const found = await ledger.effects(url);

              return found.some((effect) => effect.effect === "ending_hook") ? true : undefined;
            },
            { bound: harness.STEP_BOUND, what: "the end hook body before its attempt is read" },
          );
          const hookAttempts = await invariants.attempts(app, prog.hook.ref(hookList.value.runs[0] as H.TaskRunId));
          const beganAt = (hookAttempts[0] as { readonly beganAt?: Date } | undefined)?.beganAt;

          assert.ok(hookAttempts.length === 1 && beganAt !== undefined, JSON.stringify(hookAttempts));
          // guarantee: R29p
          assert.ok(beganAt !== undefined && beganAt > finalEndAt, `${String(beganAt)} <= ${String(finalEndAt)}`);
          await harness.waitUntil(
            async () => {
              const effects = await ledger.effects(url);

              return effects.some((effect) => effect.effect === "ending_hook" && effect.key === endingPoison.LABEL)
                ? true
                : undefined;
            },
            { bound: harness.STEP_BOUND, what: "the end hook effect after the final end" },
          );
          await invariants.checkEffectsOnce(url, { ending_hook: new Set([endingPoison.LABEL]) });
          await invariants.checkBodyStarts(url, {
            [invariants.pairKey("ending_poison", endingPoison.LABEL)]: 1,
            [invariants.pairKey("ending_hook", endingPoison.LABEL)]: 1,
          });
          await invariants.checkNoStuckRun(app);
        });
      });
    }, 180_000);
  }
});

describe("VER-02 a stored step outcome decodes in the current output type", () => {
  for (const mode of MODES) {
    test(`ver_02_a_compatible_output_change_decodes_in_the_new_type [${mode}]`, async () => {
      await harness.withScenario("ver02_compatible_output", async ({ url, workers: manager }) => {
        const first = program(mode, FIRST_BUILD);
        const locator = `claim_flow:${mode}`;

        const worker = (name: string, build: number): harness.WorkerProcess =>
          manager.start(locator, { name, env: { [BUILD_VARIABLE]: String(build) } });

        await harness.openApp(first.definitions, url, async (app) => {
          const w1 = worker("build1", FIRST_BUILD);

          await helpersH.liveWorkerId(app, w1.pid);
          const started = await harness.whenRangeOpen(() => app.start(first.claimFlow, { claimId: "R8" }));

          assert.equal(started.kind, "STARTED", JSON.stringify(started));

          if (started.kind !== "STARTED") {
            return;
          }

          const run = started.run;

          await helpersH.waitSuspendedIn(app, run, "WAIT_FOR_FIRST", { what: "R8 waiting for its decision" });
          await helpersH.waitBodyKeys(url, "assess", new Set(["R8"]));
          await w1.terminate();
          const w2 = worker("build7", COMPATIBLE_OUTPUT_BUILD);

          await helpersH.liveWorkerId(app, w2.pid);
          const sent = await app.signal(run, Decision, { adjuster: "compat" }, { matchKey: "R8" });

          assert.equal(sent.kind, "SIGNALED", JSON.stringify(sent));
          const end = await helpersH.waitForEnd(app, run, { bound: END_BOUND });

          // guarantee: D39p
          assert.deepEqual(end, { kind: "COMPLETED", value: { claimId: "R8", adjuster: "compat" } }, `decode of the compatible output change: ${JSON.stringify(end)}`);

          const notes = (await ledger.effects(url))
            .filter((effect) => effect.effect === "assess_note")
            .map((effect) => effect.key);

          // guarantee: D39p
          assert.deepEqual(notes, [`R8|${DEFAULT_NOTE}`], `decode of the compatible output change: ${JSON.stringify(notes)}`);
          await invariants.checkNoStuckRun(app);
        });
      });
    }, 180_000);
  }
});

describe("VER-02 a step input that a newer build cannot decode ends the step and the run", () => {
  for (const mode of MODES) {
    test(`ver_02_a_step_input_that_a_newer_build_cannot_decode_ends_the_step_and_the_run [${mode}]`, async () => {
      await harness.withScenario("ver02_step_input", async ({ url, workers: manager }) => {
        const first = program(mode, FIRST_BUILD);
        const locator = `claim_flow:${mode}`;

        const worker = (name: string, build: number): harness.WorkerProcess =>
          manager.start(locator, { name, env: { [BUILD_VARIABLE]: String(build) } });

        await harness.openApp(first.definitions, url, async (app) => {
          const w1 = worker("build1", FIRST_BUILD);

          await helpersH.liveWorkerId(app, w1.pid);
          const paused = await app.queues.pause(INTAKE_QUEUE_NAME, { reason: "hold S1 before the intake claim" });

          assert.equal(paused.kind, "APPLIED", JSON.stringify(paused));
          const run = await helpersH.startWorkflow(app, first.claimFlow, { claimId: "S1" });

          await helpersH.waitSuspendedIn(app, run, "TASK", { what: "S1 waiting in front of intake" });
          await w1.terminate();
          const w8 = worker("build8", BAD_STEP_INPUT_BUILD);

          await helpersH.liveWorkerId(app, w8.pid);
          const resumed = await app.queues.resume(INTAKE_QUEUE_NAME, { reason: "let build 8 claim S1" });

          assert.equal(resumed.kind, "APPLIED", JSON.stringify(resumed));
          const refs = await helpersH.taskRunRefs(app, run, first.intake, [1]);
          const intake = helpersH.must(refs[0], "the intake step made no run");

          await harness.waitUntil(
            async () => {
              const made = await invariants.attempts(app, intake);

              return made[0]?.kind === "ENDED" ? true : undefined;
            },
            { bound: harness.STEP_BOUND, what: "the intake attempt ended on build 8" },
          );
          const attempts = await invariants.attempts(app, intake);
          const attempt = attempts[0];

          // guarantee: B07
          assert.ok(attempts.length === 1 && attempt?.kind === "ENDED", JSON.stringify(attempts));
          // guarantee: B07
          assert.ok(
            attempt?.kind === "ENDED"
              && attempt.end.kind === "ATTEMPT_ENDED_BY_HORSIES"
              && attempt.end.code === "STORED_INPUT_UNREADABLE",
            `end for an unreadable step input: ${JSON.stringify(attempts)}`,
          );
          assert.deepEqual(await ledger.bodyStarts(url, "intake"), []);

          // Build 1 reads the failed outcome of the step: it has the wake-up that build 8 could not run.
          await w8.terminate();
          const again = worker("build1-again", FIRST_BUILD);

          await helpersH.liveWorkerId(app, again.pid);

          const end = (await helpersH.waitForEnd(app, run, { bound: END_BOUND })) as {
            readonly kind: string;
            readonly reason?: { readonly kind: string; readonly cause?: { readonly code?: string } };
          };

          // guarantee: B07
          assert.ok(end.kind === "NOT_COMPLETED" && end.reason?.kind === "FAILED_OUTCOME_RETURNED", JSON.stringify(end));
          // guarantee: B07
          assert.equal(end.reason?.cause?.code, "STORED_INPUT_UNREADABLE", `end for an unreadable step input: ${JSON.stringify(end)}`);
          await invariants.checkNoStuckRun(app);
        });
      });
    }, 180_000);
  }
});

describe("VER-02 an unreadable run input quarantines a durable run until a build reads it", () => {
  for (const mode of MODES) {
    test(`ver_02_an_unreadable_run_input_quarantines_a_durable_run_until_a_build_reads_it [${mode}]`, async () => {
      await harness.withScenario("ver02_run_input", async ({ url, workers: manager }) => {
        const first = program(mode, FIRST_BUILD);
        const locator = `claim_flow:${mode}`;

        const worker = (name: string, build: number): harness.WorkerProcess =>
          manager.start(locator, { name, env: { [BUILD_VARIABLE]: String(build) } });

        await harness.openApp(first.definitions, url, async (app) => {
          // Build 1 installs the schema and registers the version, then stops: the run starts while no worker runs.
          const w1 = worker("build1", FIRST_BUILD);

          await helpersH.liveWorkerId(app, w1.pid);
          await w1.terminate();
          const started = await harness.whenRangeOpen(() => app.start(first.claimFlow, { claimId: "R9" }));

          assert.equal(started.kind, "STARTED", JSON.stringify(started));

          if (started.kind !== "STARTED") {
            return;
          }

          const run = started.run;
          const w9 = worker("build9", BAD_RUN_INPUT_BUILD);

          await helpersH.liveWorkerId(app, w9.pid);

          const held = await helpersH.waitQuarantined(app, run, {
            what: "R9 quarantined by the build that cannot read its input",
          });

          // guarantee: D39p
          assert.equal(held.reason, "RECORD_UNREADABLE", JSON.stringify(held));
          // guarantee: D39p
          assert.deepEqual(await invariants.steps(app, run), [], JSON.stringify(held));
          // guarantee: D39p
          assert.deepEqual(await ledger.bodyStarts(url, "intake"), []);

          await w9.terminate();
          const again = worker("build1-again", FIRST_BUILD);

          await helpersH.liveWorkerId(app, again.pid);
          const unblocked = await app.unblock(run, { quarantine: held.id, reason: "a build that reads the input" });

          assert.equal(unblocked.kind, "APPLIED", JSON.stringify(unblocked));
          await helpersH.waitSuspendedIn(app, run, "WAIT_FOR_FIRST", { what: "R9 waiting for its decision" });
          const sent = await app.signal(run, Decision, { adjuster: "reread" }, { matchKey: "R9" });

          assert.equal(sent.kind, "SIGNALED", JSON.stringify(sent));
          const end = await helpersH.waitForEnd(app, run, { bound: END_BOUND });

          // guarantee: D39p
          assert.deepEqual(end, { kind: "COMPLETED", value: { claimId: "R9", adjuster: "reread" } }, JSON.stringify(end));
          await invariants.checkNoStuckRun(app);
        });
      });
    }, 180_000);
  }
});

describe("VER-02 an unblock of a run quarantined while paused returns it to paused", () => {
  for (const mode of MODES) {
    test(`ver_02_unblock_returns_a_run_quarantined_while_paused_to_paused [${mode}]`, async () => {
      await harness.withScenario("ver02_paused_poison", async ({ url, workers }) => {
        const prog = endingPoison.program(mode);
        const locator = `ending_poison:${mode}`;
        const w1 = workers.start(locator, { name: "build1" });

        await harness.openApp(prog.definitions, url, async (app) => {
          await helpersH.liveWorkerId(app, w1.pid);
          const started = await harness.whenRangeOpen(() => app.start(prog.poison, { label: "paused" }));

          assert.equal(started.kind, "STARTED", JSON.stringify(started));

          if (started.kind !== "STARTED") {
            return;
          }

          const run = started.run;

          // The inline step stands at its gate, so the wake-up is open when the pause is applied.
          await helpersH.waitBodyKeys(url, "ending_poison", new Set(["paused"]));
          const paused = await app.pause(run, { reason: "pause before inline crash" });

          assert.equal(paused.kind, "APPLIED", JSON.stringify(paused));
          await ledger.openGate(url, endingPoison.GATE);

          const held = await harness.waitUntil(
            async () => {
              const state = await app.state(run);

              assert.equal(state.kind, "FOUND", JSON.stringify(state));

              return state.kind === "FOUND" && state.value.state.kind === "QUARANTINED_WHILE_PAUSED"
                ? state.value.state
                : undefined;
            },
            { bound: harness.STEP_BOUND, what: "the paused run quarantined while paused" },
          );

          await w1.terminate();
          const w2 = workers.start(locator, { name: "build2", env: { [endingPoison.FIX_VARIABLE]: "1" } });

          await helpersH.liveWorkerId(app, w2.pid);
          const unblocked = await app.unblock(run, { quarantine: held.quarantine.id, reason: "build 2 fixed" });

          assert.equal(unblocked.kind, "APPLIED", JSON.stringify(unblocked));
          const after = await app.state(run);

          // guarantee: R41p
          assert.ok(
            after.kind === "FOUND" && after.value.state.kind === "PAUSED" && after.value.state.pauseReason === "OPERATOR",
            `state after the unblock of a paused run: ${JSON.stringify(after)}`,
          );
          // Waits of a paused run may still resolve, so wake-ups are allowed. New work is not: the inline step that
          // crashed must not start again. 2 s is many wake-ups of an idle worker.
          await new Promise((resolve) => setTimeout(resolve, 2_000));
          const still = await app.state(run);

          assert.ok(still.kind === "FOUND" && still.value.state.kind === "PAUSED", JSON.stringify(still));
          const starts = (await ledger.bodyStarts(url, "ending_poison")).length;

          // guarantee: R41p
          assert.equal(starts, 1, `the inline step started ${String(starts)} times`);
          const resumed = await app.resume(run, { reason: "let the paused run finish" });

          assert.equal(resumed.kind, "APPLIED", JSON.stringify(resumed));
          const end = (await helpersH.waitForEnd(app, run, { bound: END_BOUND })) as { readonly kind: string };

          assert.equal(end.kind, "NOT_COMPLETED", JSON.stringify(end));
          await harness.waitUntil(
            async () => {
              const effects = await ledger.effects(url);

              return effects.some((effect) => effect.effect === "ending_hook" && effect.key === "paused") ? true : undefined;
            },
            { bound: harness.STEP_BOUND, what: "the end hook of the paused run" },
          );
          await invariants.checkNoStuckRun(app);
        });
      });
    }, 180_000);
  }
});
