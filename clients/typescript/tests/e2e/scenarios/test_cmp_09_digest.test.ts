// Scenario CMP-09 (composition): runs that runs make and never wait for. A durable run sends and starts, a task body
// sends and starts, and none of them waits; a worker kill replays the durable run and makes no second run of any of them.
// The kept-app wait inside the aggregate task body is refused, its attempt ends UNHANDLED_EXCEPTION, and the detail
// names PerennialDefect (regression test: test_ts_bug_digest_findings.test.ts).
// At the kill the mark_sent body stands at the gate digest. The root's wake-up is still open when it lingers on the
// step, or has suspended when its linger ended or a seat was needed: the test reads its running state right after
// the kill and expects one lost root wake-up (WORKER_LOST) only when it was open.

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import { Client } from "pg";

import * as H from "../../../perennial/src/index.ts";
import { workflowRunIdToUuid } from "../../../perennial/src/engine/ids.ts";

import * as helpers from "./helpers.ts";
import * as harness from "./harness.ts";
import * as invariants from "./invariants.ts";
import * as ledger from "./ledger.ts";
import { MODES } from "./programs/common.ts";
import {
  DIGEST_GATE,
  EMAIL3_GATE,
  EMAILS,
  HELD_EMAIL_DAY,
  originText,
  program,
} from "./programs/digest.ts";

const DAY = "d1";
const END_BOUND = H.Duration.milliseconds(harness.durationMs(harness.RECOVERY_BOUND) + 30_000);

/** From the kill to the end of the digest: recovery of the lost wake-up and the retry of the step. */
const EMAIL_KEYS = new Set(Array.from({ length: EMAILS }, (_, index) => `${DAY}:${String(index + 1)}`));

/** The business keys of the three emails (the specification: three sends, numbered from 1). */
const SEND_STEPS = Array.from({ length: EMAILS }, (_, index) => index + 1);
const ROLLUP_STEP = EMAILS + 1;
const MARK_STEP = EMAILS + 2;

/** True when no run is open, else null. The workflow runs are read first: only an open one can still send a task run. */
async function noOpenRun(app: H.Perennial): Promise<true | null> {
  for (const filter of [H.RunFilter.openWorkflowRuns(), H.RunFilter.openTaskRuns()]) {
    const found = await app.ops.listRuns(filter, { pageSize: invariants.PAGE_SIZE });

    assert.equal(found.kind, "FOUND", JSON.stringify(found));

    if (found.kind === "FOUND" && found.value.items.length > 0) {
      return null;
    }
  }

  return true;
}

/** Whether the root's wake-up was running (open) in the database when the worker was killed. */
async function rootWakeUpOpenAtKill(url: string, runId: H.WorkflowRunId): Promise<boolean> {
  const client = new Client({ connectionString: url });

  await client.connect();

  try {
    const result = await client.query<{ readonly wake_up_state: number }>(
      "SELECT wake_up_state FROM perennial.perennial_workflow_runs WHERE id = $1",
      [workflowRunIdToUuid(runId)],
    );

    // guarantee: D16p
    assert.equal(result.rows.length, 1, `no workflow run row for ${runId.toText()}`);
    const state = result.rows[0]?.wake_up_state;

    // guarantee: D19p
    assert.ok(
      state === 1 || state === 2,
      `wake_up_state of ${runId.toText()} is ${String(state)}, expected 1 (idle) or 2 (running)`,
    );

    return state === 2;
  } finally {
    await client.end();
  }
}

describe("CMP-09 runs that runs make and never wait for survive a kill and a replay", () => {
  for (const mode of MODES) {
    test(`cmp_09_runs_that_runs_make_and_never_wait_for_survive_a_kill_and_a_replay [${mode}]`, async () => {
      await harness.withScenario("cmp09_digest", async ({ url, workers }) => {
        const prog = program(mode);
        const locator = `digest:${mode}`;
        const first = workers.start(locator, { name: "w1" });

        await harness.openApp(prog.definitions, url, async (app) => {
          const killedWorker = await harness.liveWorkerId(app, first.pid);
          const started = await harness.whenRangeOpen(() => app.start(prog.nightlyDigest, { day: DAY }));

          // guarantee: T08p
          assert.equal(started.kind, "STARTED", JSON.stringify(started));

          if (started.kind !== "STARTED") {
            return;
          }

          const root = started.run;

          // Kill place: the three emails, the archive and the cleanup are done, the rollup ended, and the inline step
          // stands at its gate in the wake-up of the digest (which never waited for any of them).
          await helpers.waitEffectKeys(url, "email", EMAIL_KEYS);
          await helpers.waitEffectKeys(url, "archive", new Set([DAY]));
          await helpers.waitEffectKeys(url, "cleanup", new Set([DAY]));
          await helpers.waitBodyKeys(url, "mark_sent", new Set([DAY]));

          const rollup = await helpers.sentRun(app, root, ROLLUP_STEP, prog.rollup, {
            what: "the run of the keyed rollup",
          });

          const rollupEnd = await harness.waitUntil(
            async () => {
              const waited = await invariants.waitWorkflow(app, rollup as invariants.AnyWorkflowRunRef, H.Duration.microseconds(0));

              return waited.kind === "STILL_OPEN" ? undefined : waited;
            },
            { bound: harness.STEP_BOUND, what: "the rollup ended" },
          );

          const rootStillOpen = await invariants.waitWorkflow(app, root, H.Duration.microseconds(0));

          // guarantee: C18
          assert.equal(rootStillOpen.kind, "STILL_OPEN", JSON.stringify(rootStillOpen));
          await first.killTree();
          const rootWakeUpOpen = await rootWakeUpOpenAtKill(url, root.id);

          const second = workers.start(locator, { name: "w2" });

          await harness.liveWorkerId(app, second.pid);
          await ledger.openGate(url, DIGEST_GATE);
          const end = await helpers.waitForEnd(app, root, { bound: END_BOUND });

          // guarantee: E7
          assert.deepEqual(end, { kind: "COMPLETED", value: { day: DAY } });
          await invariants.checkWorkflowEnd(app, root, "COMPLETED", end);

          // The replay made no second run: three sends and one keyed start stand in the journal, and one run per key
          // exists.
          const steps = await invariants.steps(app, root);

          // guarantee: D02p
          assert.deepEqual(
            steps.map((step) => [step.number, step.kind]),
            [
              [1, "SEND"],
              [2, "SEND"],
              [3, "SEND"],
              [ROLLUP_STEP, "START"],
              [MARK_STEP, "TASK"],
            ],
            JSON.stringify(steps),
          );

          const rollups = await invariants.everyWorkflowRun(app, prog.rollup);

          assert.equal(rollups.kind, "FOUND", JSON.stringify(rollups));

          if (rollups.kind === "FOUND") {
            invariants.assertSameIds(
              rollups.value.items.map((row) => row.runId),
              [(rollup as invariants.AnyWorkflowRunRef).id],
              "rollup runs",
            );
          }

          // The three emails ended COMPLETED, each read through the step of the digest; the rollup failed by its node.
          const emails = new Map<number, invariants.AnyTaskRunRef>();
          const reads: [invariants.AnyWorkflowRunRef | invariants.AnyTaskRunRef, unknown][] = [[root, end]];

          for (const number of SEND_STEPS) {
            const email = await helpers.sentRun(app, root, number, prog.sendEmail, { what: `the run of email ${String(number)}` });

            emails.set(number, email);
            const done = await invariants.waitWorkflow(app, email, H.Duration.microseconds(0));

            assert.deepEqual(done, { kind: "COMPLETED", value: { day: DAY, number } }, `email ${String(number)}: ${JSON.stringify(done)}`);
            const emailState = await app.state(email);

            assert.equal(emailState.kind, "FOUND", `${String(number)}: ${JSON.stringify(emailState)}`);
            assert.ok(
              emailState.kind === "FOUND"
                && emailState.value.state.kind === "ENDED"
                && emailState.value.state.end === "COMPLETED",
              `${String(number)}: ${JSON.stringify(emailState)}`,
            );
            const emailAttempts = await invariants.attempts(app, email);

            assert.equal(emailAttempts.length, 1, `${String(number)}: ${JSON.stringify(emailAttempts)}`);
            const emailAttempt = emailAttempts[0];

            assert.ok(
              emailAttempt !== undefined && emailAttempt.kind === "ENDED",
              `${String(number)}: ${JSON.stringify(emailAttempts)}`,
            );

            if (emailAttempt === undefined || emailAttempt.kind !== "ENDED") {
              throw new Error(`${String(number)}: ${JSON.stringify(emailAttempts)}`);
            }

            assert.equal(
              emailAttempt.end.kind,
              "ATTEMPT_COMPLETED",
              `${String(number)}: ${JSON.stringify(emailAttempt)}`,
            );
            await invariants.checkOrigin(app, email, { kind: "SENT_BY_RUN", runId: root.id, step: number });
            reads.push([email, done]);
          }

          const rollupEndValue = rollupEnd as { readonly kind: string; readonly reason?: { readonly kind: string } };

          assert.equal(rollupEndValue.kind, "NOT_COMPLETED", JSON.stringify(rollupEndValue));
          assert.equal(rollupEndValue.reason?.kind, "END_JOIN_NOT_MET", JSON.stringify(rollupEndValue));
          await invariants.checkEndReads(
            app,
            rollup as invariants.AnyWorkflowRunRef,
            "FAILED",
            (outcome) => {
              const value = outcome as { readonly kind: string; readonly reason?: { readonly kind: string } };

              return value.kind === "NOT_COMPLETED" && value.reason?.kind === "END_JOIN_NOT_MET";
            },
            { subject: "rollup" },
          );
          await invariants.checkOrigin(app, rollup as invariants.AnyWorkflowRunRef, {
            kind: "SENT_BY_RUN",
            runId: root.id,
            step: ROLLUP_STEP,
          });
          await invariants.checkOrigin(app, root, { kind: "SENT_BY_CALLER" });
          await helpers.checkFreshAppReads(prog.definitions, url, reads);

          // The defect of the aggregate body: a wait through an app that it kept is refused, and the attempt ends with the
          // unhandled exception that names the defect; the sends and starts that came before it stand.
          const aggregateRun = await helpers.childRun(
            app,
            rollup as invariants.AnyWorkflowRunRef,
            "aggregate",
            prog.aggregateTask,
            { what: "the run of aggregate" },
          );

          const aggregateAttempts = await invariants.attempts(app, aggregateRun as invariants.AnyTaskRunRef);

          assert.equal(aggregateAttempts.length, 1, JSON.stringify(aggregateAttempts));
          const attempt = aggregateAttempts[0];

          assert.ok(attempt !== undefined, "no aggregate attempt");
          assert.equal(attempt.kind, "ENDED", JSON.stringify(attempt));

          if (attempt.kind === "ENDED") {
            assert.equal(attempt.end.kind, "ATTEMPT_ENDED_BY_ENGINE", JSON.stringify(attempt));

            if (attempt.end.kind === "ATTEMPT_ENDED_BY_ENGINE") {
              assert.equal(attempt.end.code, "UNHANDLED_EXCEPTION", JSON.stringify(attempt));
            }
          }

          const node = await app.step(rollup, "aggregate", prog.aggregateTask);

          assert.equal(node.kind, "FOUND", JSON.stringify(node));

          if (node.kind === "FOUND") {
            const failure = node.value.outcome as {
              readonly kind?: string;
              readonly reason?: { readonly kind?: string; readonly detail?: string };
            };

            assert.equal(failure.kind, "NOT_COMPLETED", JSON.stringify(failure));
            assert.equal(failure.reason?.kind, "BUILT_IN_FAILURE", JSON.stringify(failure));
            assert.ok(failure.reason?.detail?.includes("PerennialDefect") === true, JSON.stringify(failure.reason));
          }

          // The archive task run that the aggregate body sent ended COMPLETED, with its origin on the aggregate run.
          const archiveStarts = (await ledger.bodyStarts(url)).filter((start) => start.body === "archive");

          assert.equal(archiveStarts.length, 1, JSON.stringify(archiveStarts));
          const archiveStart = archiveStarts[0];

          assert.ok(archiveStart !== undefined && archiveStart.taskRunId !== null, JSON.stringify(archiveStarts));
          const parsedArchive = H.TaskRunId.parse(archiveStart.taskRunId as string);

          assert.equal(parsedArchive.kind, "OK", JSON.stringify(parsedArchive));

          if (parsedArchive.kind !== "OK") {
            throw new Error(JSON.stringify(parsedArchive));
          }

          const archive = prog.archiveTask.ref(parsedArchive.value);
          const archiveEnd = await invariants.waitWorkflow(app, archive, H.Duration.microseconds(0));

          assert.deepEqual(archiveEnd, { kind: "COMPLETED", value: { day: DAY } }, JSON.stringify(archiveEnd));
          const archiveState = await app.state(archive);

          assert.equal(archiveState.kind, "FOUND", JSON.stringify(archiveState));
          assert.ok(
            archiveState.kind === "FOUND"
              && archiveState.value.state.kind === "ENDED"
              && archiveState.value.state.end === "COMPLETED",
            JSON.stringify(archiveState),
          );
          await invariants.checkOrigin(app, archive, { kind: "SENT_BY_RUN", runId: aggregateRun.id });
          const archiveAttempts = await invariants.attempts(app, archive);

          assert.equal(archiveAttempts.length, 1, JSON.stringify(archiveAttempts));
          const archiveAttempt = archiveAttempts[0];

          assert.ok(
            archiveAttempt !== undefined && archiveAttempt.kind === "ENDED",
            JSON.stringify(archiveAttempts),
          );

          if (archiveAttempt === undefined || archiveAttempt.kind !== "ENDED") {
            throw new Error(JSON.stringify(archiveAttempts));
          }

          assert.equal(
            archiveAttempt.end.kind,
            "ATTEMPT_COMPLETED",
            JSON.stringify(archiveAttempt),
          );
          reads.push([archive, archiveEnd]);

          // Lineage of the runs that a task body made: their origin is the aggregate attempt's run, with no step; their
          // root origin is the caller that started the digest.
          const cleanups = await invariants.everyWorkflowRun(app, prog.cleanup);

          assert.equal(cleanups.kind, "FOUND", JSON.stringify(cleanups));

          if (cleanups.kind === "FOUND") {
            assert.equal(cleanups.value.items.length, 1, JSON.stringify(cleanups));
            const item = cleanups.value.items[0];

            assert.ok(item !== undefined && item.kind === "WORKFLOW", JSON.stringify(item));

            if (item !== undefined && item.kind === "WORKFLOW") {
              const cleanup = prog.cleanup.ref(item.runId);
              const cleanupEnd = await invariants.waitWorkflow(app, cleanup, H.Duration.microseconds(0));

              assert.deepEqual(cleanupEnd, { kind: "COMPLETED", value: { day: DAY } }, JSON.stringify(cleanupEnd));
              const cleanupState = await app.state(cleanup);

              assert.equal(cleanupState.kind, "FOUND", JSON.stringify(cleanupState));
              assert.ok(
                cleanupState.kind === "FOUND"
                  && cleanupState.value.state.kind === "ENDED"
                  && cleanupState.value.state.end === "COMPLETED",
                JSON.stringify(cleanupState),
              );
              const cleanupSteps = await invariants.steps(app, cleanup);

              assert.equal(cleanupSteps.length, 1, JSON.stringify(cleanupSteps));
              const cleanupStep = cleanupSteps[0];

              assert.ok(
                cleanupStep !== undefined && cleanupStep.state === "ENDED",
                JSON.stringify(cleanupSteps),
              );
              await invariants.checkOrigin(app, cleanup, { kind: "SENT_BY_RUN", runId: aggregateRun.id });
              reads.push([cleanup, cleanupEnd]);
            }
          }

          reads.push([rollup, rollupEnd]);
          await helpers.checkFreshAppReads(prog.definitions, url, reads);

          const origin = originText({ kind: "SENT_BY_RUN", runId: aggregateRun.id });
          // A send or a start from a body makes a new run tree, so each of these runs is the root of its own tree: the
          // root origin of the archive is its own origin, and the root origin of the aggregate node is the origin of its
          // rollup.
          const nodeOrigin = originText({ kind: "SENT_BY_RUN", runId: (rollup as invariants.AnyWorkflowRunRef).id, step: 1 });
          const rollupOrigin = originText({ kind: "SENT_BY_RUN", runId: root.id, step: ROLLUP_STEP });

          // effects_once and bodies_bounded: one apply of each effect; the step of mark_sent started twice (the kill ended
          // its first attempt) and applied once; no email, archive or cleanup ran a second time.
          await invariants.checkEffectsOnce(url, {
            email: EMAIL_KEYS,
            archive: new Set([DAY]),
            cleanup: new Set([DAY]),
            mark_sent: new Set([DAY]),
            archive_origin: new Set([`${DAY}|${origin}`]),
            archive_root_origin: new Set([`${DAY}|${origin}`]),
            aggregate_origin: new Set([`${DAY}|${nodeOrigin}`]),
            aggregate_root_origin: new Set([`${DAY}|${rollupOrigin}`]),
          });

          const expectedStarts: Record<string, number> = {};

          for (const key of EMAIL_KEYS) {
            expectedStarts[invariants.pairKey("email", key)] = 1;
          }

          expectedStarts[invariants.pairKey("aggregate", DAY)] = 1;
          expectedStarts[invariants.pairKey("archive", DAY)] = 1;
          expectedStarts[invariants.pairKey("cleanup", DAY)] = 1;
          expectedStarts[invariants.pairKey("mark_sent", DAY)] = 2;
          await invariants.checkBodyStarts(url, expectedStarts);
          await invariants.checkTokensGrow(url, "mark_sent");

          // crash_traceable: the wake-up that the kill ended reads WORKER_LOST on the killed worker; the step lost one
          // attempt on it and completed on the retry.
          const markMade = await invariants.stepRunId(app, root, MARK_STEP, prog.markSent);

          assert.ok(markMade !== undefined, "the step of mark_sent made no run");
          const markRun = prog.markSent.ref(markMade as never);

          const lost = invariants.checkLostThenRetried(
            await invariants.attempts(app, markRun),
            { worker: killedWorker, subject: "mark_sent" },
          );

          assert.equal(lost, 1, `mark_sent lost ${String(lost)} attempts`);

          const lostWakeUps = await invariants.checkLostWakeUps(app, root, killedWorker, { requireLoss: false });
          const expectedLostWakeUps = rootWakeUpOpen ? 1 : 0;

          assert.equal(
            lostWakeUps,
            expectedLostWakeUps,
            `${mode}: the root wake-up was ${rootWakeUpOpen ? "open" : "suspended"} at the kill; expected ${String(expectedLostWakeUps)} lost wake-up(s) of the root, got ${String(lostWakeUps)}`,
          );

          await invariants.checkNoStuckRun(app);
        });
      });
    }, 420_000);
  }
});

describe("CMP-09 a sent run is untouched when the sender returns", () => {
  for (const mode of MODES) {
    test(`cmp_09_a_sent_run_is_untouched_when_the_sender_returns [${mode}]`, async () => {
      await harness.withScenario("cmp09_sent_return", async ({ url, workers }) => {
        const prog = program(mode);
        const day = HELD_EMAIL_DAY;
        const worker = workers.start(`digest:${mode}`, { name: "w1" });

        await harness.openApp(prog.definitions, url, async (app) => {
          await harness.liveWorkerId(app, worker.pid);
          const started = await harness.whenRangeOpen(() => app.start(prog.nightlyDigest, { day }));

          assert.equal(started.kind, "STARTED", JSON.stringify(started));

          if (started.kind !== "STARTED") {
            return;
          }

          const root = started.run;

          // Every email body stands at its gate, so each sent run is open when the digest returns.
          await helpers.waitBodyKeys(url, "email", new Set(SEND_STEPS.map((number) => `${day}:${String(number)}`)));
          await helpers.waitBodyKeys(url, "mark_sent", new Set([day]));
          await ledger.openGate(url, DIGEST_GATE);
          const end = await helpers.waitForEnd(app, root, { bound: harness.STEP_BOUND });

          assert.deepEqual(end, { kind: "COMPLETED", value: { day } });
          await invariants.checkWorkflowEnd(app, root, "COMPLETED", end);

          const email = await helpers.sentRun(app, root, EMAILS, prog.sendEmail, { what: "the run of the last email" });
          const state = await app.state(email);

          // guarantee: D16p
          assert.ok(
            state.kind === "FOUND" && state.value.state.kind === "OPEN" && state.value.state.code === "RUNNING",
            `sent run of the returned sender: ${JSON.stringify(state)}`,
          );
          const stillOpen = await invariants.waitWorkflow(app, email, H.Duration.microseconds(0));

          // guarantee: D16p
          assert.equal(stillOpen.kind, "STILL_OPEN", `sent run of the returned sender: ${JSON.stringify(stillOpen)}`);
          const open = await invariants.attempts(app, email);

          // guarantee: D16p
          assert.ok(open.length === 1 && open[0]?.kind === "OPEN", `sent run of the returned sender: ${JSON.stringify(open)}`);

          await ledger.openGate(url, EMAIL3_GATE);
          const done = await invariants.waitWorkflow(app, email, harness.STEP_BOUND);

          // guarantee: D16p
          assert.deepEqual(done, { kind: "COMPLETED", value: { day, number: EMAILS } }, `sent run of the returned sender: ${JSON.stringify(done)}`);

          const stops = (await ledger.effects(url))
            .filter((effect) => effect.effect === "email3_stop")
            .map((effect) => effect.key);

          // guarantee: D16p
          assert.deepEqual([...new Set(stops)], [`${day}|none`], `sent run of the returned sender: ${JSON.stringify(stops)}`);
          const attempts = await invariants.attempts(app, email);
          const attempt = attempts[0];

          assert.ok(
            attempts.length === 1 && attempt?.kind === "ENDED" && attempt.end.kind === "ATTEMPT_COMPLETED",
            JSON.stringify(attempts),
          );

          // The gate held the other emails of the day too: they end on their own.
          for (const number of SEND_STEPS) {
            const sent = await helpers.sentRun(app, root, number, prog.sendEmail, { what: `the run of email ${String(number)}` });
            const sentEnd = await invariants.waitWorkflow(app, sent, harness.STEP_BOUND);

            assert.deepEqual(sentEnd, { kind: "COMPLETED", value: { day, number } }, JSON.stringify(sentEnd));
          }

          // The digest did not wait for its rollup, and the rollup starts a clean-up and sends an archive that nobody waits
          // for: each ends alone.
          await harness.waitUntil(() => noOpenRun(app), {
            bound: harness.STEP_BOUND,
            what: "the rollup, its clean-up and its archive ended",
          });
          await invariants.checkNoStuckRun(app);
        });
      });
    }, 180_000);
  }
});
