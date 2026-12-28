// Scenario DUR-07 (durable): the wait_all load point.
//
// One durable run starts 1,000 queued step members and waits on all of them with waitAll. The members stand at a gate
// until every member started; the test opens the gate and every member ends. The scenario asserts that no wake-up
// suspends early beside running members, that the wait is answered once, that the answer carries exactly 1,000 outcomes in order, that every member ended once, that no wake-up
// is left open, and that the history checks hold. A second variant starts two workers, has every member start at the
// gate, lets one member end, kills one worker while the other members wait, and opens the second gate: the run still
// wakes once and no member ends twice or applies its effect twice.

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import * as H from "../../../perennial/src/index.ts";

import * as harness from "./harness.ts";
import * as helpers from "./helpers.ts";
import * as invariants from "./invariants.ts";
import * as ledger from "./ledger.ts";
import {
  FINISH_GATE,
  HOLD_GATE,
  MEMBER_COUNT,
  WAKE_UP_LINGER_MS,
  program,
  type LoadDone,
} from "./programs/load_point.ts";

const ALL_KEYS: ReadonlySet<string> = new Set(Array.from({ length: MEMBER_COUNT }, (_, number) => String(number)));
const ALL_MEMBERS: readonly number[] = Array.from({ length: MEMBER_COUNT }, (_, number) => number);
const ALL_STEP_NUMBERS: readonly number[] = Array.from({ length: MEMBER_COUNT }, (_, number) => number + 1);

const START_BOUND = H.Duration.seconds(120);
/** How long 1,000 member starts may take: the worker claims all 1,000 and each records its start in the ledger. */

const END_BOUND = H.Duration.seconds(180);
/** How long the end of the run may take after the gate opens: 1,000 member ends and one completion wake-up. */

const KILL_END_BOUND = H.Duration.milliseconds(harness.RECOVERY_BOUND_MS + 180_000);
/** How long the end of the kill variant may take: the recovery of the killed worker and the member ends. */

function pidsOf(worker: harness.WorkerProcess): Set<number> {
  return new Set([worker.pid, ...worker.descendants()]);
}

function sortedKeys(keys: Iterable<string>): string[] {
  return [...keys].sort((left, right) => Number(left) - Number(right));
}

async function waitAllStarted(url: string, what: string): Promise<void> {
  await harness.waitUntil(
    async () => ((await ledger.bodyStarts(url, "member")).length >= MEMBER_COUNT ? true : undefined),
    { bound: START_BOUND, what },
  );
}

/** The run opened its waitAll step and its first wake-up ended SUSPENDED: the wait holds the run. */
async function waitSuspendedInWait(app: H.Perennial, run: invariants.AnyWorkflowRunRef): Promise<void> {
  await harness.waitUntil(
    async () => ((await helpers.suspendedInStepOfKind(app, run, "WAIT_FOR_ALL")) ? true : undefined),
    { bound: harness.STEP_BOUND, what: "the run suspended in waitAll" },
  );
}

async function taskRefs(
  app: H.Perennial,
  run: invariants.AnyWorkflowRunRef,
): Promise<Map<string, invariants.AnyTaskRunRef>> {
  const refs = new Map<string, invariants.AnyTaskRunRef>();

  for (const step of await invariants.steps(app, run)) {
    if (step.kind !== "TASK" || step.state !== "ENDED" || step.run.kind !== "RUN") {
      continue;
    }

    const made = step.run.runId;

    if (made.kind === "TASK_RUN_ID") {
      refs.set(String(step.number - 1), H.TaskRunRef.ofId(made));
    }
  }

  return refs;
}

async function checkLoadEnd(
  app: H.Perennial,
  url: string,
  run: invariants.AnyWorkflowRunRef,
  end: invariants.WaitLike,
  expectedStarts: Readonly<Record<string, number>>,
  endsTogether: boolean,
): Promise<void> {
  const expected: LoadDone = { count: MEMBER_COUNT, members: ALL_MEMBERS };

  // guarantee: D15p
  assert.deepEqual(end, { kind: "COMPLETED", value: expected }, JSON.stringify(end));

  // outcome_everywhere: wait, state, history end event and the feed end event (the fresh-app read follows in the test).
  await invariants.checkWorkflowEnd(app, run, "COMPLETED", end);

  const events = await invariants.history(app, run);

  const wakeUps = [...invariants.eventsOf(events, "WAKE_UP_ENDED_EVENT")].sort(
    (left, right) => left.beganAt.toDate().getTime() - right.beganAt.toDate().getTime(),
  );

  const generations = wakeUps.map((event) => event.generation);

  assert.equal(new Set(generations).size, wakeUps.length, `wake-ups repeat a generation: ${JSON.stringify(generations)}`);

  if (endsTogether) {
    assert.ok(wakeUps.length >= 2, `one wake-up opens the wait, a later one ends the run: ${JSON.stringify(wakeUps)}`);

    // The member ends arm the run: a wake-up folds them and keeps its claim while members are in flight. It suspends
    // with the wait still open only when its time slice (10 s) is over, or when no end came for the linger time. So a
    // machine that needs longer for the 1,000 ends gives more wake-ups, and none of them is shorter than the linger
    // time. A wake-up for each end, or one that suspends beside running members, is shorter.
    for (const event of wakeUps.slice(1, -1)) {
      const lastedMs = event.endedAt.toDate().getTime() - event.beganAt.toDate().getTime();

      // guarantee: D15p
      assert.ok(lastedMs >= WAKE_UP_LINGER_MS, `a wake-up suspended after ${String(lastedMs)} ms: ${JSON.stringify(wakeUps)}`);
    }
  }

  // guarantee: D15p
  assert.deepEqual(
    wakeUps.slice(0, -1).map((event) => event.endedHow),
    wakeUps.slice(0, -1).map(() => "SUSPENDED"),
    JSON.stringify(wakeUps),
  );
  // guarantee: D15p
  assert.equal(wakeUps[wakeUps.length - 1]?.endedHow, "WORKFLOW_RUN_ENDED", JSON.stringify(wakeUps));
  // guarantee: D15p
  assert.equal(
    wakeUps.filter((event) => event.endedHow === "WORKFLOW_RUN_ENDED").length,
    1,
    JSON.stringify(wakeUps),
  );

  // The steps: 1,000 task steps in program order, then the one waitAll step. Every member ended once.
  const steps = await invariants.steps(app, run);
  const taskSteps = steps.filter((step) => step.kind === "TASK");
  const waitSteps = steps.filter((step) => step.kind === "WAIT_FOR_ALL");

  // guarantee: D15p
  assert.equal(taskSteps.length, MEMBER_COUNT, JSON.stringify(taskSteps.length));
  assert.deepEqual(taskSteps.map((step) => step.number), ALL_STEP_NUMBERS, JSON.stringify(taskSteps.slice(0, 2)));
  // guarantee: D15p
  assert.ok(
    taskSteps.every((step) => step.state === "ENDED" && step.end === "COMPLETED"),
    JSON.stringify(taskSteps.filter((step) => step.state !== "ENDED" || step.end !== "COMPLETED").slice(0, 3)),
  );
  assert.equal(waitSteps.length, 1, JSON.stringify(waitSteps));
  const waitStep = waitSteps[0];

  assert.ok(
    waitStep !== undefined
      && waitStep.state === "ENDED"
      && waitStep.end === "COMPLETED"
      && waitStep.number === MEMBER_COUNT + 1,
    JSON.stringify(waitStep),
  );

  // The waitAll step has one end record in the history; a task step carried by a task run writes none.
  const succeededWaits = events
    .map((entry) => entry.event)
    .filter(
      (event): event is H.StepRecordedEvent =>
        event.kind === "STEP_RECORDED_EVENT" && event.stepKind === "WAIT_FOR_ALL" && event.state === "SUCCEEDED",
    )
    .map((event) => event.step);

  assert.deepEqual(succeededWaits, [MEMBER_COUNT + 1], JSON.stringify(succeededWaits));

  // Every member ended once: each task step made one task run and each task run is ended COMPLETED.
  const memberRuns: H.TaskRunId[] = [];

  for (const step of taskSteps) {
    assert.equal(step.state, "ENDED", JSON.stringify(step));

    if (step.state !== "ENDED") {
      continue;
    }

    assert.equal(step.run.kind, "RUN", JSON.stringify(step.run));

    if (step.run.kind !== "RUN") {
      continue;
    }

    assert.equal(step.run.runId.kind, "TASK_RUN_ID", JSON.stringify(step.run.runId));

    if (step.run.runId.kind === "TASK_RUN_ID") {
      memberRuns.push(step.run.runId);
    }
  }

  assert.equal(new Set(memberRuns.map((id) => id.toText())).size, MEMBER_COUNT, String(memberRuns.length));

  for (const id of memberRuns) {
    const read = await app.state(H.TaskRunRef.ofId(id));

    assert.equal(read.kind, "FOUND", `${id.toText()}: ${JSON.stringify(read)}`);

    if (read.kind === "FOUND") {
      assert.ok(
        read.value.state.kind === "ENDED" && read.value.state.end === "COMPLETED",
        `${id.toText()}: ${JSON.stringify(read.value.state)}`,
      );
    }
  }

  // effects_once, bodies_bounded: every member applied its effect once and started its body as the faults give.
  await invariants.checkEffectsOnce(url, { member: ALL_KEYS });
  await invariants.checkBodyStarts(url, expectedStarts);

  // no_stuck_run: no task or workflow run is open and no wake-up is left open on a live worker.
  await harness.waitUntil(
    async () => ((await invariants.openWakeUpCount(app)) === 0 ? true : undefined),
    { bound: harness.STEP_BOUND, what: "no wake-up left open on a live worker" },
  );
  // guarantee: D15p
  assert.equal(await invariants.openWakeUpCount(app), 0, "wake-ups still open on live workers");
  await invariants.checkNoStuckRun(app);
}

describe("DUR-07 the wait_all load point of one thousand members", () => {
  test("dur_07_one_thousand_members_ending_together_wake_the_run_once_with_every_outcome", async () => {
    await harness.withScenario("dur07_load_point", async ({ url, workers: manager }) => {
      const prog = program("shared_async");
      const locator = "load_point:shared_async";
      const worker = manager.start(locator, { name: "w1" });

      await harness.openApp(prog.definitions, url, async (app) => {
        await harness.liveWorkerId(app, worker.pid);

        const started = await harness.whenRangeOpen(() =>
          app.start(prog.loadPoint, { members: MEMBER_COUNT, finish: false }),
        );

        // guarantee: D15p
        assert.equal(started.kind, "STARTED", JSON.stringify(started));

        if (started.kind !== "STARTED") {
          return;
        }

        const run = started.run;

        await waitAllStarted(url, `${String(MEMBER_COUNT)} member bodies at the hold gate`);
        await waitSuspendedInWait(app, run);
        const starts = await ledger.bodyStarts(url, "member");

        assert.deepEqual(sortedKeys(starts.map((start) => start.key)), sortedKeys(ALL_KEYS), String(starts.length));
        const pids = pidsOf(worker);

        assert.ok(starts.every((start) => start.attempt === 1 && pids.has(start.pid)), JSON.stringify(starts.slice(0, 2)));

        await ledger.openGate(url, HOLD_GATE);
        const end = await helpers.waitForEnd(app, run, { bound: END_BOUND });
        const expectedStarts: Record<string, number> = {};

        for (const key of ALL_KEYS) {
          expectedStarts[invariants.pairKey("member", key)] = 1;
        }

        await checkLoadEnd(app, url, run, end, expectedStarts, true);
        await helpers.checkFreshAppReads(prog.definitions, url, [[run, end]]);
      });
    });
  }, 420_000);

  test("dur_07_a_worker_kill_during_the_member_ending_keeps_one_wake_and_one_end_per_member", async () => {
    await harness.withScenario("dur07_load_point", async ({ url, workers: manager }) => {
      const prog = program("shared_async");
      const locator = "load_point:shared_async";
      const workers = [manager.start(locator, { name: "w1" }), manager.start(locator, { name: "w2" })];

      await harness.openApp(prog.definitions, url, async (app) => {
        const workerIds = [
          await harness.liveWorkerId(app, workers[0]!.pid),
          await harness.liveWorkerId(app, workers[1]!.pid),
        ];

        const started = await harness.whenRangeOpen(() =>
          app.start(prog.loadPoint, { members: MEMBER_COUNT, finish: true }),
        );

        // guarantee: D15p
        assert.equal(started.kind, "STARTED", JSON.stringify(started));

        if (started.kind !== "STARTED") {
          return;
        }

        const run = started.run;

        await waitAllStarted(url, `${String(MEMBER_COUNT)} member bodies at the hold gate`);
        await waitSuspendedInWait(app, run);
        const startsBeforeHold = await ledger.bodyStarts(url, "member");

        assert.deepEqual(
          sortedKeys(startsBeforeHold.map((start) => start.key)),
          sortedKeys(ALL_KEYS),
          String(startsBeforeHold.length),
        );

        await ledger.openGate(url, HOLD_GATE);
        // Member 0 has no finish gate: it ends first, so the kill lands after the ending began.
        await harness.waitUntil(
          async () => ((await ledger.effects(url)).some((effect) => effect.key === "0") ? true : undefined),
          { bound: harness.STEP_BOUND, what: "the first member ended" },
        );
        // The end of member 0 woke one slice that folded it and suspended again; the kill lands while the run holds no seat.
        await harness.waitUntil(
          async () => {
            const wakeUps = invariants.eventsOf(await invariants.history(app, run), "WAKE_UP_ENDED_EVENT");
            const last = wakeUps[wakeUps.length - 1];

            if (wakeUps.length < 2 || last?.endedHow !== "SUSPENDED") {
              return undefined;
            }

            return (await invariants.openWakeUpCount(app)) === 0 ? true : undefined;
          },
          { bound: harness.STEP_BOUND, what: "member 0 end folded and the run suspended" },
        );

        const starts = await ledger.bodyStarts(url, "member");
        const firstPids = pidsOf(workers[0]!);
        const victimIndex = starts.some((start) => firstPids.has(start.pid) && start.key !== "0") ? 0 : 1;
        const victim = workers[victimIndex]!;
        const survivor = workers[1 - victimIndex]!;
        const victimPids = pidsOf(victim);
        const victimStarts = starts.filter((start) => victimPids.has(start.pid));

        assert.ok(
          victimStarts.some((start) => start.key !== "0"),
          `the victim worker holds no member waiting at the finish gate: ${JSON.stringify(victimStarts.slice(0, 3))}`,
        );
        const killedWorker = workerIds[victimIndex];
        const survivorWorker = workerIds[1 - victimIndex];

        assert.ok(killedWorker !== undefined && survivorWorker !== undefined, "missing worker ids");

        const lostKeys = new Set(
          victimStarts.filter((start) => start.key !== "0").map((start) => start.key),
        );

        await victim.killTree();
        await ledger.openGate(url, FINISH_GATE);
        const end = await helpers.waitForEnd(app, run, { bound: KILL_END_BOUND });
        const expectedStarts: Record<string, number> = {};

        for (const key of ALL_KEYS) {
          expectedStarts[invariants.pairKey("member", key)] = lostKeys.has(key) ? 2 : 1;
        }

        await checkLoadEnd(app, url, run, end, expectedStarts, false);
        const lostWakeUps = await invariants.checkLostWakeUps(app, run, killedWorker, { requireLoss: false });

        assert.equal(lostWakeUps, 0, `the kill lost ${String(lostWakeUps)} wake-ups of the suspended run`);
        const refs = await taskRefs(app, run);
        const allStarts = await ledger.bodyStarts(url, "member");
        let lostChecked = 0;

        for (const key of sortedKeys(lostKeys)) {
          const ref = refs.get(key);

          assert.ok(ref !== undefined, `no task run of member ${key}`);
          const facts = await invariants.attempts(app, ref);

          invariants.checkAttemptSequence(facts, { subject: `member ${key}` });
          assert.equal(facts.length, 2, `${key}: ${JSON.stringify(facts)}`);
          const attemptFirst = facts[0];
          const attemptSecond = facts[1];

          assert.ok(attemptFirst !== undefined && attemptSecond !== undefined, `${key}: missing attempt`);
          assert.equal(attemptFirst.kind, "ENDED", `${key}: ${JSON.stringify(attemptFirst)}`);
          assert.ok(attemptFirst.kind === "ENDED", `${key}: ${JSON.stringify(attemptFirst)}`);
          assert.equal(attemptFirst.end.kind, "ATTEMPT_ENDED_BY_ENGINE", `${key}: ${JSON.stringify(attemptFirst)}`);
          assert.ok(attemptFirst.end.kind === "ATTEMPT_ENDED_BY_ENGINE", `${key}: ${JSON.stringify(attemptFirst)}`);
          assert.equal(attemptFirst.end.code, "ATTEMPT_LOST_WITH_WORKER", `${key}: ${JSON.stringify(attemptFirst)}`);
          assert.ok(
            invariants.isSameId(attemptFirst.worker, killedWorker),
            `${key}: ${JSON.stringify(attemptFirst.worker)}`,
          );
          assert.equal(attemptSecond.kind, "ENDED", `${key}: ${JSON.stringify(attemptSecond)}`);
          assert.ok(
            attemptSecond.kind === "ENDED" && attemptSecond.end.kind === "ATTEMPT_COMPLETED",
            `${key}: ${JSON.stringify(attemptSecond)}`,
          );
          assert.ok(
            invariants.isSameId(attemptSecond.worker, survivorWorker),
            `${key}: ${JSON.stringify(attemptSecond.worker)}`,
          );
          // No member body starts after its task run ended: every start is of an attempt of that run, and the
          // second attempt starts after the lost attempt ended.
          invariants.checkAttemptStarts(
            allStarts.filter((start) => start.key === key),
            facts,
            { subject: `member ${key}` },
          );
          lostChecked += 1;
        }

        assert.equal(lostChecked, lostKeys.size, `${String(lostChecked)} lost members checked`);
        assert.ok(lostChecked > 0, "no lost member");
        await invariants.checkNoStuckRun(app);
        await helpers.checkFreshAppReads(prog.definitions, url, [[run, end]]);
        assert.ok(survivor.alive(), "the surviving worker stopped");
      });
    });
  }, 600_000);
});
