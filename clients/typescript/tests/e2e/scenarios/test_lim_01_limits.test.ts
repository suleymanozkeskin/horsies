// Scenario LIM-01 (limits): a full REFUSE run limit refuses every way of making a run; a recorded refusal replays.

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import { Client } from "pg";

import * as H from "../../../horsies/src/index.ts";

import * as harness from "./harness.ts";
import { feedSince, watchFeed } from "./helpers_feed.ts";
import * as helpers from "./helpers.ts";
import * as invariants from "./invariants.ts";
import * as ledger from "./ledger.ts";
import { DEATH_SPAN_MS, type Mode } from "./programs/common.ts";
import {
  LIMIT_MAX_OPEN,
  LIMIT_NAME,
  Resume,
  VENDOR_GATE,
  program,
  type CallIn,
  type Program,
} from "./programs/limits.ts";

const MODES: readonly Mode[] = ["isolated", "shared_async"];
const DELAY = H.Duration.seconds(3);

/** The delay of the send that arrives at the full limit. */
const RECOVERY_BOUND = H.Duration.milliseconds(DEATH_SPAN_MS + 60_000);

/** From the kill to the end of the orchestrating run: no recovery is needed (it is suspended), so only the boot of a
 * new worker and the wake-up count (the Python `test_limits.py` bound, with the TypeScript death span). */
const STEP_BOUND = harness.STEP_BOUND;

type StepRead = {
  readonly kind: string;
  readonly value?: { readonly facts: H.StepFacts; readonly outcome: unknown };
};

async function readStep(
  app: H.Horsies,
  run: invariants.AnyWorkflowRunRef,
  step: number | string,
  definition: unknown,
): Promise<StepRead> {
  const call = app.step as unknown as (
    run: invariants.AnyWorkflowRunRef,
    step: number | string,
    definition: unknown,
  ) => Promise<StepRead>;

  return await call.call(app, run, step, definition);
}

function isRunLimitFull(refused: { readonly kind: string; readonly reason?: unknown }): boolean {
  if (refused.kind !== "NOT_SENT" && refused.kind !== "NOT_STARTED") {
    return false;
  }

  const reason = refused.reason as
    | { readonly kind?: string; readonly limit?: string; readonly maxOpen?: number }
    | undefined;

  return reason?.kind === "RUN_LIMIT_FULL"
    && reason.limit === LIMIT_NAME
    && reason.maxOpen === LIMIT_MAX_OPEN;
}

function isRefusedCall(outcome: unknown): boolean {
  const value = outcome as
    | {
        readonly kind?: string;
        readonly reason?: { readonly kind?: string; readonly code?: string };
      }
    | undefined;

  return value?.kind === "NOT_COMPLETED"
    && value.reason?.kind === "BUILT_IN_FAILURE"
    && value.reason.code === "RUN_LIMIT_FULL";
}

function outcomeDetail(outcome: unknown): string {
  const reason = (outcome as { readonly reason?: { readonly detail?: unknown } } | undefined)?.reason;

  return typeof reason?.detail === "string" ? reason.detail : "";
}

async function placesHeld(app: H.Horsies): Promise<readonly H.RunSummary[]> {
  const found = await app.limits.listRuns(LIMIT_NAME, {
    role: "HOLDS_PLACE",
    pageSize: invariants.PAGE_SIZE,
  });

  // guarantee: R08p
  assert.equal(found.kind, "FOUND", JSON.stringify(found));

  if (found.kind !== "FOUND") {
    throw new Error(JSON.stringify(found));
  }

  return found.value.items;
}

async function waitSuspendedWaiting(app: H.Horsies, run: invariants.AnyWorkflowRunRef): Promise<void> {
  // The orchestrating durable waits for its Resume signal: a WAIT_FOR_FIRST step is open and its last wake-up ended
  // RE_ARMED: the wait has a time.
  await harness.waitUntil(
    async () => {
      const waiting = (await invariants.steps(app, run)).some(
        (step) =>
          (step.state === "PENDING" || step.state === "READY" || step.state === "STARTED")
          && step.kind === "WAIT_FOR_FIRST",
      );

      const wakeUps = invariants.eventsOf(await invariants.history(app, run), "WAKE_UP_ENDED_EVENT");
      const last = wakeUps[wakeUps.length - 1];

      return waiting && last !== undefined && last.endedHow === "RE_ARMED" ? true : undefined;
    },
    { bound: STEP_BOUND, what: "the orchestrating run suspended at its Resume wait" },
  );
}

async function checkRefusedStep(
  app: H.Horsies,
  run: invariants.AnyWorkflowRunRef,
  number: number,
  definition: unknown,
  kind: H.StepKind,
): Promise<void> {
  // The call of step `number` ended FAILED with no run, and its outcome is the refusal.
  const found = await readStep(app, run, number, definition);

  // guarantee: D20p
  assert.equal(found.kind, "FOUND", JSON.stringify(found));
  // guarantee: G08p
  assert.notEqual(found.value, undefined, JSON.stringify(found));
  const facts = (found.value as StepRead["value"])?.facts;

  // guarantee: S1
  assert.ok(facts !== undefined, JSON.stringify(found));
  // guarantee: W10
  assert.equal(facts.kind, kind, JSON.stringify(facts));
  // guarantee: S14
  assert.equal(facts.state, "ENDED", JSON.stringify(facts));

  if (facts.state === "ENDED") {
    assert.equal(facts.run.kind, "NO_RUN", JSON.stringify(facts));
    assert.equal(facts.end, "FAILED", JSON.stringify(facts));
  }

  const outcome = found.value?.outcome;

  assert.ok(isRefusedCall(outcome), JSON.stringify(outcome));
  assert.ok(outcomeDetail(outcome).includes(LIMIT_NAME), JSON.stringify(outcome));
}

async function runLimitScenario(app: H.Horsies, prog: Program, url: string, workers: harness.Workers, mode: Mode): Promise<void> {
  const locator = `limits:${mode}`;
  const first = workers.start(locator, { name: "w1" });
  const killedWorker = await harness.liveWorkerId(app, first.pid);

  // S1: a batch that meets the limit on its second item writes nothing, not even the first item.
  const items = [0, 1, 2].map((n) => ({ input: { ref: `batch-${String(n)}`, hold: false } as CallIn }));
  const batch = await harness.whenRangeOpen(() => app.sendBatch(prog.callVendor, items));
  const batchReason = batch.kind === "NOT_SENT" ? batch.reason : undefined;

  assert.equal(batch.kind, "NOT_SENT", JSON.stringify(batch));
  assert.equal(batchReason?.kind, "BATCH_ITEM_RUN_LIMIT_FULL", JSON.stringify(batch));
  assert.equal(batchReason?.item, 1, JSON.stringify(batchReason));
  assert.equal(batchReason?.limit, LIMIT_NAME, JSON.stringify(batchReason));
  assert.deepEqual(await placesHeld(app), [], "the refused batch holds a place");

  // A start batch that meets the limit on its second item starts no item.
  const startBatch = await app.startBatch(prog.vendorSession, [{ input: { ref: "sb-0" } }, { input: { ref: "sb-1" } }]);
  const startReason = startBatch.kind === "NOT_STARTED" ? startBatch.reason : undefined;

  // guarantee: S1
  assert.equal(startReason?.kind, "BATCH_ITEM_RUN_LIMIT_FULL", JSON.stringify(startBatch));
  assert.equal(startReason?.item, 1, JSON.stringify(startReason));
  assert.equal(startReason?.limit, LIMIT_NAME, JSON.stringify(startReason));
  assert.deepEqual(await placesHeld(app), [], "the refused start batch holds a place");

  // One run holds the only place at the gate.
  const sent = await app.send(prog.callVendor, { ref: "holder", hold: true });

  assert.equal(sent.kind, "SENT", JSON.stringify(sent));

  if (sent.kind !== "SENT") {
    return;
  }

  const holder = sent.run;

  await harness.waitUntil(
    async () => ((await ledger.bodyStarts(url, "vendor")).length > 0 ? true : undefined),
    { bound: STEP_BOUND, what: "the holder body at its gate" },
  );
  const held = await placesHeld(app);

  assert.equal(held.length, 1, `places held: ${JSON.stringify(held)}`);
  invariants.assertSameIds(
    held.map((item) => item.run),
    [holder.id],
    "places held",
  );
  const limitState = await app.limits.state(LIMIT_NAME);

  assert.equal(limitState.kind, "FOUND", JSON.stringify(limitState));
  assert.equal(limitState.kind === "FOUND" ? limitState.value.maxOpen : undefined, LIMIT_MAX_OPEN, JSON.stringify(limitState));

  // R08: the caller refusals, with the limit and its live bound. S1/D20: nothing is written.
  const refusedSend = await app.send(prog.callVendor, { ref: "caller-send", hold: false });

  assert.equal(refusedSend.kind, "NOT_SENT", JSON.stringify(refusedSend));
  assert.ok(isRunLimitFull(refusedSend), JSON.stringify(refusedSend));
  const refusedStart = await app.start(prog.vendorSession, { ref: "caller-start" });

  assert.equal(refusedStart.kind, "NOT_STARTED", JSON.stringify(refusedStart));
  assert.ok(isRunLimitFull(refusedStart), JSON.stringify(refusedStart));
  const delayed = await app.send(prog.callVendor, { ref: "delayed", hold: false }, { delay: DELAY });

  assert.equal(delayed.kind, "SENT", JSON.stringify(delayed));

  if (delayed.kind !== "SENT") {
    return;
  }

  // D20, G08: a durable that steps and runs a child, and a graph with a child node.
  const orchestrated = await app.start(prog.orchestrate, { ref: "orch" });

  assert.equal(orchestrated.kind, "STARTED", JSON.stringify(orchestrated));

  if (orchestrated.kind !== "STARTED") {
    return;
  }

  const graphed = await app.start(prog.vendorGraph, { ref: "graph" });

  assert.equal(graphed.kind, "STARTED", JSON.stringify(graphed));

  if (graphed.kind !== "STARTED") {
    return;
  }

  const graphEnd = await app.wait(graphed.run, { maxWait: STEP_BOUND });

  assert.equal(graphEnd.kind, "NOT_COMPLETED", JSON.stringify(graphEnd));
  assert.equal(
    graphEnd.kind === "NOT_COMPLETED" ? (graphEnd.reason as { readonly kind?: string }).kind : undefined,
    "END_JOIN_NOT_MET",
    JSON.stringify(graphEnd),
  );
  const delayedEnd = await app.wait(delayed.run, { maxWait: STEP_BOUND });

  assert.equal(delayedEnd.kind, "NOT_COMPLETED", JSON.stringify(delayedEnd));

  if (delayedEnd.kind === "NOT_COMPLETED") {
    const reason = delayedEnd.reason as { readonly kind?: string; readonly code?: string };

    assert.equal(reason.kind, "CANCELLED", JSON.stringify(delayedEnd));
    assert.equal(reason.code, "REFUSED_BY_RUN_LIMIT", JSON.stringify(delayedEnd));
  }

  await waitSuspendedWaiting(app, orchestrated.run);
  invariants.assertSameIds(
    (await placesHeld(app)).map((item) => item.run),
    [holder.id],
    "a refused call took the place",
  );

  // The place frees; the worker dies while the orchestrating run waits; a fresh worker replays it.
  await ledger.openGate(url, VENDOR_GATE);
  const holderEnd = await app.wait(holder, { maxWait: STEP_BOUND });

  assert.deepEqual(holderEnd, { kind: "COMPLETED", value: "holder" }, JSON.stringify(holderEnd));
  const holderState = await app.state(holder);

  assert.equal(holderState.kind, "FOUND", JSON.stringify(holderState));

  if (holderState.kind === "FOUND") {
    assert.ok(
      holderState.value.state.kind === "ENDED" && holderState.value.state.end === "COMPLETED",
      JSON.stringify(holderState),
    );
  }

  assert.deepEqual(await placesHeld(app), [], "the place is still held after the holder ended");
  await first.killTree();
  const second = workers.start(locator, { name: "w2" });

  await harness.liveWorkerId(app, second.pid);
  const signaled = await app.signal(orchestrated.run, Resume, { note: "go" });

  assert.equal(signaled.kind, "SIGNALED", JSON.stringify(signaled));
  const end = await app.wait(orchestrated.run, { maxWait: RECOVERY_BOUND });

  assert.deepEqual(
    end,
    { kind: "COMPLETED", value: { stepCode: "RUN_LIMIT_FULL", childCode: "RUN_LIMIT_FULL" } },
    JSON.stringify(end),
  );

  // outcome_everywhere.
  await invariants.checkWorkflowEnd(app, orchestrated.run, "COMPLETED", end);
  await invariants.checkEndReads(
    app,
    graphed.run,
    "FAILED",
    (outcome) => {
      const value = outcome as { readonly kind?: string; readonly reason?: { readonly kind?: string } };

      return value.kind === "NOT_COMPLETED" && value.reason?.kind === "END_JOIN_NOT_MET";
    },
    { subject: "graph" },
  );
  await invariants.checkEndReads(
    app,
    delayed.run,
    "CANCELLED",
    (outcome) => {
      const value = outcome as {
        readonly kind?: string;
        readonly reason?: { readonly kind?: string; readonly code?: string };
      };

      return value.kind === "NOT_COMPLETED"
        && value.reason?.kind === "CANCELLED"
        && value.reason.code === "REFUSED_BY_RUN_LIMIT";
    },
    { subject: "delayed send" },
  );
  await checkRefusedStep(app, orchestrated.run, 1, prog.callVendor, "TASK");
  await checkRefusedStep(app, orchestrated.run, 2, prog.vendorSession, "CHILD");
  const node = await readStep(app, graphed.run, "session", prog.vendorSession);

  assert.equal(node.kind, "FOUND", JSON.stringify(node));
  assert.ok(isRefusedCall(node.value?.outcome), JSON.stringify(node));
  const nodeFacts = node.value?.facts;

  assert.equal(nodeFacts?.state, "ENDED", JSON.stringify(nodeFacts));

  if (nodeFacts?.state === "ENDED") {
    assert.equal(nodeFacts.run.kind, "NO_RUN", JSON.stringify(nodeFacts));
  }

  assert.equal(
    outcomeDetail(node.value?.outcome),
    "child workflow run limit is full (REFUSE)",
    JSON.stringify(node.value?.outcome),
  );

  // effects_once, bodies_bounded: only the holder ever ran a body.
  await invariants.checkEffectsOnce(url, { vendor: new Set(["holder"]) });
  await invariants.checkBodyStarts(url, { [invariants.pairKey("vendor", "holder")]: 1 });

  // history_matches_effects: the holder's one attempt completed and is the attempt that applied the effect.
  const attempts = await invariants.attempts(app, holder);

  assert.equal(attempts.length, 1, JSON.stringify(attempts));
  const firstAttempt = attempts[0];

  assert.ok(firstAttempt !== undefined && firstAttempt.kind === "ENDED", JSON.stringify(attempts));
  assert.equal(
    firstAttempt?.kind === "ENDED" ? firstAttempt.end.kind : undefined,
    "ATTEMPT_COMPLETED",
    JSON.stringify(firstAttempt),
  );
  const applied = await ledger.effects(url);

  assert.deepEqual(applied.map((effect) => effect.attempt), [firstAttempt?.number], JSON.stringify({ applied, attempts }));

  // Nothing was written for a refused call: the only run that did not complete is the delayed one, and no run of
  // vendor_session exists (the caller start, the child step and the child node were all refused).
  const notCompleted = await app.ops.listRuns(H.RunFilter.endedTaskRuns({ ends: H.NOT_COMPLETED_ENDS }), {
    pageSize: invariants.PAGE_SIZE,
  });

  assert.equal(notCompleted.kind, "FOUND", JSON.stringify(notCompleted));

  if (notCompleted.kind !== "FOUND") {
    return;
  }

  invariants.assertSameIds(
    notCompleted.value.items.map((item) => item.run),
    [delayed.run.id],
    "not-completed task runs",
  );

  const workflows: readonly (readonly [H.WorkflowDefinition<unknown, unknown, unknown>, readonly H.WorkflowRunId[]])[] = [
    [prog.vendorSession, []],
    [prog.orchestrate, [orchestrated.run.id]],
    [prog.vendorGraph, [graphed.run.id]],
  ];

  for (const [workflow, wantedRuns] of workflows) {
    const foundRuns = await app.ops.listRuns(H.RunFilter.workflowRuns({ workflow }), {
      pageSize: invariants.PAGE_SIZE,
    });

    assert.equal(foundRuns.kind, "FOUND", JSON.stringify(foundRuns));

    if (foundRuns.kind === "FOUND") {
      invariants.assertSameIds(
        foundRuns.value.items.map((item) => item.run),
        wantedRuns,
        `runs of workflow ${workflow.name}`,
      );
    }
  }

  const refusedTasks = await app.ops.listRuns(H.RunFilter.endedTaskRuns({ ends: H.NOT_COMPLETED_ENDS, task: prog.callVendor }), {
    pageSize: invariants.PAGE_SIZE,
  });

  assert.equal(refusedTasks.kind, "FOUND", JSON.stringify(refusedTasks));

  if (refusedTasks.kind === "FOUND") {
    invariants.assertSameIds(
      refusedTasks.value.items.map((item) => item.run),
      [delayed.run.id],
      "refused vendor task runs",
    );
  }

  const client = new Client({ connectionString: url });

  await client.connect();

  let taskRows: number;

  try {
    const counted = await client.query("SELECT count(*)::int AS n FROM horsies.horsies_task_runs");

    taskRows = Number(counted.rows[0]?.n);
  } finally {
    await client.end();
  }

  assert.equal(taskRows, 2, `task run rows written: ${String(taskRows)} (only holder and delayed)`);

  // outcome_everywhere on a fresh app, no_stuck_run, and the kill left no lost wake-up (the run was suspended,
  // not running).
  await helpers.checkFreshAppReads(prog.definitions, url, [
    [orchestrated.run, end],
    [graphed.run, graphEnd],
    [delayed.run, delayedEnd],
    [holder, holderEnd],
  ]);
  await invariants.checkNoStuckRun(app);
  await invariants.checkLostWakeUps(app, orchestrated.run, killedWorker, { requireLoss: false });
}

async function runKeyBeforeLimit(app: H.Horsies, prog: Program, url: string): Promise<void> {
  const key = H.Once("lim01-key-first", { keep: H.Duration.minutes(1) });
  const value: CallIn = { ref: "holder-key", hold: true };
  const first = await harness.whenRangeOpen(() => app.sendKeyed(prog.callVendor, value, { key }));

  assert.ok(first.kind === "SENT" && !first.alreadySent, JSON.stringify(first));
  await harness.waitUntil(
    async () => ((await ledger.bodyStarts(url, "vendor")).some((start) => start.key === "holder-key") ? true : undefined),
    { bound: STEP_BOUND, what: "the keyed holder at its gate" },
  );
  const replay = await app.sendKeyed(prog.callVendor, value, { key });

  // guarantee: R03p
  assert.ok(replay.kind === "SENT" && replay.alreadySent, JSON.stringify(replay));
  invariants.assertSameIds([replay.run.id], [first.run.id], "the replay at a full limit");
  const conflict = await app.sendKeyed(prog.callVendor, { ref: "other-input", hold: false }, { key });

  // guarantee: R03p
  assert.equal(conflict.kind, "KEY_CONFLICT", JSON.stringify(conflict));
  const secondKey = H.Once("lim01-key-second", { keep: H.Duration.minutes(1) });
  const refused = await app.sendKeyed(prog.callVendor, { ref: "new-key", hold: false }, { key: secondKey });

  assert.ok(isRunLimitFull(refused), JSON.stringify(refused));
  await ledger.openGate(url, VENDOR_GATE);
  const end = await app.wait(first.run, { maxWait: STEP_BOUND });

  assert.equal(end.kind, "COMPLETED", JSON.stringify(end));
  await invariants.checkNoStuckRun(app);
}

describe("LIM-01 a key answers before the run limit", () => {
  test("lim_01_a_key_answers_before_the_run_limit", async () => {
    await harness.withScenario("lim01_key", async ({ url, workers }) => {
      const prog = program("shared_async");

      await harness.openApp(prog.definitions, url, async (app) => {
        const worker = workers.start("limits:shared_async", { name: "w1" });

        await harness.liveWorkerId(app, worker.pid);
        await runKeyBeforeLimit(app, prog, url);
      });
    });
  }, 180_000);
});

test("lim_01_the_feed_holds_the_end_of_a_refused_task_step", async () => {
  await harness.withScenario("lim01_refused_step", async ({ url, workers }) => {
    const prog = program("shared_async");

    await harness.openApp(prog.definitions, url, async (app) => {
      const worker = workers.start("limits:shared_async", { name: "w1" });

      await harness.liveWorkerId(app, worker.pid);
      const feedStart = await watchFeed(app, "refused_step");
      const started = await harness.whenRangeOpen(() => app.start(prog.twoSteps, { ref: "two" }));

      assert.equal(started.kind, "STARTED", JSON.stringify(started));

      if (started.kind !== "STARTED") {
        throw new Error(JSON.stringify(started));
      }

      const run = started.run;

      await harness.waitUntil(
        async () => ((await ledger.bodyStarts(url, "vendor")).some((start) => start.key === "two-first") ? true : undefined),
        { bound: STEP_BOUND, what: "the body of the first step at its gate" },
      );
      await ledger.openGate(url, VENDOR_GATE);
      const end = await helpers.waitForEnd(app, run, { bound: STEP_BOUND });

      assert.deepEqual(end, { kind: "COMPLETED", value: "RUN_LIMIT_FULL" }, JSON.stringify(end));
      const fed = await feedSince(app, "refused_step", feedStart);

      // Step 1 has a task run and step 2 has none; the later steps are the wait of the function.
      const recorded = fed.flatMap((event) =>
        event.kind === "STEP_RECORDED_EVENT" && invariants.isSameId(event.run, run.id) && event.step <= 2
          ? [[event.step, event.stepKind, event.state]]
          : []
      );

      // guarantee: E11p
      assert.deepEqual(recorded, [[2, "TASK", "FAILED"]], `feed end of the refused step: ${JSON.stringify(recorded)}`);
      await invariants.checkNoStuckRun(app);
    });
  });
}, 180_000);

describe("LIM-01 a full REFUSE limit refuses every way of making a run and a recorded refusal replays", () => {
  for (const mode of MODES) {
    test(`lim_01_a_full_refuse_limit_refuses_every_way_of_making_a_run_and_a_recorded_refusal_replays_the_same [${mode}]`, async () => {
      await harness.withScenario("lim01_limits", async ({ url, workers }) => {
        const prog = program(mode);

        await harness.openApp(prog.definitions, url, async (app) => {
          await runLimitScenario(app, prog, url, workers, mode);
        });
      });
    }, 360_000);
  }
});
