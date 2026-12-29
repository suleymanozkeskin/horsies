// Scenario CTL-06: a fleet supervisor. A durable function starts three durable members and commands them through
// recorded calls (pause, signal, resume, request an end, read a state, read a published value, cancel); the worker is
// killed while its inline step stands between two commands. Each command is applied once, and the steps read shows the
// recorded step of every call.

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import * as H from "../../../perennial/src/index.ts";

import * as helpers from "./helpers.ts";
import * as helpersH from "./helpers_h.ts";
import * as helpersK from "./helpers_k.ts";
import * as harness from "./harness.ts";
import { comparable, feedSince, watchFeed } from "./helpers_feed.ts";
import * as invariants from "./invariants.ts";
import * as ledger from "./ledger.ts";
import { endWaitingSession, whileWritesWait } from "./lost_sessions.ts";
import { MODES, type Mode } from "./programs/common.ts";
import {
  MEMBER_STEP_NUMBERS,
  Wake,
  locatorName,
  program,
  type Supervised,
  type SupervisorOptions,
} from "./programs/fleet.ts";

const LABEL = "S1";
const SWEEPER = `${LABEL}:sweeper`;
const LISTENER = `${LABEL}:listener`;
const ZERO_WAIT = H.Duration.microseconds(0);

// The specification of CTL-06: the steps of the supervisor, in order, by call (the signal call is absent when the
// caller sends the signal).
const STEP_KINDS_AFTER_THE_STARTS: readonly H.StepKind[] = [
  "RECORDED_COMMAND", // pause the sweeper
  "RECORDED_VALUE", // ctx.newId, the request id of the signal (only when the supervisor signals)
  "SIGNAL", // signal the listener (only when the supervisor signals)
  "INLINE_TASK", // the checkpoint (a TASK step when the checkpoint is queued)
  "RECORDED_COMMAND", // resume the sweeper
  "RECORDED_COMMAND", // request the end of the idler
  "RECORDED_READ", // the state of the sweeper
  "RECORDED_READ", // the published value of the listener
  "RECORDED_COMMAND", // cancel the listener
];

const SIGNAL_REQUEST_ID_STEPS: ReadonlySet<H.StepKind> = new Set(["RECORDED_VALUE", "SIGNAL"]);

function expectedStepKinds(options: SupervisorOptions): H.StepKind[] {
  let after = STEP_KINDS_AFTER_THE_STARTS.filter((kind) => options.supervisorSignals || !SIGNAL_REQUEST_ID_STEPS.has(kind));

  if (!options.inlineCheckpoint) {
    after = after.map((kind) => (kind === "INLINE_TASK" ? "TASK" : kind));
  }

  return ["START", "START", "START", ...after];
}

async function checkCancelledByReads(
  app: H.Perennial,
  run: invariants.AnyWorkflowRunRef,
  cause: H.CancelCause,
): Promise<void> {
  const waited = await invariants.waitWorkflow(app, run, ZERO_WAIT);

  const value = waited as {
    readonly kind: string;
    readonly reason?: { readonly kind: string; readonly code?: string };
  };

  // guarantee: P8-6
  assert.equal(value.kind, "NOT_COMPLETED", JSON.stringify(waited));
  // guarantee: B62
  assert.equal(value.reason?.kind, "CANCELLED", JSON.stringify(waited));
  // guarantee: D04p
  assert.equal(value.reason?.code, cause, JSON.stringify(waited));
  const state = await app.state(run);

  // guarantee: R41p
  assert.equal(state.kind, "FOUND", JSON.stringify(state));

  if (state.kind === "FOUND") {
    assert.equal(state.value.state.kind, "ENDED", JSON.stringify(state));
    assert.equal(state.value.state.end, "CANCELLED", JSON.stringify(state));
  }
}

async function countEvents<K extends H.WorkflowRunEvent["kind"]>(
  app: H.Perennial,
  run: invariants.AnyWorkflowRunRef,
  kind: K,
): Promise<number> {
  return invariants.eventsOf(await invariants.history(app, run), kind).length;
}

async function waitForCheckpoint(app: H.Perennial, url: string, root: invariants.AnyWorkflowRunRef): Promise<void> {
  await harness.waitUntil(
    async () => {
      if ((await ledger.bodyStarts(url, "checkpoint")).some((start) => start.key === LABEL)) {
        return true;
      }

      const outcome = await invariants.waitWorkflow(app, root, ZERO_WAIT);

      if (outcome.kind !== "STILL_OPEN") {
        throw new Error(`the supervisor ended before its checkpoint: ${JSON.stringify(outcome)}`);
      }

      return undefined;
    },
    { bound: harness.STEP_BOUND, what: "the checkpoint standing at its gate" },
  );
}

async function waitForStarts(
  app: H.Perennial,
  root: invariants.AnyWorkflowRunRef,
  url: string,
  body: string,
  key: string,
  count: number,
): Promise<void> {
  await harness.waitUntil(
    async () => {
      if ((await ledger.bodyStarts(url, body)).filter((start) => start.key === key).length >= count) {
        return true;
      }

      const outcome = await invariants.waitWorkflow(app, root, ZERO_WAIT);

      if (outcome.kind !== "STILL_OPEN") {
        throw new Error(`the supervisor ended before ${String(count)} starts of ${body} ${key}: ${JSON.stringify(outcome)}`);
      }

      return undefined;
    },
    { bound: harness.RECOVERY_BOUND, what: `${String(count)} starts of ${body} ${key}` },
  );
}

async function runFleet(
  scenario: harness.Scenario,
  mode: Mode,
  options: SupervisorOptions,
): Promise<void> {
  const prog = program(mode, options);
  const locator = locatorName(mode, options);
  const first = scenario.workers.start(locator, { name: "w1" });

  await harness.openApp(prog.definitions, scenario.url, async (app) => {
    const killedWorker = await helpersH.liveWorkerId(app, first.pid);
    const feedStart = await watchFeed(app, "ctl06");
    const url = scenario.url;
    const root = await helpersH.startWorkflow(app, prog.supervisor, { label: LABEL });

    // The supervisor stands in its inline step, after its pause and its signal; the listener holds its step.
    const sweeper = await helpersH.sentRun(app, root, MEMBER_STEP_NUMBERS.sweeper, prog.sweeper, {
      what: "the run of the sweeper",
    });

    const listener = await helpersH.sentRun(app, root, MEMBER_STEP_NUMBERS.listener, prog.listener, {
      what: "the run of the listener",
    });

    const idler = await helpersH.sentRun(app, root, MEMBER_STEP_NUMBERS.idler, prog.idler, {
      what: "the run of the idler",
    });

    if (!options.supervisorSignals) {
      const sent = await app.signal(listener, Wake, { note: "caller" });

      assert.equal(sent.kind, "SIGNALED", JSON.stringify(sent));
    }

    await waitForCheckpoint(app, url, root);
    await helpers.waitBodyKeys(url, "hold", new Set([LISTENER]));
    await helpersK.waitState(
      app,
      sweeper,
      { kind: "PAUSED", pauseReason: "RUN", text: "PAUSED RUN" },
      { what: "the sweeper paused by the supervisor" },
    );
    assert.ok(
      !(await ledger.bodyStarts(url, "tidy")).some((start) => start.key === SWEEPER),
      "tidy started while paused",
    );

    await first.killTree();
    const second = scenario.workers.start(locator, { name: "w2" });

    await helpersH.liveWorkerId(app, second.pid);
    await waitForStarts(app, root, url, "checkpoint", LABEL, 2);
    await waitForStarts(app, root, url, "hold", LISTENER, 2);
    await ledger.openGate(url, `checkpoint:${LABEL}`);

    const end = await helpers.waitForEnd(app, root, { bound: harness.RECOVERY_BOUND });

    assert.equal((end as { readonly kind: string }).kind, "COMPLETED", JSON.stringify(end));

    if ((end as { readonly kind: string }).kind !== "COMPLETED") {
      throw new Error(JSON.stringify(end));
    }

    const supervised = (end as { readonly value: Supervised }).value;

    assert.equal(supervised.label, LABEL, JSON.stringify(supervised));
    assert.equal(supervised.listenerStatus, "woken", JSON.stringify(supervised));
    assert.equal(supervised.pauseResult, "APPLIED", JSON.stringify(supervised));
    assert.equal(supervised.signalResult, options.supervisorSignals ? "SIGNALED" : "ABSENT", JSON.stringify(supervised));
    assert.equal(supervised.resumeResult, "APPLIED", JSON.stringify(supervised));
    assert.equal(supervised.endRequestResult, "END_REQUEST_RECORDED", JSON.stringify(supervised));
    assert.ok(
      new Set(["OPEN ACTIVE", "OPEN ENDING", "ENDED COMPLETED"]).has(supervised.sweeperState),
      JSON.stringify(supervised),
    );
    assert.equal(supervised.cancelResult, "APPLIED", JSON.stringify(supervised));
    await invariants.checkWorkflowEnd(app, root, "COMPLETED", end);

    const swept = await helpers.waitForEnd(app, sweeper, { bound: harness.RECOVERY_BOUND });

    assert.deepEqual(swept, { kind: "COMPLETED", value: { stage: "tidy", label: SWEEPER } });
    await invariants.checkWorkflowEnd(app, sweeper, "COMPLETED", swept);
    const listenerWaited = await helpers.waitForEnd(app, listener, { bound: harness.RECOVERY_BOUND });

    await checkCancelledByReads(app, listener, "CANCELLED_BY_RUN");
    const listenerCauses = await invariants.stateCauses(app, listener);

    assert.equal(
      listenerCauses.filter((cause) => cause === "ENDING_BY_RUN_CANCEL").length,
      1,
      `listener: ${JSON.stringify(listenerCauses)}`,
    );
    const listenerAccepted = invariants.eventsOf(await invariants.history(app, listener), "SIGNAL_ACCEPTED_EVENT");

    assert.equal(listenerAccepted.length, 1, JSON.stringify(listenerAccepted));
    const accepted = helpersH.must(listenerAccepted[0], "the listener accepted no signal");
    const delivery = accepted.delivery;

    assert.ok(
      delivery === "DELIVERED" || delivery === "BUFFERED",
      JSON.stringify(listenerAccepted),
    );
    await invariants.checkSignalsOnce(app, listener, [[delivery, invariants.SignalResolution.CONSUMED]]);
    await ledger.openGate(url, `hold:${LISTENER}`);
    const idlerWaited = await helpers.waitForEnd(app, idler, { bound: harness.RECOVERY_BOUND });

    await checkCancelledByReads(app, idler, "END_WINDOW_PASSED");
    const idlerCauses = await invariants.stateCauses(app, idler);

    assert.equal(
      idlerCauses.filter((cause) => cause === "ENDING_BY_END_WINDOW").length,
      1,
      `idler: ${JSON.stringify(idlerCauses)}`,
    );
    assert.equal(
      invariants.eventsOf(await invariants.history(app, idler), "END_REQUESTED_EVENT").length,
      1,
      "the end request was recorded twice",
    );

    // Each command appears once in the history of its target, with the cause of a command of a run.
    const sweeperCauses = await invariants.stateCauses(app, sweeper);
    const wanted: H.StateChangeCause[] = ["PAUSED_BY_RUN", "RESUMED_BY_RUN"];

    assert.deepEqual(
      sweeperCauses.filter((cause) => wanted.includes(cause)),
      wanted,
      `sweeper: ${JSON.stringify(sweeperCauses)}`,
    );
    assert.equal(await countEvents(app, sweeper, "COMMAND_APPLIED_EVENT"), 0, "a command that changed state");
    const fed = await feedSince(app, "ctl06", feedStart);

    for (const run of [root, sweeper, listener, idler]) {
      for (const kind of ["WORKFLOW_RUN_STATE_CHANGED_EVENT", "COMMAND_APPLIED_EVENT", "END_REQUESTED_EVENT"] as const) {
        const inFeed = fed.filter((event) => event.kind === kind && "runId" in event && invariants.isSameId(event.runId, run.id));
        const inHistory = invariants.eventsOf(await invariants.history(app, run), kind);

        // guarantee: E11p
        assert.deepEqual(comparable(inFeed), comparable(inHistory), `feed fleet records: ${run.id.toText()} ${kind}: ${JSON.stringify(inFeed)}`);
      }
    }

    const endRequests = fed.flatMap((event) => (event.kind === "END_REQUESTED_EVENT" ? [event.runId.toText()] : []));

    // guarantee: E11p
    assert.deepEqual(endRequests, [idler.id.toText()], `feed fleet records: ${JSON.stringify(endRequests)}`);

    // The steps read of the supervisor: one step of each recorded kind, all ended; the read decodes every step.
    const facts = await invariants.steps(app, root);
    const expectedKinds = expectedStepKinds(options);

    assert.deepEqual(facts.map((fact) => fact.kind), expectedKinds, JSON.stringify(facts.map((fact) => [fact.number, fact.kind])));
    assert.deepEqual(facts.map((fact) => fact.number), expectedKinds.map((_, index) => index + 1));

    for (const step of facts) {
      assert.equal(step.state, "ENDED", JSON.stringify(step));

      if (step.state === "ENDED") {
        assert.equal(step.end, "COMPLETED", JSON.stringify(step));
      }
    }

    // crash_traceable: the wake-up that held the inline step was lost with the killed worker; the held step of the
    // listener lost its attempt once and was retried.
    const lost = invariants
      .eventsOf(await invariants.history(app, root), "WAKE_UP_ENDED_EVENT")
      .filter((event) => event.endedHow === "WORKER_LOST");

    assert.equal(lost.length, 1, `the supervisor lost ${String(lost.length)} wake-ups, expected 1: ${JSON.stringify(lost)}`);
    await invariants.checkLostWakeUps(app, root, killedWorker, { requireLoss: true });

    const holdStep = helpersH.must(
      (await invariants.steps(app, listener)).find((step) => step.kind === "TASK"),
      "the listener has no TASK step",
    );

    assert.ok("run" in holdStep && holdStep.run.kind === "RUN", JSON.stringify(holdStep));

    const holdRunId = ("run" in holdStep && holdStep.run.kind === "RUN")
      ? holdStep.run.runId
      : throwNewError(`hold step has no run: ${JSON.stringify(holdStep)}`);

    const holdRun = prog.hold.ref(holdRunId as H.TaskRunId);
    const attempts = await invariants.attempts(app, holdRun);

    assert.equal(attempts.length, 2, JSON.stringify(attempts));
    assert.equal(
      invariants.checkLostThenRetried(attempts, { worker: killedWorker, subject: "hold", lastCompleted: false }),
      1,
    );

    const tidyStep = helpersH.must(
      (await invariants.steps(app, sweeper)).find((step) => step.kind === "TASK"),
      "the sweeper has no TASK step",
    );

    const tidyRead = await app.step(sweeper, tidyStep.number, prog.tidy);

    assert.equal(tidyRead.kind, "FOUND", JSON.stringify(tidyRead));

    if (tidyRead.kind !== "FOUND") {
      throw new Error(JSON.stringify(tidyRead));
    }

    const tidyFacts = tidyRead.value.facts as H.StepFacts;

    assert.ok("run" in tidyFacts && tidyFacts.run.kind === "RUN", JSON.stringify(tidyFacts));

    if (!("run" in tidyFacts) || tidyFacts.run.kind !== "RUN") {
      throw new Error(JSON.stringify(tidyFacts));
    }

    const tidyRun = prog.tidy.ref(tidyFacts.run.runId as H.TaskRunId);

    const checkpointSteps = (await invariants.steps(app, root))
      .filter((step) => step.kind === "INLINE_TASK" || step.kind === "TASK");

    assert.equal(checkpointSteps.length, 1, JSON.stringify(checkpointSteps));
    const checkpointStep = helpersH.must(checkpointSteps[0], "the supervisor has no checkpoint step");
    const checkpointRead = await app.step(root, checkpointStep.number, prog.checkpoint);

    assert.equal(checkpointRead.kind, "FOUND", JSON.stringify(checkpointRead));

    if (checkpointRead.kind !== "FOUND") {
      throw new Error(JSON.stringify(checkpointRead));
    }

    const checkpointFacts = checkpointRead.value.facts as H.StepFacts;

    assert.ok("run" in checkpointFacts && checkpointFacts.run.kind === "RUN", JSON.stringify(checkpointFacts));

    if (!("run" in checkpointFacts) || checkpointFacts.run.kind !== "RUN") {
      throw new Error(JSON.stringify(checkpointFacts));
    }

    const checkpointRun = prog.checkpoint.ref(checkpointFacts.run.runId as H.TaskRunId);

    const taskOrigins: readonly (readonly [invariants.AnyTaskRunRef, H.Origin])[] = [
      [tidyRun, { kind: "SENT_BY_RUN", runId: sweeper.id, step: tidyStep.number }],
      [checkpointRun, { kind: "SENT_BY_RUN", runId: root.id, step: checkpointStep.number }],
      [holdRun, { kind: "SENT_BY_RUN", runId: listener.id, step: holdStep.number }],
    ];

    for (const [run, origin] of taskOrigins) {
      await invariants.checkOrigin(app, run, origin);
    }

    // effects_once, bodies_bounded, no_overlap, lineage, outcome_everywhere on a fresh app, no_stuck_run.
    await invariants.checkEffectsOnce(url, {
      tidy: new Set([SWEEPER]),
      checkpoint: new Set([LABEL]),
    });
    await invariants.checkBodyStarts(url, {
      [invariants.pairKey("tidy", SWEEPER)]: 1,
      [invariants.pairKey("checkpoint", LABEL)]: 2,
      [invariants.pairKey("hold", LISTENER)]: 2,
    });
    await invariants.checkTokensGrow(url, "hold", { attemptsByKey: { [LISTENER]: attempts } });
    await invariants.checkTokensGrow(url, "checkpoint", {
      attemptsByKey: { [LABEL]: await invariants.attempts(app, checkpointRun) },
    });
    await invariants.checkOrigin(app, root, { kind: "SENT_BY_CALLER" });

    for (const [role, member] of [
      ["sweeper", sweeper],
      ["listener", listener],
      ["idler", idler],
    ] as const) {
      await invariants.checkOrigin(app, member, {
        kind: "SENT_BY_RUN",
        runId: root.id,
        step: MEMBER_STEP_NUMBERS[role],
      });
    }

    await helpers.checkFreshAppReads(prog.definitions, url, [
      [root, end],
      [sweeper, swept],
      [listener, listenerWaited],
      [idler, idlerWaited],
    ]);
    await invariants.checkNoStuckRun(app);
  });
}

function throwNewError(message: string): never {
  throw new Error(message);
}

describe("CTL-06 a fleet supervisor commands other runs through recorded calls", () => {
  for (const mode of MODES) {
    test(`ctl_06_a_supervisor_commands_other_runs_through_recorded_calls_across_a_worker_kill [${mode}]`, async () => {
      await harness.withScenario(`ctl06_${mode}`, async (scenario) => {
        await runFleet(scenario, mode, { supervisorSignals: false, inlineCheckpoint: false });
      });
    }, 300_000);
  }

  for (const mode of MODES) {
    test(`ctl_06_bug_the_supervisor_signals_the_listener_through_a_recorded_call [${mode}]`, async () => {
      await harness.withScenario(`ctl06_signal_${mode}`, async (scenario) => {
        await runFleet(scenario, mode, { supervisorSignals: true, inlineCheckpoint: false });
      });
    }, 300_000);
  }

  for (const mode of MODES) {
    test(`ctl_06_bug_the_worker_dies_while_the_checkpoint_is_an_inline_step [${mode}]`, async () => {
      await harness.withScenario(`ctl06_inline_${mode}`, async (scenario) => {
        await runFleet(scenario, mode, { supervisorSignals: false, inlineCheckpoint: true });
      });
    }, 300_000);
  }

  test("ctl_06_bug_the_history_of_a_run_that_another_run_commanded_is_readable", async () => {
    await harness.withScenario("ctl06_history", async ({ url, workers }) => {
      const mode: Mode = "shared_async";
      const options: SupervisorOptions = { supervisorSignals: false, inlineCheckpoint: false };
      const prog = program(mode, options);
      const locator = locatorName(mode, options);

      workers.start(locator, { name: "w1" });

      await harness.openApp(prog.definitions, url, async (app) => {
        await harness.waitForWorkers(app, 1);
        const root = await helpersH.startWorkflow(app, prog.supervisor, { label: LABEL });

        const listener = await helpersH.sentRun(app, root, MEMBER_STEP_NUMBERS.listener, prog.listener, {
          what: "the run of the listener",
        });

        const idler = await helpersH.sentRun(app, root, MEMBER_STEP_NUMBERS.idler, prog.idler, {
          what: "the run of the idler",
        });

        const sent = await app.signal(listener, Wake, { note: "caller" });

        assert.equal(sent.kind, "SIGNALED", JSON.stringify(sent));
        await waitForCheckpoint(app, url, root);
        await ledger.openGate(url, `checkpoint:${LABEL}`);
        await helpers.waitForEnd(app, root, { bound: harness.RECOVERY_BOUND });
        await helpers.waitForEnd(app, listener, { bound: harness.RECOVERY_BOUND });
        await ledger.openGate(url, `hold:${LISTENER}`);
        await helpers.waitForEnd(app, idler, { bound: harness.RECOVERY_BOUND });
        const causes = await invariants.stateCauses(app, listener);

        assert.equal(
          causes.filter((cause) => cause === "ENDING_BY_RUN_CANCEL").length,
          1,
          `listener: ${JSON.stringify(causes)}`,
        );
        assert.equal(await countEvents(app, listener, "SIGNAL_ACCEPTED_EVENT"), 1);
        assert.equal(await countEvents(app, listener, "SIGNAL_CONSUMED_EVENT"), 1);
        assert.equal(await countEvents(app, idler, "END_REQUESTED_EVENT"), 1, "the end request was recorded twice");
        assert.equal(
          (await invariants.stateCauses(app, idler)).filter((cause) => cause === "ENDING_BY_END_WINDOW").length,
          1,
        );
      });
    });
  }, 300_000);

  test("ctl_06_a_connection_that_breaks_while_an_end_request_is_written_costs_only_that_wake_up", async () => {
    // The write of the end request of the supervisor waits for a lock that the test holds; then the server ends its
    // session. The next wake-up requests the end again. The child process of the broken wake-up lives on: the step of
    // the listener, which stands in the same process, keeps its attempt.
    await harness.withScenario("ctl06_end_request", async ({ url, workers }) => {
      const mode: Mode = "shared_async";
      const options: SupervisorOptions = { supervisorSignals: false, inlineCheckpoint: false };
      const prog = program(mode, options);

      workers.start(locatorName(mode, options), { name: "w1" });

      await harness.openApp(prog.definitions, url, async (app) => {
        await harness.waitForWorkers(app, 1);
        const root = await helpersH.startWorkflow(app, prog.supervisor, { label: LABEL });

        const listener = await helpersH.sentRun(app, root, MEMBER_STEP_NUMBERS.listener, prog.listener, {
          what: "the run of the listener",
        });

        const idler = await helpersH.sentRun(app, root, MEMBER_STEP_NUMBERS.idler, prog.idler, {
          what: "the run of the idler",
        });

        const sent = await app.signal(listener, Wake, { note: "caller" });

        assert.equal(sent.kind, "SIGNALED", JSON.stringify(sent));
        await waitForCheckpoint(app, url, root);
        await helpers.waitBodyKeys(url, "hold", [LISTENER]);
        // The end request is the only signal that is written from here on.
        await whileWritesWait(url, "perennial_workflow_run_signals", async (holderPid) => {
          await ledger.openGate(url, `checkpoint:${LABEL}`);
          await endWaitingSession(url, { statement: "perennial_workflow_run_signals", behind: holderPid });
        });

        const end = await helpers.waitForEnd(app, root, { bound: harness.STEP_BOUND });

        assert.equal(end.kind, "COMPLETED", JSON.stringify(end));
        // guarantee: O11p
        assert.equal((end.value as Supervised).endRequestResult, "END_REQUEST_RECORDED", JSON.stringify(end));
        const requested = await countEvents(app, idler, "END_REQUESTED_EVENT");

        // guarantee: O11p
        assert.equal(requested, 1, `the end request was recorded ${String(requested)} times`);
        const wakeUps = invariants.checkWakeUpsSerial(await invariants.history(app, root));

        // guarantee: O11p
        assert.ok(
          wakeUps.every((wakeUp) => wakeUp.exitKind === undefined),
          `a lost connection ended a child process: ${JSON.stringify(wakeUps)}`,
        );
        const holds = (await ledger.bodyStarts(url, "hold")).filter((start) => start.key === LISTENER);

        // guarantee: O11p
        assert.equal(
          holds.length,
          1,
          `the listener lost its step with the connection of another run: ${JSON.stringify(holds)}`,
        );
      });
    });
  }, 300_000);
});
