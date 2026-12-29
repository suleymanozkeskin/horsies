// Scenario CMP-04 (composition): account settlement. A durable parent starts durable and graph children that end every
// way, a worker is killed while some run and some wait, and the parent reads each end typed.

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import * as H from "../../../perennial/src/index.ts";

import * as helpers from "./helpers.ts";
import * as helpersH from "./helpers_h.ts";
import * as harness from "./harness.ts";
import * as invariants from "./invariants.ts";
import * as ledger from "./ledger.ts";
import { MODES, type Mode } from "./programs/common.ts";
import { gateName } from "./programs/gated.ts";
import {
  ACCOUNTS,
  BATCH_ID,
  FROZEN_REASON,
  LEDGERS,
  describe as endText,
  program,
  type Program,
  type Settlement,
} from "./programs/settlement.ts";

const ZERO_WAIT = H.Duration.microseconds(0);
const END_BOUND = H.Duration.milliseconds(harness.durationMs(harness.RECOVERY_BOUND) + 60_000);
/** From the kill to the end of the parent: recovery, the retry of the step of a1, the end of the late children. */

// The specification of CMP-04: how each child ends (end kind, text of the end), written out from the scenario.
const SPEC: Readonly<Record<string, readonly [H.RunEndKind, string]>> = {
  a1: ["COMPLETED", "COMPLETED"],
  a2: ["FAILED", `DECLARED ACCOUNT_FROZEN ${FROZEN_REASON}`],
  a3: ["FAILED", "FAILED FAILED_OUTCOME_RETURNED"],
  a4: ["CANCELLED", "CANCELLED CANCELLED_BY_OPERATOR"],
  a5: ["DEADLINE_PASSED", "DEADLINE_PASSED WORKFLOW_RUN_DEADLINE_PASSED"],
  l1: ["FAILED", "FAILED FAILED_BY_OPERATOR"],
  l2: ["CANCELLED", "CANCELLED CANCELLED_BY_OPERATOR"],
  l3: ["DEADLINE_PASSED", "DEADLINE_PASSED WORKFLOW_RUN_DEADLINE_PASSED"],
};

const ORDERED_CHILDREN = [...ACCOUNTS, ...LEDGERS];

const SPEC_SETTLEMENT: Settlement = {
  batchId: BATCH_ID,
  ends: ORDERED_CHILDREN.map((name) => [name, SPEC[name]?.[1] ?? ""]),
};

const CHILD_STEP = new Map(ORDERED_CHILDREN.map((name, index) => [name, index + 1]));
/** The step number of each child in the parent: the eight children start in this order. */

function definitionOf(prog: Program, child: string): H.DurableFunctionDefinition<any, any, any> | H.GraphDefinition<any, any> {
  return ACCOUNTS.includes(child) ? prog.settleAccount : prog.ledgerCheck;
}

function specOf(name: string): readonly [H.RunEndKind, string] {
  const spec = SPEC[name];

  // guarantee: W2
  assert.ok(spec !== undefined, `no specification for child ${name}`);

  if (spec === undefined) {
    throw new Error(`no specification for child ${name}`);
  }

  return spec;
}

function stepNumberOf(name: string): number {
  const step = CHILD_STEP.get(name);

  // guarantee: R48p
  assert.ok(step !== undefined, `no step number for child ${name}`);

  if (step === undefined) {
    throw new Error(`no step number for child ${name}`);
  }

  return step;
}

async function readStep(
  app: H.Perennial,
  run: invariants.AnyWorkflowRunRef,
  step: number,
  definition: unknown,
): Promise<H.StepState<unknown, unknown, any>> {
  const read = app.step as unknown as (
    run: invariants.AnyWorkflowRunRef,
    step: number,
    definition: unknown,
  ) => Promise<unknown>;

  const outcome = await read.call(app, run, step, definition) as {
    readonly kind: string;
    readonly value?: H.StepState<unknown, unknown, any>;
  };

  // guarantee: D18p
  assert.equal(outcome.kind, "FOUND", JSON.stringify(outcome));
  // guarantee: W8
  assert.notEqual(outcome.value, undefined, JSON.stringify(outcome));

  if (outcome.value === undefined) {
    throw new Error(JSON.stringify(outcome));
  }

  return outcome.value;
}

async function childRunOf<T = invariants.AnyWorkflowRunRef>(
  app: H.Perennial,
  parent: invariants.AnyWorkflowRunRef,
  step: number | string,
  definition: unknown,
  what: string,
): Promise<T> {
  return await helpers.childRun(
    app,
    parent,
    step,
    definition as unknown as { ref(id: never): T },
    { what },
  );
}

async function runSettlement(scenario: harness.Scenario, mode: Mode): Promise<void> {
  const { url, workers } = scenario;
  const prog = program(mode);
  const locator = `settlement:${mode}`;
  const first = workers.start(locator, { name: "w1" });

  await harness.openApp(prog.definitions, url, async (app) => {
    const killedWorker = await helpersH.liveWorkerId(app, first.pid);
    const started = await harness.whenRangeOpen(() => app.start(prog.settleAccounts, { batchId: BATCH_ID }));

    // guarantee: D13p
    assert.equal(started.kind, "STARTED", JSON.stringify(started));

    if (started.kind !== "STARTED") {
      throw new Error(JSON.stringify(started));
    }

    const root = started.run;
    const children = new Map<string, invariants.AnyWorkflowRunRef>();

    for (const name of ORDERED_CHILDREN) {
      children.set(
        name,
        await childRunOf(app, root, stepNumberOf(name), definitionOf(prog, name), `the run of child ${name}`),
      );
    }

    // Deterministic kill place: the step of a1 and the nodes of l1 and l2 stand at their gates, a4 waits for its
    // signal, the parent waits for all eight children.
    await helpers.waitBodyKeys(url, "settle", new Set(["a1"]));
    await helpers.waitBodyKeys(url, "ledger", new Set(["l1", "l2"]));

    await harness.waitUntil(
      async () => {
        const a4 = children.get("a4");

        // guarantee: D57p
        assert.ok(a4 !== undefined, "missing child a4");

        if (a4 === undefined) {
          return undefined;
        }

        if (!await helpers.suspendedInStepOfKind(app, a4, "WAIT_FOR_FIRST")) {
          return undefined;
        }

        return (await helpers.suspendedInStepOfKind(app, root, "WAIT_FOR_ALL")) ? true : undefined;
      },
      { bound: harness.STEP_BOUND, what: "a4 waiting for its signal and the parent waiting for the children" },
    );

    const killedPids = new Set([first.pid, ...first.descendants()]);

    const ledgerAtKill = new Map(
      (await ledger.bodyStarts(url, "ledger"))
        .filter((start) => start.key === "l1" || start.key === "l2")
        .map((start) => [start.key, start.pid] as const),
    );

    // guarantee: R52p
    assert.ok(
      ledgerAtKill.size === 2 && ledgerAtKill.has("l1") && ledgerAtKill.has("l2"),
      `l1 and l2 must stand at their gates at the kill: ${JSON.stringify(Object.fromEntries(ledgerAtKill))}`,
    );

    for (const [key, pid] of ledgerAtKill) {
      assert.ok(killedPids.has(pid), `${key}: pid ${String(pid)} is not in the killed tree ${JSON.stringify([...killedPids])}`);
    }

    await first.killTree();

    const second = workers.start(locator, { name: "w2" });

    await helpersH.liveWorkerId(app, second.pid);

    for (const [name, call] of [["a4", "cancel"], ["l1", "fail"], ["l2", "cancel"]] as const) {
      const child = children.get(name);

      assert.ok(child !== undefined, `missing child ${name}`);

      if (child === undefined) {
        throw new Error(`missing child ${name}`);
      }

      const options = { runningSteps: "STOP_RUNNING_STEPS" as const, reason: `settlement: ${call} ${name}` };
      const applied = call === "fail" ? await app.fail(child, options) : await app.cancel(child, options);

      assert.equal(applied.kind, "APPLIED", `${call} ${name}: ${JSON.stringify(applied)}`);
    }

    // The late children end by their deadline (shorter than the recovery); only then does a1 get its gate.
    for (const name of ["a5", "l3"] as const) {
      const child = children.get(name);

      assert.ok(child !== undefined, `missing child ${name}`);

      if (child === undefined) {
        throw new Error(`missing child ${name}`);
      }

      const late = await invariants.waitWorkflow(app, child, END_BOUND);

      assert.equal(endText(late), specOf(name)[1], `${name}: ${JSON.stringify(late)}`);
    }

    await ledger.openGate(url, gateName("settle", "a1"));
    const end = await invariants.waitWorkflow(app, root, END_BOUND);

    assert.deepEqual(end, { kind: "COMPLETED", value: SPEC_SETTLEMENT }, JSON.stringify(end));

    // outcome_everywhere: each child's wait, state, end event, the parent's step and the entry that the record step
    // received all read the spec.
    const outcomes: (readonly [invariants.AnyWorkflowRunRef | invariants.AnyTaskRunRef, unknown])[] = [[root, end]];

    for (const name of ORDERED_CHILDREN) {
      const child = children.get(name);

      assert.ok(child !== undefined, `missing child ${name}`);

      if (child === undefined) {
        throw new Error(`missing child ${name}`);
      }

      const spec = specOf(name);
      const waited = await invariants.waitWorkflow(app, child, ZERO_WAIT);

      assert.equal(endText(waited), spec[1], `${name}: wait read ${JSON.stringify(waited)}`);
      const state = await app.state(child);

      assert.equal(state.kind, "FOUND", `${name}: ${JSON.stringify(state)}`);

      if (state.kind === "FOUND") {
        assert.ok(
          state.value.state.kind === "ENDED" && state.value.state.end === spec[0],
          `${name}: ${JSON.stringify(state.value.state)}`,
        );
      }

      const event = await invariants.endEvent(app, child);

      assert.equal(event.ended.end, spec[0], `${name}: end event ${JSON.stringify(event)}`);
      const step = await readStep(app, root, stepNumberOf(name), definitionOf(prog, name));

      assert.equal(endText(step.outcome), spec[1], `${name}: step outcome ${JSON.stringify(step.outcome)}`);
      assert.ok(
        step.facts.state === "ENDED" && step.facts.end === spec[0],
        `${name}: ${JSON.stringify(step.facts)}`,
      );
      outcomes.push([child, waited] as const);
    }

    await helpers.checkFreshAppReads(prog.definitions, url, outcomes);
    await invariants.checkWorkflowEnd(app, root, "COMPLETED", end);

    // The typed declared error carries its data (a2), not a flattened failure.
    const a2 = children.get("a2");

    assert.ok(a2 !== undefined, "missing child a2");

    if (a2 === undefined) {
      throw new Error("missing child a2");
    }

    const frozen = await invariants.waitWorkflow(app, a2, ZERO_WAIT);

    assert.deepEqual(frozen, { kind: "ACCOUNT_FROZEN", name: "a2", reason: FROZEN_REASON }, JSON.stringify(frozen));

    // effects_once and bodies_bounded: a1's step started twice (the kill ended the first attempt), a3's step twice
    // (both attempts raise), the record step once. A ledger node starts once, or twice when a retry follows the
    // loss before the operator or the deadline ends the child; its starts equal its attempts (each terminal).
    await invariants.checkEffectsOnce(url, {
      settle: new Set(["a1"]),
      settlement: new Set([BATCH_ID]),
    });
    const counted = new Map<string, number>();

    for (const start of await ledger.bodyStarts(url)) {
      const label = invariants.pairKey(start.body, start.key);

      counted.set(label, (counted.get(label) ?? 0) + 1);
    }

    const expected: Record<string, number> = {
      [invariants.pairKey("settle", "a1")]: 2,
      [invariants.pairKey("flaky", "a3")]: 2,
      [invariants.pairKey("settlement", BATCH_ID)]: 1,
    };

    const ledgerAttempts = new Map<string, H.AttemptEnded[]>();

    for (const name of LEDGERS) {
      const parent = children.get(name);

      assert.ok(parent !== undefined, `missing child ${name}`);

      if (parent === undefined) {
        throw new Error(`missing child ${name}`);
      }

      const nodeRun = await childRunOf<invariants.AnyTaskRunRef>(
        app,
        parent,
        "check",
        prog.ledgerStep,
        `the run of the node of ${name}`,
      );

      const facts = await invariants.attempts(app, nodeRun);

      assert.ok(facts.length >= 1 && facts.length <= 2, `ledger ${name}: ${String(facts.length)} attempts`);

      for (const fact of facts) {
        assert.equal(fact.kind, "ENDED", `ledger ${name}: ${JSON.stringify(facts)}`);
      }

      const ended = facts as H.AttemptEnded[];

      const lostHere = ended.filter(
        (attempt) => attempt.end.kind === "ATTEMPT_ENDED_BY_ENGINE" && attempt.end.code === "ATTEMPT_LOST_WITH_WORKER",
      ).length;

      assert.ok(lostHere <= 1, `ledger ${name}: ${String(lostHere)} lost attempts: ${JSON.stringify(facts)}`);
      const starts = counted.get(invariants.pairKey("ledger", name)) ?? 0;

      // The kill place does not wait for l3: its child deadline can end an attempt before the body starts.
      assert.ok(
        starts === ended.length || (name === "l3" && starts < ended.length),
        `ledger ${name}: ${String(starts)} starts, ${String(ended.length)} attempts`,
      );
      assert.ok(
        starts <= 1 || lostHere === 1,
        `ledger ${name}: ${String(starts)} starts without a lost attempt: ${JSON.stringify(facts)}`,
      );

      if (starts > 0) {
        expected[invariants.pairKey("ledger", name)] = starts;
      }

      ledgerAttempts.set(name, ended);
    }

    await invariants.checkBodyStarts(url, expected);
    await invariants.checkTokensGrow(url, "settle");
    await invariants.checkTokensGrow(url, "ledger");

    // history_matches_effects and crash_traceable.
    const a1 = children.get("a1");
    const a3 = children.get("a3");

    assert.ok(a1 !== undefined, "missing child a1");
    assert.ok(a3 !== undefined, "missing child a3");

    if (a1 === undefined || a3 === undefined) {
      throw new Error("missing child a1 or a3");
    }

    const settleRun = await childRunOf<invariants.AnyTaskRunRef>(app, a1, 1, prog.settleStep, "the run of the step of a1");

    const lost = invariants.checkLostThenRetried(await invariants.attempts(app, settleRun), {
      worker: killedWorker,
      subject: "a1 step",
    });

    assert.equal(lost, 1, `the step of a1 lost ${String(lost)} attempts`);
    const flakyRun = await childRunOf<invariants.AnyTaskRunRef>(app, a3, 1, prog.flakyStep, "the run of the step of a3");
    const flakyAttempts = await invariants.attempts(app, flakyRun);

    assert.equal(flakyAttempts.length, 2, JSON.stringify(flakyAttempts));

    for (const attempt of flakyAttempts) {
      assert.equal(attempt.kind, "ENDED", JSON.stringify(attempt));

      if (attempt.kind !== "ENDED") {
        continue;
      }

      assert.equal(attempt.end.kind, "ATTEMPT_ENDED_BY_ENGINE", JSON.stringify(attempt));

      if (attempt.end.kind === "ATTEMPT_ENDED_BY_ENGINE") {
        assert.equal(attempt.end.code, "UNHANDLED_EXCEPTION", JSON.stringify(attempt));
      }
    }

    for (const name of LEDGERS) {
      for (const attempt of ledgerAttempts.get(name) ?? []) {
        if (attempt.end.kind === "ATTEMPT_ENDED_BY_ENGINE" && attempt.end.code === "ATTEMPT_LOST_WITH_WORKER") {
          assert.ok(invariants.isSameId(attempt.worker, killedWorker), `${name}: loss on ${attempt.worker.toText()}`);
          assert.equal(attempt.end.endedBy, "RECOVERY", `${name}: loss not ended by recovery: ${JSON.stringify(attempt)}`);
        }
      }
    }

    for (const run of [root, ...children.values()]) {
      await invariants.checkLostWakeUps(app, run, killedWorker, { requireLoss: false });
    }

    // The parent woke once for the end of wait_all_list, after the last child ended.
    const childEndTimes: number[] = [];

    for (const child of children.values()) {
      for (const entry of await invariants.history(app, child)) {
        if (entry.event.kind === "WORKFLOW_RUN_ENDED_EVENT") {
          childEndTimes.push(entry.at.toDate().getTime());
        }
      }
    }

    assert.ok(childEndTimes.length > 0, "no child end event in the histories");
    const lastChildEnd = Math.max(...childEndTimes);
    const parentEvents = await invariants.history(app, root);

    const waitEnds = parentEvents
      .filter(
        (entry) =>
          entry.event.kind === "STEP_RECORDED_EVENT"
          && entry.event.stepKind === "WAIT_FOR_ALL"
          && entry.event.state === "SUCCEEDED",
      )
      .map((entry) => entry.at.toDate().getTime());

    assert.ok(
      waitEnds.length === 1 && (waitEnds[0] ?? 0) >= lastChildEnd,
      `${JSON.stringify(waitEnds)}, ${new Date(lastChildEnd).toISOString()}`,
    );
    assert.ok(
      invariants.eventsOf(parentEvents, "WAKE_UP_ENDED_EVENT").some((event) => event.endedAt.toDate().getTime() >= lastChildEnd),
      "the parent had no wake-up after the last child ended",
    );

    // signals_once: no signal was sent; the holding children end without one. Lineage: each child names its step.
    for (const name of ["a4", "a5"] as const) {
      const child = children.get(name);

      assert.ok(child !== undefined, `missing child ${name}`);

      if (child !== undefined) {
        await invariants.checkSignalsOnce(app, child, []);
      }
    }

    await invariants.checkOrigin(app, root, { kind: "SENT_BY_CALLER" });

    for (const name of ORDERED_CHILDREN) {
      const child = children.get(name);

      assert.ok(child !== undefined, `missing child ${name}`);

      if (child !== undefined) {
        await invariants.checkOrigin(app, child, {
          kind: "SENT_BY_RUN",
          runId: root.id,
          step: stepNumberOf(name),
        });
      }
    }

    await invariants.checkOrigin(app, settleRun, { kind: "SENT_BY_RUN", runId: a1.id, step: 1 });
    await invariants.checkOrigin(app, flakyRun, { kind: "SENT_BY_RUN", runId: a3.id, step: 1 });

    for (const name of LEDGERS) {
      const parent = children.get(name);

      assert.ok(parent !== undefined, `missing child ${name}`);

      if (parent === undefined) {
        continue;
      }

      const nodeRun = await childRunOf(app, parent, "check", prog.ledgerStep, `the run of the node of ${name}`);

      await invariants.checkOrigin(app, nodeRun, { kind: "SENT_BY_RUN", runId: parent.id, step: 1 });
    }

    await invariants.checkNoStuckRun(app);
  });
}

describe("CMP-04 settlement", () => {
  for (const mode of MODES) {
    test(`cmp_04_settlement_reads_every_end_of_durable_and_graph_children_through_a_worker_kill [${mode}]`, async () => {
      await harness.withScenario(`cmp04_${mode}`, async (scenario) => {
        await runSettlement(scenario, mode);
      });
    }, 420_000);
  }
});
