// Scenario SIG-02: usage metering. `signal_or_start` keeps one run per customer on both forms, also under concurrent
// callers, and refuses a key whose run ended inside its keep window.

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import * as H from "../../../horsies/src/index.ts";

import * as helpers from "./helpers.ts";
import * as harness from "./harness.ts";
import * as invariants from "./invariants.ts";
import * as ledger from "./ledger.ts";
import { Close, KEEP, Usage, program } from "./programs/metering.ts";
import type { Mode } from "./programs/common.ts";

const MODES: readonly Mode[] = ["shared_async", "isolated"];
const CONCURRENT_CALLERS = 8;

function keyOf(customer: string): H.Once {
  return H.Once(`cust-${customer}`, { keep: KEEP });
}

async function consumedCount(app: H.Horsies, run: invariants.AnyWorkflowRunRef): Promise<number> {
  return invariants.eventsOf(await invariants.history(app, run), "SIGNAL_CONSUMED_EVENT").length;
}

async function waitConsumed(
  app: H.Horsies,
  run: invariants.AnyWorkflowRunRef,
  count: number,
  options: { readonly what: string },
): Promise<void> {
  await harness.waitUntil(
    async () => ((await consumedCount(app, run)) >= count ? true : undefined),
    { bound: harness.STEP_BOUND, what: options.what },
  );
}

function nonzeroCounts(counts: Readonly<Record<string, number>>): Record<string, number> {
  return Object.fromEntries(Object.entries(counts).filter(([, count]) => count > 0));
}

async function checkSignalEvents(
  app: H.Horsies,
  run: invariants.AnyWorkflowRunRef,
  expected: {
    readonly accepted: Readonly<Record<string, number>>;
    readonly consumed: Readonly<Record<string, number>>;
    readonly left: Readonly<Record<string, number>>;
    readonly subject: string;
  },
): Promise<void> {
  const events = await invariants.history(app, run);

  // guarantee: R05p
  assert.equal(invariants.eventsOf(events, "WORKFLOW_RUN_STARTED_EVENT").length, 1, `${expected.subject}: more than one run start`);
  const acceptedSeen: Record<string, number> = {};
  const consumedSeen: Record<string, number> = {};
  const leftSeen: Record<string, number> = {};
  const taken: H.SignalConsumedEvent[] = [];

  for (const entry of events) {
    const event = entry.event;

    switch (event.kind) {
      case "SIGNAL_ACCEPTED_EVENT":
        acceptedSeen[event.signal] = (acceptedSeen[event.signal] ?? 0) + 1;
        break;
      case "SIGNAL_CONSUMED_EVENT":
        // guarantee: R14p
        assert.ok(
          (acceptedSeen[event.signal] ?? 0)
            > (consumedSeen[event.signal] ?? 0) + (leftSeen[event.signal] ?? 0),
          `${expected.subject}: consumed before accepted: ${JSON.stringify(event)}`,
        );
        consumedSeen[event.signal] = (consumedSeen[event.signal] ?? 0) + 1;
        taken.push(event);
        break;
      case "SIGNAL_NOT_CONSUMED_AT_END_EVENT":
        // guarantee: R03p
        assert.ok(
          (acceptedSeen[event.signal] ?? 0)
            > (consumedSeen[event.signal] ?? 0) + (leftSeen[event.signal] ?? 0),
          `${expected.subject}: left at end before accepted: ${JSON.stringify(event)}`,
        );
        leftSeen[event.signal] = (leftSeen[event.signal] ?? 0) + 1;
        break;
      case "CHILD_STEP_RELEASED_EVENT":
      case "COMMAND_APPLIED_EVENT":
      case "DUPLICATE_INBOX_ITEM_DROPPED_EVENT":
      case "END_HOOK_NOT_STARTED_EVENT":
      case "END_REQUESTED_EVENT":
      case "STEP_RECORDED_EVENT":
      case "VERSION_MOVE_REFUSED_EVENT":
      case "VERSION_MOVED_EVENT":
      case "WAKE_UP_ENDED_EVENT":
      case "WORKFLOW_RUN_ENDED_EVENT":
      case "WORKFLOW_RUN_QUARANTINED_EVENT":
      case "WORKFLOW_RUN_STARTED_EVENT":
      case "WORKFLOW_RUN_STATE_CHANGED_EVENT":
        break;
    }
  }

  // guarantee: S6
  assert.deepEqual(
    acceptedSeen,
    nonzeroCounts(expected.accepted),
    `${expected.subject}: accepted ${JSON.stringify(acceptedSeen)}`,
  );
  assert.deepEqual(
    consumedSeen,
    nonzeroCounts(expected.consumed),
    `${expected.subject}: consumed ${JSON.stringify(consumedSeen)}`,
  );
  assert.deepEqual(
    leftSeen,
    nonzeroCounts(expected.left),
    `${expected.subject}: left ${JSON.stringify(leftSeen)}`,
  );
  assert.equal(new Set(taken.map((event) => event.step)).size, taken.length, `${expected.subject}: one step consumed two signals`);
}

function runIds(items: readonly H.RunSummary[]): { toText(): string }[] {
  return items.map((item) => item.run);
}

describe("SIG-02 signal_or_start keeps one run per customer on both forms", () => {
  for (const mode of MODES) {
    test(`sig_02_signal_or_start_keeps_one_run_per_customer_on_both_forms [${mode}]`, async () => {
      await harness.withScenario("sig02_metering", async ({ url, workers }) => {
        const prog = program(mode);

        workers.start(`metering:${mode}`, { name: "w1" });

        await harness.openApp(prog.definitions, url, async (app) => {
          await harness.waitForWorkers(app, 1);

          // 1. A customer: the first signal starts the run, the second signals it.
          const first = await harness.whenRangeOpen(() =>
            app.signalOrStart(prog.meterSession, { customer: "c1" }, Usage, { units: 5 }, { key: keyOf("c1"), dedupKey: "c1-usage-1" })
          );

          assert.equal(first.kind, "STARTED_WITH_SIGNAL", JSON.stringify(first));

          if (first.kind !== "STARTED_WITH_SIGNAL") {
            return;
          }

          const c1 = first.run;

          const second = await app.signalOrStart(
            prog.meterSession,
            { customer: "c1" },
            Usage,
            { units: 7 },
            { key: keyOf("c1"), dedupKey: "c1-usage-2" },
          );

          assert.equal(second.kind, "SIGNALED_OPEN_RUN", JSON.stringify(second));

          if (second.kind === "SIGNALED_OPEN_RUN") {
            assert.ok(invariants.isSameId(second.run.id, c1.id), JSON.stringify(second));
          }

          // 2. Eight concurrent callers, eight dedup keys: one run, eight accepted signals.
          const calls = Array.from({ length: CONCURRENT_CALLERS }, (_, n) =>
            app.signalOrStart(
              prog.meterSession,
              { customer: "c2" },
              Usage,
              { units: 1 },
              { key: keyOf("c2"), dedupKey: `caller-${String(n)}` },
            ),
          );

          const answers = await Promise.all(calls);
          const started = answers.filter((answer) => answer.kind === "STARTED_WITH_SIGNAL");
          const signaled = answers.filter((answer) => answer.kind === "SIGNALED_OPEN_RUN");

          assert.equal(started.length, 1, JSON.stringify(answers));
          assert.equal(signaled.length, CONCURRENT_CALLERS - 1, JSON.stringify(answers));
          const firstC2 = started[0];

          assert.ok(firstC2 !== undefined, JSON.stringify(answers));
          const c2 = firstC2.run;

          for (const answer of [...started, ...signaled]) {
            assert.ok(invariants.isSameId(answer.run.id, c2.id), JSON.stringify(answers));
          }

          // 3. The graph: the first signal starts it, the second is buffered and never consumed.
          const gFirst = await app.signalOrStart(
            prog.sessionGraph,
            { customer: "g1" },
            Usage,
            { units: 3 },
            { key: keyOf("g1"), dedupKey: "g1-usage-1" },
          );

          assert.equal(gFirst.kind, "STARTED_WITH_SIGNAL", JSON.stringify(gFirst));

          if (gFirst.kind !== "STARTED_WITH_SIGNAL") {
            return;
          }

          const g1 = gFirst.run;

          const gSecond = await app.signalOrStart(
            prog.sessionGraph,
            { customer: "g1" },
            Usage,
            { units: 4 },
            { key: keyOf("g1"), dedupKey: "g1-usage-2" },
          );

          assert.equal(gSecond.kind, "SIGNALED_OPEN_RUN", JSON.stringify(gSecond));

          if (gSecond.kind === "SIGNALED_OPEN_RUN") {
            assert.ok(invariants.isSameId(gSecond.run.id, g1.id), JSON.stringify(gSecond));
          }

          // 4. Close the two sessions after they took every usage; wait for the ends.
          await waitConsumed(app, c1, 2, { what: "c1 took both usages" });
          await waitConsumed(app, c2, CONCURRENT_CALLERS, { what: "c2 took all usages" });

          for (const run of [c1, c2]) {
            const closed = await app.signal(run, Close, { reason: "month end" });

            assert.equal(closed.kind, "SIGNALED", JSON.stringify(closed));
          }

          const endC1 = await helpers.waitForEnd(app, c1, { bound: harness.STEP_BOUND });
          const endC2 = await helpers.waitForEnd(app, c2, { bound: harness.STEP_BOUND });
          const endG1 = await helpers.waitForEnd(app, g1, { bound: harness.STEP_BOUND });

          assert.deepEqual(endC1, { kind: "COMPLETED", value: { customer: "c1", total: 12 } });
          assert.deepEqual(endC2, { kind: "COMPLETED", value: { customer: "c2", total: CONCURRENT_CALLERS } });
          assert.deepEqual(endG1, { kind: "COMPLETED", value: { customer: "units-3" } });

          // 5. Inside the keep window the key of an ended run is refused; a plain signal to it is refused too.
          const refused = await app.signalOrStart(
            prog.meterSession,
            { customer: "c1" },
            Usage,
            { units: 1 },
            { key: keyOf("c1"), dedupKey: "c1-usage-3" },
          );

          assert.equal(refused.kind, "NOT_SIGNALED_OR_STARTED", JSON.stringify(refused));

          if (refused.kind === "NOT_SIGNALED_OR_STARTED") {
            assert.equal(refused.reason.kind, "KEY_RUN_ENDED_INSIDE_WINDOW", JSON.stringify(refused));
          }

          const late = await app.signal(c1, Usage, { units: 1 });

          assert.equal(late.kind, "NOT_SIGNALED", JSON.stringify(late));

          if (late.kind === "NOT_SIGNALED") {
            assert.equal(late.reason.kind, "RUN_ALREADY_ENDED", JSON.stringify(late));
          }

          // signals_once, outcome_everywhere, lineage.
          await checkSignalEvents(app, c1, {
            accepted: { sig02_usage: 2, sig02_close: 1 },
            consumed: { sig02_usage: 2, sig02_close: 1 },
            left: {},
            subject: "c1",
          });
          await checkSignalEvents(app, c2, {
            accepted: { sig02_usage: CONCURRENT_CALLERS, sig02_close: 1 },
            consumed: { sig02_usage: CONCURRENT_CALLERS, sig02_close: 1 },
            left: {},
            subject: "c2",
          });
          await checkSignalEvents(app, g1, {
            accepted: { sig02_usage: 2 },
            consumed: { sig02_usage: 1 },
            left: { sig02_usage: 1 },
            subject: "g1",
          });

          const outcomeEntries: [invariants.AnyWorkflowRunRef, unknown][] = [
            [c1, endC1],
            [c2, endC2],
            [g1, endG1],
          ];

          for (const [run, end] of outcomeEntries) {
            await invariants.checkWorkflowEnd(app, run, "COMPLETED", end);
            await invariants.checkOrigin(app, run, { kind: "SENT_BY_CALLER" });
          }

          const sessions = await app.ops.listRuns(
            H.RunFilter.workflowRuns({ workflow: prog.meterSession }),
            { pageSize: invariants.PAGE_SIZE },
          );

          assert.equal(sessions.kind, "FOUND", JSON.stringify(sessions));

          if (sessions.kind === "FOUND") {
            invariants.assertSameIds(runIds(sessions.value.items), [c1.id, c2.id], "session runs");
          }

          const graphs = await app.ops.listRuns(
            H.RunFilter.workflowRuns({ workflow: prog.sessionGraph }),
            { pageSize: invariants.PAGE_SIZE },
          );

          assert.equal(graphs.kind, "FOUND", JSON.stringify(graphs));

          if (graphs.kind === "FOUND") {
            invariants.assertSameIds(runIds(graphs.value.items), [g1.id], "graph runs");
          }

          await helpers.checkFreshAppReads(prog.definitions, url, outcomeEntries);

          // Task-run end surfaces of the bill steps and the graph record node.
          const taskRefs: [invariants.AnyTaskRunRef, unknown][] = [];

          for (const [label, run] of [["c1", c1], ["c2", c2]] as const) {
            const taskSteps = (await invariants.steps(app, run)).filter(
              (step): step is H.StepEnded => step.state === "ENDED" && step.kind === "TASK",
            );

            assert.equal(taskSteps.length, 1, `${label}: ${JSON.stringify(taskSteps)}`);
            const taskStep = taskSteps[0];

            assert.ok(taskStep !== undefined, `${label}: no task step`);
            const made = await invariants.stepRunId(app, run, taskStep.number, prog.bill);

            assert.ok(made !== undefined, `${label}: bill step made no run`);
            taskRefs.push([prog.bill.ref(made as never), { kind: "COMPLETED", value: { customer: label } }]);
          }

          const recordId = await invariants.stepRunId(app, g1, "record", prog.record);

          assert.ok(recordId !== undefined, "record node made no run");
          taskRefs.push([prog.record.ref(recordId as never), { kind: "COMPLETED", value: { customer: "units-3" } }]);

          for (const [taskRef, taskEnd] of taskRefs) {
            const waited = await invariants.waitWorkflow(app, taskRef, H.Duration.microseconds(0));

            assert.deepEqual(waited, taskEnd, `${taskRef.id.toText()}: ${JSON.stringify(waited)}, expected ${JSON.stringify(taskEnd)}`);
            const taskState = await app.state(taskRef);

            assert.equal(taskState.kind, "FOUND", JSON.stringify(taskState));

            if (taskState.kind === "FOUND") {
              assert.ok(
                taskState.value.state.kind === "ENDED" && taskState.value.state.end === "COMPLETED",
                `${taskRef.id.toText()}: ${JSON.stringify(taskState.value.state)}`,
              );
            }

            const taskAttempts = await invariants.attempts(app, taskRef);

            assert.equal(taskAttempts.length, 1, JSON.stringify(taskAttempts));
            const onlyAttempt = taskAttempts[0];

            assert.ok(onlyAttempt !== undefined && onlyAttempt.kind === "ENDED", JSON.stringify(taskAttempts));

            if (onlyAttempt !== undefined && onlyAttempt.kind === "ENDED") {
              assert.equal(onlyAttempt.end.kind, "ATTEMPT_COMPLETED", JSON.stringify(onlyAttempt));
            }
          }

          await helpers.checkFreshAppReads(prog.definitions, url, taskRefs);

          // effects_once, bodies_bounded, no_stuck_run.
          await invariants.checkEffectsOnce(url, {
            bill: new Set(["c1", "c2"]),
            record: new Set(["g1"]),
          });
          await invariants.checkBodyStarts(url, {
            [invariants.pairKey("bill", "c1")]: 1,
            [invariants.pairKey("bill", "c2")]: 1,
            [invariants.pairKey("record", "g1")]: 1,
          });
          assert.deepEqual(await ledger.repeats(url), []);
          await invariants.checkNoStuckRun(app);
        });
      });
    }, 300_000);
  }
});
