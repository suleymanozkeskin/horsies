// Scenario SIG-03: expense approval. Signal-wait nodes with match keys and timeouts, a sleep node, buffered and
// duplicate signals, a buffer that is full, and a signal that no node consumes.
// The TypeScript client does not hit the Python BUG_SIG03_FEED_AND_HISTORY: feed and history decode the unconsumed
// signal group, so the faithful scenario passes on both modes. Python keeps its strict xfail.

import assert from "node:assert/strict";
import { performance } from "node:perf_hooks";
import { describe, test } from "bun:test";
import { Client } from "pg";

import * as H from "../../../horsies/src/index.ts";
import { workflowRunIdToUuid } from "../../../horsies/src/engine/ids.ts";

import * as helpers from "./helpers.ts";
import * as helpersG from "./helpers_g.ts";
import * as helpersH from "./helpers_h.ts";
import * as harness from "./harness.ts";
import * as invariants from "./invariants.ts";
import * as ledger from "./ledger.ts";
import { MODES } from "./programs/common.ts";
import {
  COOL_OFF,
  FinanceApproval,
  ManagerApproval,
  RaceSignal,
  program,
  type Audited,
  type Payment,
  type RaceIn,
} from "./programs/approvals.ts";

const E1 = "E1";
const E2 = "E2";
const EB = "EB";

const RACE_RUNS = 16;
const RACE_TIMEOUT_MS = 400;
const RACE_OFFSETS = [-0.060, -0.020, -0.005, 0, 0.005, 0.020, 0.060] as const;
const EQUAL_TIMEOUT_MS = 1500;
const EQUAL_LABEL = "equal-time";

async function signalWaitDue(url: string, runs: readonly H.GraphRunRef<RaceIn, { readonly label: string }>[]): Promise<Map<string, number>> {
  const ids = runs.map((run) => workflowRunIdToUuid(run.id));
  const client = new Client({ connectionString: url });

  await client.connect();

  try {
    const rows = await client.query(
      "SELECT workflow_run_id::text AS run, (EXTRACT(EPOCH FROM due_at) * 1000)::double precision AS due_ms "
        + "FROM horsies.horsies_workflow_run_steps "
        + "WHERE workflow_run_id = ANY($1::uuid[]) AND kind = 6",
      [ids],
    );

    const due = new Map<string, number>();

    for (const row of rows.rows) {
      due.set(String(row.run).toLowerCase(), Number(row.due_ms));
    }

    return due;
  } finally {
    await client.end();
  }
}

async function nodeFacts(app: H.Horsies, run: invariants.AnyWorkflowRunRef, node: string): Promise<H.StepFacts> {
  const facts = (await invariants.steps(app, run)).filter((step) => step.node === node);

  // guarantee: G03p
  assert.equal(facts.length, 1, `${node}: ${JSON.stringify(facts)}`);
  const only = facts[0];

  // guarantee: G05p
  assert.ok(only !== undefined, `${node}: no facts`);

  return only;
}

describe("SIG-03 signal wait nodes take buffered signals by match key and time out", () => {
  for (const mode of MODES) {
    test(`sig_03_signal_wait_nodes_take_buffered_signals_by_match_key_and_time_out [${mode}]`, async () => {
      await harness.withScenario("sig03_approvals", async ({ url, workers }) => {
        const prog = program(mode);

        workers.start(`approvals:${mode}`, { name: "w1" });

        await harness.openApp(prog.definitions, url, async (app) => {
          await harness.waitForWorkers(app, 1);
          const started = await harness.whenRangeOpen(() => app.start(prog.expenseApproval, { expenseId: E1 }));

          // guarantee: G01p
          assert.equal(started.kind, "STARTED", JSON.stringify(started));

          if (started.kind !== "STARTED") {
            return;
          }

          const run = started.run;

          await helpers.waitBodyKeys(url, "submit", new Set([E1]));
          const approval = { approver: "manager-a" };
          const sent = await app.signal(run, ManagerApproval, approval, { matchKey: E1, dedupKey: "m1" });

          // guarantee: G02p
          assert.equal(sent.kind, "SIGNALED", JSON.stringify(sent));

          if (sent.kind === "SIGNALED") {
            // guarantee: R14p
            assert.equal(sent.sent.delivery, "BUFFERED", JSON.stringify(sent));
          }

          const again = await app.signal(run, ManagerApproval, approval, { matchKey: E1, dedupKey: "m1" });

          // guarantee: R15p
          assert.equal(again.kind, "SIGNALED", JSON.stringify(again));

          if (again.kind === "SIGNALED") {
            // guarantee: E06p
            assert.equal(again.sent.delivery, "DUPLICATE", JSON.stringify(again));
          }

          const other = await app.signal(run, ManagerApproval, { approver: "manager-b" }, { matchKey: E2 });

          assert.equal(other.kind, "SIGNALED", JSON.stringify(other));

          if (other.kind === "SIGNALED") {
            assert.equal(other.sent.delivery, "BUFFERED", JSON.stringify(other));
          }

          const secondStarted = await harness.whenRangeOpen(() =>
            app.start(prog.expenseApproval, { expenseId: EB })
          );

          assert.equal(secondStarted.kind, "STARTED", JSON.stringify(secondStarted));

          if (secondStarted.kind !== "STARTED") {
            return;
          }

          const second = secondStarted.run;

          await helpers.waitBodyKeys(url, "submit", new Set([EB]));
          const firstFinance = await app.signal(second, FinanceApproval, { approver: "finance-a" });

          assert.equal(firstFinance.kind, "SIGNALED", JSON.stringify(firstFinance));

          if (firstFinance.kind === "SIGNALED") {
            assert.equal(firstFinance.sent.delivery, "BUFFERED", JSON.stringify(firstFinance));
          }

          const full = await app.signal(second, FinanceApproval, { approver: "finance-b" });

          assert.equal(full.kind, "NOT_SIGNALED", JSON.stringify(full));

          if (full.kind === "NOT_SIGNALED") {
            assert.equal(full.reason.kind, "SIGNAL_BUFFER_FULL", JSON.stringify(full));
          }

          await ledger.openGate(url, `submit:${E1}`);
          const end = await helpers.waitForEnd(app, run, { bound: harness.STEP_BOUND });

          assert.deepEqual(end, { kind: "COMPLETED", value: { expenseId: E1, approver: "manager-a" } } satisfies { kind: string; value: Payment });
          await invariants.checkWorkflowEnd(app, run, "COMPLETED", end);

          const cancelled = await (app.cancel as unknown as (
            target: invariants.AnyWorkflowRunRef,
            options: { readonly runningSteps: H.RunningSteps; readonly reason: string },
          ) => Promise<{ readonly kind: string }>).call(app, second, {
            runningSteps: "STOP_RUNNING_STEPS",
            reason: "buffer test done",
          });

          assert.equal(cancelled.kind, "APPLIED", JSON.stringify(cancelled));
          const secondEnd = await helpers.waitForEnd(app, second, { bound: harness.STEP_BOUND });

          const secondValue = secondEnd as {
            readonly kind?: string;
            readonly reason?: { readonly kind?: string; readonly code?: string };
          };

          assert.equal(secondValue.kind, "NOT_COMPLETED", JSON.stringify(secondEnd));
          assert.equal(secondValue.reason?.kind, "CANCELLED", JSON.stringify(secondEnd));
          assert.equal(secondValue.reason?.code, "CANCELLED_BY_OPERATOR", JSON.stringify(secondEnd));
          await invariants.checkWorkflowNotCompleted(
            app,
            second,
            "CANCELLED",
            "CANCELLED",
            "CANCELLED_BY_OPERATOR",
          );
          await ledger.openGate(url, `submit:${EB}`);

          const financeFacts = await nodeFacts(app, run, "finance");

          assert.ok(
            financeFacts.state === "ENDED" && financeFacts.end === "FAILED",
            JSON.stringify(financeFacts),
          );
          const financeStep = await app.step(run, "finance", prog.expenseApproval);

          assert.equal(financeStep.kind, "FOUND", JSON.stringify(financeStep));

          if (financeStep.kind === "FOUND") {
            const financeOutcome = financeStep.value.outcome as {
              readonly kind?: string;
              readonly reason?: { readonly kind?: string; readonly code?: string };
            };

            assert.equal(financeOutcome.kind, "NOT_COMPLETED", JSON.stringify(financeOutcome));
            assert.equal(financeOutcome.reason?.kind, "SYSTEM_FAILURE", JSON.stringify(financeOutcome));
            assert.equal(financeOutcome.reason?.code, "SIGNAL_WAIT_TIMED_OUT", JSON.stringify(financeOutcome));
          }

          const book = await nodeFacts(app, run, "book");

          assert.equal(book.state, "SKIPPED", JSON.stringify(book));
          const events = await invariants.history(app, run);
          const managerNumber = (await nodeFacts(app, run, "manager")).number;

          const managerSucceeded = events
            .filter(
              (entry) =>
                entry.event.kind === "STEP_RECORDED_EVENT"
                && entry.event.step === managerNumber
                && entry.event.state === "SUCCEEDED",
            )
            .map((entry) => entry.at.getTime());

          assert.ok(managerSucceeded.length > 0, "no manager SUCCEEDED record");
          const managerEndedAt = Math.max(...managerSucceeded);
          const sleepNumber = (await nodeFacts(app, run, "cool_off")).number;

          const records = events
            .filter(
              (entry): entry is invariants.HistoryEntry & { readonly event: H.StepRecordedEvent } =>
                entry.event.kind === "STEP_RECORDED_EVENT" && entry.event.step === sleepNumber,
            )
            .map((entry) => [entry.at.getTime(), entry.event.state] as const);

          assert.ok(records.length > 0, "no sleep records");
          const began = Math.min(...records.map(([at]) => at));
          const endedValues = records.filter(([, state]) => state === "SUCCEEDED").map(([at]) => at);

          assert.ok(endedValues.length > 0, "no sleep SUCCEEDED record");
          const ended = Math.max(...endedValues);
          const coolOffMs = harness.durationMs(COOL_OFF);

          assert.ok(began >= managerEndedAt, `${String(began)} before ${String(managerEndedAt)}`);
          assert.ok(ended - managerEndedAt >= coolOffMs, `the sleep node ended after ${String(ended - managerEndedAt)} ms`);
          assert.ok(ended - began >= coolOffMs, `the sleep node ended after ${String(ended - began)} ms`);
          const auditStep = await app.step(run, "audit", prog.audit);

          assert.equal(auditStep.kind, "FOUND", JSON.stringify(auditStep));

          if (auditStep.kind === "FOUND") {
            assert.deepEqual(auditStep.value.outcome, { kind: "COMPLETED", value: { expenseId: E1 } } satisfies { kind: string; value: Audited });
          }

          const nodeSteps = new Map<string, H.StepFacts>();

          for (const step of await invariants.steps(app, run)) {
            if (step.node !== undefined) {
              nodeSteps.set(step.node, step);
            }
          }

          for (const nodeId of ["manager", "cool_off", "pay", "audit", "book"]) {
            assert.ok(nodeSteps.has(nodeId), `${nodeId}: ${JSON.stringify([...nodeSteps.keys()])}`);
          }

          for (const nodeId of ["manager", "cool_off", "pay", "audit"]) {
            const read = nodeSteps.get(nodeId);

            assert.ok(read !== undefined, `${nodeId}: no facts`);
            assert.equal(read.state, "ENDED", `${nodeId}: ${JSON.stringify(read)}`);

            if (read.state === "ENDED") {
              assert.equal(read.end, "COMPLETED", `${nodeId}: ${JSON.stringify(read)}`);
            }
          }

          const bookStep = nodeSteps.get("book");

          assert.ok(bookStep !== undefined && bookStep.state === "SKIPPED", JSON.stringify(bookStep));

          const accepted = invariants.eventsOf(events, "SIGNAL_ACCEPTED_EVENT");

          assert.deepEqual(accepted.map((event) => event.delivery), ["BUFFERED", "BUFFERED"], JSON.stringify(accepted));
          assert.equal(invariants.eventsOf(events, "SIGNAL_CONSUMED_EVENT").length, 1, JSON.stringify(events));
          assert.equal(invariants.eventsOf(events, "SIGNAL_NOT_CONSUMED_AT_END_EVENT").length, 1, JSON.stringify(events));
          await invariants.checkSignalsOnce(
            app,
            second,
            [["BUFFERED", invariants.SignalResolution.NOT_CONSUMED_AT_END]],
          );
          assert.equal(
            invariants.eventsOf(await invariants.history(app, second), "SIGNAL_NOT_CONSUMED_AT_END_EVENT").length,
            1,
          );

          const readStep = app.step as unknown as (
            target: invariants.AnyWorkflowRunRef,
            step: number | string,
            definition: unknown,
          ) => Promise<{ readonly kind: string; readonly value?: { readonly facts: H.StepFacts } }>;

          const taskRuns = new Map<string, invariants.AnyTaskRunRef>();
          const taskOrigins = new Map<string, H.Origin>();

          const taskSpecs = [
            { label: "E1", target: run, nodeId: "submit", task: prog.submit, key: E1 },
            { label: "E1", target: run, nodeId: "pay", task: prog.pay, key: E1 },
            { label: "E1", target: run, nodeId: "audit", task: prog.audit, key: E1 },
            { label: "EB", target: second, nodeId: "submit", task: prog.submit, key: EB },
          ];

          for (const spec of taskSpecs) {
            const nodeStep = await readStep.call(app, spec.target, spec.nodeId, spec.task);

            assert.equal(nodeStep.kind, "FOUND", `${spec.label} ${spec.nodeId}: ${JSON.stringify(nodeStep)}`);
            const facts = nodeStep.value?.facts;

            assert.ok(
              facts !== undefined && "run" in facts && facts.run.kind === "RUN",
              `${spec.label} ${spec.nodeId}: ${JSON.stringify(facts)}`,
            );

            if (facts === undefined || !("run" in facts) || facts.run.kind !== "RUN") {
              throw new Error(`${spec.label} ${spec.nodeId}: no task run: ${JSON.stringify(facts)}`);
            }

            const ref = (spec.task as { ref(id: never): invariants.AnyTaskRunRef }).ref(facts.run.run as never);
            const label = invariants.pairKey(spec.nodeId, spec.key);

            taskRuns.set(label, ref);
            taskOrigins.set(label, { kind: "SENT_BY_RUN", run: spec.target.id, step: facts.number });
          }

          for (const [label, ref] of taskRuns) {
            const origin = taskOrigins.get(label);

            assert.ok(origin !== undefined, `no origin of ${label}`);
            await invariants.checkOrigin(app, ref, origin);
          }

          const taskEnds: readonly (readonly [string, unknown])[] = [
            [
              invariants.pairKey("submit", E1),
              { kind: "COMPLETED", value: { stage: "submit", label: E1 } },
            ],
            [
              invariants.pairKey("pay", E1),
              { kind: "COMPLETED", value: { expenseId: E1, approver: "manager-a" } },
            ],
            [
              invariants.pairKey("audit", E1),
              { kind: "COMPLETED", value: { expenseId: E1 } },
            ],
          ];

          const taskReads: [invariants.AnyWorkflowRunRef | invariants.AnyTaskRunRef, unknown][] = [[run, end]];

          for (const [key, expected] of taskEnds) {
            const taskRun = taskRuns.get(key);

            assert.ok(taskRun !== undefined, `no task run ${key}`);
            const waited = await invariants.waitWorkflow(app, taskRun, H.Duration.microseconds(0));

            assert.deepEqual(waited, expected, `${key}: ${JSON.stringify(waited)}, expected ${JSON.stringify(expected)}`);
            taskReads.push([taskRun, expected]);
          }

          await helpers.checkAttemptsMatchLedger(app, url, taskRuns);
          const secondWaited = await invariants.waitWorkflow(app, second, H.Duration.microseconds(0));

          taskReads.push([second, secondWaited]);
          await helpers.checkFreshAppReads(prog.definitions, url, taskReads);
          await invariants.checkEffectsOnce(url, {
            submit: new Set([E1]),
            pay: new Set([E1]),
            audit: new Set([E1]),
          });
          await invariants.checkBodyStarts(url, {
            [invariants.pairKey("submit", E1)]: 1,
            [invariants.pairKey("submit", EB)]: 1,
            [invariants.pairKey("pay", E1)]: 1,
            [invariants.pairKey("audit", E1)]: 1,
          });
          await invariants.checkNoStuckRun(app);
        });
      });
    }, 300_000);
  }

  for (const mode of MODES) {
    test(`sig_03_a_signal_racing_a_signal_wait_timeout_gives_exactly_one_outcome [${mode}]`, async () => {
      await harness.withScenario("sig03_signal_race", async ({ url, workers }) => {
        const prog = program(mode);
        const locator = `approvals:${mode}`;
        const worker = workers.start(locator, { name: "w1" });

        await harness.openApp(prog.definitions, url, async (app) => {
          await harness.liveWorkerId(app, worker.pid);
          const runs: H.GraphRunRef<RaceIn, { readonly label: string }>[] = [];
          const labels: string[] = [];
          const offsets: number[] = [];

          for (let index = 0; index < RACE_RUNS; index += 1) {
            const label = `race-${String(index)}`;
            const offset = RACE_OFFSETS[index % RACE_OFFSETS.length] ?? 0;

            const started = await harness.whenRangeOpen(() =>
              app.start(prog.signalRace, { label, timeoutMs: RACE_TIMEOUT_MS })
            );

            assert.equal(started.kind, "STARTED", JSON.stringify(started));

            if (started.kind !== "STARTED") {
              return;
            }

            runs.push(started.run);
            labels.push(label);
            offsets.push(offset);
          }

          const dueByRun = await harness.waitUntil(
            async () => {
              const due = await signalWaitDue(url, runs);

              return due.size === runs.length ? due : undefined;
            },
            { bound: harness.STEP_BOUND, what: "the signal-wait nodes of the race runs open" },
          );

          const nowDb = await helpersG.databaseTime(app);
          const nowDbMs = nowDb.getTime();
          const nowMono = performance.now();

          const answers = await Promise.all(
            runs.map(async (run, index) => {
              const label = labels[index] ?? "";
              const offset = (offsets[index] ?? 0) * 1000;
              const due = dueByRun.get(workflowRunIdToUuid(run.id).toLowerCase()) ?? nowDbMs;
              const target = nowMono + (due - nowDbMs) + offset;
              const delay = target - performance.now();

              if (delay > 0) {
                await harness.sleepMs(delay);
              }

              return await app.signal(run, RaceSignal, { label }, { matchKey: label });
            }),
          );

          for (let index = 0; index < runs.length; index += 1) {
            const run = runs[index];
            const label = labels[index] ?? "";
            const answer = answers[index];
            const targetRun = helpersH.must(run, `missing race run ${label}`);
            const targetAnswer = helpersH.must(answer, `missing signal answer of ${label}`);
            const end = await helpers.waitForEnd(app, targetRun, { bound: harness.STEP_BOUND });

            assert.deepEqual(end, { kind: "COMPLETED", value: { label } }, `${label}: ${JSON.stringify(end)}`);
            const facts = await nodeFacts(app, targetRun, "wait");

            assert.ok(facts.state === "ENDED", `${label}: ${JSON.stringify(facts)}`);
            const events = await invariants.history(app, targetRun);
            const consumed = invariants.eventsOf(events, "SIGNAL_CONSUMED_EVENT");
            const accepted = invariants.eventsOf(events, "SIGNAL_ACCEPTED_EVENT");

            const waitStates = events
              .filter(
                (entry): entry is invariants.HistoryEntry & { readonly event: H.StepRecordedEvent } =>
                  entry.event.kind === "STEP_RECORDED_EVENT"
                  && entry.event.step === facts.number
                  && (entry.event.state === "SUCCEEDED" || entry.event.state === "FAILED"),
              )
              .map((entry) => entry.event.state);

            // guarantee: G04p
            assert.equal(waitStates.length, 1, `${label}: ${JSON.stringify(waitStates)}`);

            if (facts.state === "ENDED" && facts.end === "COMPLETED") {
              // guarantee: G04p
              assert.ok(consumed.length === 1 && consumed[0]?.step === facts.number, `${label}: ${JSON.stringify(events)}`);
              assert.equal(targetAnswer.kind, "SIGNALED", `${label}: ${JSON.stringify(targetAnswer)}`);
              assert.equal(accepted.length, 1, `${label}: ${JSON.stringify(accepted)}`);
              const only = helpersH.must(accepted[0], `${label}: no accepted signal`);

              await invariants.checkSignalsOnce(app, targetRun, [[only.delivery, "CONSUMED"]]);
            } else {
              assert.ok(facts.state === "ENDED" && facts.end === "FAILED", `${label}: ${JSON.stringify(facts)}`);
              // guarantee: G04p
              assert.deepEqual(consumed, [], `${label}: ${JSON.stringify(events)}`);
              const read = await app.step(targetRun, "wait", prog.signalRace);

              assert.equal(read.kind, "FOUND", `${label}: ${JSON.stringify(read)}`);

              const outcome = read.kind === "FOUND" ? read.value.outcome as {
                readonly kind?: string;
                readonly reason?: { readonly kind?: string; readonly code?: string };
              } : undefined;

              assert.equal(outcome?.kind, "NOT_COMPLETED", `${label}: ${JSON.stringify(outcome)}`);
              assert.equal(outcome?.reason?.kind, "SYSTEM_FAILURE", `${label}: ${JSON.stringify(outcome)}`);
              // guarantee: G04p
              assert.equal(outcome?.reason?.code, "SIGNAL_WAIT_TIMED_OUT", `${label}: ${JSON.stringify(outcome)}`);

              if (targetAnswer.kind === "SIGNALED") {
                assert.equal(accepted.length, 1, `${label}: ${JSON.stringify(accepted)}`);
                const only = helpersH.must(accepted[0], `${label}: no accepted signal`);

                assert.equal(only.delivery, "BUFFERED", `${label}: ${JSON.stringify(accepted)}`);
                await invariants.checkSignalsOnce(app, targetRun, [[only.delivery, "NOT_CONSUMED_AT_END"]]);
              } else {
                assert.deepEqual(accepted, [], `${label}: ${JSON.stringify(accepted)}`);
              }
            }
          }

          const equalStarted = await harness.whenRangeOpen(() =>
            app.start(prog.signalRace, { label: EQUAL_LABEL, timeoutMs: EQUAL_TIMEOUT_MS })
          );

          assert.equal(equalStarted.kind, "STARTED", JSON.stringify(equalStarted));

          if (equalStarted.kind !== "STARTED") {
            return;
          }

          const equal = equalStarted.run;

          const equalDue = await harness.waitUntil(
            async () => (await signalWaitDue(url, [equal])).get(workflowRunIdToUuid(equal.id).toLowerCase()),
            { bound: harness.STEP_BOUND, what: "the equal-time signal-wait node open" },
          );

          await worker.killTree();
          await harness.waitUntil(
            async () => {
              const now = await helpersG.databaseTime(app);

              return now.getTime() >= equalDue + 50 ? true : undefined;
            },
            {
              bound: H.Duration.milliseconds(EQUAL_TIMEOUT_MS + harness.STEP_BOUND.microseconds / 1000),
              what: "the signal-wait deadline passed with no live worker",
            },
          );

          const first = await app.signal(equal, RaceSignal, { label: EQUAL_LABEL }, { matchKey: EQUAL_LABEL });

          assert.equal(first.kind, "SIGNALED", JSON.stringify(first));

          if (first.kind === "SIGNALED") {
            assert.equal(first.sent.delivery, "BUFFERED", JSON.stringify(first));
          }

          const second = await app.signal(equal, RaceSignal, { label: EQUAL_LABEL }, { matchKey: EQUAL_LABEL });

          assert.equal(second.kind, "NOT_SIGNALED", JSON.stringify(second));

          if (second.kind === "NOT_SIGNALED") {
            assert.equal(second.reason.kind, "SIGNAL_BUFFER_FULL", JSON.stringify(second));
          }

          const worker2 = workers.start(locator, { name: "w2" });

          await harness.liveWorkerId(app, worker2.pid);
          const end = await helpers.waitForEnd(app, equal, { bound: harness.STEP_BOUND });

          assert.deepEqual(end, { kind: "COMPLETED", value: { label: EQUAL_LABEL } }, JSON.stringify(end));
          const facts = await nodeFacts(app, equal, "wait");

          assert.ok(facts.state === "ENDED" && facts.end === "FAILED", JSON.stringify(facts));
          const read = await app.step(equal, "wait", prog.signalRace);

          assert.equal(read.kind, "FOUND", JSON.stringify(read));

          const outcome = read.kind === "FOUND" ? read.value.outcome as {
            readonly kind?: string;
            readonly reason?: { readonly kind?: string; readonly code?: string };
          } : undefined;

          assert.equal(outcome?.kind, "NOT_COMPLETED", JSON.stringify(outcome));
          assert.equal(outcome?.reason?.kind, "SYSTEM_FAILURE", JSON.stringify(outcome));
          assert.equal(outcome?.reason?.code, "SIGNAL_WAIT_TIMED_OUT", JSON.stringify(outcome));
          await invariants.checkSignalsOnce(app, equal, [["BUFFERED", "NOT_CONSUMED_AT_END"]]);
          await invariants.checkEffectsOnce(url, {
            race_observe: new Set([...labels, EQUAL_LABEL]),
          });
          await invariants.checkNoStuckRun(app);
        });
      });
    }, 300_000);
  }
});
