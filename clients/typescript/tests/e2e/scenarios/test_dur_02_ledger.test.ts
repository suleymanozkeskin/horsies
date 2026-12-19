// Scenario DUR-02 (durable): ledger posting through inline steps and database steps, with a worker killed inside an
// inline step without retry, inside an inline step that retries a loss, and inside an open database-step transaction.
//
// The Python client marks the inline retry policy and tx.start in a database step as bugs (BUG_RETRY and BUG_TX_START),
// and keeps its four tests as strict xfails. They are faithful tests here until the TypeScript client or the shared
// core fails one; a failure is kept as test.failing with its cause named.

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import * as H from "../../../horsies/src/index.ts";

import * as helpers from "./helpers.ts";
import * as helpersH from "./helpers_h.ts";
import * as helpersL from "./helpers_l.ts";
import * as harness from "./harness.ts";
import * as invariants from "./invariants.ts";
import * as ledger from "./ledger.ts";
import { MODES } from "./programs/common.ts";
import * as lp from "./programs/ledger_posting.ts";

const ENTRY = "p1";
const INLINE_DEFINITIONS = ["compute_fee", "quote_fx", "check_limits", "sign", "stamp"] as const;

const COMPLETED_NAMES: Readonly<Record<string, string>> = {
  compute_fee: "Fee",
  quote_fx: "FxQuote",
  check_limits: "LimitsChecked",
  sign: "Signed",
  stamp: "Stamped",
};

async function waitForBody(
  app: H.Horsies,
  run: invariants.AnyWorkflowRunRef,
  url: string,
  body: string,
  count: number,
  what: string,
): Promise<ledger.BodyStart[]> {
  try {
    return await helpersH.waitUntil(
      async () => {
        const starts = await ledger.bodyStarts(url, body);

        return starts.length >= count ? starts : undefined;
      },
      { bound: harness.RECOVERY_BOUND, what },
    );
  } catch (missing) {
    const message = missing instanceof Error ? missing.message : String(missing);

    throw new Error(
      `${message}; ${await helpers.describeRun(app, run)}; db step starts ${JSON.stringify(await lp.dbStepStarts(url))}`,
      { cause: missing },
    );
  }
}

async function killAndReplace(
  workers: harness.Workers,
  app: H.Horsies,
  victim: harness.WorkerProcess,
  locator: string,
  name: string,
): Promise<{ readonly replacement: harness.WorkerProcess; readonly pids: ReadonlySet<number> }> {
  /** SIGKILL the worker tree of `victim`, start a fresh worker, and wait until it is live. Gives the new worker and
   * the pids of the killed tree. */
  const pids = new Set([victim.pid, ...victim.descendants()]);

  await victim.killTree();
  const replacement = workers.start(locator, { name });

  await harness.liveWorkerId(app, replacement.pid);

  return { replacement, pids };
}

function ended(facts: readonly H.AttemptFacts[], index: number, subject: string): H.AttemptEnded {
  const attempt = facts[index];

  assert.ok(attempt !== undefined, `${subject}: no attempt at ${String(index)}`);
  assert.equal(attempt.kind, "ENDED", `${subject}: ${JSON.stringify(attempt)}`);

  if (attempt.kind !== "ENDED") {
    throw new Error(`${subject}: ${JSON.stringify(attempt)}`);
  }

  return attempt;
}

function checkAttemptEnd(attempt: H.AttemptEnded, expectedCode: string | null, subject: string): void {
  /** One attempt that the body ended with a declared error (`expectedCode` is its code) or completed (None). */
  if (expectedCode === null) {
    assert.equal(attempt.end.kind, "ATTEMPT_COMPLETED", `${subject}: ${JSON.stringify(attempt)}`);

    return;
  }

  assert.equal(attempt.end.kind, "ATTEMPT_FAILED", `${subject}: ${JSON.stringify(attempt)}`);

  if (attempt.end.kind === "ATTEMPT_FAILED") {
    assert.equal(attempt.end.error.code, expectedCode, `${subject}: ${JSON.stringify(attempt)}`);
  }
}

function assertWorkerId(worker: unknown, subject: string): void {
  const hasToText = worker !== null
    && typeof worker === "object"
    && typeof (worker as { readonly toText?: unknown }).toText === "function";

  assert.ok(hasToText, `${subject}: worker is not a WorkerId: ${JSON.stringify(worker)}`);
}

function checkAttemptTiming(attempt: H.AttemptEnded, subject: string): void {
  assertWorkerId(attempt.worker, subject);
  assert.ok(attempt.beganAt !== undefined, `${subject}: attempt ${String(attempt.number)} has no beganAt`);
  assert.ok(
    attempt.beganAt !== undefined && attempt.claimedAt.getTime() <= attempt.beganAt.getTime(),
    `${subject}: attempt ${String(attempt.number)} began before its claim: ${JSON.stringify(attempt)}`,
  );
  assert.ok(
    attempt.beganAt !== undefined && attempt.beganAt.getTime() <= attempt.end.endedAt.getTime(),
    `${subject}: attempt ${String(attempt.number)} ended before it began: ${JSON.stringify(attempt)}`,
  );
}

describe("DUR-02 ledger posting through inline steps and database steps", () => {
  for (const mode of MODES) {
    // The retry of the lost `stamp` inline step is claimed when it begins, after the recovery ended the lost attempt
    // (core `step_attempt_claimed_at`; regression test: test_ts_bug_retry_claim_order.test.ts). The Python client keeps
    // this test as a strict xfail (BUG_RETRY: its encoding of the inline retry policy) before it reaches the retry.
    test(`dur_02_inline_steps_follow_their_retry_policies_through_two_worker_kills [${mode}]`, async () => {
      await harness.withScenario(`dur02_inline_${mode}`, async ({ url, workers }) => {
        const prog = lp.program(mode);
        const locator = `ledger_posting:${mode}`;
        const w1 = workers.start(locator, { name: "w1" });

        await harness.openApp(prog.definitions, url, async (app) => {
          const idW1 = await harness.liveWorkerId(app, w1.pid);

          const started = await harness.whenRangeOpen(() =>
            app.start(prog.postLedger, { entryId: ENTRY })
          );

          assert.equal(started.kind, "STARTED", JSON.stringify(started));

          if (started.kind !== "STARTED") {
            throw new Error(JSON.stringify(started));
          }

          const run = started.run;
          const signStarts = await waitForBody(app, run, url, "sign", 1, "sign standing at its gate");
          const firstKill = await killAndReplace(workers, app, w1, locator, "w2");

          assert.ok(
            signStarts[0] !== undefined && firstKill.pids.has(signStarts[0].pid),
            JSON.stringify(signStarts),
          );
          const idW2 = await harness.liveWorkerId(app, firstKill.replacement.pid);

          await ledger.openGate(url, lp.GATE_SIGN);

          // The killed worker is declared dead only after the core's death span (10 s) and a reaper pass; wait for its
          // lost wake-up to land in the history before reading it.
          await helpersH.waitUntil(
            async () => {
              const events = await invariants.history(app, run);

              const lost = invariants
                .eventsOf(events, "WAKE_UP_ENDED_EVENT")
                .filter(
                  (event) =>
                    event.endedHow === "WORKER_LOST" && invariants.isSameId(event.worker, idW1),
                );

              return lost.length >= 1 ? true : undefined;
            },
            { bound: harness.RECOVERY_BOUND, what: "the wake-up of the killed worker w1 ends WORKER_LOST" },
          );

          const lostWakeUpsW1 = await invariants.checkLostWakeUps(app, run, idW1, { requireLoss: true });

          assert.equal(lostWakeUpsW1, 1, `kill 1 lost ${String(lostWakeUpsW1)} wake-ups of the run, expected 1`);

          const stampStarts = await waitForBody(app, run, url, "stamp", 1, "stamp standing at its gate");
          const secondKill = await killAndReplace(workers, app, firstKill.replacement, locator, "w3");

          assert.ok(
            stampStarts[0] !== undefined && secondKill.pids.has(stampStarts[0].pid),
            JSON.stringify(stampStarts),
          );
          await harness.liveWorkerId(app, secondKill.replacement.pid);
          await ledger.openGate(url, lp.GATE_STAMP);

          const outcome = await helpersH.waitUntil(
            async () => {
              if ((await ledger.bodyStarts(url, "stamp")).length >= 2) {
                return "retried";
              }

              const end = await invariants.waitWorkflow(app, run, H.Duration.microseconds(0));

              if (end.kind === "STILL_OPEN") {
                return undefined;
              }

              throw new Error(`run ended without the stamp retry: ${JSON.stringify(end)}`);
            },
            { bound: harness.RECOVERY_BOUND, what: "the lost attempt of stamp retried" },
          );

          assert.equal(outcome, "retried", outcome);

          const inlineNumbers = await helpers.stepNumbersOfKind(app, run, "INLINE_TASK");

          assert.equal(inlineNumbers.length, INLINE_DEFINITIONS.length, JSON.stringify(inlineNumbers));

          const definitions = new Map<string, H.TaskDefinition<any, any, any>>([
            ["compute_fee", prog.computeFee],
            ["quote_fx", prog.quoteFx],
            ["check_limits", prog.checkLimits],
            ["sign", prog.sign],
            ["stamp", prog.stamp],
          ]);

          const taskRuns: helpersL.ExpectedAttemptRun[] = [];
          const attempts = new Map<string, H.AttemptFacts[]>();

          for (let index = 0; index < INLINE_DEFINITIONS.length; index += 1) {
            const name = INLINE_DEFINITIONS[index];
            const number = inlineNumbers[index];

            assert.ok(name !== undefined, `missing definition name at ${String(index)}`);
            assert.ok(number !== undefined, `missing inline step number at ${String(index)}`);
            const definition = definitions.get(name);

            assert.ok(definition !== undefined, `missing definition of ${name}`);
            const made = await invariants.stepRunId(app, run, number, definition);

            assert.ok(made !== undefined, `step ${String(number)} (${name}) made no run`);

            if (made === undefined) {
              continue;
            }

            const ref = H.TaskRunRef.ofId(made as H.TaskRunId);

            taskRuns.push({ body: name, key: ENTRY, run: ref });
            attempts.set(name, await invariants.attempts(app, ref));
          }

          const factsOf = (name: string): H.AttemptFacts[] => {
            const facts = attempts.get(name);

            assert.ok(facts !== undefined, `missing attempts of ${name}`);

            return facts;
          };

          const stampRun = taskRuns.find((item) => item.body === "stamp")?.run;

          assert.ok(stampRun !== undefined, "missing stamp task run");
          const stampRecovered = stampRun;

          await helpersH.waitUntil(
            async () => {
              const facts = await invariants.attempts(app, stampRecovered);

              if (facts.length < 2) {
                return undefined;
              }

              const last = facts[facts.length - 1];

              assert.ok(last !== undefined, "missing last attempt of stamp");

              return last.kind === "ENDED" && last.end.kind === "ATTEMPT_COMPLETED" ? true : undefined;
            },
            { bound: harness.RECOVERY_BOUND, what: "the retried stamp step completed" },
          );

          for (const [name, facts] of attempts) {
            for (const attempt of facts) {
              assert.equal(attempt.kind, "ENDED", `${name}: ${JSON.stringify(attempt)}`);

              if (attempt.kind === "ENDED") {
                checkAttemptTiming(attempt, name);
              }
            }
          }

          const stepOutcomes: Readonly<Record<string, string>> = {
            compute_fee: "COMPLETED Fee",
            quote_fx: "COMPLETED FxQuote",
            check_limits: "FEE_SERVICE_BUSY",
            sign: "ATTEMPT_LOST_WITH_WORKER",
            stamp: "COMPLETED Stamped",
          };

          for (let index = 0; index < INLINE_DEFINITIONS.length; index += 1) {
            const name = INLINE_DEFINITIONS[index];
            const number = inlineNumbers[index];

            assert.ok(name !== undefined && number !== undefined, `missing inline step at ${String(index)}`);
            const definition = definitions.get(name);

            assert.ok(definition !== undefined, `missing definition of ${name}`);
            const found = await app.step(run, number, definition);

            assert.equal(found.kind, "FOUND", `${name}: ${JSON.stringify(found)}`);

            if (found.kind === "FOUND") {
              assert.equal(
                lp.describe(found.value.outcome as unknown as lp.OutcomeShape, COMPLETED_NAMES[name] ?? name),
                stepOutcomes[name],
                `${name}: ${JSON.stringify(found.value.outcome)}`,
              );
            }
          }

          const fee = factsOf("compute_fee");

          assert.equal(fee.length, 3, JSON.stringify(fee));
          checkAttemptEnd(ended(fee, 0, "compute_fee 1"), "FEE_SERVICE_BUSY", "compute_fee 1");
          checkAttemptEnd(ended(fee, 1, "compute_fee 2"), "FEE_SERVICE_BUSY", "compute_fee 2");
          checkAttemptEnd(ended(fee, 2, "compute_fee 3"), null, "compute_fee 3");

          const fx = factsOf("quote_fx");

          assert.equal(fx.length, 2, JSON.stringify(fx));
          const fx0 = ended(fx, 0, "quote_fx 1");
          const fx1 = ended(fx, 1, "quote_fx 2");

          checkAttemptEnd(fx0, "FX_QUOTE_BUSY", "quote_fx 1");
          checkAttemptEnd(fx1, null, "quote_fx 2");
          assert.notEqual(
            fx0.claimedAt.getTime(),
            fx1.claimedAt.getTime(),
            `the retry of quote_fx is longer than the linger window: the second attempt is a later wake-up: ${JSON.stringify(fx)}`,
          );

          const fxWakeUps = invariants.eventsOf(await invariants.history(app, run), "WAKE_UP_ENDED_EVENT");

          assert.ok(
            fxWakeUps.some(
              (event) =>
                event.endedHow === "SUSPENDED"
                && fx0.end.endedAt.getTime() <= event.endedAt.getTime()
                && event.endedAt.getTime() <= fx1.claimedAt.getTime(),
            ),
            `quote_fx first wake-up did not end SUSPENDED between its two attempts: ${JSON.stringify(fxWakeUps)}`,
          );

          const limits = factsOf("check_limits");

          assert.equal(limits.length, 2, JSON.stringify(limits));
          checkAttemptEnd(ended(limits, 0, "check_limits 1"), "FEE_SERVICE_BUSY", "check_limits 1");
          checkAttemptEnd(ended(limits, 1, "check_limits 2"), "FEE_SERVICE_BUSY", "check_limits 2");

          const limitsStep = await app.step(run, inlineNumbers[2] ?? -1, prog.checkLimits);

          assert.equal(limitsStep.kind, "FOUND", JSON.stringify(limitsStep));

          if (limitsStep.kind === "FOUND") {
            assert.deepEqual(
              limitsStep.value.outcome,
              lp.FeeServiceBusy({ entryId: ENTRY }),
              JSON.stringify(limitsStep.value.outcome),
            );
          }

          const sign = factsOf("sign");

          assert.equal(sign.length, 1, JSON.stringify(sign));
          const signAttempt = ended(sign, 0, "sign");
          const signEnd = signAttempt.end;

          assert.equal(signEnd.kind, "ATTEMPT_ENDED_BY_HORSIES", JSON.stringify(signAttempt));

          if (signEnd.kind === "ATTEMPT_ENDED_BY_HORSIES") {
            assert.equal(signEnd.code, "ATTEMPT_LOST_WITH_WORKER", JSON.stringify(signAttempt));
            assert.equal(signEnd.endedBy, "RECOVERY", JSON.stringify(signAttempt));
          }

          assert.ok(
            invariants.isSameId(signAttempt.worker, idW1),
            `sign lost on ${signAttempt.worker.toText()}, expected ${idW1.toText()}`,
          );

          const lostStamps = invariants.checkLostThenRetried(factsOf("stamp"), { worker: idW2, subject: "stamp" });

          assert.equal(lostStamps, 1, JSON.stringify(factsOf("stamp")));

          const inlineEffects: Readonly<Record<string, ReadonlySet<string>>> = {
            fee: new Set([ENTRY]),
            fx: new Set([ENTRY]),
            stamp: new Set([ENTRY]),
          };

          const applied: Record<string, Set<string>> = {};

          for (const effect of await ledger.effects(url)) {
            if (effect.effect in inlineEffects) {
              const keys = applied[effect.effect] ?? new Set<string>();

              keys.add(effect.key);
              applied[effect.effect] = keys;
            }
          }

          assert.deepEqual(applied, inlineEffects, JSON.stringify(applied));

          const expectedInlineStarts: readonly (readonly [string, number])[] = [
            ["compute_fee", 3],
            ["quote_fx", 2],
            ["check_limits", 2],
            ["sign", 1],
            ["stamp", 2],
          ];

          for (const [body, count] of expectedInlineStarts) {
            const starts = await ledger.bodyStarts(url, body);

            assert.equal(starts.length, count, `${body}: ${String(starts.length)} starts, expected ${String(count)}: ${JSON.stringify(starts)}`);
          }

          for (const body of ["compute_fee", "quote_fx", "check_limits", "stamp"]) {
            await invariants.checkTokensGrow(url, body);
          }

          // compute_fee and quote_fx apply the effects `fee` and `fx` (the program's names); the Python test calls its
          // check with no map and never reaches it (its strict xfail BUG_RETRY stops it before).
          await helpersL.checkAttemptsMatchLedger(app, url, taskRuns, new Map([["compute_fee", "fee"], ["quote_fx", "fx"]]));

          // The two kills each ended one wake-up of the run, with WORKER_LOST on the killed worker and valid times.
          const events = await invariants.history(app, run);

          const lossEvents = invariants
            .eventsOf(events, "WAKE_UP_ENDED_EVENT")
            .filter((event) => invariants.WAKE_UP_LOSS_CODES.has(event.endedHow));

          assert.ok(
            lossEvents.every((event) => event.endedHow === "WORKER_LOST"),
            JSON.stringify(lossEvents),
          );
          assert.equal(
            lossEvents.filter((event) => invariants.isSameId(event.worker, idW1)).length,
            1,
            JSON.stringify(lossEvents),
          );
          assert.equal(
            lossEvents.filter((event) => invariants.isSameId(event.worker, idW2)).length,
            1,
            JSON.stringify(lossEvents),
          );
          assert.ok(
            lossEvents.every((event) => event.beganAt.getTime() <= event.endedAt.getTime()),
            JSON.stringify(lossEvents),
          );
        });
      });
    }, 420_000);

    // TypeScript finding: the run that tx.start starts inside a database step has origin SENT_BY_CALLER, not
    // SENT_BY_RUN of the parent workflow run and the database step (the held start of the step transaction carries no
    // step lineage). Smallest reproduction: test_ts_bug_tx_start_origin.test.ts. The Python client keeps this test as a
    // strict xfail (BUG_TX_START) because its tx.start raises a HorsiesDefect before it reaches the origin read.
    test.failing(`dur_02_database_steps_survive_a_worker_kill_in_the_open_transaction [${mode}]`, async () => {
      await harness.withScenario(`dur02_db_${mode}`, async ({ url, workers }) => {
        const prog = lp.program(mode);

        await lp.installRows(url);
        const locator = `ledger_posting:${mode}`;

        for (const gate of [lp.GATE_SIGN, lp.GATE_STAMP]) {
          await ledger.openGate(url, gate);
        }

        const w1 = workers.start(locator, { name: "w1" });

        await harness.openApp(prog.definitions, url, async (app) => {
          const idW1 = await harness.liveWorkerId(app, w1.pid);

          const started = await harness.whenRangeOpen(() =>
            app.start(prog.postLedger, { entryId: ENTRY })
          );

          assert.equal(started.kind, "STARTED", JSON.stringify(started));

          if (started.kind !== "STARTED") {
            throw new Error(JSON.stringify(started));
          }

          const run = started.run;

          const seen = await helpersH.waitUntil(
            async () => {
              if ((await ledger.bodyStarts(url, lp.POST_ENTRY_OPEN)).length > 0) {
                return "open";
              }

              const end = await invariants.waitWorkflow(app, run, H.Duration.microseconds(0));

              if (end.kind === "STILL_OPEN") {
                return undefined;
              }

              throw new Error(`the run ended before post_entry opened its transaction: ${JSON.stringify(end)}`);
            },
            { bound: harness.RECOVERY_BOUND, what: "post_entry holding its transaction open" },
          );

          assert.equal(seen, "open", seen);

          const openStarts = await ledger.bodyStarts(url, lp.POST_ENTRY_OPEN);

          assert.equal(openStarts.length, 1, JSON.stringify(openStarts));

          const killed = await killAndReplace(workers, app, w1, locator, "w2");

          assert.ok(
            openStarts[0] !== undefined && killed.pids.has(openStarts[0].pid),
            JSON.stringify(openStarts),
          );
          assert.deepEqual(await lp.ledgerRows(url), [], "the killed transaction left a row");
          await ledger.openGate(url, lp.GATE_POST_ENTRY);

          const end = await helpers.waitForEnd(app, run, { bound: harness.RECOVERY_BOUND });

          const endRead = end as {
            readonly kind: string;
            readonly value?: {
              readonly entry: string;
              readonly reject: string;
              readonly bad: string;
            };
          };

          assert.equal(endRead.kind, "COMPLETED", `${JSON.stringify(end)}: ${await helpers.describeRun(app, run)}`);
          assert.ok(endRead.value !== undefined, JSON.stringify(end));
          const value = endRead.value;

          assert.equal(value.entry, "COMPLETED EntryPosted", JSON.stringify(end));
          assert.equal(value.reject, "ENTRY_REJECTED", JSON.stringify(end));
          assert.equal(value.bad, "UNHANDLED_EXCEPTION", JSON.stringify(end));
          await invariants.checkWorkflowEnd(app, run, "COMPLETED", end);

          const dbNumbers = await helpers.stepNumbersOfKind(app, run, "DATABASE_STEP");

          assert.equal(dbNumbers.length, 4, JSON.stringify(dbNumbers));

          const dbDefinitions = new Map<string, H.DatabaseStepTaskDefinition<any, any, any>>([
            ["post_entry", prog.postEntry],
            ["reject_entry", prog.rejectEntry],
            ["flaky_entry", prog.flakyEntry],
            ["bad_entry", prog.badEntry],
          ]);

          const dbNames = ["post_entry", "reject_entry", "flaky_entry", "bad_entry"] as const;
          const attempts = new Map<string, H.AttemptFacts[]>();

          for (let index = 0; index < dbNames.length; index += 1) {
            const name = dbNames[index];
            const number = dbNumbers[index];

            assert.ok(name !== undefined && number !== undefined, `missing database step at ${String(index)}`);
            const definition = dbDefinitions.get(name);

            assert.ok(definition !== undefined, `missing database definition of ${name}`);
            const made = await invariants.stepRunId(app, run, number, definition);

            assert.ok(made !== undefined, `step ${String(number)} (${name}) made no run`);

            if (made === undefined) {
              continue;
            }

            const ref = H.TaskRunRef.ofId(made as H.TaskRunId);

            attempts.set(name, await invariants.attempts(app, ref));
          }

          const factsOf = (name: string): H.AttemptFacts[] => {
            const facts = attempts.get(name);

            assert.ok(facts !== undefined, `missing attempts of ${name}`);

            return facts;
          };

          const post = factsOf("post_entry");

          assert.equal(post.length, 1, `a lost database step consumes no attempt: ${JSON.stringify(post)}`);
          checkAttemptEnd(ended(post, 0, "post_entry"), null, "post_entry");

          const reject = factsOf("reject_entry");

          assert.equal(reject.length, 1, JSON.stringify(reject));
          checkAttemptEnd(ended(reject, 0, "reject_entry"), "ENTRY_REJECTED", "reject_entry");

          const bad = factsOf("bad_entry");
          const badAttempt = ended(bad, 0, "bad_entry");

          assert.equal(bad.length, 1, JSON.stringify(bad));
          assert.equal(badAttempt.end.kind, "ATTEMPT_ENDED_BY_HORSIES", JSON.stringify(badAttempt));

          if (badAttempt.end.kind === "ATTEMPT_ENDED_BY_HORSIES") {
            assert.equal(badAttempt.end.code, "UNHANDLED_EXCEPTION", JSON.stringify(badAttempt));
          }

          for (const [name, facts] of attempts) {
            for (const attempt of facts) {
              assert.equal(attempt.kind, "ENDED", `${name}: ${JSON.stringify(attempt)}`);

              if (attempt.kind === "ENDED") {
                checkAttemptTiming(attempt, name);
              }
            }
          }

          const dbOutcomes: Readonly<Record<string, string>> = {
            post_entry: "COMPLETED EntryPosted",
            reject_entry: "ENTRY_REJECTED",
            flaky_entry: "COMPLETED EntryFlaked",
            bad_entry: "UNHANDLED_EXCEPTION",
          };

          const completedNames: Readonly<Record<string, string>> = {
            post_entry: "EntryPosted",
            reject_entry: "EntryPosted",
            flaky_entry: "EntryFlaked",
            bad_entry: "EntryPosted",
          };

          for (let index = 0; index < dbNames.length; index += 1) {
            const name = dbNames[index];
            const number = dbNumbers[index];

            assert.ok(name !== undefined && number !== undefined, `missing database step at ${String(index)}`);
            const definition = dbDefinitions.get(name);

            assert.ok(definition !== undefined, `missing database definition of ${name}`);
            const found = await app.step(run, number, definition);

            assert.equal(found.kind, "FOUND", `${name}: ${JSON.stringify(found)}`);

            if (found.kind === "FOUND") {
              assert.equal(
                lp.describe(found.value.outcome as unknown as lp.OutcomeShape, completedNames[name] ?? name),
                dbOutcomes[name],
                `${name}: ${JSON.stringify(found.value.outcome)}`,
              );
            }
          }

          const rows = await lp.ledgerRows(url);

          assert.ok(
            rows.some((row) => row[0] === ENTRY && row[1] === "post" && row[2] === 2),
            JSON.stringify(rows),
          );
          assert.ok(
            rows.every(
              (row) =>
                row[1] !== "reject"
                && row[1] !== "bad"
                && !(row[1] === "post" && row[2] === 1),
            ),
            JSON.stringify(rows),
          );
          assert.equal((await ledger.bodyStarts(url, lp.POST_ENTRY_OPEN)).length, 2);
          assert.equal((await ledger.bodyStarts(url, "notify")).length, 1);

          const reconcileRuns = await app.ops.listRuns(
            H.RunFilter.workflowRuns({ workflow: prog.reconcile }),
            { pageSize: invariants.PAGE_SIZE },
          );

          assert.equal(reconcileRuns.kind, "FOUND", JSON.stringify(reconcileRuns));

          if (reconcileRuns.kind !== "FOUND") {
            throw new Error(JSON.stringify(reconcileRuns));
          }

          assert.equal(reconcileRuns.value.items.length, 1, JSON.stringify(reconcileRuns.value.items));
          const item = reconcileRuns.value.items[0];

          assert.ok(item !== undefined, "missing reconcile run");
          const reconcile = prog.reconcile.ref(item.run as H.WorkflowRunId);
          const reconciled = { kind: "COMPLETED", value: { entryId: ENTRY } };

          await invariants.checkWorkflowEnd(app, reconcile, "COMPLETED", reconciled);
          await invariants.checkOrigin(app, reconcile, {
            kind: "SENT_BY_RUN",
            run: run.id,
            step: dbNumbers[0] ?? -1,
          });
          await invariants.checkOrigin(app, run, { kind: "SENT_BY_CALLER" });
          await helpers.checkFreshAppReads(prog.definitions, url, [
            [run, end],
            [reconcile, reconciled],
          ]);

          const lostWakeUps = await invariants.checkLostWakeUps(app, run, idW1, { requireLoss: true });

          assert.equal(lostWakeUps, 1, `the kill lost ${String(lostWakeUps)} wake-ups of the run, expected 1`);
          await invariants.checkNoStuckRun(app);
        });
      });
    }, 420_000);
  }

  test("dur_02_repro_inline_and_database_step_retries_follow_the_task_policy", async () => {
    // Smallest reproduction of BUG_RETRY: no kill. compute_fee fails twice with its declared error under a policy of
    // three attempts and must complete on the third; flaky_entry must complete on its second attempt.
    await harness.withScenario("dur02_repro_retry", async ({ url, workers }) => {
      const prog = lp.program("shared_async");

      await lp.installRows(url);

      for (const gate of [lp.GATE_SIGN, lp.GATE_STAMP, lp.GATE_POST_ENTRY]) {
        await ledger.openGate(url, gate);
      }

      const worker = workers.start("ledger_posting:shared_async", { name: "w1" });

      await harness.openApp(prog.definitions, url, async (app) => {
        await harness.liveWorkerId(app, worker.pid);

        const started = await harness.whenRangeOpen(() =>
          app.start(prog.postLedger, { entryId: ENTRY })
        );

        assert.equal(started.kind, "STARTED", JSON.stringify(started));

        if (started.kind !== "STARTED") {
          throw new Error(JSON.stringify(started));
        }

        const end = await helpers.waitForEnd(app, started.run, { bound: harness.RECOVERY_BOUND });

        const read = end as {
          readonly kind: string;
          readonly value?: { readonly fee: string; readonly flaky: string };
        };

        assert.equal(read.kind, "COMPLETED", JSON.stringify(end));
        assert.ok(read.value !== undefined, JSON.stringify(end));
        assert.equal(read.value.fee, "COMPLETED Fee", JSON.stringify(end));
        assert.equal(read.value.flaky, "COMPLETED EntryFlaked", JSON.stringify(end));
      });
    });
  }, 300_000);

  test("dur_02_repro_database_step_starts_a_workflow_in_its_transaction", async () => {
    // Smallest reproduction of BUG_TX_START: no kill. post_entry sends a task and starts reconcile in its step
    // transaction and must complete.
    await harness.withScenario("dur02_repro_tx_start", async ({ url, workers }) => {
      const prog = lp.program("shared_async");

      await lp.installRows(url);

      for (const gate of [lp.GATE_SIGN, lp.GATE_STAMP, lp.GATE_POST_ENTRY]) {
        await ledger.openGate(url, gate);
      }

      const worker = workers.start("ledger_posting:shared_async", { name: "w1" });

      await harness.openApp(prog.definitions, url, async (app) => {
        await harness.liveWorkerId(app, worker.pid);

        const started = await harness.whenRangeOpen(() =>
          app.start(prog.postLedger, { entryId: ENTRY })
        );

        assert.equal(started.kind, "STARTED", JSON.stringify(started));

        if (started.kind !== "STARTED") {
          throw new Error(JSON.stringify(started));
        }

        const end = await helpers.waitForEnd(app, started.run, { bound: harness.RECOVERY_BOUND });
        const read = end as { readonly kind: string; readonly value?: { readonly entry: string } };

        assert.equal(read.kind, "COMPLETED", JSON.stringify(end));
        assert.ok(read.value !== undefined, JSON.stringify(end));
        assert.equal(read.value.entry, "COMPLETED EntryPosted", JSON.stringify(end));
      });
    });
  }, 300_000);
});
