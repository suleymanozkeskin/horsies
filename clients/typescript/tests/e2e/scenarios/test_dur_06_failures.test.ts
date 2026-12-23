// Scenario DUR-06 (durable): every built-in end of a step body reaches the durable body typed, and none leaves a run
// running.
//
// The failing steps that run today are one run of the durable; the four whose return value fails type or size checks
// are one run each, in a test beside it. The TypeScript client runs isolated and shared_async; shared_thread is listed,
// not ported: it needs SHARED_THREAD workflow wake-ups, which the TypeScript client refuses.

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import * as H from "../../../horsies/src/index.ts";

import * as helpers from "./helpers.ts";
import * as harness from "./harness.ts";
import * as invariants from "./invariants.ts";
import * as ledger from "./ledger.ts";
import * as mix from "./mix.ts";
import { MODES, type Mode } from "./programs/common.ts";
import {
  EXHAUST_ATTEMPTS,
  describe as describeOutcome,
  program,
  type Catalogue,
  type CatalogueIn,
  type StepOutcomeSummary,
  type Program,
} from "./programs/failures.ts";

// The specification of DUR-06 (the catalog entry): the end of each step, by step name. A declared error that exhausts
// its attempts, or whose retry the deadline blocks, comes back as the declared error.
const EXPECTED_ENDS: Readonly<Record<string, string>> = {
  raises: "UNHANDLED_EXCEPTION",
  wrong_type: "RETURN_TYPE_MISMATCH",
  unencodable: "RETURN_TYPE_MISMATCH",
  returns_none: "RETURN_NOT_A_TASK_RESULT",
  times_out: "TASK_TIMEOUT",
  too_large: "RESULT_TOO_LARGE",
  drops_refusal: "UNHANDLED_FAILED_OUTCOME",
  returns_refusal: "FAILED_OUTCOME_RETURNED",
  drops_maybe: "UNHANDLED_MAYBE_OUTCOME",
  exhausts: "FLAKY",
  blocked_by_deadline: "LATE",
};

// The timeout and the too-large result are not in the retry list of their tasks, so each has one attempt; the retry of
// `blocked_by_deadline` is refused by its deadline.
const EXPECTED_ATTEMPTS: Readonly<Record<string, number>> = {
  raises: 1,
  wrong_type: 1,
  unencodable: 1,
  returns_none: 1,
  times_out: 1,
  too_large: 1,
  drops_refusal: 1,
  returns_refusal: 1,
  drops_maybe: 1,
  exhausts: EXHAUST_ATTEMPTS,
  blocked_by_deadline: 1,
};

const WORKING_STEPS = [
  "raises",
  "times_out",
  "drops_refusal",
  "returns_refusal",
  "exhausts",
  "blocked_by_deadline",
] as const;

const TYPE_STEPS = ["wrong_type", "unencodable", "returns_none", "too_large"] as const;

/** The end of a step by the specification. The process of an isolated body is killed at the timeout: TASK_TIMEOUT.
 * JavaScript cannot stop a running function, so a body on a shared seat that sleeps past its timeout and its grace ends
 * TASK_STUCK (promise R16). */
function expectedEnd(name: string, mode: Mode): string {
  if (name === "times_out" && mode === "shared_async") {
    return "TASK_STUCK";
  }

  const expected = EXPECTED_ENDS[name];

  // guarantee: B07
  assert.ok(expected !== undefined, `no expected end for ${name}`);

  return expected;
}

async function runNames(
  app: H.Horsies,
  prog: Program,
  names: readonly string[],
  options: { readonly bound: H.Duration },
): Promise<{ readonly run: H.DurableRunRef<CatalogueIn, Catalogue, never>; readonly end: unknown }> {
  const started = await harness.whenRangeOpen(() =>
    app.start(prog.failureCatalogue, { names })
  );

  // guarantee: RR2
  assert.equal(started.kind, "STARTED", JSON.stringify(started));

  if (started.kind !== "STARTED") {
    throw new Error(JSON.stringify(started));
  }

  const end = await helpers.waitForEnd(app, started.run, { bound: options.bound });

  return { run: started.run, end };
}

async function checkSteps(
  app: H.Horsies,
  prog: Program,
  run: H.DurableRunRef<CatalogueIn, Catalogue, never>,
  names: readonly string[],
  mode: Mode,
): Promise<Record<string, number>> {
  /** The attempts and the step reads of each step of `run`; gives the body starts that the steps make. */
  const taskNumbers = (await invariants.steps(app, run))
    .filter((step) => step.kind === "TASK")
    .map((step) => step.number);

  // guarantee: E5
  assert.equal(taskNumbers.length, names.length, JSON.stringify(taskNumbers));

  const starts: Record<string, number> = {};

  for (let index = 0; index < names.length; index += 1) {
    const name = names[index];
    const number = taskNumbers[index];

    // guarantee: E6
    assert.ok(name !== undefined, `missing name at ${String(index)}`);
    // guarantee: K1
    assert.ok(number !== undefined, `missing step number at ${String(index)}`);
    const definition = prog.tasks[name];

    // guarantee: T04p
    assert.ok(definition !== undefined, `missing task definition of ${name}`);
    const ref = await mix.taskStepRun(app, run, number, definition);
    const attempts = await invariants.attempts(app, ref);
    const expectedAttempts = EXPECTED_ATTEMPTS[name];

    // guarantee: D35p
    assert.ok(expectedAttempts !== undefined, `missing expected attempts of ${name}`);
    // guarantee: C13
    assert.equal(attempts.length, expectedAttempts, `${name}: ${JSON.stringify(attempts)}`);
    // guarantee: R1
    assert.ok(attempts.every((attempt) => attempt.kind === "ENDED"), `${name}: ${JSON.stringify(attempts)}`);
    const endCode = expectedEnd(name, mode);

    for (const attempt of attempts) {
      assert.equal(attempt.kind, "ENDED", `${name}: ${JSON.stringify(attempt)}`);

      if (attempt.kind !== "ENDED") {
        continue;
      }

      if (name === "exhausts" || name === "blocked_by_deadline") {
        assert.equal(attempt.end.kind, "ATTEMPT_FAILED", `${name}: ${JSON.stringify(attempt)}`);

        if (attempt.end.kind === "ATTEMPT_FAILED") {
          assert.equal(attempt.end.error.code, `DUR06_${endCode}`, `${name}: ${JSON.stringify(attempt)}`);
        }
      } else {
        assert.equal(attempt.end.kind, "ATTEMPT_ENDED_BY_HORSIES", `${name}: ${JSON.stringify(attempt)}`);

        if (attempt.end.kind === "ATTEMPT_ENDED_BY_HORSIES") {
          // guarantee: R16
          assert.equal(attempt.end.code, endCode, `${name}: ${JSON.stringify(attempt)}`);
        }
      }
    }

    starts[invariants.pairKey(name, "step")] = expectedAttempts;

    const found = await app.step(run, number, definition);

    assert.equal(found.kind, "FOUND", `${name}: ${JSON.stringify(found)}`);

    if (found.kind !== "FOUND") {
      continue;
    }

    assert.equal(found.value.facts.state, "ENDED", `${name}: ${JSON.stringify(found.value.facts)}`);
    assert.equal(
      describeOutcome(found.value.outcome as unknown as StepOutcomeSummary),
      expectedEnd(name, mode),
      `${name}: ${JSON.stringify(found.value.outcome)}`,
    );
  }

  return starts;
}

describe("DUR-06 every built-in end of a step body reaches the durable body typed", () => {
  for (const mode of MODES) {
    // drops_refusal ends UNHANDLED_FAILED_OUTCOME and returns_refusal ends FAILED_OUTCOME_RETURNED (regression test of
    // the task failed outcome: test_ts_bug_task_failed_outcome.test.ts).
    test(`dur_06_every_built_in_end_of_a_step_body_reaches_the_durable_body_typed [${mode}]`, async () => {
      await harness.withScenario(`dur06_failures_${mode}`, async ({ url, workers }) => {
        const prog = program(mode);
        const worker = workers.start(`failures:${mode}`, { name: "w1" });

        await harness.openApp(prog.definitions, url, async (app) => {
          await harness.liveWorkerId(app, worker.pid);

          const { run, end } = await runNames(app, prog, WORKING_STEPS, {
            bound: H.Duration.microseconds(harness.STEP_BOUND.microseconds * 2),
          });

          const expected: Catalogue = { ends: WORKING_STEPS.map((name) => expectedEnd(name, mode)) };

          assert.deepEqual(
            end,
            { kind: "COMPLETED", value: expected },
            `${JSON.stringify(end)}: ${await helpers.describeRun(app, run)}`,
          );

          // outcome_everywhere: wait, state, history end event, a fresh app.
          await invariants.checkWorkflowEnd(app, run, "COMPLETED", end);
          await helpers.checkFreshAppReads(prog.definitions, url, [[run, end]]);

          // bodies_bounded and history_matches_effects: the attempts of each step run and its step read equal the
          // specification, and no body applied an effect.
          const starts = await checkSteps(app, prog, run, WORKING_STEPS, mode);

          await invariants.checkEffectsOnce(url, {});
          await invariants.checkBodyStarts(url, starts);
          await invariants.checkOrigin(app, run, { kind: "SENT_BY_CALLER" });
          await invariants.checkNoStuckRun(app);
        });
      });
    }, 360_000);

    test(`dur_06_type_failures_of_a_return_value_reach_the_durable_body_typed [${mode}]`, async () => {
      // BUG_TYPES (Python xfail): a wrong return type, an unencodable return value, a returned None, and a result over
      // the stored-value limit. The TypeScript client checks each of them and passes this test.
      await harness.withScenario(`dur06_types_${mode}`, async ({ url, workers }) => {
        const prog = program(mode);
        const worker = workers.start(`failures:${mode}`, { name: "w1" });

        await harness.openApp(prog.definitions, url, async (app) => {
          await harness.liveWorkerId(app, worker.pid);
          const problems: string[] = [];
          let tooLargeRun: H.DurableRunRef<CatalogueIn, Catalogue, never> | undefined;

          for (const name of TYPE_STEPS) {
            try {
              const { run, end } = await runNames(app, prog, [name], { bound: harness.STEP_BOUND });

              if (name === "too_large") {
                tooLargeRun = run;
              }

              const value = end as {
                readonly kind: string;
                readonly value?: { readonly ends?: readonly string[] };
              };

              const ends = value.value?.ends ?? [];
              const expected = expectedEnd(name, mode);

              if (value.kind !== "COMPLETED" || ends.length !== 1 || ends[0] !== expected) {
                problems.push(`${name}: ${JSON.stringify(end)}: ${await helpers.describeRun(app, run)}`);
              }
            } catch (failure) {
              const message = failure instanceof Error ? failure.message : String(failure);

              problems.push(`${name}: ${message.slice(0, 400)}`);
            }
          }

          assert.deepEqual(problems, [], JSON.stringify(problems));
          assert.ok(tooLargeRun !== undefined, "no run of too_large");
          // The retry rule of too_large names RESULT_TOO_LARGE, and the step still has one attempt.
          const tooLargeStarts = await checkSteps(app, prog, tooLargeRun as H.DurableRunRef<CatalogueIn, Catalogue, never>, ["too_large"], mode);

          // guarantee: T04p
          assert.deepEqual(tooLargeStarts, { [invariants.pairKey("too_large", "step")]: 1 }, `starts of the oversized result: ${JSON.stringify(tooLargeStarts)}`);
          await invariants.checkBodyStarts(url, Object.fromEntries(TYPE_STEPS.map((name) => [invariants.pairKey(name, "step"), 1])));
          await invariants.checkNoStuckRun(app);
        });
      });
    }, 360_000);

    test(`dur_06_an_unhandled_maybe_outcome_in_a_step_body_ends_the_step_and_the_run [${mode}]`, async () => {
      await harness.withScenario(`dur06_maybe_${mode}`, async ({ url }) => {
        const prog = program(mode);
        const before = process.env[ledger.DATABASE_URL_VARIABLE];

        process.env[ledger.DATABASE_URL_VARIABLE] = url;

        try {
          const created = await H.TestRuntime.create(prog.definitions, { url });

          assert.equal(created.kind, "OK", JSON.stringify(created));

          if (created.kind !== "OK") {
            return;
          }

          await using runtime = created.value;
          const started = await runtime.app.start(prog.failureCatalogue, { names: ["drops_maybe"] });

          assert.equal(started.kind, "STARTED", JSON.stringify(started));

          if (started.kind !== "STARTED") {
            return;
          }

          runtime.loseReplyUntilGiveUp("SEND");
          const idle = await runtime.runUntilIdle({ maxSteps: 500 });

          assert.equal(idle.kind, "OK", JSON.stringify(idle));
          const end = await helpers.waitForEnd(runtime.app, started.run, { bound: harness.STEP_BOUND });

          // guarantee: B07
          assert.deepEqual(end, { kind: "COMPLETED", value: { ends: ["UNHANDLED_MAYBE_OUTCOME"] } }, `end for an unhandled maybe outcome: ${JSON.stringify(end)}`);
          await checkSteps(runtime.app, prog, started.run, ["drops_maybe"], mode);
        } finally {
          if (before === undefined) {
            delete process.env[ledger.DATABASE_URL_VARIABLE];
          } else {
            process.env[ledger.DATABASE_URL_VARIABLE] = before;
          }
        }
      });
    }, 120_000);
  }
});
