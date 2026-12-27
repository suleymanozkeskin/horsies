// `RetryableBuiltInCode` leaves out the codes that `check` refuses in the `on` of a retry policy, and no other code.

import assert from "node:assert/strict";
import { describe, it } from "node:test";

import { BuiltInCode } from "../../perennial/src/_catalog/catalog.ts";
import { check, defineTask, Definitions, Duration, h, implement, ok, Retention, Retry } from "../../perennial/src/index.ts";
import type { CheckProblemCode, RetryableBuiltInCode } from "../../perennial/src/index.ts";

/** The codes that the type leaves out, with the code of the refusal by `check`. The type makes the list complete. */
const LEFT_OUT: Readonly<Record<Exclude<BuiltInCode, RetryableBuiltInCode>, CheckProblemCode>> = {
  UNHANDLED_MAYBE_OUTCOME: "RETRY_ON_UNHANDLED_MAYBE_OUTCOME",
  STORED_INPUT_UNREADABLE: "RETRY_CODE_NOT_DECLARED_BY_TASK",
  TASK_RUN_RECORD_UNREADABLE: "RETRY_CODE_NOT_DECLARED_BY_TASK",
  TASK_RUN_BEGIN_REFUSED: "RETRY_CODE_NOT_DECLARED_BY_TASK",
  RESULT_TOO_LARGE: "RETRY_CODE_NOT_DECLARED_BY_TASK",
  STEP_INPUT_REFUSED: "RETRY_CODE_NOT_DECLARED_BY_TASK",
  RUN_LIMIT_FULL: "RETRY_CODE_NOT_DECLARED_BY_TASK",
  CHILD_DEPTH_LIMIT_REACHED: "RETRY_CODE_NOT_DECLARED_BY_TASK",
  SIGNAL_WAIT_TIMED_OUT: "RETRY_CODE_NOT_DECLARED_BY_TASK",
};

/** The codes of the problems and refusals of `check` for a task whose retry policy names only `code`. */
function refusalsOf(code: BuiltInCode): readonly CheckProblemCode[] {
  const task = defineTask({
    name: "retries_on_one_code",
    input: h.none(),
    output: h.none(),
    execution: "SHARED_ASYNC",
    timeout: Duration.seconds(30),
    // SAFETY: the test gives `check` the codes that the type refuses, as an untyped caller can.
    retry: Retry.fixed({ maxAttempts: 2, delay: Duration.seconds(1), on: [code as RetryableBuiltInCode] }),
    retention: Retention.days(1),
  });

  const checked = check(Definitions({ tasks: [implement(task, async () => ok(null))] }));

  return checked.kind === "ERR" ? checked.error.problems.map((problem) => problem.code) : [];
}

describe("the built-in codes that a retry policy can name", () => {
  for (const [code, refusal] of Object.entries(LEFT_OUT)) {
    it(`check refuses ${code}, which the type leaves out`, () => {
      // SAFETY: the keys of `LEFT_OUT` are built-in codes.
      assert.deepEqual(refusalsOf(code as BuiltInCode), [refusal]);
    });
  }

  it("check refuses no code that the type takes for a retry code", () => {
    const refused = Object.values(BuiltInCode)
      .filter((code) => !Object.hasOwn(LEFT_OUT, code))
      .filter((code) => refusalsOf(code).some((refusal) => Object.values(LEFT_OUT).includes(refusal)));

    assert.deepEqual(refused, []);
  });
});
