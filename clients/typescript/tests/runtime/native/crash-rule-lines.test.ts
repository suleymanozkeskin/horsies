// The crash rule lines of the core through the addon: the stored options text of a task goes in, the line of
// `horsies check` that the core prints comes out. The texts are the stored options of tasks made with `defineTask`
// (`checkTaskOptions` and `storedText`), so the check reads the text that a send stores. Every call is pure: the core
// of the process does not start.
//
// Runs only where a built addon exists, with `HORSIES_NATIVE_ADDON_PATH` naming the file
// (`bun run --cwd bridge test:native` and `test:native:node`).

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import { DEFAULT_QUEUE_ROUTE } from "../../../horsies/src/app/contract-list.ts";
import { taskOptionsFacts } from "../../../horsies/src/app/core-checks.ts";
import { contractRecord } from "../../../horsies/src/contract/definition.ts";
import { defineTask } from "../../../horsies/src/contract/public.ts";
import { requireDevAddon } from "../../../horsies/src/native/dev-addon.ts";
import { checkTaskOptions, crashRuleLines, storedOptionsText } from "../../../horsies/src/native/sends/sends.ts";
import { h } from "../../../horsies/src/wire/public.ts";

// The addon of these tests is the dev build that HORSIES_NATIVE_ADDON_PATH names.
void requireDevAddon();

const ENDS_FAILED_LINE = "ends FAILED on a crash; a crash is never retried";

/** The retry policy of a task, as the `retryPolicy` field of `defineTask`. */
type FixedRetry = { readonly intervalsSeconds: readonly number[]; readonly retryFor: readonly string[] };

/** The stored options text of a task with `retry` (none: no policy), through the core's own check of the options. */
function storedTextOf(retry: FixedRetry | undefined): string {
  const fields = {
    name: "charge",
    input: {},
    output: h.null(),
    ...(retry === undefined ? {} : { retryPolicy: { kind: "fixed", jitter: false, ...retry } }),
  };

  // SAFETY: the fields are built at run time, so their static types are wide; `defineTask` keeps them as they are,
  // and the core's check below judges them.
  const contract = defineTask(fields as never);
  const checked = checkTaskOptions(taskOptionsFacts(contractRecord(contract), DEFAULT_QUEUE_ROUTE));

  if (checked.kind !== "accepted") {
    assert.fail(`the core refuses the options: ${JSON.stringify(checked.refusals)}`);
  }

  return storedOptionsText(checked.options);
}

describe("the crash rule lines of the core", () => {
  test("a task with no retry policy ends FAILED on a crash", () => {
    assert.deepEqual(crashRuleLines([storedTextOf(undefined)]), [ENDS_FAILED_LINE]);
  });

  test("a policy that does not list WORKER_CRASHED ends FAILED on a crash", () => {
    const text = storedTextOf({ intervalsSeconds: [1, 2], retryFor: ["TASK_TIMEOUT"] });

    assert.deepEqual(crashRuleLines([text]), [ENDS_FAILED_LINE]);
  });

  test("a policy that lists WORKER_CRASHED is retried up to the attempts of its retries plus one", () => {
    const text = storedTextOf({ intervalsSeconds: [1, 2, 3], retryFor: ["WORKER_CRASHED"] });

    assert.deepEqual(crashRuleLines([text]), ["retried after a crash, at most 4 attempts"]);
  });

  test("one line for each text, in list order", () => {
    const retried = storedTextOf({ intervalsSeconds: [1], retryFor: ["WORKER_CRASHED"] });

    assert.deepEqual(crashRuleLines([storedTextOf(undefined), retried]), [
      ENDS_FAILED_LINE,
      "retried after a crash, at most 2 attempts",
    ]);
  });
});
