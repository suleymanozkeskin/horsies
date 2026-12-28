// A retry policy that retries a task crash must name the process loss codes.

import assert from "node:assert/strict";
import { describe, it } from "node:test";

import {
  Definitions,
  Duration,
  Retention,
  Retry,
  check,
  defineTask,
  h,
  implement,
  ok,
} from "../../perennial/src/index.ts";
import { requireDevAddon } from "../../perennial/src/native/dev-addon.ts";

requireDevAddon();

describe("crash retry without loss codes", () => {
  it("check reports CERTAIN_CRASH_RETRY_WITHOUT_LOSS_CODES when retrying a crash without process loss codes", () => {
    const partialCrashRetry = defineTask({
      name: "ts_check_crash_retry_without_loss_codes",
      input: h.none(),
      output: h.none(),
      execution: "ISOLATED",
      timeout: Duration.seconds(30),
      retry: Retry.fixed({
        maxAttempts: 2,
        delay: Duration.seconds(1),
        on: ["ATTEMPT_CRASHED_ITS_CHILD_PROCESS"],
      }),
      retention: Retention.days(1),
    });

    const checked = check(Definitions({ tasks: [implement(partialCrashRetry, async () => ok(null))] }));

    assert.equal(checked.kind, "ERR", JSON.stringify(checked));

    if (checked.kind === "ERR") {
      assert.ok(
        checked.error.problems.some((p) => p.code === "CERTAIN_CRASH_RETRY_WITHOUT_LOSS_CODES"),
        JSON.stringify(checked.error.problems),
      );
    }
  });
});
