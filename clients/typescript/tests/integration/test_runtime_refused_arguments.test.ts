// The arguments of a test runtime that are out of their range: each call answers its declared `INVALID_CALL` reason with
// the name of the argument, and it raises nothing. Needs the addon (PERENNIAL_NATIVE_ADDON_PATH) and the test database.

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import { Definitions, defineTask, Duration, h, implement, ok, Retention, TestRuntime } from "../../perennial/src/index.ts";
import { requireDevAddon } from "../../perennial/src/native/dev-addon.ts";
import { withTempDatabase } from "../support/pg.ts";
import { assertOk } from "../support/outcomes.ts";

requireDevAddon();

const TASK = defineTask({ name: "refused_arguments_task", input: h.none(), output: h.none(), execution: "SHARED_ASYNC", timeout: Duration.seconds(10), retention: Retention.days(1) });
const DEFINITIONS = Definitions({ tasks: [implement(TASK, async () => ok(null))] });

/** What a call gave, in one line: `OK`, or the kind, the code and the field of its reason, or the error that it raised. */
async function answerOf(call: () => Promise<{ readonly kind: string; readonly error?: { readonly kind: string; readonly code: string; readonly field?: string | undefined } }>): Promise<string> {
  try {
    const answer = await call();

    return answer.error === undefined ? answer.kind : `${answer.error.kind} ${answer.error.code} ${answer.error.field ?? "no field"}`;
  } catch (cause) {
    return `raised ${String(cause)}`;
  }
}

describe("an argument of a test runtime out of its range", () => {
  test("is the refusal of the call that takes it", async () => {
    await withTempDatabase("refused_arguments", async (databaseUrl) => {
      const runtime = assertOk(await TestRuntime.create(DEFINITIONS, { url: databaseUrl }));

      try {
        const answers = {
          "maxItems 0": await answerOf(() => runtime.runUntilIdle({ maxItems: 0 })),
          "maxItems 1,000,001": await answerOf(() => runtime.runUntilIdle({ maxItems: 1_000_001 })),
          "maxItems 1.5": await answerOf(() => runtime.runUntilIdle({ maxItems: 1.5 })),
          "maxItems NaN": await answerOf(() => runtime.runUntilIdle({ maxItems: Number.NaN })),
          "maxItems 1,000,000": await answerOf(() => runtime.runUntilIdle({ maxItems: 1_000_000 })),
          "by zero": await answerOf(() => runtime.clock.advance(Duration.seconds(0))),
          "by below zero": await answerOf(() => runtime.clock.advance(Duration.seconds(-1))),
          "by half a microsecond": await answerOf(() => runtime.clock.advance(Duration.microseconds(0.5))),
          "by one microsecond": await answerOf(() => runtime.clock.advance(Duration.microseconds(1))),
        };

        assert.deepEqual(answers, {
          "maxItems 0": "INVALID_CALL COUNT_OUT_OF_RANGE maxItems",
          "maxItems 1,000,001": "INVALID_CALL COUNT_OUT_OF_RANGE maxItems",
          "maxItems 1.5": "INVALID_CALL COUNT_OUT_OF_RANGE maxItems",
          "maxItems NaN": "INVALID_CALL COUNT_OUT_OF_RANGE maxItems",
          "maxItems 1,000,000": "OK",
          "by zero": "INVALID_CALL DURATION_OUT_OF_RANGE by",
          "by below zero": "INVALID_CALL DURATION_OUT_OF_RANGE by",
          "by half a microsecond": "INVALID_CALL DURATION_NOT_WHOLE_MICROSECONDS by",
          "by one microsecond": "OK",
        });
      } finally {
        await runtime.close();
      }
    });
  });

  for (const wakeUpCrashLimit of [2.5, -1, Number.NaN]) {
    test(`a wakeUpCrashLimit of ${String(wakeUpCrashLimit)} is the refusal of create`, async () => {
      await withTempDatabase("refused_crash_limit", async (databaseUrl) => {
        const answer = await answerOf(async () => {
          const created = await TestRuntime.create(DEFINITIONS, { url: databaseUrl, wakeUpCrashLimit });

          if (created.kind === "OK") {
            await created.value.close();
          }

          return created;
        });

        assert.equal(answer, "INVALID_CALL COUNT_OUT_OF_RANGE wakeUpCrashLimit");
      });
    });
  }
});
