// Behaviours of the old TypeScript tests (task body ends, retry and attempt facts, the bounds of send options) on the
// test runtime.
// Needs the addon (PERENNIAL_NATIVE_ADDON_PATH) and the test database (PERENNIAL_TEST_DATABASE_URL).

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import { requireDevAddon } from "../../perennial/src/native/dev-addon.ts";
import {
  Definitions,
  defineError,
  defineTask,
  implement,
  Once,
  Retention,
  Retry,
  type StopRequested,
} from "../../perennial/src/index.ts";
import { err, ok } from "../../perennial/src/engine/results.ts";
import { h } from "../../perennial/src/engine/schema.ts";
import { TestRuntime } from "../../perennial/src/engine/test_runtime.ts";
import { Duration } from "../../perennial/src/engine/units.ts";
import { withTempDatabase } from "../support/pg.ts";
import { Instant } from "../../perennial/src/engine/value_kinds.ts";

requireDevAddon();

const Again = defineError("OLD_AGAIN", h.object({ n: h.int() }));

const TASK_OPTIONS = {
  input: h.int(),
  output: h.int(),
  errors: [Again],
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(10),
  retention: Retention.days(1),
} as const;

const Echo = defineTask({ name: "old_echo", ...TASK_OPTIONS });
const Throws = defineTask({ name: "old_throws", ...TASK_OPTIONS });
const ThrowsText = defineTask({ name: "old_throws_text", ...TASK_OPTIONS });
const ThrowsNumber = defineTask({ name: "old_throws_number", ...TASK_OPTIONS });
const ThrowsNull = defineTask({ name: "old_throws_null", ...TASK_OPTIONS });
const NotAResult = defineTask({ name: "old_not_a_result", ...TASK_OPTIONS });
const WrongOutput = defineTask({ name: "old_wrong_output", ...TASK_OPTIONS });
const ReturnsAStop = defineTask({ name: "old_returns_a_stop", ...TASK_OPTIONS });
const DeclaredFailure = defineTask({ name: "old_declared_failure", ...TASK_OPTIONS });
const UndeclaredFailure = defineTask({ name: "old_undeclared_failure", ...TASK_OPTIONS });
const ObjectOutput = defineTask({ name: "old_object_output", ...TASK_OPTIONS, output: h.object({ number: h.int() }) });

const Attempts = defineTask({
  name: "old_attempts",
  ...TASK_OPTIONS,
  retry: Retry.fixed({ maxAttempts: 3, delay: Duration.seconds(2), on: [Again] }),
});

const NeverEnough = defineTask({
  name: "old_never_enough",
  ...TASK_OPTIONS,
  retry: Retry.fixed({ maxAttempts: 3, delay: Duration.seconds(2), on: [Again] }),
});

function nestedSchema(levels: number) {
  let schema: ReturnType<typeof h.int> | ReturnType<typeof h.array> = h.int();

  for (let level = 0; level < levels; level += 1) {
    schema = h.array(schema as never) as never;
  }

  return schema as never;
}

function nestedValue(levels: number): unknown {
  let value: unknown = 1;

  for (let level = 0; level < levels; level += 1) {
    value = [value];
  }

  return value;
}

const VALUE_TASK = { output: h.int(), execution: "SHARED_ASYNC", timeout: Duration.seconds(10), retention: Retention.days(1) } as const;
const Deep199 = defineTask({ name: "old_deep_199", input: nestedSchema(199), ...VALUE_TASK });
const Deep201 = defineTask({ name: "old_deep_201", input: nestedSchema(201), ...VALUE_TASK });
const TextInput = defineTask({ name: "old_text_input", input: h.string(), ...VALUE_TASK });
const InstantInput = defineTask({ name: "old_instant_input", input: h.instant(), ...VALUE_TASK });

const SEEN_ATTEMPTS: string[] = [];

/** A stop request that a program made itself: no stop request reached its run. */
function stopOfNoRequest(): StopRequested {
  return { kind: "STOP_REQUESTED", cause: "TASK_RUN_CANCEL", requestedAt: Instant.fromEpochMicroseconds(0n) };
}

const BODIES = [
  implement(Echo, async (_attempt, input) => ok(input + 1)),
  implement(Throws, async () => {
    throw new Error("boom");
  }),
  implement(ThrowsText, async () => {
    // eslint-disable-next-line @typescript-eslint/only-throw-error -- the test throws a value that is not an Error
    throw "just text"; // oxlint-disable-line no-throw-literal -- the test throws a value that is not an Error
  }),
  implement(ThrowsNumber, async () => {
    // eslint-disable-next-line @typescript-eslint/only-throw-error -- the test throws a value that is not an Error
    throw 42; // oxlint-disable-line no-throw-literal -- the test throws a value that is not an Error
  }),
  implement(ThrowsNull, async () => {
    // eslint-disable-next-line @typescript-eslint/only-throw-error -- the test throws a value that is not an Error
    throw null; // oxlint-disable-line no-throw-literal -- the test throws a value that is not an Error
  }),
  implement(NotAResult, async () => 5 as never),
  implement(WrongOutput, async () => ok("not a number") as never),
  implement(ReturnsAStop, async () => stopOfNoRequest()),
  implement(DeclaredFailure, async (_attempt, input) => err(Again({ n: input }))),
  implement(UndeclaredFailure, async () => err({ kind: "NOT_DECLARED" }) as never),
  implement(ObjectOutput, async (_attempt, input) => ok({ number: input })),
  implement(Attempts, async (attempt) => {
    SEEN_ATTEMPTS.push(`${attempt.number}|${attempt.fencingToken}|${String(attempt.runId)}`);

    return attempt.number < 3 ? err(Again({ n: attempt.number })) : ok(9);
  }),
  implement(NeverEnough, async (attempt) => err(Again({ n: attempt.number }))),
  implement(Deep199, async () => ok(1)),
  implement(Deep201, async () => ok(1)),
  implement(TextInput, async () => ok(1)),
  implement(InstantInput, async () => ok(1)),
];

async function withRuntime<T>(label: string, fn: (runtime: TestRuntime) => Promise<T>): Promise<T> {
  return withTempDatabase(label, async (url) => {
    const created = await TestRuntime.create(Definitions({ tasks: BODIES }), { url });

    assert.equal(created.kind, "OK");

    if (created.kind !== "OK") {
      throw new Error("the test runtime was not created");
    }

    try {
      return await fn(created.value);
    } finally {
      await created.value.close();
    }
  });
}

/** Sends `input`, runs until idle (moving the clock between rounds), and gives what `wait` answers. */
async function endOf(runtime: TestRuntime, task: Parameters<TestRuntime["app"]["send"]>[0], input: number, rounds = 1): Promise<Record<string, unknown>> {
  const sent = (await runtime.app.send(task, input as never)) as unknown as { readonly kind: string; readonly run: never };

  assert.equal(sent.kind, "SENT");

  for (let round = 0; round < rounds; round += 1) {
    assert.equal((await runtime.runUntilIdle({ maxItems: 200 })).kind, "OK");
    assert.equal((await runtime.clock.advance(Duration.seconds(3))).kind, "OK");
  }

  assert.equal((await runtime.runUntilIdle({ maxItems: 200 })).kind, "OK");

  return (await runtime.app.wait(sent.run, { maxWait: Duration.seconds(5) })) as unknown as Record<string, unknown>;
}

function reasonOf(end: Record<string, unknown>): { readonly code: string; readonly detail: string } {
  assert.equal(end["kind"], "NOT_COMPLETED");
  const reason = end["reason"] as { readonly kind: string; readonly code: string; readonly detail: string };

  assert.equal(reason.kind, "BUILT_IN_FAILURE");

  return { code: reason.code, detail: reason.detail };
}

describe("the end of a task body", () => {
  test("a body that throws an Error ends UNHANDLED_EXCEPTION with `Name: message` in the detail (the Python form)", async () => {
    await withRuntime("oldbody1", async (runtime) => {
      assert.deepEqual(reasonOf(await endOf(runtime, Throws, 1)), { code: "UNHANDLED_EXCEPTION", detail: "Error: boom" });
    });
  });

  test("a body that throws a value that is not an Error ends UNHANDLED_EXCEPTION with the text of the value", async () => {
    await withRuntime("oldbody2", async (runtime) => {
      const text = reasonOf(await endOf(runtime, ThrowsText, 1));
      const number = reasonOf(await endOf(runtime, ThrowsNumber, 1));
      const nothing = reasonOf(await endOf(runtime, ThrowsNull, 1));

      assert.deepEqual(text, { code: "UNHANDLED_EXCEPTION", detail: "just text" });
      assert.equal(number.code, "UNHANDLED_EXCEPTION");
      assert.match(number.detail, /42/);
      assert.equal(nothing.code, "UNHANDLED_EXCEPTION");
    });
  });

  test("a declared error keeps its code and its data", async () => {
    await withRuntime("oldbody3", async (runtime) => {
      const end = await endOf(runtime, DeclaredFailure, 7);

      assert.equal(end["kind"], "OLD_AGAIN");
      assert.equal(end["n"], 7);
    });
  });

  test("a body that returns a value that is not a result ends RETURN_NOT_A_TASK_RESULT (it ends UNHANDLED_EXCEPTION)", async () => {
    await withRuntime("oldbody4", async (runtime) => {
      assert.equal(reasonOf(await endOf(runtime, NotAResult, 1)).code, "RETURN_NOT_A_TASK_RESULT");
    });
  });

  test("an ok value of the wrong type ends RETURN_TYPE_MISMATCH (it ends UNHANDLED_EXCEPTION)", async () => {
    await withRuntime("oldbody5", async (runtime) => {
      assert.equal(reasonOf(await endOf(runtime, WrongOutput, 1)).code, "RETURN_TYPE_MISMATCH");
    });
  });

  test("a registered body and a stand-in that return a stop with no stop request fail with the same words", async () => {
    await withRuntime("oldbody7", async (runtime) => {
      const registered = reasonOf(await endOf(runtime, ReturnsAStop, 1));

      runtime.withBody(ReturnsAStop, async () => stopOfNoRequest());

      const standIn = reasonOf(await endOf(runtime, ReturnsAStop, 1));

      const failed = {
        code: "UNHANDLED_EXCEPTION",
        detail: "the body of task 'old_returns_a_stop' returned StopRequested, and no stop request reached its run",
      };

      assert.deepEqual([registered, standIn], [failed, failed]);
    });
  });

  // Before, the stand-in ended UNHANDLED_EXCEPTION: the bridge did not read the raised encode of a stand-in.
  test("a stand-in whose returned value throws in its encode ends RESULT_ENCODE_RAISED, as a registered body does", async () => {
    await withRuntime("oldbody8", async (runtime) => {
      runtime.withBody(ObjectOutput, async () =>
        ok({
          get number(): number {
            throw new Error("a getter of the app");
          },
        }),
      );

      const end = reasonOf(await endOf(runtime, ObjectOutput, 1));

      assert.equal(end.code, "RESULT_ENCODE_RAISED");
      assert.match(end.detail, /the encode of the returned value threw Error: a getter of the app/u);
    });
  });

  test("an error that the task does not declare ends RETURN_TYPE_MISMATCH (the step of the test runtime fails with a core defect)", async () => {
    await withRuntime("oldbody6", async (runtime) => {
      assert.equal(reasonOf(await endOf(runtime, UndeclaredFailure, 1)).code, "RETURN_TYPE_MISMATCH");
    });
  });
});

describe("the attempts of a retried task", () => {
  test("attempt n has the number n and the fencing token n, and the run is the same in every attempt", async () => {
    SEEN_ATTEMPTS.length = 0;
    await withRuntime("oldattempt1", async (runtime) => {
      const end = await endOf(runtime, Attempts, 1, 3);

      assert.equal(end["kind"], "COMPLETED");
      assert.equal(end["value"], 9);
    });

    const parts = SEEN_ATTEMPTS.map((line) => line.split("|"));

    assert.deepEqual(parts.map((part) => part[0]), ["1", "2", "3"]);
    assert.deepEqual(parts.map((part) => part[1]), ["1", "2", "3"]);
    assert.equal(new Set(parts.map((part) => part[2])).size, 1);
  });

  test("a task whose retries are used up ends with the declared error of its last attempt", async () => {
    await withRuntime("oldattempt2", async (runtime) => {
      const end = await endOf(runtime, NeverEnough, 1, 4);

      assert.equal(end["kind"], "OLD_AGAIN");
      assert.equal(end["n"], 3);
    });
  });
});

describe("the bounds of a retry policy", () => {
  const POLICIES = [
    ["fixed", (attempts: number) => Retry.fixed({ maxAttempts: attempts, delay: Duration.seconds(1), on: [Again] })],
    [
      "exponential",
      (attempts: number) =>
        Retry.exponential({ maxAttempts: attempts, base: Duration.seconds(1), maxDelay: Duration.seconds(10), jitterPct: 0, on: [Again] }),
    ],
  ] as const;

  for (const [kind, policy] of POLICIES) {
    for (const attempts of [2, 32_767]) {
      test(`${kind}: ${attempts} attempts are accepted`, async () => {
        await withTempDatabase(`oldretry${kind}${attempts}`, async (url) => {
          const task = defineTask({ name: `old_bound_ok_${kind}_${attempts}`, ...TASK_OPTIONS, retry: policy(attempts) });
          const created = await TestRuntime.create(Definitions({ tasks: [implement(task, async () => ok(1))] }), { url });

          assert.equal(created.kind, "OK");

          if (created.kind === "OK") {
            await created.value.close();
          }
        });
      });
    }

    for (const attempts of [0, 1, 32_768]) {
      test(`${kind}: ${attempts} attempts are refused (the bound is 2 to 32,767)`, async () => {
        await withTempDatabase(`oldretrybad${kind}${attempts}`, async (url) => {
          const task = defineTask({ name: `old_bound_bad_${kind}_${attempts}`, ...TASK_OPTIONS, retry: policy(attempts) });
          const created = await TestRuntime.create(Definitions({ tasks: [implement(task, async () => ok(1))] }), { url });

          const createdKind: string = created.kind;

          if (created.kind === "OK") {
            await created.value.close();
          }

          assert.equal(createdKind, "ERR");
        });
      });
    }
  }
});

type SendOptionsCase = Record<string, unknown>;

async function sendWith(runtime: TestRuntime, options: SendOptionsCase): Promise<{ readonly kind: string; readonly reason?: { readonly kind: string; readonly code: string } }> {
  return (await runtime.app.send(Echo, 1 as never, options as never)) as never;
}

describe("the bounds of the options of a send", () => {
  test("a priority of 1 and of 100 is sent, and 0 and 101 are refused as COUNT_OUT_OF_RANGE", async () => {
    await withRuntime("oldsend1", async (runtime) => {
      const kinds = [] as string[];

      for (const priority of [1, 100]) {
        kinds.push((await sendWith(runtime, { priority })).kind);
      }

      assert.deepEqual(kinds, ["SENT", "SENT"]);

      for (const priority of [0, 101]) {
        const refused = await sendWith(runtime, { priority });

        assert.equal(refused.kind, "NOT_SENT");
        assert.deepEqual([refused.reason?.kind, refused.reason?.code], ["INVALID_CALL", "COUNT_OUT_OF_RANGE"]);
      }
    });
  });

  test("a key of 1 to 255 bytes is sent; an empty key, and a key of 256 bytes in 128 characters, are refused as TEXT_SIZE_OUT_OF_RANGE", async () => {
    await withRuntime("oldsend2", async (runtime) => {
      const sendKey = async (key: string) =>
        (await runtime.app.sendKeyed(Echo, 1 as never, { key: Once(key, { keep: Duration.days(1) }) } as never)) as unknown as { readonly kind: string; readonly reason?: { readonly code: string } };

      assert.equal((await sendKey("a".repeat(255))).kind, "SENT");

      for (const key of ["", "a".repeat(256), "é".repeat(128)]) {
        const refused = await sendKey(key);

        assert.equal(refused.kind, "NOT_SENT");
        assert.equal(refused.reason?.code, "TEXT_SIZE_OUT_OF_RANGE");
      }
    });
  });

  test("a negative keep and a negative delay are refused as DURATION_OUT_OF_RANGE", async () => {
    await withRuntime("oldsend3", async (runtime) => {
      const keep = (await runtime.app.sendKeyed(Echo, 1 as never, { key: Once("k", { keep: Duration.seconds(-1) }) } as never)) as unknown as { readonly reason?: { readonly code: string } };
      const delay = await sendWith(runtime, { delay: Duration.seconds(-1) });

      assert.equal(keep.reason?.code, "DURATION_OUT_OF_RANGE");
      assert.equal(delay.reason?.code, "DURATION_OUT_OF_RANGE");
    });
  });

  test("a delay with a part below one microsecond is refused as DURATION_NOT_WHOLE_MICROSECONDS", async () => {
    await withRuntime("oldsend4", async (runtime) => {
      const refused = await sendWith(runtime, { delay: Duration.microseconds(1.5) });

      assert.equal(refused.kind, "NOT_SENT");
      assert.equal(refused.reason?.code, "DURATION_NOT_WHOLE_MICROSECONDS");
    });
  });

  test("a retention of 0 days and of 18,251 days is refused as COUNT_OUT_OF_RANGE", async () => {
    await withRuntime("oldsend5", async (runtime) => {
      for (const days of [0, 18_251]) {
        const refused = await sendWith(runtime, { retention: Retention.days(days) });

        assert.equal(refused.kind, "NOT_SENT");
        assert.equal(refused.reason?.code, "COUNT_OUT_OF_RANGE");
      }
    });
  });

  test("a retention of 1.5 days is refused as a call (it raises a PerennialDefect that the metadata has no integer)", async () => {
    await withRuntime("oldsend6", async (runtime) => {
      const refused = await sendWith(runtime, { retention: Retention.days(1.5) });

      assert.equal(refused.kind, "NOT_SENT");
    });
  });

  test("a priority of 1.5 is refused as a call (it raises a PerennialDefect that the metadata has no integer)", async () => {
    await withRuntime("oldsend7", async (runtime) => {
      const refused = await sendWith(runtime, { priority: 1.5 });

      assert.equal(refused.kind, "NOT_SENT");
    });
  });

  test("a delay given as a Date in the year 10000 is refused as a call (it throws a RangeError that the epoch microseconds are not a safe integer)", async () => {
    await withRuntime("oldsend9", async (runtime) => {
      const refused = await sendWith(runtime, { delay: new Date("+010000-01-01T00:00:00Z") });

      assert.equal(refused.kind, "NOT_SENT");
    });
  });

  test("a key with a surrogate pair is sent, as its 4 bytes of UTF-8", async () => {
    await withRuntime("oldsend9", async (runtime) => {
      const sent = (await runtime.app.sendKeyed(Echo, 1 as never, { key: Once("\u{1F642}", { keep: Duration.days(1) }) } as never)) as unknown as { readonly kind: string };

      assert.equal(sent.kind, "SENT");
    });
  });

  test("a key with a lone surrogate is refused as a call (it raises a PerennialDefect that the metadata is not JSON)", async () => {
    await withRuntime("oldsend8", async (runtime) => {
      const refused = (await runtime.app.sendKeyed(Echo, 1 as never, { key: Once("\ud800", { keep: Duration.days(1) }) } as never)) as unknown as { readonly kind: string };

      assert.equal(refused.kind, "NOT_SENT");
    });
  });
});

describe("the values of an input", () => {
  const sendValue = async (runtime: TestRuntime, task: Parameters<TestRuntime["app"]["send"]>[0], value: unknown) =>
    (await runtime.app.send(task, value as never)) as unknown as { readonly kind: string; readonly reason?: { readonly code: string; readonly detail: string } };

  test("an input nested 199 levels is sent and one nested 201 levels is refused as INPUT_REFUSED, not as a defect", async () => {
    await withRuntime("oldvalue1", async (runtime) => {
      assert.equal((await sendValue(runtime, Deep199, nestedValue(199))).kind, "SENT");

      const refused = await sendValue(runtime, Deep201, nestedValue(201));

      assert.equal(refused.kind, "NOT_SENT");
      assert.equal(refused.reason?.code, "INPUT_REFUSED");
      assert.match(refused.reason?.detail ?? "", /: expected a value of at most 200 JSON levels$/u);
    });
  });

  test("a text with a lone surrogate is refused as INPUT_REFUSED, with its place", async () => {
    await withRuntime("oldvalue2", async (runtime) => {
      const refused = await sendValue(runtime, TextInput, "a\ud800");

      assert.equal(refused.kind, "NOT_SENT");
      assert.equal(refused.reason?.code, "INPUT_REFUSED");
      assert.match(refused.reason?.detail ?? "", /^\$\S*: expected text that UTF-8 can encode/u);
    });
  });

  test("a text with an emoji and an accent is sent", async () => {
    await withRuntime("oldvalue3", async (runtime) => {
      assert.equal((await sendValue(runtime, TextInput, "\u{1F600}\u00e9")).kind, "SENT");
    });
  });

  test("a date given as a text with no offset is refused (the text is read in the time zone of the machine)", async () => {
    await withRuntime("oldvalue4", async (runtime) => {
      assert.equal((await sendValue(runtime, InstantInput, "2026-12-18T10:00:00")).kind, "NOT_SENT");
    });
  });

  test("a date given as a date with no time is refused (it is read as midnight UTC)", async () => {
    await withRuntime("oldvalue5", async (runtime) => {
      assert.equal((await sendValue(runtime, InstantInput, "2026-12-18")).kind, "NOT_SENT");
    });
  });
});

const KeepForever = defineTask({
  name: "old_keep_forever",
  input: h.int(),
  output: h.int(),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(10),
  retention: Retention.forever(),
});

describe("the options of a send that are not bounds", () => {
  async function withForever<T>(label: string, fn: (runtime: TestRuntime) => Promise<T>): Promise<T> {
    return withTempDatabase(label, async (url) => {
      const created = await TestRuntime.create(
        Definitions({ tasks: [implement(KeepForever, async (_attempt, input) => ok(input))] }),
        { url },
      );

      assert.equal(created.kind, "OK");

      if (created.kind !== "OK") {
        throw new Error("the test runtime was not created");
      }

      try {
        return await fn(created.value);
      } finally {
        await created.value.close();
      }
    });
  }

  test("a delay of 0 and a retention of forever are sent", async () => {
    await withForever("oldopt1", async (runtime) => {
      const sent = await runtime.app.send(KeepForever, 1, { delay: Duration.seconds(0), retention: Retention.forever() });

      assert.equal(sent.kind, "SENT");
    });
  });

  test("the answer of a refused key holds no part of the key", async () => {
    await withForever("oldopt2", async (runtime) => {
      const secret = "secret-key-value-";
      const refused = await runtime.app.sendKeyed(KeepForever, 1 as never, { key: Once(secret.repeat(20), { keep: Duration.days(1) }) } as never);

      assert.equal(refused.kind, "NOT_SENT");
      assert.equal(JSON.stringify(refused).includes("secret-key-value"), false);
    });
  });

  test("a rerun with a key that has a lone surrogate is refused as a call, not raised", async () => {
    await withForever("oldopt3", async (runtime) => {
      const sent = await runtime.app.send(KeepForever, 1);

      assert.equal(sent.kind, "SENT");
      assert.equal((await runtime.runUntilIdle({ maxItems: 20 })).kind, "OK");

      if (sent.kind !== "SENT") {
        return;
      }

      const refused = await runtime.app.rerunKeyed(sent.run, { reason: "again", key: Once("\ud800", { keep: Duration.days(1) }) } as never);

      assert.equal((refused as { readonly kind: string }).kind, "NOT_RERUN");
    });
  });
});
