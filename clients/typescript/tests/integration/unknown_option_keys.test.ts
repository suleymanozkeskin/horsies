// A program with no type check can give an option that a call does not take: the call refuses it and names the key.

import assert from "node:assert/strict";
import { test } from "node:test";

import {
  AllOf,
  check,
  Definitions,
  defineGraph,
  defineTask,
  Duration,
  h,
  implement,
  ok,
  RunDeadline,
  SchedulePattern,
  TestRuntime,
} from "../../perennial/src/index.ts";
import { withTempDatabase } from "../support/pg.ts";

const greet = defineTask({ name: "keys_greet", input: h.string(), output: h.string(), execution: "SHARED_ASYNC", timeout: Duration.seconds(10) });

const greetBody = implement(greet, async (_attempt, input) => ok(input));

/** An options object that the type of the call refuses, as a program with no type check gives it. */
function untyped(options: object): never {
  // SAFETY: the test gives the call a key that its type does not have.
  return options as never;
}

function refusal(outcome: object): { readonly code: unknown; readonly field: unknown } {
  // SAFETY: a failed outcome holds its reason.
  const reason = (outcome as { readonly reason: { readonly code: unknown; readonly field: unknown } }).reason;

  return { code: reason.code, field: reason.field };
}

test("a send, a read, a command and an ops call refuse an unknown key with OPTION_KEY_UNKNOWN", async () => {
  await withTempDatabase("unknown_keys", async (url) => {
    const runtime = await TestRuntime.create(Definitions({ tasks: [greetBody] }), { url });

    assert.equal(runtime.kind, "OK", JSON.stringify(runtime));
    assert.ok(runtime.kind === "OK");

    const app = runtime.value.app;

    try {
      const sent = await app.send(greet, "a", untyped({ among: [greet] }));

      assert.equal(sent.kind, "NOT_SENT", JSON.stringify(sent));
      assert.deepEqual(refusal(sent), { code: "OPTION_KEY_UNKNOWN", field: "among" });

      const plain = await app.send(greet, "a", untyped({ priority: 1, delay: undefined }));

      assert.equal(plain.kind, "SENT", JSON.stringify(plain));
      assert.ok(plain.kind === "SENT");

      const waited = await app.wait(plain.run, untyped({ maxWait: Duration.seconds(1), maxwait: 1 }));

      assert.equal(waited.kind, "NOT_READ", JSON.stringify(waited));
      assert.deepEqual(refusal(waited), { code: "OPTION_KEY_UNKNOWN", field: "maxwait" });

      const cancelled = await app.cancel(plain.run, untyped({ reason: "r", scope: "ONLY_IF_NOT_RUNNING", force: true }));

      assert.equal(cancelled.kind, "NOT_APPLIED", JSON.stringify(cancelled));
      assert.deepEqual(refusal(cancelled), { code: "OPTION_KEY_UNKNOWN", field: "force" });

      const paused = await app.queues.pause("default", untyped({ reason: "r", until: 1 }));

      assert.equal(paused.kind, "NOT_APPLIED", JSON.stringify(paused));
      assert.deepEqual(refusal(paused), { code: "OPTION_KEY_UNKNOWN", field: "until" });

      const batch = await app.sendBatch(greet, [{ input: "a" }, untyped({ input: "b", prio: 1 })]);

      assert.equal(batch.kind, "NOT_SENT", JSON.stringify(batch));
      assert.match(JSON.stringify(batch), /prio/);
    } finally {
      await runtime.value.close();
    }
  });
});

test("the calls of the test runtime refuse an unknown key", async () => {
  await withTempDatabase("unknown_keys_runtime", async (url) => {
    const definitions = Definitions({ tasks: [greetBody] });
    const refused = await TestRuntime.create(definitions, untyped({ url, wakeupCrashLimit: 1 }));

    assert.equal(refused.kind, "ERR", JSON.stringify(refused));
    assert.match(JSON.stringify(refused), /CONFIG_KEY_UNKNOWN.*wakeupCrashLimit/);

    const runtime = await TestRuntime.create(definitions, { url });

    assert.ok(runtime.kind === "OK");

    try {
      await assert.rejects(runtime.value.runUntilIdle(untyped({ maxItems: 1, max: 2 })), /max/);
    } finally {
      await runtime.value.close();
    }
  });
});

const fan = defineGraph({ name: "keys_fan", version: 1, input: h.string(), output: h.string(), execution: "SHARED_ASYNC", deadline: RunDeadline.after(Duration.minutes(5)) });

test("a builder call with an unknown key fails the check and names the node and the key", () => {
  const body = implement(fan, {
    checkInputs: ["a"],
    build: (g, input) => {
      const first = g.task("first", greet, input, untyped({ retries: 3 }));

      return g.end({ output: first, completesWhen: AllOf([first]) });
    },
  });

  const checked = check(Definitions({ tasks: [greetBody], workflows: [body] }));

  assert.equal(checked.kind, "ERR", JSON.stringify(checked));
  assert.match(JSON.stringify(checked), /first/);
  assert.match(JSON.stringify(checked), /retries/);
});


test("a schedule create with an unknown key answers InvalidCall and names it", async () => {
  await withTempDatabase("unknown_schedule_key", async (url) => {
    const runtime = await TestRuntime.create(Definitions({ tasks: [greetBody] }), { url });

    assert.equal(runtime.kind, "OK", JSON.stringify(runtime));
    assert.ok(runtime.kind === "OK");

    try {
      const declaration = {
        name: "typo_schedule",
        target: greet,
        input: "a",
        pattern: SchedulePattern.daily({ hour: 1, minute: 0 }),
        timezone: "UTC",
        catchUp: 0,
        reason: "typo",
        timeZone: "UTC",
      };

      const created = await runtime.value.app.schedules.create(untyped(declaration));

      assert.equal(created.kind, "SCHEDULE_NOT_CREATED", JSON.stringify(created));
      assert.deepEqual(refusal(created), { code: "OPTION_KEY_UNKNOWN", field: "timeZone" });

      const changed = await runtime.value.app.schedules.change(untyped(declaration));

      assert.equal(changed.kind, "NOT_APPLIED", JSON.stringify(changed));
      assert.deepEqual(refusal(changed), { code: "OPTION_KEY_UNKNOWN", field: "timeZone" });
    } finally {
      await runtime.value.close();
    }
  });
});
