// A schedule input that does not fit its target is refused at `create` and `check` with
// `SCHEDULE_INPUT_DOES_NOT_FIT`, and is never compiled into a made-up input.

import assert from "node:assert/strict";
import { describe, it } from "node:test";

import {
  check,
  Definitions,
  Duration,
  h,
  Perennial,
  implement,
  ok,
  Queue,
  Retention,
  Retry,
  type KeyedRunLimit,
  RunLimit,
  Schedule,
  ScheduleSet,
  SchedulePattern,
  defineTask,
} from "../../perennial/src/index.ts";

const queue = Queue("default", { priority: 1 });

const taskDef = defineTask({
  name: "schedule_input_task",
  input: h.object({ id: h.string() }),
  output: h.object({ done: h.bool() }),
  execution: "SHARED_ASYNC",
  cancelGrace: Duration.seconds(5),
  queue,
  timeout: Duration.seconds(30),
  retry: Retry.none(),
  retention: Retention.days(7),
});

const taskImpl = implement(taskDef, async () => ok({ done: true }));

function definitionsWithInput(input: unknown) {
  return Definitions({
    tasks: [taskImpl],
    schedules: ScheduleSet({ name: "test", schedules: [
      Schedule({
        name: "nightly",
        target: taskDef,
        // SAFETY: the test gives an input of the wrong type on purpose.
        input: input as { readonly id: string },
        pattern: SchedulePattern.daily({ hour: 2, minute: 0 }),
        timezone: "UTC",
        catchUp: 1,
      }),
    ] }),
  });
}

describe("a schedule input that does not fit its target", () => {
  it("is refused by check with SCHEDULE_INPUT_DOES_NOT_FIT", () => {
    const res = check(definitionsWithInput({ id: 5 }));

    assert.equal(res.kind, "ERR");
    assert.deepEqual(
      res.error.problems.map((p) => p.code),
      ["SCHEDULE_INPUT_DOES_NOT_FIT"],
    );
  });

  it("is refused by create with SCHEDULE_INPUT_DOES_NOT_FIT", () => {
    const res = Perennial.create(definitionsWithInput({ id: 5 }), {
      database: { url: "postgresql://postgres@127.0.0.1:1/never_connected" },
      refuseSendsAndStarts: false,
    });

    assert.equal(res.kind, "ERR");
    assert.deepEqual(
      res.error.problems.map((p) => p.code),
      ["SCHEDULE_INPUT_DOES_NOT_FIT"],
    );
  });

  it("passes check when the input fits", () => {
    assert.equal(check(definitionsWithInput({ id: "a" })).kind, "OK");
  });
});

describe("a schedule whose target run limit key cannot be made", () => {
  const keyedLimit = RunLimit("si_ts_limit", { initialMaxOpen: 2, whenFull: "WAIT" });

  it("is refused by check when the input lacks the limit key field", () => {
    const target = defineTask({
      name: "si_ts_missing_key_task",
      input: h.object({ other: h.string() }),
      output: h.bool(),
      execution: "SHARED_ASYNC",
      cancelGrace: Duration.seconds(5),
      queue,
      timeout: Duration.seconds(30),
      retry: Retry.none(),
      retention: Retention.days(7),
      // SAFETY: the type refuses this key field; the test gives it to the check at run time.
      runLimit: keyedLimit.perKey({ field: "tenant" }) as unknown as KeyedRunLimit<unknown>,
    });

    const defs = Definitions({
      tasks: [implement(target, async () => ok(true))],
      schedules: ScheduleSet({ name: "test", schedules: [
        Schedule({
          name: "si_ts_missing_key",
          target,
          input: { other: "acme" },
          pattern: SchedulePattern.daily({ hour: 2, minute: 0 }),
          timezone: "UTC",
          catchUp: 1,
        }),
      ] }),
    });

    const res = check(defs);
    assert.equal(res.kind, "ERR");
    assert.ok(
      res.error.problems.some((p) => p.code === "SCHEDULE_LIMIT_KEY_INVALID"),
      JSON.stringify(res.error.problems),
    );
  });

  it("is refused by check when the input holds a non-canonical key value", () => {
    const target = defineTask({
      name: "si_ts_bad_key_task",
      input: h.object({ tenant: h.float() }),
      output: h.bool(),
      execution: "SHARED_ASYNC",
      cancelGrace: Duration.seconds(5),
      queue,
      timeout: Duration.seconds(30),
      retry: Retry.none(),
      retention: Retention.days(7),
      runLimit: keyedLimit.perKey({ field: "tenant" }),
    });

    const defs = Definitions({
      tasks: [implement(target, async () => ok(true))],
      schedules: ScheduleSet({ name: "test", schedules: [
        Schedule({
          name: "si_ts_bad_key",
          target,
          input: { tenant: 1.5 },
          pattern: SchedulePattern.daily({ hour: 2, minute: 0 }),
          timezone: "UTC",
          catchUp: 1,
        }),
      ] }),
    });

    const res = check(defs);
    assert.equal(res.kind, "ERR");
    assert.ok(
      res.error.problems.some((p) => p.code === "SCHEDULE_LIMIT_KEY_INVALID"),
      JSON.stringify(res.error.problems),
    );
  });
});

describe("the name of a schedule set", () => {
  for (const size of [0, 256]) {
    it(`a name of ${String(size)} bytes is one NAME_INVALID`, () => {
      const checked = check(Definitions({ schedules: ScheduleSet({ name: "s".repeat(size), schedules: [] }) }));

      assert.equal(checked.kind, "ERR", JSON.stringify(checked));
      assert.deepEqual(checked.kind === "ERR" ? checked.error.problems.map((problem) => problem.code) : [], ["NAME_INVALID"]);
    });
  }
});
