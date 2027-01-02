// The checks of a code schedule (`Schedule`, `SchedulePattern`) through `check`, `Perennial.create`, `TestRuntime.create`
// and `SchedulePattern.fireTimes`. A refusal that the stub promises and the client does not give would be a `test.failing`;
// none is left. Needs the addon (PERENNIAL_NATIVE_ADDON_PATH) and the test database.

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import { requireDevAddon } from "../../perennial/src/native/dev-addon.ts";
import {
  check,
  Definitions,
  defineTask,
  Perennial,
  implement,
  Retention,
  Schedule,
  ScheduleSet,
  SchedulePattern,
  TestRuntime,
} from "../../perennial/src/index.ts";
import { ok } from "../../perennial/src/engine/results.ts";
import { h } from "../../perennial/src/engine/schema.ts";
import { Duration } from "../../perennial/src/engine/units.ts";
import { withTempDatabase } from "../support/pg.ts";

requireDevAddon();

const Work = defineTask({
  name: "old_sched_work",
  input: h.object({ region: h.string() }),
  output: h.int(),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(10),
  retention: Retention.days(1),
});

const Unlisted = defineTask({
  name: "old_sched_unlisted",
  input: h.int(),
  output: h.int(),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(10),
  retention: Retention.days(1),
});

const WORK_BODY = implement(Work, async () => ok(1));
const URL = "postgresql://postgres@127.0.0.1:55433/perennial_sched_never_opened";
const HOURLY = SchedulePattern.hourly({ minute: 0 });

type Declaration = Parameters<typeof Schedule>[0];

function scheduleOf(overrides: Record<string, unknown> = {}): ReturnType<typeof Schedule> {
  return Schedule({
    name: "nightly",
    target: Work,
    input: { region: "eu" },
    pattern: HOURLY,
    timezone: "UTC",
    catchUp: 1,
    ...overrides,
  } as Declaration);
}

function definitionsOf(...schedules: ReturnType<typeof Schedule>[]): ReturnType<typeof Definitions> {
  return Definitions({ tasks: [WORK_BODY], schedules: ScheduleSet({ name: "test", schedules }) });
}

function problemCodes(definitions: ReturnType<typeof Definitions>): string[] {
  const checked = check(definitions);

  return checked.kind === "OK" ? [] : checked.error.problems.map((problem) => `${problem.code} ${problem.subject.text}`);
}

describe("a schedule declaration that the checks refuse", () => {
  test("a catch-up count on its bounds passes and a count of 0 is refused", () => {
    assert.deepEqual(problemCodes(definitionsOf(scheduleOf({ catchUp: 1 }))), []);
    assert.deepEqual(problemCodes(definitionsOf(scheduleOf({ catchUp: 2_147_483_647 }))), []);
    assert.deepEqual(problemCodes(definitionsOf(scheduleOf({ catchUp: 0 }))), ["VALUE_OUT_OF_BOUND schedule nightly"]);
  });

  test("a priority on its bounds passes and a priority of 0 or 101 is refused", () => {
    assert.deepEqual(problemCodes(definitionsOf(scheduleOf({ priority: 1 }))), []);
    assert.deepEqual(problemCodes(definitionsOf(scheduleOf({ priority: 100 }))), []);
    assert.deepEqual(problemCodes(definitionsOf(scheduleOf({ priority: 0 }))), ["VALUE_OUT_OF_BOUND schedule nightly"]);
    assert.deepEqual(problemCodes(definitionsOf(scheduleOf({ priority: 101 }))), ["VALUE_OUT_OF_BOUND schedule nightly"]);
  });

  test("a deadline that is not above zero is refused", () => {
    assert.deepEqual(problemCodes(definitionsOf(scheduleOf({ startWithin: Duration.seconds(1) }))), []);
    assert.deepEqual(problemCodes(definitionsOf(scheduleOf({ startWithin: Duration.seconds(0) }))), [
      "DURATION_NOT_ABOVE_ZERO schedule nightly",
    ]);
  });

  test("a name of 1 to 255 bytes passes and an empty name is refused", () => {
    assert.deepEqual(problemCodes(definitionsOf(scheduleOf({ name: "n" }))), []);
    assert.deepEqual(problemCodes(definitionsOf(scheduleOf({ name: "n".repeat(255) }))), []);
    assert.deepEqual(problemCodes(definitionsOf(scheduleOf({ name: "" }))), ["NAME_INVALID schedule "]);
    assert.deepEqual(problemCodes(definitionsOf(scheduleOf({ name: "n".repeat(256) }))), [
      `NAME_INVALID schedule ${"n".repeat(256)}`,
    ]);
  });

  test("a target that is not in the tasks list is refused at the schedule", () => {
    const ghost = Schedule({
      name: "ghost",
      target: Unlisted,
      input: 1,
      pattern: HOURLY,
      timezone: "UTC",
      catchUp: 1,
    });

    assert.deepEqual(problemCodes(definitionsOf(ghost)), ["DEFINITION_REFERENCED_NOT_LISTED schedule ghost"]);
  });

  test("a repeated name is refused once for each repeat, and a first failing schedule does not hide the next", () => {
    assert.deepEqual(problemCodes(definitionsOf(scheduleOf(), scheduleOf())), ["SCHEDULE_NAME_REPEATED schedules"]);

    const both = problemCodes(definitionsOf(scheduleOf({ name: "a", catchUp: 0 }), scheduleOf({ name: "b", priority: 0 })));

    assert.deepEqual(both, ["VALUE_OUT_OF_BOUND schedule a", "VALUE_OUT_OF_BOUND schedule b"]);
  });

  test("an input whose stored form (a header byte, then the text with its quotes) has the limit of 8 MiB passes, and one byte more is refused", () => {
    const Text = defineTask({
      name: "old_sched_text",
      input: h.string(),
      output: h.int(),
      execution: "SHARED_ASYNC",
      timeout: Duration.seconds(10),
      retention: Retention.days(1),
    });

    const withInput = (input: string): ReturnType<typeof Definitions> =>
      Definitions({
        tasks: [implement(Text, async () => ok(1))],
        schedules: ScheduleSet({ name: "test", schedules: [Schedule({ name: "big", target: Text, input, pattern: HOURLY, timezone: "UTC", catchUp: 1 })] }),
      });

    const limitBytes = 8_388_608;

    assert.deepEqual(problemCodes(withInput("x".repeat(limitBytes - 3))), []);
    assert.deepEqual(problemCodes(withInput("x".repeat(limitBytes - 2))), ["SCHEDULE_INPUT_TOO_LARGE schedule big"]);
  });

  test("a schedule keeps its name and is frozen", () => {
    const schedule = scheduleOf({ name: "kept" });

    assert.equal(schedule.name, "kept");
    assert.ok(Object.isFrozen(schedule));
  });

  test("the same declarations make the same refusal in Perennial.create", () => {
    const created = Perennial.create(definitionsOf(scheduleOf({ catchUp: 0 })), { database: { url: URL } });

    assert.equal(created.kind, "ERR");
    assert.ok(created.kind === "ERR" && created.error.kind === "INVALID_CONFIG");
    assert.ok(created.kind === "ERR" && created.error.problems.some((problem) => problem.code === "VALUE_OUT_OF_BOUND"));
  });
});

/** A declaration that the stub refuses as a configuration problem: the call must answer `ERR`, not raise. */
function refusedWithoutRaising(definitions: ReturnType<typeof Definitions>): void {
  const created = Perennial.create(definitions, { database: { url: URL } });

  assert.equal(created.kind, "ERR");
}

describe("a schedule declaration that the checks do not refuse as the stub says (possible bugs)", () => {
  test("a catch-up count that is not a whole number is refused, not raised", () => {
    refusedWithoutRaising(definitionsOf(scheduleOf({ catchUp: 2.5 })));
  });

  test("a catch-up count above 2,147,483,647 is refused, not raised", () => {
    refusedWithoutRaising(definitionsOf(scheduleOf({ catchUp: 2_147_483_648 })));
  });

  for (const [label, pattern] of [
    ["an hourly minute of 60", SchedulePattern.hourly({ minute: 60 })],
    ["an hourly minute that is not whole", SchedulePattern.hourly({ minute: 1.5 })],
    ["an interval under 1 second", SchedulePattern.interval(Duration.milliseconds(500))],
    ["a cron text of four fields", SchedulePattern.cron("0 0 * *")],
  ] as const) {
    test(`${label} is refused, not raised`, () => {
      refusedWithoutRaising(definitionsOf(scheduleOf({ pattern })));
    });
  }

  test("an input that does not fit the task's input is refused, not raised", () => {
    refusedWithoutRaising(definitionsOf(scheduleOf({ input: { region: 3 } })));
  });

  for (const timezone of ["Nope/Zone", "+05:00", "europe/berlin", "utc"]) {
    test(`the time zone "${timezone}" is refused`, () => {
      refusedWithoutRaising(definitionsOf(scheduleOf({ timezone })));
    });
  }

  test("a runtime for a schedule with an unknown time zone is refused, not raised", async () => {
    await withTempDatabase("sched_tz", async (url) => {
      const created = await TestRuntime.create(definitionsOf(scheduleOf({ timezone: "Nope/Zone" })), { url });

      assert.equal(created.kind, "ERR");
    });
  });
});

const START = new Date("2026-06-01T00:00:00.000Z");
const END = new Date("2026-06-02T00:00:00.000Z");

function fire(pattern: SchedulePattern, overrides: { timezone?: string; limit?: number } = {}): ReturnType<SchedulePattern["fireTimes"]> {
  return pattern.fireTimes({ timezone: overrides.timezone ?? "UTC", start: START, end: END, limit: overrides.limit ?? 3 });
}

function refusalCode(pattern: SchedulePattern, overrides: { timezone?: string; limit?: number } = {}): string {
  const result = fire(pattern, overrides);

  return result.kind === "OK" ? "OK" : result.error.code;
}

describe("the fire times of a pattern", () => {
  test("a pattern that the core refuses is an INVALID_CALL, for each field and each bound", () => {
    const refused: ReadonlyArray<readonly [string, SchedulePattern]> = [
      ["hourly minute 60", SchedulePattern.hourly({ minute: 60 })],
      ["hourly minute -1", SchedulePattern.hourly({ minute: -1 })],
      ["hourly minute 1.5", SchedulePattern.hourly({ minute: 1.5 })],
      ["hourly second 60", SchedulePattern.hourly({ minute: 0, second: 60 })],
      ["daily hour 24", SchedulePattern.daily({ hour: 24, minute: 0 })],
      ["daily hour 2^53", SchedulePattern.daily({ hour: 2 ** 53, minute: 0 })],
      ["daily hour NaN", SchedulePattern.daily({ hour: Number.NaN, minute: 0 })],
      ["daily minute 60", SchedulePattern.daily({ hour: 0, minute: 60 })],
      ["monthly day 0", SchedulePattern.monthly({ day: 0, hour: 1, minute: 0 })],
      ["monthly day 32", SchedulePattern.monthly({ day: 32, hour: 1, minute: 0 })],
      ["weekly no day", SchedulePattern.weekly({ days: [], hour: 1, minute: 0 })],
      ["weekly repeated day", SchedulePattern.weekly({ days: ["MONDAY", "MONDAY"], hour: 1, minute: 0 })],
      ["interval of 500 ms", SchedulePattern.interval(Duration.milliseconds(500))],
      ["interval of -5 minutes", SchedulePattern.interval(Duration.minutes(-5))],
      ["cron of one field", SchedulePattern.cron("bad")],
      ["cron of 256 bytes", SchedulePattern.cron(`0 0 * * *${" ".repeat(247)}`)],
    ];

    for (const [label, pattern] of refused) {
      assert.equal(refusalCode(pattern), "TEXT_FORM_MALFORMED", label);
    }
  });

  test("a pattern on its bounds gives fire times", () => {
    const accepted: ReadonlyArray<readonly [string, SchedulePattern]> = [
      ["hourly minute 59 second 59", SchedulePattern.hourly({ minute: 59, second: 59 })],
      ["daily 23:59", SchedulePattern.daily({ hour: 23, minute: 59 })],
      ["monthly day 1", SchedulePattern.monthly({ day: 1, hour: 0, minute: 0 })],
      ["monthly day 31", SchedulePattern.monthly({ day: 31, hour: 0, minute: 0 })],
      ["weekly all days", SchedulePattern.weekly({ days: ["MONDAY", "TUESDAY", "WEDNESDAY", "THURSDAY", "FRIDAY", "SATURDAY", "SUNDAY"], hour: 0, minute: 0 })],
      ["interval of 1 second", SchedulePattern.interval(Duration.seconds(1))],
      ["cron of 255 bytes", SchedulePattern.cron(`0 0 * * *${" ".repeat(246)}`)],
    ];

    for (const [label, pattern] of accepted) {
      assert.equal(refusalCode(pattern), "OK", label);
    }
  });

  test("an interval counts its whole length: 90 minutes fire every 1 hour 30 minutes", () => {
    const result = fire(SchedulePattern.interval(Duration.minutes(90)));

    assert.ok(result.kind === "OK");
    assert.deepEqual(
      result.value.map((date) => date.toDate().toISOString()),
      ["2026-06-01T00:00:00.000Z", "2026-06-01T01:30:00.000Z", "2026-06-01T03:00:00.000Z"],
    );
  });

  test("an interval with a part of a second is refused, or is kept whole: 1.5 s is not rounded down to 1 s", () => {
    const result = fire(SchedulePattern.interval(Duration.milliseconds(1500)));

    if (result.kind === "OK") {
      const [first, second] = result.value;

      assert.equal((second?.toDate().getTime() ?? 0) - (first?.toDate().getTime() ?? 0), 1500);
    }
  });

  test("the zone data of the core decides: names, links and the four North American rule zones pass", () => {
    for (const timezone of ["UTC", "Europe/Berlin", "Asia/Calcutta", "EST5EDT", "CST6CDT", "MST7MDT", "PST8PDT"]) {
      assert.equal(refusalCode(HOURLY, { timezone }), "OK", timezone);
    }
  });

  test("an offset, a name in another case and an empty name are refused as a time zone", () => {
    for (const timezone of ["+05:00", "-03:00", "2020-01-01T00:00+01:00", "europe/berlin", "utc", "Nope/Zone", ""]) {
      assert.equal(refusalCode(HOURLY, { timezone }), "TIME_ZONE_MISSING", timezone);
    }
  });

  test("a limit of 1 and of 10,000 passes; 0 and 10,001 are refused", () => {
    assert.equal(refusalCode(HOURLY, { limit: 1 }), "OK");
    assert.equal(refusalCode(HOURLY, { limit: 10_000 }), "OK");
    assert.equal(refusalCode(HOURLY, { limit: 0 }), "COUNT_OUT_OF_RANGE");
    assert.equal(refusalCode(HOURLY, { limit: 10_001 }), "COUNT_OUT_OF_RANGE");
  });

  test("a limit that is not a whole number is refused", () => {
    assert.equal(refusalCode(HOURLY, { limit: 1.5 }), "COUNT_OUT_OF_RANGE");
  });
});
