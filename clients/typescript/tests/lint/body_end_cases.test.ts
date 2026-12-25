// The live suite of how a body ends (`tests/e2e/body_ends_live.test.ts`) has a program for each case of its list, and its
// checks find a fault, and a case that could not show one: here on made-up lines.

import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import path from "node:path";
import { TOML } from "bun";
import { describe, test } from "bun:test";

import { THREAD_TIMEOUT_MS, casesOf, programOf, type BodyEndCase } from "../support/body_end_cases.ts";
import { besideOf, mostAtOnce, rowOf, seatOf, startedBeside, startedWhileItRan } from "../support/body_end_checks.ts";
import { bodiesOf, type BodyLife, type BodyLine } from "../support/body_end_lines.ts";

const LIST = path.resolve(import.meta.dirname, "../../../../core/tests/fixtures/body_ends/cases.toml");

/** One made-up body: it starts at `from`, writes `lines` after its first line (its end at `from` + 10, when they are not
 * given), and finds the processes `processesGone` gone. */
interface MadeUpBody {
  readonly run?: string;
  readonly number?: number;
  readonly processId?: number;
  readonly from: number;
  readonly lines?: readonly (readonly [kind: Exclude<BodyLine["kind"], "STARTS">, at: number])[];
  readonly processesGone?: readonly number[];
}

function bodyOf({ run = "the run", number = 1, processId = 100, from, lines = [["ENDS", from + 10]], processesGone = [] }: MadeUpBody): BodyLife {
  const facts = { caseId: "a case", run, number, processId };
  const [body] = bodiesOf([{ kind: "STARTS", ...facts, at: from, processesGone }, ...lines.map(([kind, at]) => ({ kind, ...facts, at }))]);

  assert.ok(body !== undefined);

  return body;
}

/** What the bodies that started beside other ones share with them, when each process has `seats` seats. */
function sharedOf(seats: number, ...bodies: readonly MadeUpBody[]): readonly string[] {
  return startedBeside(
    bodies.map((body) => bodyOf(body)),
    seats,
  ).map(({ shared }) => shared);
}

describe("a body that starts beside another one", () => {
  const RUNS_TO_500: MadeUpBody = { from: 0, lines: [["ENDS", 500]] };
  const QUIET_FROM_300: MadeUpBody = { from: 0, lines: [["RUNS", 300]] };
  const LEFT_WORK_TO_500: MadeUpBody = { from: 0, lines: [["ENDS", 100], ["WORK_RUNS", 500]] };

  test("is found when the body before it in its run still writes", () => {
    assert.deepEqual(sharedOf(1, RUNS_TO_500, { number: 2, processId: 200, from: 400 }), ["SAME_RUN"]);
  });

  test("is found when the work that the body before it left still writes", () => {
    assert.deepEqual(sharedOf(1, LEFT_WORK_TO_500, { number: 2, processId: 200, from: 400 }), ["SAME_RUN"]);
  });

  test("is found when the body before it is quiet, did not end, and its process lived", () => {
    assert.deepEqual(sharedOf(1, QUIET_FROM_300, { number: 2, processId: 200, from: 400 }), ["SAME_RUN"]);
  });

  test("is found when both started with the same number of a run", () => {
    assert.deepEqual(sharedOf(1, RUNS_TO_500, { processId: 200, from: 400 }), ["SAME_RUN"]);
  });

  test("is found in a process with one seat, also when they belong to two runs", () => {
    assert.deepEqual(sharedOf(1, RUNS_TO_500, { run: "another run", from: 400 }), ["NO_FREE_SEAT"]);
    assert.deepEqual(sharedOf(1, QUIET_FROM_300, { run: "another run", from: 400 }), ["NO_FREE_SEAT"]);
  });

  test("is allowed up to the seats of the process", () => {
    const three = [RUNS_TO_500, { run: "another run", from: 200, lines: [["ENDS", 600]] }, { run: "a third run", from: 400 }] as const;

    assert.deepEqual(sharedOf(3, ...three), []);
    assert.deepEqual(sharedOf(2, ...three), ["NO_FREE_SEAT"]);
    assert.equal(mostAtOnce(three.map((body) => bodyOf(body))), 3);
  });

  test("is found from the side of the body that still ran", () => {
    const first = bodyOf(LEFT_WORK_TO_500);
    const others = [bodyOf({ run: "on its seat", from: 400 }), bodyOf({ number: 2, processId: 200, from: 450 }), bodyOf({ run: "after it", from: 500 }), bodyOf({ run: "elsewhere", processId: 300, from: 400 })];

    assert.equal(startedWhileItRan(first, [first, ...others]).length, 2);
  });

  test("is not found after the last line of the earlier one, nor after the end of its process", () => {
    assert.deepEqual(sharedOf(1, RUNS_TO_500, { number: 2, from: 500 }), []);
    assert.deepEqual(sharedOf(1, QUIET_FROM_300, { number: 2, processId: 200, from: 400, processesGone: [100] }), []);
    // The host stopped the work, so it wrote no last line.
    assert.deepEqual(sharedOf(1, { from: 0, lines: [["ENDS", 100], ["WORK_RUNS", 300]] }, { number: 2, from: 400 }), []);
  });
});

describe("the row of a case", () => {
  const caseOf = (does: BodyEndCase["does"], body: BodyEndCase["body"] = "SHARED_ASYNC_TASK", stop: BodyEndCase["stop"] = "NOTHING"): BodyEndCase => ({ id: "a case", body, stop, does, end: "", next: "NOTHING", child: "STAYS", beside: "NOTHING" });
  const seen = (does: BodyEndCase["does"], lines: MadeUpBody["lines"], ...rest: readonly [BodyEndCase["body"]?, BodyEndCase["stop"]?]): string => rowOf(caseOf(does, ...rest), bodyOf({ from: 0, ...(lines === undefined ? {} : { lines }) }));

  test("is done when the lines show it", () => {
    assert.deepEqual(
      [
        seen("RETURNS", [["ENDS", 50]]),
        seen("RAISES", [["ENDS", 50]]),
        seen("ENDS_ITS_PROCESS", [["RUNS", 50]]),
        seen("NEVER_ENDS", [["RUNS", 9_000]]),
        seen("BLOCKS_ITS_LOOP", [["RUNS", 5_000]]),
        seen("STOPS_AT_THE_REQUEST", [["SEES_ITS_STOP", 1_000], ["ENDS", 1_000]]),
        seen("ENDS_AT_THE_CANCEL", [["SEES_ITS_STOP", 1_000], ["ENDS", 1_000]]),
        seen("GOES_ON_FOR_A_TIME", [["SEES_ITS_STOP", 1_000], ["ENDS", 4_000]]),
        seen("GOES_ON_FOR_A_TIME", [["SEES_ITS_STOP", 1_000], ["RUNS", 1_800]]),
        seen("GOES_ON_FOR_A_TIME", [["ENDS", 4_000]], "DATABASE_STEP", "TIMEOUT"),
        seen("GOES_ON_FOR_A_TIME", [["RUNS", THREAD_TIMEOUT_MS - 100]], "SHARED_THREAD_TASK", "TIMEOUT"),
        seen("LEAVES_WORK", [["ENDS", 1], ["WORK_RUNS", 50], ["WORK_ENDS", 3_000]]),
        seen("LEAVES_WORK", [["WORK_RUNS", 50], ["ENDS", 100]], "DURABLE_BODY", "SUSPEND"),
        seen("LEAVES_WORK", [["WORK_RUNS", 50], ["ENDS", 100]], "DURABLE_BODY", "WAIT_FOR_A_STEP"),
        seen("LEAVES_WORK_THAT_ENDS_AT_ITS_CANCEL", [["ENDS", 1], ["WORK_RUNS", 500]]),
        seen("LEAVES_WORK_THAT_NEVER_ENDS", [["ENDS", 1], ["WORK_RUNS", 500]]),
      ].filter((row) => row !== "DONE"),
      [],
    );
  });

  test("is not done when a body does less than its case says", () => {
    assert.deepEqual(
      [
        seen("RETURNS", [["RUNS", 50]]),
        seen("ENDS_ITS_PROCESS", [["ENDS", 50]]),
        seen("GOES_ON_FOR_A_TIME", [["RUNS", 500]], "SHARED_THREAD_TASK", "TIMEOUT"),
        seen("NEVER_ENDS", [["SEES_ITS_STOP", 1_000], ["ENDS", 1_000]]),
        seen("STOPS_AT_THE_REQUEST", [["ENDS", 1_000]]),
        seen("STOPS_AT_THE_REQUEST", [["SEES_ITS_STOP", 1_000], ["ENDS", 4_000]]),
        seen("GOES_ON_FOR_A_TIME", [["ENDS", 4_000]]),
        seen("GOES_ON_FOR_A_TIME", [["SEES_ITS_STOP", 1_000], ["ENDS", 1_050]]),
        seen("GOES_ON_FOR_A_TIME", [["ENDS", 50]], "DATABASE_STEP", "TIMEOUT"),
        seen("LEAVES_WORK", [["ENDS", 50]]),
        seen("LEAVES_WORK", [["ENDS", 1], ["WORK_RUNS", 50], ["WORK_ENDS", 100]]),
        seen("LEAVES_WORK", [["WORK_RUNS", 50], ["WORK_ENDS", 90], ["ENDS", 100]], "DURABLE_BODY", "SUSPEND"),
        // The body ended by itself, so its work has a grace that is longer than the work.
        seen("LEAVES_WORK", [["WORK_RUNS", 50], ["ENDS", 100]], "DURABLE_BODY", "NEW_SEGMENT"),
        seen("LEAVES_WORK_THAT_ENDS_AT_ITS_CANCEL", [["ENDS", 1], ["WORK_RUNS", 50], ["WORK_ENDS", 100]]),
      ].filter((row) => row === "DONE"),
      [],
    );
  });
});

describe("the seat of a case", () => {
  const body = bodyOf({ from: 0, lines: [["ENDS", 1_000]] });
  const goesOnFor3Seconds = bodyOf({ from: 0, lines: [["SEES_ITS_STOP", 1_000], ["ENDS", 4_000]] });

  /** The seat of `body` when one run waits from `sentAt` and starts at `from`. */
  const seat = (child: BodyEndCase["child"], sentAt: number, from: number, processId = 100): string =>
    seatOf(body, child, [body, bodyOf({ run: "a waiting run", from, processId })], [{ sentAt, startedAt: from }]);

  test("is a proof when a run waited for it and took it soon after the body", () => {
    assert.equal(seat("STAYS", 500, 1_020), "TAKEN_AFTER_IT");
    assert.equal(seat("REPLACED", 500, 1_020, 200), "TAKEN_AFTER_IT");
    // The run still waits: another one took the seat.
    assert.equal(seatOf(body, "STAYS", [bodyOf({ run: "a run", from: 1_020 })], [{ sentAt: 500, startedAt: "NOT_STARTED" }]), "TAKEN_AFTER_IT");
  });

  test("is taken late by a run that would have come beside the body: only a body that went on shows it", () => {
    const next = (after: BodyLife, from: number): string => seatOf(after, "STAYS", [after, bodyOf({ run: "a run", from })], [{ sentAt: 0, startedAt: "NOT_STARTED" }]);

    assert.equal(next(goesOnFor3Seconds, 6_900), "TAKEN_AFTER_IT");
    assert.match(next(goesOnFor3Seconds, 7_100), /only 3100 ms after a body that went on for 3000 ms/);
    assert.equal(next(body, 7_100), "TAKEN_AFTER_IT");
  });

  test("is no proof when no run waited, or when none came to the seat", () => {
    assert.match(seat("STAYS", 1_010, 1_020), /no run waited/);
    assert.match(seat("STAYS", 500, 600), /no run waited/);
    assert.match(seat("STAYS", 500, 1_020, 200), /no run came to the seat/);
  });
});

describe("the run beside a body", () => {
  const body = bodyOf({ from: 100, lines: [["ENDS", 1_000]] });

  test("is named when it held the other seat of the process the whole time", () => {
    assert.equal(besideOf(body, bodyOf({ run: "beside it", from: 0, lines: [["ENDS", 1_500]] })), "A_RUN_WITH_TIME");
    assert.equal(besideOf(body, "NO_NEIGHBOUR"), "NOTHING");
  });

  test("is not named when it had another process, started later, ended sooner, or was killed", () => {
    assert.match(besideOf(body, bodyOf({ run: "beside it", processId: 200, from: 0, lines: [["ENDS", 1_500]] })), /another process/);
    assert.match(besideOf(body, bodyOf({ run: "beside it", from: 150, lines: [["ENDS", 1_500]] })), /not run the whole time/);
    assert.match(besideOf(body, bodyOf({ run: "beside it", from: 0, lines: [["ENDS", 900]] })), /not run the whole time/);
    assert.match(besideOf(body, bodyOf({ run: "beside it", from: 0, lines: [["RUNS", 1_500]] })), /not run the whole time/);
  });
});

describe("the list of cases", () => {
  const { present } = casesOf(TOML.parse(readFileSync(LIST, "utf8")));

  test("has no case without a program: it names each case that this client does not have", () => {
    assert.ok(present.length > 0, "the list holds no case of this client");
    assert.deepEqual(present.filter((bodyCase) => programOf(bodyCase) === "NO_PROGRAM").map(({ id }) => id), []);
  });

  test("is refused with the id of the case when a field holds an unknown word", () => {
    const list = `
      [[case]]
      id = "a_case"
      body = "SHARED_ASYNC_TASK"
      stop = "NOTHING"
      does = "FLIES"
      beside = "NOTHING"
      end = "COMPLETED"
      then = "NOTHING"
      child = "STAYS"
    `;

    assert.throws(() => casesOf(TOML.parse(list)), /a_case, does: "FLIES" is none of RETURNS, /);
  });
});
