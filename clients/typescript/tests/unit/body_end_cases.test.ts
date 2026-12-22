// The live suite of how a body ends (`tests/e2e/body_ends_live.test.ts`) has a program for each case of its list, and its
// rule finds two bodies beside each other: here on made-up lines.

import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import path from "node:path";
import { TOML } from "bun";
import { describe, test } from "bun:test";

import { casesOf, programOf } from "../support/body_end_cases.ts";
import { bodiesBesideEachOther, type BodyLine } from "../support/body_end_lines.ts";

const LIST = path.resolve(import.meta.dirname, "../../../../core/tests/fixtures/body_ends/cases.toml");

/** One made-up body: it starts at `from`, writes its last line at `to`, and finds the processes `processesGone` gone. */
interface MadeUpBody {
  readonly run?: string;
  readonly number?: number;
  readonly processId?: number;
  readonly from: number;
  readonly to: number;
  readonly lastLine?: "RUNS" | "ENDS";
  readonly processesGone?: readonly number[];
}

function linesOf({ run = "the run", number = 1, processId = 100, from, to, lastLine = "ENDS", processesGone = [] }: MadeUpBody): readonly BodyLine[] {
  const facts = { caseId: "a case", run, number, processId };

  return [
    { kind: "STARTS", ...facts, at: from, processesGone },
    { kind: lastLine, ...facts, at: to },
  ];
}

/** What the bodies that stand beside each other share. */
function sharedBy(...bodies: readonly MadeUpBody[]): readonly string[] {
  return bodiesBesideEachOther(bodies.flatMap((body) => linesOf(body))).map(({ shared }) => shared);
}

describe("the rule of the lines", () => {
  test("finds a body that starts while the body before it in its run still writes", () => {
    assert.deepEqual(sharedBy({ from: 0, to: 500 }, { number: 2, processId: 200, from: 400, to: 410 }), ["SAME_RUN"]);
  });

  test("finds nothing when the later body of a run starts after the last line of the earlier one", () => {
    assert.deepEqual(sharedBy({ from: 0, to: 500 }, { number: 2, from: 500, to: 510 }), []);
  });

  test("takes a body for over when its process was gone at the start of the later one", () => {
    assert.deepEqual(sharedBy({ from: 0, to: 300, lastLine: "RUNS" }, { number: 2, processId: 200, from: 400, to: 410, processesGone: [100] }), []);
  });

  test("finds a quiet body that did not end, in a process that lived at the start of the later one", () => {
    assert.deepEqual(sharedBy({ from: 0, to: 300, lastLine: "RUNS" }, { number: 2, processId: 200, from: 400, to: 410 }), ["SAME_RUN"]);
  });

  test("finds two bodies that started with the same number of a run", () => {
    assert.deepEqual(sharedBy({ from: 0, to: 500 }, { processId: 200, from: 400, to: 410 }), ["SAME_RUN"]);
  });

  test("finds a body of another run that starts in a process whose body still writes", () => {
    assert.deepEqual(sharedBy({ from: 0, to: 500 }, { run: "another run", from: 400, to: 410 }), ["SAME_PROCESS"]);
  });

  test("finds nothing when the bodies of two runs have two processes", () => {
    assert.deepEqual(sharedBy({ from: 0, to: 500 }, { run: "another run", processId: 200, from: 400, to: 410 }), []);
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
      end = "COMPLETED"
      then = "NOTHING"
      child = "STAYS"
    `;

    assert.throws(() => casesOf(TOML.parse(list)), /a_case, does: "FLIES" is none of RETURNS, /);
  });
});
