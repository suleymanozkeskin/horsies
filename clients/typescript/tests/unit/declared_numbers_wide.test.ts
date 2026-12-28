// A number of a declaration reaches the core's check as the app wrote it, and the check is the one owner of its bound:
// a fraction, a whole number beyond the signed 64-bit range, a number that is not finite, and a task option outside
// its bound (a retry wait below one second, a jitter above 100, a timeout below one second) are each one problem at
// `check` and at `Perennial.create`, with the field and the number in the detail and the code of its cause (the spec,
// `model/catalog.toml`): `VALUE_OUT_OF_BOUND` for a number outside its bound, `DURATION_NOT_ABOVE_ZERO` for a length
// at or below zero, `DURATION_NOT_WHOLE_DAYS` for a number of days with a fraction. Before, the bridge read such a
// number into a narrow type (a `ClientDefect` thrown) or turned a refused option into empty stored options (an
// accepted declaration). A worker serves the queues of the definitions, so a queue priority outside 1 to 100 is one
// problem with and without a worker.
// Needs the addon; no database is opened.

import assert from "node:assert/strict";
import { describe, it } from "node:test";

import { check, Duration, Perennial } from "../../perennial/src/index.ts";
import {
  clusterCases,
  definitionsCases,
  NUMBERS_NO_FIELD_HOLDS,
  OPTION_CASES,
  queuePriorityCase,
  RECORD_WINDOW_CASES,
} from "../support/declared_numbers.ts";
import type { RefusedDeclaration } from "../support/declared_numbers.ts";

const UNREACHABLE_URL = "postgresql://postgres@127.0.0.1:1/perennial_never_opened?connect_timeout=1";

/** A worker that can serve every declaration of the cases (tasks and workflows). */
function worker(): Parameters<typeof Perennial.create>[1]["worker"] {
  return {
    name: "wide-numbers",
    sharedAsync: { count: 1, seatsPerProcess: 2, maxDrainTime: Duration.seconds(5) },
    workflows: { wakeUpCrashLimit: 3 },
  };
}

/** The code, the subject and the detail of each problem of `check`. */
function problemsOfCheck(declaration: RefusedDeclaration): readonly (readonly [string, string, string])[] {
  const checked = check(declaration.definitions);

  assert.equal(checked.kind, "ERR", `${declaration.label}: ${JSON.stringify(checked)}`);

  return checked.kind === "ERR" ? checked.error.problems.map((p) => [p.code, p.subject.text, p.detail] as const) : [];
}

/** The code, the subject and the detail of each problem of `Perennial.create`, with or without a worker. */
function problemsOfCreate(
  declaration: RefusedDeclaration,
  withWorker: boolean,
): readonly (readonly [string, string, string])[] {
  const created = Perennial.create(declaration.definitions, {
    database: { url: UNREACHABLE_URL },
    ...(withWorker ? { worker: worker() } : {}),
  });

  assert.equal(created.kind, "ERR", `${declaration.label}: ${JSON.stringify(created)}`);

  if (created.kind !== "ERR") {
    return [];
  }

  assert.equal(created.error.kind, "INVALID_CONFIG", declaration.label);

  return created.error.problems.map((p) => [p.code, p.subject.text, p.detail] as const);
}

/** Exactly one problem of the code and the subject of `declaration`, whose detail names its field and number. */
function assertOneRefusal(declaration: RefusedDeclaration, problems: readonly (readonly [string, string, string])[]): void {
  assert.deepEqual(
    problems.map(([code, subject]) => [code, subject]),
    [[declaration.code, declaration.subject]],
    `${declaration.label}: ${JSON.stringify(problems)}`,
  );
  assert.ok(problems[0]?.[2].includes(declaration.detail), `${declaration.label}: ${JSON.stringify(problems)}`);
}

describe("a number that its field does not hold is one problem with the code of its cause, never a defect", () => {
  for (const number of NUMBERS_NO_FIELD_HOLDS) {
    for (const declaration of definitionsCases(number)) {
      it(`${declaration.label}: check and create, with and without a worker`, () => {
        assertOneRefusal(declaration, problemsOfCheck(declaration));
        assertOneRefusal(declaration, problemsOfCreate(declaration, false));
        assertOneRefusal(declaration, problemsOfCreate(declaration, true));
      });
    }

    for (const declaration of clusterCases(number)) {
      it(`${declaration.label}: check and create, with and without a worker`, () => {
        assertOneRefusal(declaration, problemsOfCheck(declaration));
        assertOneRefusal(declaration, problemsOfCreate(declaration, false));
        assertOneRefusal(declaration, problemsOfCreate(declaration, true));
      });
    }
  }
});

describe("a task option outside its bound is one problem, never accepted", () => {
  for (const declaration of OPTION_CASES) {
    it(`${declaration.label}: check and create`, () => {
      assertOneRefusal(declaration, problemsOfCheck(declaration));
      assertOneRefusal(declaration, problemsOfCreate(declaration, false));
    });
  }
});

describe("a record window of the cluster is whole days, as given", () => {
  for (const declaration of RECORD_WINDOW_CASES) {
    it(`${declaration.label} is one ${declaration.code} at check and at create`, () => {
      assertOneRefusal(declaration, problemsOfCheck(declaration));
      assertOneRefusal(declaration, problemsOfCreate(declaration, true));
    });
  }
});

describe("a worker serves the queues of the definitions", () => {
  for (const priority of [0, 101, -1]) {
    it(`a queue priority of ${String(priority)} is one problem with and without a worker`, () => {
      const declaration = queuePriorityCase(priority);

      assertOneRefusal(declaration, problemsOfCreate(declaration, false));
      assertOneRefusal(declaration, problemsOfCreate(declaration, true));
    });
  }
});
