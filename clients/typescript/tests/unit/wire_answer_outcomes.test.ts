// The TypeScript client reads every answer and every refusal that the core can make as the record says, which the Python
// client reads too. The writer of the record is `clients/python/tests/wire_answer_outcomes.py`.

import assert from "node:assert/strict";
import { describe, it } from "node:test";

import {
  ATTEMPT_COMMANDS,
  callOf,
  differences,
  isObject,
  outcomeOf,
  recordedAnswers,
  recordedRefusals,
  refusalRecords,
} from "../support/recorded_outcomes.ts";
import type { Json } from "../support/neutral_outcomes.ts";
import type { RefusalRecord } from "../support/recorded_outcomes.ts";
import { CALLS } from "../support/wire_answer_calls.ts";

/** Classes whose records hold a run, or the repair of a lost reply: a record of another kind of call is a defect. */
const NAMES_A_KIND_OF_CALL = new Set([
  "KeyConflict",
  "OutcomeUnknown",
  "OutcomeUnknownCallAgain",
  "OutcomeUnknownReadsTheState",
  "OutcomeUnknowable",
]);

describe("the recorded answers of the core", () => {
  const answers = recordedAnswers("outcomes.jsonl");

  for (const operation of new Set(answers.map((one) => one.operation))) {
    it(`${operation}: each answer gives the recorded outcome`, async () => {
      for (const one of answers.filter((answer) => answer.operation === operation)) {
        for (const { calls, outcome } of one.outcomes) {
          for (const name of calls.filter((call) => !ATTEMPT_COMMANDS.test(call))) {
            const found = await outcomeOf(callOf(operation, name), true, { answer: one.answer }, one.values);

            assert.deepEqual(differences(outcome, found), [], `${name} reads ${JSON.stringify(one.answer)}`);
          }
        }
      }
    });
  }
});

describe("the recorded refusals of the core", () => {
  const { reasons, calls } = recordedRefusals();
  const records = refusalRecords();

  /** Checks the outcome of `name` for `record`; `false`: the record is for another kind of call. */
  async function readsAsRecorded(operation: string, name: string, record: RefusalRecord, index: number): Promise<boolean> {
    let outcome: Json;

    try {
      outcome = await outcomeOf(callOf(operation, name), false, record);
    } catch (error) {
      if (NAMES_A_KIND_OF_CALL.has(record.class)) {
        return false;
      }

      throw error;
    }

    assert.ok(isObject(outcome), `${name} for ${record.code}: ${JSON.stringify(outcome)}`);
    const reason = outcome["reason"];

    assert.deepEqual([outcome["kind"], isObject(reason) ? reason["kind"] : null], calls[name]?.[record.class], `${name} for ${record.code}`);

    if (isObject(reason)) {
      assert.deepEqual(differences(reasons[String(index)] ?? null, reason, "reason"), [], `${name} for ${record.code}`);
    }

    return true;
  }

  for (const [operation, ofOperation] of Object.entries(CALLS)) {
    it(`${operation}: each refusal gives the recorded reason`, async () => {
      for (const name of Object.keys(ofOperation)) {
        const read = new Set<string>();

        for (const [index, record] of records.entries()) {
          if (calls[name]?.[record.class] !== undefined && (await readsAsRecorded(operation, name, record, index))) {
            read.add(record.class);
          }
        }

        assert.deepEqual([...read].sort(), Object.keys(calls[name] ?? {}).sort(), `${name} reads each class of its table`);
      }
    });
  }
});
