// Each call of a durable body of this client reads every reply that the core can make as the record says, which the Python
// client reads too. The writer of the record is `clients/python/tests/context_answer_outcomes.py`.

import assert from "node:assert/strict";
import { describe, it } from "node:test";

import { contextCallOf, outcomeOfBody } from "../support/context_answer_calls.ts";
import { differences, recordedAnswers, withoutDetails } from "../support/recorded_outcomes.ts";
import type { Json } from "../support/neutral_outcomes.ts";

/** The parts of the record whose replies hold no answer: the core refused or failed the call, or the wake-up stops. */
const WITH_NO_ANSWER: ReadonlySet<string> = new Set(["unanswered", "invalid_call"]);

describe("the recorded replies of the core to a durable body", () => {
  const replies = recordedAnswers("context_outcomes.jsonl");

  for (const operation of new Set(replies.map((one) => one.operation))) {
    it(`${operation}: each reply gives the recorded outcome`, async () => {
      const answered = !WITH_NO_ANSWER.has(operation);
      const compared = (outcome: Json): Json => (answered ? withoutDetails(outcome) : outcome);

      for (const one of replies.filter((reply) => reply.operation === operation)) {
        const meta = Buffer.from(JSON.stringify(answered ? { answer: one.answer } : one.answer));
        const reply = { answered, meta, values: Buffer.from(one.values, "base64") };

        for (const { calls, outcome } of one.outcomes) {
          for (const name of calls) {
            const found = await outcomeOfBody(contextCallOf(name), reply);

            assert.deepEqual(differences(compared(outcome), compared(found)), [], `${name} reads ${JSON.stringify(one.answer)}`);
          }
        }
      }
    });
  }
});
