// `rowCount` of a statement in a database step is the count that the server gave for its command, as in node-postgres: a
// write that answers no row counts the rows that it wrote, and a command that has no count gives `null`.

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import type { NativeCoreStepTx, NativeStepOutcome } from "../../perennial/src/engine/bridge.ts";
import { inDatabaseStep } from "../../perennial/src/engine/caller_tx.ts";
import { PerennialDefect } from "../../perennial/src/engine/results.ts";
import type { StatementAnswer } from "../../perennial/src/index.ts";

const TWO_ROWS = [[{ kind: "INT64", intValue: 4n }], [{ kind: "INT64", intValue: 5n }]];

/** What `connection.query` of a database step gives when the bridge answers `outcome` for the statement. */
function answerFor(outcome: NativeStepOutcome): Promise<StatementAnswer> {
  const stepTx: NativeCoreStepTx = {
    executeStatement: () => Promise.resolve({ kind: "value", value: outcome }),
    runCallerWire: () => Promise.reject(new Error("the step makes no call")),
  };

  return inDatabaseStep(stepTx, {}, (tx) => tx.connection.query("UPDATE orders SET paid = true"));
}

describe("rowCount of a statement in a database step", () => {
  test("a write that answers no row counts the rows that it wrote", async () => {
    const answer = await answerFor({ kind: "ROWS", rows: [], count: { kind: "ROWS", rows: 3n } });

    assert.deepEqual(answer, { rows: [], rowCount: 3 });
  });

  test("a write that wrote no row counts zero", async () => {
    const answer = await answerFor({ kind: "ROWS", rows: [], count: { kind: "ROWS", rows: 0n } });

    assert.deepEqual(answer, { rows: [], rowCount: 0 });
  });

  test("a statement that answers rows gives them and the count of its command", async () => {
    const answer = await answerFor({ kind: "ROWS", rows: TWO_ROWS, count: { kind: "ROWS", rows: 2n } });

    assert.deepEqual(answer, { rows: [[4], [5]], rowCount: 2 });
  });

  test("a command that has no count gives null", async () => {
    const answer = await answerFor({ kind: "ROWS", rows: [], count: { kind: "NO_COUNT" } });

    assert.deepEqual(answer, { rows: [], rowCount: null });
  });

  test("an answer with no count, or with a count of an unknown kind, is a defect", async () => {
    const absent = answerFor({ kind: "ROWS", rows: [] });

    await assert.rejects(absent, (error: unknown) => error instanceof PerennialDefect && /has no count/.test(error.message));

    const unknown = answerFor({ kind: "ROWS", rows: [], count: { kind: "ESTIMATE" } });

    await assert.rejects(unknown, (error: unknown) => error instanceof PerennialDefect && /ESTIMATE/.test(error.message));
  });
});
