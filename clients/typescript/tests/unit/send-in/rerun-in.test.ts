// A rerun in the caller's transaction (`app.rerunTaskIn`) on a fake core and a fake transaction: one test per outcome
// of the call (Queued, each refusal at the call, each error of the catalog with its after-state and retry rule, each
// state of the caller's connection), the two statements in the caller's transaction and nothing else, the end of the
// started rerun in every outcome, the read of a rerun command's answer by the kind of its id, and the typed rerun id of
// a stored text. Runs on Bun and on Node.

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import type { CallerQueryFailure, CallerRow, CallerStatement, CallerTransaction } from "../../../horsies/src/caller/caller.ts";
import type { RegisteredTaskCodesArg } from "../../../horsies/src/native/facades/rerun.ts";
import type { RerunInDecision, RerunInErrorRecord, RerunRefusedRecord } from "../../../horsies/src/native/sends/rerun-in.ts";
import { type RerunInContext, rerunTaskIn } from "../../../horsies/src/rerun/rerun-in.ts";
import type { RerunCommand, RerunEnqueuePolicy, RerunRefused } from "../../../horsies/src/rerun/types.ts";
import {
  commandKindOf,
  parseRerunCommandId,
  rerunCommandId,
  taskSendCommandId,
} from "../../../horsies/src/send-in/command-id.ts";
import { readCommandResult } from "../../../horsies/src/send-in/send-in.ts";
import { readFormOf } from "../../../horsies/src/read/handle.ts";
import type { Result } from "../../../horsies/src/wire/result.ts";
import { fakeCoreHandle, fakeProducer, TASK_ID } from "../app/support.ts";
import {
  coreDatabases,
  fakeSendInCore,
  HOLDER_TASK_ID,
  RELAY_FULL,
  receipt,
  RERUN_FACTS,
  RERUN_READ_STATEMENT,
  RERUN_WRITE_STATEMENT,
  rerunErrorRecord,
  type CoreScript,
  type RerunScript,
  ROW,
  TRACE,
} from "./support.ts";

const SOURCE_TASK_ID = "0190a5b2-7c3d-7e4f-8a9b-0c1d2e3f4a70";

// SAFETY: the canonical text of a UUIDv7, which `TaskId` brands.
const SOURCE = SOURCE_TASK_ID as RerunCommand["sourceTaskId"];

const COMMAND: RerunCommand = { sourceTaskId: SOURCE, goodUntil: { kind: "none" } };

const POLICY: RerunEnqueuePolicy = {
  retention: { kind: "forever" },
  retainRerunInput: "keep",
  reservationWindow: Temporal.Duration.from({ days: 1 }),
};

const CODES: RegisteredTaskCodesArg = { tasks: [{ taskName: "charge", codes: ["CARD_DECLINED"] }] };

/** The row of the second statement. */
const WRITE_ROW: CallerRow = { cells: ["ENQUEUED"] };

/** One answer of a sequenced transaction. */
type Answer = { readonly kind: "result"; readonly result: Result<CallerRow, CallerQueryFailure> } | { readonly kind: "throw"; readonly cause: unknown };

const ROWS: readonly Answer[] = [
  { kind: "result", result: { ok: true, value: ROW } },
  { kind: "result", result: { ok: true, value: WRITE_ROW } },
];

/** A transaction that gives `answers` in order and records each statement. It has no commit and no rollback. */
function sequencedTransaction(answers: readonly Answer[] = ROWS): { readonly transaction: CallerTransaction; readonly ran: CallerStatement[] } {
  const ran: CallerStatement[] = [];

  const transaction: CallerTransaction = {
    queryOne: async (statement) => {
      const answer = answers[ran.length];

      ran.push(statement);

      if (answer === undefined) {
        throw new Error(`the transaction has no answer for statement ${statement.name}`);
      }

      if (answer.kind === "throw") {
        throw answer.cause;
      }

      return answer.result;
    },
  };

  return { transaction, ran };
}

/** A rerun context of the harness with a fake core of `rerun`. */
function harness(rerun: RerunScript = {}): { readonly context: RerunInContext; readonly calls: ReturnType<typeof fakeSendInCore>["calls"] } {
  const script: CoreScript = { rerun };
  const { core, calls } = fakeSendInCore(script);

  return { context: { appDatabases: coreDatabases(), core, activeCarrier: () => TRACE, registeredCodes: () => CODES }, calls };
}

/** The rerun of `COMMAND` with `POLICY` on the app database `core` of `transaction`. */
async function rerunOn(context: RerunInContext, transaction: CallerTransaction, command: RerunCommand = COMMAND, policy: RerunEnqueuePolicy = POLICY) {
  return rerunTaskIn(context, { transaction, database: "core" }, command, policy);
}

describe("a rerun in the caller's transaction", () => {
  test("Queued names the command, the id of the new task; the two statements run in the caller's transaction and nothing else", async () => {
    const { context, calls } = harness();
    const { transaction, ran } = sequencedTransaction();
    const outcome = await rerunOn(context, transaction);

    assert.ok(outcome.ok, JSON.stringify(outcome));
    assert.equal(outcome.value.commandId.text, TASK_ID);
    assert.deepEqual(commandKindOf(outcome.value.commandId), { kind: "rerun" });
    assert.deepEqual(ran.map((statement) => statement.name), [RERUN_READ_STATEMENT.name, RERUN_WRITE_STATEMENT.name]);
    assert.deepEqual(calls.lifecycle, ["startRerun", "end"]);
    assert.deepEqual(
      calls.rerun.prepares.map((request) => [request.command, request.database]),
      [[{ sourceTaskId: SOURCE_TASK_ID, goodUntil: { kind: "noDeadline" }, idempotencyKey: { kind: "unkeyed" } }, "core"]],
    );
  });

  test("the decision and the answer get the same values of the rerun: the trace, the codes, the facts, and the rows", async () => {
    const { context, calls } = harness();
    const { transaction } = sequencedTransaction();

    assert.ok((await rerunOn(context, transaction)).ok);

    const [decided] = calls.rerun.decides;
    const [answered] = calls.rerun.answers;

    assert.ok(decided !== undefined && answered !== undefined);
    assert.deepEqual(decided.values.trace, TRACE);
    assert.deepEqual(decided.values.codes, CODES);
    assert.deepEqual(decided.values.facts, RERUN_FACTS);
    assert.deepEqual(decided.readRow, { cells: [{ kind: "text", text: "ENQUEUED" }] });
    assert.deepEqual(answered.values, decided.values);
    assert.deepEqual(answered.readRow, decided.readRow);
    assert.deepEqual(answered.writeRow, { cells: [{ kind: "text", text: "ENQUEUED" }] });
  });

  test("a command that breaks a rule is INVALID_COMMAND before any core call", async () => {
    const { context, calls } = harness();
    const { transaction, ran } = sequencedTransaction();
    const outcome = await rerunOn(context, transaction, { ...COMMAND, idempotencyKey: "\uD800" });

    assert.ok(!outcome.ok && outcome.error.kind === "invalidCommand", JSON.stringify(outcome));
    assert.deepEqual([calls.lifecycle, ran.length], [[], 0]);
  });

  test("a policy that breaks a rule is INVALID_POLICY before any core call", async () => {
    const { context, calls } = harness();
    const { transaction, ran } = sequencedTransaction();
    const outcome = await rerunOn(context, transaction, COMMAND, { ...POLICY, retention: { kind: "period", days: 0 } });

    assert.ok(!outcome.ok && outcome.error.kind === "invalidPolicy", JSON.stringify(outcome));
    assert.deepEqual([calls.lifecycle, ran.length], [[], 0]);
  });

  test("an app database that the app does not declare is APP_DATABASE_NOT_DECLARED, UNCHANGED, before any core call", async () => {
    const { context, calls } = harness();
    const { transaction, ran } = sequencedTransaction();
    const outcome = await rerunTaskIn(context, { transaction, database: "billing" }, COMMAND, POLICY);

    assert.ok(!outcome.ok && outcome.error.kind === "appDatabaseNotDeclared", JSON.stringify(outcome));
    assert.deepEqual([outcome.error.code, outcome.error.transactionAfter, outcome.error.retry], ["APP_DATABASE_NOT_DECLARED", "UNCHANGED", "NEVER"]);
    assert.deepEqual(outcome.error.declared, ["core"]);
    assert.deepEqual([calls.lifecycle, ran.length], [[], 0]);
  });

  test("a relay at its bound of admitted commands is SEAT_RELAY_FULL at the start, and nothing ran", async () => {
    const { context, calls } = harness({ start: RELAY_FULL });
    const { transaction, ran } = sequencedTransaction();
    const outcome = await rerunOn(context, transaction);

    assert.ok(!outcome.ok && outcome.error.kind === "seatRelayFull", JSON.stringify(outcome));
    assert.deepEqual([calls.lifecycle, ran.length], [["startRerun"], 0]);
  });

  test("a relay at its bound at the prepare is SEAT_RELAY_FULL, nothing ran, and the rerun ends", async () => {
    const { context, calls } = harness({ prepare: RELAY_FULL });
    const { transaction, ran } = sequencedTransaction();
    const outcome = await rerunOn(context, transaction);

    assert.ok(!outcome.ok && outcome.error.kind === "seatRelayFull", JSON.stringify(outcome));
    assert.deepEqual([calls.lifecycle, ran.length], [["startRerun", "end"], 0]);
  });
});

/** The errors of the prepare: no statement ran, so the transaction is unchanged. */
const PREPARE_FAILURES: readonly RerunInErrorRecord[] = [
  rerunErrorRecord({ kind: "appDatabaseNotDeclared", database: "core", declared: [] }, "UNCHANGED", "NEVER"),
  rerunErrorRecord(
    { kind: "handleConnectFailed", cause: { kind: "connection", subject: "rerun_in", message: "refused", retryable: true } },
    "UNCHANGED",
    "WHEN_CAUSE_CLEARS",
  ),
];

describe("the errors of the prepare", () => {
  test("a command id that the core could not mint is the send's VALIDATION_FAILED, and no statement ran", async () => {
    const error = {
      class: "TaskSendValidationFailed",
      slots: [
        { name: "message", value: { kind: "text", text: "task identity mint failed: the clock is out of range" } },
        { name: "cause", value: { kind: "exception", exception: { kind: "noCause" } } },
      ],
    } as const;

    const { context, calls } = harness({ prepare: { kind: "refused", error: { class: error.class, slots: [...error.slots] } } });
    const { transaction, ran } = sequencedTransaction();
    const outcome = await rerunOn(context, transaction);

    assert.ok(!outcome.ok && outcome.error.kind === "validationFailed", JSON.stringify(outcome));
    assert.deepEqual([outcome.error.code, outcome.error.cause], ["VALIDATION_FAILED", { kind: "noCause" }]);
    assert.deepEqual([calls.lifecycle, ran.length], [["startRerun", "end"], 0]);
  });

  test("another class of the send catalog at the prepare is a defect: TypeError", async () => {
    const { context } = harness({
      prepare: { kind: "refused", error: { class: "TaskSendSuppressed", slots: [{ name: "message", value: { kind: "text", text: "paused" } }] } },
    });

    await assert.rejects(rerunOn(context, sequencedTransaction().transaction), TypeError);
  });

  for (const record of PREPARE_FAILURES) {
    test(`${record.code}: no statement ran, the transaction is ${record.transactionAfter}, the rerun ends`, async () => {
      const { context, calls } = harness({ prepare: { kind: "failed", error: record } });
      const { transaction, ran } = sequencedTransaction();
      const outcome = await rerunOn(context, transaction);

      assert.ok(!outcome.ok && outcome.error.kind === record.error.kind, JSON.stringify(outcome));
      assert.ok("transactionAfter" in outcome.error);
      assert.deepEqual([outcome.error.code, outcome.error.transactionAfter, outcome.error.retry], [record.code, record.transactionAfter, record.retry]);
      assert.deepEqual([calls.lifecycle, ran.length], [["startRerun", "end"], 0]);
    });
  }
});

const STAGE = { kind: "settled", line: 3 } as const;

/** The errors of the decision on the row of the first statement: the second statement does not run. */
const DECISION_FAILURES: readonly RerunInErrorRecord[] = [
  rerunErrorRecord({ kind: "releaseLineNewer", stored: STAGE, ownLine: 2, seen: { kind: "fenceAnswered" } }, "USABLE_NOTHING_WRITTEN", "NEVER"),
  rerunErrorRecord({ kind: "releaseLineSuperseded", ownLine: 2, toLine: 3, seen: { kind: "fenceAnswered" } }, "USABLE_NOTHING_WRITTEN", "NEVER"),
  rerunErrorRecord({ kind: "releaseLineNotYetAdvanced", stored: STAGE, ownLine: 4 }, "USABLE_NOTHING_WRITTEN", "AFTER_LINE_SETTLES"),
  rerunErrorRecord(
    { kind: "transactionOnOtherDatabase", database: "core", expectedInstallationId: TASK_ID, found: { kind: "notRecorded" } },
    "USABLE_NOTHING_WRITTEN",
    "NEVER",
  ),
  rerunErrorRecord({ kind: "clientFamilyMismatch", stored: { kind: "recorded", family: "PYTHON" } }, "USABLE_NOTHING_WRITTEN", "NEVER"),
  rerunErrorRecord({ kind: "unknownStoredFamily", stored: "GO" }, "USABLE_NOTHING_WRITTEN", "NEVER"),
  rerunErrorRecord({ kind: "idempotencyKeyRefused" }, "USABLE_NOTHING_WRITTEN", "NEVER"),
  rerunErrorRecord({ kind: "retryCodeNotDeclared", taskName: "charge", retryCode: "OVERDRAWN" }, "USABLE_NOTHING_WRITTEN", "NEVER"),
  rerunErrorRecord({ kind: "taskNotRegistered", taskName: "refund" }, "USABLE_NOTHING_WRITTEN", "NEVER"),
  rerunErrorRecord(
    { kind: "refused", commandId: TASK_ID, refusal: { kind: "retentionClassNotRegistered", sourceTaskId: SOURCE_TASK_ID, classKey: "standard_8d" } },
    "USABLE_NOTHING_WRITTEN",
    "IN_NEW_TRANSACTION",
  ),
  rerunErrorRecord({ kind: "rowRefused", database: "core", detail: "one cell" }, "MAY_HAVE_WRITTEN", "NEVER"),
];

describe("the errors of the decision on the first row", () => {
  for (const record of DECISION_FAILURES) {
    test(`${record.code} (${record.error.kind}): one statement ran, the transaction is ${record.transactionAfter}`, async () => {
      const decide: RerunInDecision = { kind: "failed", error: record };
      const { context, calls } = harness({ decide });
      const { transaction, ran } = sequencedTransaction();
      const outcome = await rerunOn(context, transaction);

      assert.ok(!outcome.ok && outcome.error.kind === record.error.kind, JSON.stringify(outcome));
      assert.ok("transactionAfter" in outcome.error);
      assert.deepEqual([outcome.error.code, outcome.error.transactionAfter, outcome.error.retry], [record.code, record.transactionAfter, record.retry]);
      assert.deepEqual([ran.length, calls.rerun.answers.length, calls.lifecycle], [1, 0, ["startRerun", "end"]]);
    });
  }

  test("RELEASE_LINE_NOT_YET_ADVANCED reads the failure record once, with the stored stage; no record: the refusal stands", async () => {
    const stored = { kind: "migrating", from: 1, to: 2 } as const;
    const error = rerunErrorRecord({ kind: "releaseLineNotYetAdvanced", stored, ownLine: 2 }, "USABLE_NOTHING_WRITTEN", "AFTER_LINE_SETTLES");
    const { context, calls } = harness({ decide: { kind: "failed", error }, lineRecord: { kind: "refusalStands" } });
    const outcome = await rerunOn(context, sequencedTransaction().transaction);

    assert.ok(!outcome.ok && outcome.error.kind === "releaseLineNotYetAdvanced", JSON.stringify(outcome));
    assert.deepEqual(calls.rerun.lineRecords, [stored]);
  });

  test("RELEASE_LINE_NOT_YET_ADVANCED with a recorded failed migration is RELEASE_LINE_MIGRATION_FAILED, nothing written, never retried", async () => {
    const stored = { kind: "migrating", from: 1, to: 2 } as const;
    const notYet = rerunErrorRecord({ kind: "releaseLineNotYetAdvanced", stored, ownLine: 2 }, "USABLE_NOTHING_WRITTEN", "AFTER_LINE_SETTLES");
    const failed = rerunErrorRecord(
      {
        kind: "releaseLineMigrationFailed",
        fromLine: 1,
        toLine: 2,
        ownLine: 2,
        version: 1031n,
        sqlstate: "23505",
        failure: "duplicate key value",
        failedAt: "2026-12-02 08:30:00 UTC",
      },
      "USABLE_NOTHING_WRITTEN",
      "NEVER",
    );

    const { context, calls } = harness({ decide: { kind: "failed", error: notYet }, lineRecord: { kind: "failed", error: failed } });
    const outcome = await rerunOn(context, sequencedTransaction().transaction);

    assert.ok(!outcome.ok);
    assert.deepEqual(outcome.error, {
      kind: "releaseLineMigrationFailed",
      code: "RELEASE_LINE_MIGRATION_FAILED",
      message: failed.message,
      transactionAfter: "USABLE_NOTHING_WRITTEN",
      retry: "NEVER",
      fromLine: 1,
      toLine: 2,
      ownLine: 2,
      version: 1031n,
      sqlstate: "23505",
      failure: "duplicate key value",
      failedAt: "2026-12-02 08:30:00 UTC",
    });

    assert.deepEqual(calls.rerun.lineRecords, [stored]);
  });

  test("the read of another installation keeps its facts", async () => {
    const decide: RerunInDecision = { kind: "failed", error: DECISION_FAILURES[3] ?? assert.fail("the case list") };
    const { context } = harness({ decide });
    const outcome = await rerunOn(context, sequencedTransaction().transaction);

    assert.ok(!outcome.ok && outcome.error.kind === "transactionOnOtherDatabase", JSON.stringify(outcome));
    assert.deepEqual([outcome.error.database, outcome.error.expectedInstallationId, outcome.error.found], ["core", TASK_ID, { kind: "notRecorded" }]);
  });
});

/** Each refusal of the second statement, as the bridge gives it and as the call gives it. */
const REFUSALS: readonly { readonly record: RerunRefusedRecord; readonly refusal: RerunRefused }[] = [
  { record: { kind: "sourceLive", sourceTaskId: SOURCE_TASK_ID }, refusal: { kind: "sourceLive", sourceTaskId: SOURCE } },
  {
    record: { kind: "sourceAbsent", sourceTaskId: SOURCE_TASK_ID, reason: "WITHIN_RETAINED_HISTORY" },
    refusal: { kind: "sourceAbsent", sourceTaskId: SOURCE, reason: "WITHIN_RETAINED_HISTORY" },
  },
  { record: { kind: "sourceCorrupt", sourceTaskId: SOURCE_TASK_ID, detail: "d" }, refusal: { kind: "sourceCorrupt", sourceTaskId: SOURCE, detail: "d" } },
  {
    record: { kind: "notEligible", sourceTaskId: SOURCE_TASK_ID, reason: "COMPLETED_SOURCE" },
    refusal: { kind: "notEligible", sourceTaskId: SOURCE, reason: "COMPLETED_SOURCE" },
  },
  {
    record: { kind: "inputUnavailable", sourceTaskId: SOURCE_TASK_ID, disposition: "DECLINED_BY_POLICY" },
    refusal: { kind: "inputUnavailable", sourceTaskId: SOURCE, disposition: "DECLINED_BY_POLICY" },
  },
  { record: { kind: "inputCorrupt", sourceTaskId: SOURCE_TASK_ID, detail: "d" }, refusal: { kind: "inputCorrupt", sourceTaskId: SOURCE, detail: "d" } },
  {
    record: { kind: "keyConflict", sourceTaskId: SOURCE_TASK_ID, ownerTaskId: HOLDER_TASK_ID },
    // SAFETY: the canonical text of a UUIDv7, which `TaskId` brands.
    refusal: { kind: "keyConflict", sourceTaskId: SOURCE, ownerTaskId: HOLDER_TASK_ID as RerunCommand["sourceTaskId"] },
  },
];

describe("a refusal of the second statement returns at the call", () => {
  for (const { record, refusal } of REFUSALS) {
    test(`${record.kind}: refused with the command id and the refusal; the answer is written and the transaction usable`, async () => {
      const error = rerunErrorRecord({ kind: "refused", commandId: TASK_ID, refusal: record }, "USABLE_ANSWER_WRITTEN", "NEVER");
      const { context, calls } = harness({ answer: { kind: "failed", error } });
      const { transaction, ran } = sequencedTransaction();
      const outcome = await rerunOn(context, transaction);

      assert.ok(!outcome.ok && outcome.error.kind === "refused", JSON.stringify(outcome));
      assert.equal(outcome.error.commandId.text, TASK_ID);
      assert.deepEqual(commandKindOf(outcome.error.commandId), { kind: "rerun" });
      assert.deepEqual(outcome.error.refusal, refusal);
      assert.deepEqual([outcome.error.transactionAfter, ran.length, calls.lifecycle], ["USABLE_ANSWER_WRITTEN", 2, ["startRerun", "end"]]);
    });
  }

  test("a refusal that names another command than the minted one is a defect: TypeError", async () => {
    const error = rerunErrorRecord(
      { kind: "refused", commandId: HOLDER_TASK_ID, refusal: { kind: "sourceLive", sourceTaskId: SOURCE_TASK_ID } },
      "USABLE_ANSWER_WRITTEN",
      "NEVER",
    );

    const { context, calls } = harness({ answer: { kind: "failed", error } });

    await assert.rejects(rerunOn(context, sequencedTransaction().transaction), TypeError);
    assert.deepEqual(calls.lifecycle, ["startRerun", "end"]);
  });

  test("a Queued answer that names another command than the minted one is a defect: TypeError", async () => {
    const { context } = harness({ answer: { kind: "queued", commandId: HOLDER_TASK_ID } });

    await assert.rejects(rerunOn(context, sequencedTransaction().transaction), TypeError);
  });

  test("a record whose code is not the code of its class is a defect: TypeError", async () => {
    const error = { ...rerunErrorRecord({ kind: "idempotencyKeyRefused" }, "USABLE_NOTHING_WRITTEN", "NEVER"), code: "REFUSED" as const };
    const { context } = harness({ decide: { kind: "failed", error } });

    await assert.rejects(rerunOn(context, sequencedTransaction().transaction), TypeError);
  });

  test("a throw of the answer ends the rerun, and the throw reaches the caller", async () => {
    const thrown = new Error("the core stopped");
    const { context, calls } = harness({ answer: { kind: "throw", cause: thrown } });

    await assert.rejects(rerunOn(context, sequencedTransaction().transaction), thrown);
    assert.deepEqual(calls.lifecycle, ["startRerun", "end"]);
  });
});

describe("a statement that gives no row", () => {
  const driverError = new Error("connection reset");
  const driverFailed: Answer = { kind: "result", result: { ok: false, error: { kind: "driverFailed", driverError, sqlState: { kind: "connectionLost" } } } };

  test("a driver failure of the first statement goes to the core's classification: STATEMENT_FAILED with the driver's error", async () => {
    const { context, calls } = harness();
    const outcome = await rerunOn(context, sequencedTransaction([driverFailed]).transaction);

    assert.ok(!outcome.ok && outcome.error.kind === "statementFailed", JSON.stringify(outcome));
    assert.equal(outcome.error.driverError, driverError);
    assert.deepEqual(calls.rerun.failures, [{ database: "core", sqlState: { kind: "connectionLost" } }]);
    assert.deepEqual([calls.rerun.decides.length, calls.lifecycle], [0, ["startRerun", "end"]]);
  });

  test("a driver failure of the second statement goes to the core's classification", async () => {
    const { context, calls } = harness();
    const outcome = await rerunOn(context, sequencedTransaction([ROWS[0] ?? assert.fail("rows"), driverFailed]).transaction);

    assert.ok(!outcome.ok && outcome.error.kind === "statementFailed", JSON.stringify(outcome));
    assert.deepEqual([calls.rerun.failures.length, calls.rerun.answers.length], [1, 0]);
  });

  test("a throw of the transaction is the driver's failure", async () => {
    const { context, calls } = harness();
    const outcome = await rerunOn(context, sequencedTransaction([{ kind: "throw", cause: driverError }]).transaction);

    assert.ok(!outcome.ok && outcome.error.kind === "statementFailed", JSON.stringify(outcome));
    assert.equal(calls.rerun.failures.length, 1);
  });

  const STATES = [
    { state: { kind: "idle" }, reason: "NO_OPEN_TRANSACTION" },
    { state: { kind: "failedTransaction" }, reason: "FAILED_TRANSACTION" },
    { state: { kind: "notConnected" }, reason: "NOT_CONNECTED" },
  ] as const;

  for (const { state, reason } of STATES) {
    test(`a connection in ${state.kind} is TRANSACTION_NOT_USABLE ${reason}, UNCHANGED, and the core is not asked`, async () => {
      const { context, calls } = harness();
      const outcome = await rerunOn(context, sequencedTransaction([{ kind: "result", result: { ok: false, error: { kind: "noOpenTransaction", state } } }]).transaction);

      assert.ok(!outcome.ok && outcome.error.kind === "transactionNotUsable", JSON.stringify(outcome));
      assert.deepEqual([outcome.error.reason, outcome.error.transactionAfter, outcome.error.retry], [reason, "UNCHANGED", "NEVER"]);
      assert.equal(calls.rerun.failures.length, 0);
    });
  }

  test("a column in binary format is TRANSACTION_NOT_USABLE RESULT_NOT_TEXT, MAY_HAVE_WRITTEN", async () => {
    const { context } = harness();
    const notText: Answer = { kind: "result", result: { ok: false, error: { kind: "resultNotText", column: "outcome", format: "binary" } } };
    const outcome = await rerunOn(context, sequencedTransaction([notText]).transaction);

    assert.ok(!outcome.ok && outcome.error.kind === "transactionNotUsable", JSON.stringify(outcome));
    assert.deepEqual([outcome.error.reason, outcome.error.transactionAfter], ["RESULT_NOT_TEXT", "MAY_HAVE_WRITTEN"]);
  });

  test("a row that the adapter refuses is ROW_REFUSED, MAY_HAVE_WRITTEN", async () => {
    const { context } = harness();
    const refused: Answer = { kind: "result", result: { ok: false, error: { kind: "rowRefused", detail: "two rows" } } };
    const outcome = await rerunOn(context, sequencedTransaction([ROWS[0] ?? assert.fail("rows"), refused]).transaction);

    assert.ok(!outcome.ok && outcome.error.kind === "rowRefused", JSON.stringify(outcome));
    assert.deepEqual([outcome.error.code, outcome.error.transactionAfter, outcome.error.detail], ["ROW_REFUSED", "MAY_HAVE_WRITTEN", "two rows"]);
  });
});

describe("the answer of a rerun command", () => {
  const access = { kind: "addon", producer: fakeProducer(), handle: fakeCoreHandle() } as const;
  const commandId = rerunCommandId(TASK_ID);

  test("a rerun id reads the rerun answer, never the answer of a task send", async () => {
    const { core, calls } = fakeSendInCore({
      rerun: {
        read: {
          kind: "read",
          result: { kind: "commandApplied", answer: { kind: "enqueued", newTaskId: TASK_ID, sourceTaskId: SOURCE_TASK_ID, rerunRootTaskId: SOURCE_TASK_ID } },
        },
      },
    });

    const result = await readCommandResult(core, access, commandId);

    assert.deepEqual([calls.rerun.reads, calls.reads], [[TASK_ID], []]);
    assert.deepEqual(result, {
      ok: true,
      value: { kind: "commandApplied", answer: { kind: "enqueued", newTaskId: TASK_ID, sourceTaskId: SOURCE_TASK_ID, rerunRootTaskId: SOURCE_TASK_ID } },
    });
  });

  test("a task-send id reads the answer of a task send, never the rerun answer", async () => {
    const { core, calls } = fakeSendInCore();

    assert.ok((await readCommandResult(core, access, taskSendCommandId(TASK_ID, readFormOf(receipt)))).ok);
    assert.deepEqual([calls.reads, calls.rerun.reads], [[TASK_ID], []]);
  });

  test("commandApplied keyReplayed is the key replay with the existing task", async () => {
    const { core } = fakeSendInCore({ rerun: { read: { kind: "read", result: { kind: "commandApplied", answer: { kind: "keyReplayed", existingTaskId: HOLDER_TASK_ID } } } } });

    assert.deepEqual(await readCommandResult(core, access, commandId), {
      ok: true,
      value: { kind: "commandApplied", answer: { kind: "keyReplay", existingTaskId: HOLDER_TASK_ID } },
    });
  });

  test("commandRefused gives the recorded refusal with its source", async () => {
    const { core } = fakeSendInCore({
      rerun: { read: { kind: "read", result: { kind: "commandRefused", refusal: { kind: "notEligible", sourceTaskId: SOURCE_TASK_ID, reason: "WORKFLOW_TASK" } } } },
    });

    assert.deepEqual(await readCommandResult(core, access, commandId), {
      ok: true,
      value: { kind: "commandRefused", refusal: { kind: "notEligible", sourceTaskId: SOURCE_TASK_ID, reason: "WORKFLOW_TASK" } },
    });
  });

  test("commandNotRecorded and commandPending are their own answers", async () => {
    const notRecorded = fakeSendInCore();
    const pending = fakeSendInCore({ rerun: { read: { kind: "read", result: { kind: "commandPending" } } } });

    assert.deepEqual(await readCommandResult(notRecorded.core, access, commandId), { ok: true, value: { kind: "commandNotRecorded" } });
    assert.deepEqual(await readCommandResult(pending.core, access, commandId), { ok: true, value: { kind: "commandPending" } });
  });

  test("an unreadable answer is ANSWER_UNREADABLE, never retried; a full relay is SEAT_RELAY_FULL", async () => {
    const unreadable = fakeSendInCore({
      rerun: {
        read: {
          kind: "failed",
          code: "ANSWER_UNREADABLE",
          message: "the answer does not decode",
          retry: "NEVER",
          error: { kind: "answerUnreadable", commandId: TASK_ID, detail: "kind TASK_SEND" },
        },
      },
    });

    const full = fakeSendInCore({ rerun: { read: RELAY_FULL } });
    const failed = await readCommandResult(unreadable.core, access, commandId);

    assert.ok(!failed.ok && failed.error.kind === "answerUnreadable", JSON.stringify(failed));
    assert.equal(failed.error.retry, "NEVER");

    const relayed = await readCommandResult(full.core, access, commandId);

    assert.ok(!relayed.ok && relayed.error.kind === "seatRelayFull");
  });
});

describe("the typed rerun id of a stored text", () => {
  test("the canonical text of a UUIDv7 is a rerun command id with the same text", () => {
    const parsed = parseRerunCommandId(TASK_ID);

    assert.ok(parsed.ok);
    assert.equal(String(parsed.value), TASK_ID);
    assert.deepEqual(commandKindOf(parsed.value), { kind: "rerun" });
  });

  test("another form, a text that is no UUID, and another version are refused by their rule", () => {
    assert.deepEqual(parseRerunCommandId(TASK_ID.toUpperCase()), { ok: false, error: { kind: "notCanonical" } });
    assert.deepEqual(parseRerunCommandId("order-42"), { ok: false, error: { kind: "notAUuid" } });
    assert.deepEqual(parseRerunCommandId("6f1c2d3e-4b5a-4c6d-8e7f-0a1b2c3d4e5f"), { ok: false, error: { kind: "notVersion7", version: 4 } });
  });

  test("a value that no call and no parse made is a TypeError", () => {
    assert.throws(() => commandKindOf({ text: TASK_ID }), TypeError);
  });
});
