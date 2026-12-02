// The send in the caller's transaction with a fake core and a fake transaction: one test per row of the outcome map of
// the statement, per error of the core, per refusal before the statement, and per state of the caller's connection;
// the start and the end of a send in each outcome; the read of a command's answer per answer; the command id parse.

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import type { CallerConnectionState } from "../../../horsies/src/caller/caller.ts";
import { commandKindOf, parseTaskSendCommandId, taskSendCommandId } from "../../../horsies/src/send-in/command-id.ts";
import type { TaskSendInError } from "../../../horsies/src/send-in/errors.ts";
import { parseCommandIdOf, readCommandResult, sendTaskIn } from "../../../horsies/src/send-in/send-in.ts";
import type { AppTransaction, CommandId } from "../../../horsies/src/send-in/types.ts";
import type { TraceArgument } from "../../../horsies/src/native/values/records.ts";
import { readFormOf } from "../../../horsies/src/read/handle.ts";
import { NO_APP_DATABASES } from "../../../horsies/src/send-in/app-databases.ts";
import { fakeCoreHandle, fakeProducer, rawValidationFailed, TASK_ID } from "../app/support.ts";
import type { CallerStatementRecord } from "../../../horsies/src/native/facades/rerun.ts";
import type { SendInRecheckRecord } from "../../../horsies/src/native/sends/send-in.ts";
import {
  type CoreScript,
  errorRecord,
  fakeSendInCore,
  fakeTransaction,
  HOLDER_TASK_ID,
  INSTALLATION_ID,
  OTHER_INSTALLATION_ANSWER,
  QUEUED,
  receipt,
  RELAY_FULL,
  type HarnessParts,
  sendInHarness,
  STATEMENT,
  type TransactionAnswer,
  TRACE,
  unlisted,
} from "./support.ts";

type Sent = { readonly ok: true; readonly commandId: string } | { readonly ok: false; readonly error: TaskSendInError };

/** One send of `receipt` in a transaction that answers `answer`, on the app database `database`. */
async function sendIn(
  parts: HarnessParts = {},
  answer?: TransactionAnswer,
  database = "core",
  contract: object = receipt,
): Promise<{ readonly sent: Sent; readonly ran: number; readonly calls: ReturnType<typeof sendInHarness>["calls"] }> {
  const { context, calls } = sendInHarness(parts);
  const { transaction, ran } = fakeTransaction(answer);
  const appTransaction: AppTransaction = { transaction, database };
  const outcome = await sendTaskIn<null, never>(context, appTransaction, contract, { orderId: 42 }, {});
  const sent: Sent = outcome.ok ? { ok: true, commandId: outcome.value.commandId.text } : { ok: false, error: outcome.error };

  return { sent, ran: ran.length, calls };
}

/** The error of a send that failed. */
function errorOf(sent: Sent): TaskSendInError {
  assert.ok(!sent.ok, "the send failed");

  return sent.error;
}

describe("a send whose statement the core answers", () => {
  test("ENQUEUED and KEY_REPLAYED are Queued with the command id of the core", async () => {
    const { sent, ran, calls } = await sendIn();

    assert.deepEqual(sent, { ok: true, commandId: TASK_ID });
    assert.equal(ran, 1);
    assert.equal(calls.prepares[0]?.request.taskId, TASK_ID);
    assert.deepEqual(calls.prepares[0]?.trace, TRACE);
    assert.equal(calls.prepares[0]?.database, "core");
    assert.deepEqual(calls.answers[0], {
      request: calls.prepares[0]?.request,
      trace: TRACE,
      installationId: INSTALLATION_ID,
      database: "core",
      row: { cells: [{ kind: "text", text: "ENQUEUED" }] },
    });
  });

  test("the prepare and the answer of the row carry the carrier of the caller's active trace context", async () => {
    const carrier: TraceArgument = {
      kind: "carrier",
      carrier: { traceparent: "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01" },
      traceIdHex: "0af7651916cd43dd8448eb211c80319c",
    };

    const { sent, calls } = await sendIn({ activeCarrier: () => carrier });

    assert.deepEqual(sent, { ok: true, commandId: TASK_ID });
    assert.deepEqual(calls.prepares[0]?.trace, carrier);
    assert.deepEqual(calls.answers[0]?.trace, carrier);
  });

  test("the statement of the prepare runs as it came, in the caller's transaction", async () => {
    const { context } = sendInHarness();
    const { transaction, ran } = fakeTransaction();

    const sent = await sendTaskIn(context, { transaction, database: "core" }, receipt, { orderId: 1 }, {});

    assert.ok(sent.ok);
    assert.deepEqual(ran, [
      { name: STATEMENT.name, sql: STATEMENT.sql, parameters: ["1"], columns: [{ name: "outcome", type: "text" }] },
    ]);
  });

  test("REFUSED_KEY_CONFLICT is refused at the call with the holder, and the transaction stays usable", async () => {
    const record = errorRecord(
      { kind: "refused", commandId: TASK_ID, refusal: { kind: "taskKeyConflict", holderTaskId: HOLDER_TASK_ID } },
      "USABLE_ANSWER_WRITTEN",
      "NEVER",
    );

    const error = errorOf((await sendIn({ script: { answer: { kind: "record", record: { kind: "failed", error: record } } } })).sent);

    assert.ok(error.kind === "refused");
    assert.equal(error.commandId.text, TASK_ID);
    assert.deepEqual(
      { ...error, commandId: error.commandId.text },
      {
        kind: "refused",
        code: "REFUSED",
        message: record.message,
        transactionAfter: "USABLE_ANSWER_WRITTEN",
        retry: "NEVER",
        commandId: TASK_ID,
        refusal: { kind: "taskKeyConflict", holderTaskId: HOLDER_TASK_ID },
      },
    );
  });

  test("REFUSED_RETENTION_CLASS_NOT_REGISTERED is refused with the class key and wrote nothing", async () => {
    const record = errorRecord(
      { kind: "refused", commandId: TASK_ID, refusal: { kind: "taskRetentionClassNotRegistered", classKey: "standard_8d" } },
      "USABLE_NOTHING_WRITTEN",
      "IN_NEW_TRANSACTION",
    );

    const error = errorOf((await sendIn({ script: { answer: { kind: "record", record: { kind: "failed", error: record } } } })).sent);

    assert.equal(error.kind, "refused");
    assert.equal(error.kind === "refused" ? error.refusal.kind : "", "taskRetentionClassNotRegistered");
    assert.equal(error.kind === "refused" ? error.transactionAfter : "", "USABLE_NOTHING_WRITTEN");
    assert.equal(error.kind === "refused" ? error.retry : "", "IN_NEW_TRANSACTION");
  });

  test("the command id of a refusal is the core's, and a core id other than the sent task id is a TypeError", async () => {
    const other = "0190a5b2-7c3d-7e4f-8a9b-0c1d2e3f4a62";

    const record = errorRecord(
      { kind: "refused", commandId: other, refusal: { kind: "taskKeyConflict", holderTaskId: HOLDER_TASK_ID } },
      "USABLE_ANSWER_WRITTEN",
      "NEVER",
    );

    await assert.rejects(sendIn({ script: { answer: { kind: "record", record: { kind: "failed", error: record } } } }), TypeError);
  });

  test("a queued command id other than the sent task id is a TypeError", async () => {
    const other = "0190a5b2-7c3d-7e4f-8a9b-0c1d2e3f4a62";

    await assert.rejects(sendIn({ script: { answer: { kind: "record", record: { kind: "queued", commandId: other } } } }), TypeError);
  });

  test("RELEASE_LINE_NEWER names the stored stage, this build's line, and the fence", async () => {
    const record = errorRecord(
      { kind: "releaseLineNewer", stored: { kind: "migrating", from: 1, to: 2 }, ownLine: 1, seen: { kind: "fenceAnswered" } },
      "USABLE_NOTHING_WRITTEN",
      "NEVER",
    );

    const error = errorOf((await sendIn({ script: { answer: { kind: "record", record: { kind: "failed", error: record } } } })).sent);

    assert.deepEqual(error, {
      kind: "releaseLineNewer",
      code: "RELEASE_LINE_NEWER",
      message: record.message,
      transactionAfter: "USABLE_NOTHING_WRITTEN",
      retry: "NEVER",
      stored: { kind: "migrating", from: 1, to: 2 },
      ownLine: 1,
      seen: { kind: "fenceAnswered" },
    });
  });

  test("RELEASE_LINE_SUPERSEDED names this build's line, the target line, and the fence", async () => {
    const record = errorRecord(
      { kind: "releaseLineSuperseded", ownLine: 1, toLine: 2, seen: { kind: "fenceAnswered" } },
      "USABLE_NOTHING_WRITTEN",
      "NEVER",
    );

    const error = errorOf((await sendIn({ script: { answer: { kind: "record", record: { kind: "failed", error: record } } } })).sent);

    assert.deepEqual(error, {
      kind: "releaseLineSuperseded",
      code: "RELEASE_LINE_SUPERSEDED",
      message: record.message,
      transactionAfter: "USABLE_NOTHING_WRITTEN",
      retry: "NEVER",
      ownLine: 1,
      toLine: 2,
      seen: { kind: "fenceAnswered" },
    });
  });

  test("RELEASE_LINE_NOT_YET_ADVANCED is retried after the line settles", async () => {
    const record = errorRecord(
      { kind: "releaseLineNotYetAdvanced", stored: { kind: "settled", line: 1 }, ownLine: 2 },
      "USABLE_NOTHING_WRITTEN",
      "AFTER_LINE_SETTLES",
    );

    const error = errorOf((await sendIn({ script: { answer: { kind: "record", record: { kind: "failed", error: record } } } })).sent);

    assert.equal(error.kind, "releaseLineNotYetAdvanced");
    assert.equal(error.kind === "releaseLineNotYetAdvanced" ? error.retry : "", "AFTER_LINE_SETTLES");
  });

  test("RELEASE_LINE_NOT_YET_ADVANCED reads the failure record once, with the stored stage; no record: the refusal stands", async () => {
    const stored = { kind: "migrating", from: 1, to: 2 } as const;
    const record = errorRecord(
      { kind: "releaseLineNotYetAdvanced", stored, ownLine: 2 },
      "USABLE_NOTHING_WRITTEN",
      "AFTER_LINE_SETTLES",
    );

    const { sent, calls } = await sendIn({
      script: { answer: { kind: "record", record: { kind: "failed", error: record } }, lineRecord: { kind: "refusalStands" } },
    });
    const error = errorOf(sent);

    assert.deepEqual(calls.lineRecords, [stored]);
    assert.equal(error.kind, "releaseLineNotYetAdvanced");
    assert.equal(error.code, "RELEASE_LINE_NOT_YET_ADVANCED");
  });

  test("RELEASE_LINE_NOT_YET_ADVANCED with a recorded failed migration is RELEASE_LINE_MIGRATION_FAILED, nothing written, never retried", async () => {
    const stored = { kind: "migrating", from: 1, to: 2 } as const;
    const notYet = errorRecord(
      { kind: "releaseLineNotYetAdvanced", stored, ownLine: 2 },
      "USABLE_NOTHING_WRITTEN",
      "AFTER_LINE_SETTLES",
    );

    const failed = errorRecord(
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

    const { sent, calls } = await sendIn({
      script: {
        answer: { kind: "record", record: { kind: "failed", error: notYet } },
        lineRecord: { kind: "failed", error: failed },
      },
    });

    assert.deepEqual(errorOf(sent), {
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

    assert.deepEqual(calls.lineRecords, [stored]);
  });

  test("an error that is not RELEASE_LINE_NOT_YET_ADVANCED reads no failure record", async () => {
    const record = errorRecord({ kind: "rowRefused", database: "core", detail: "d" }, "MAY_HAVE_WRITTEN", "NEVER");
    const { calls } = await sendIn({ script: { answer: { kind: "record", record: { kind: "failed", error: record } } } });

    assert.deepEqual(calls.lineRecords, []);
  });

  test("OTHER_INSTALLATION is TRANSACTION_ON_OTHER_DATABASE with the expected and the found id", async () => {
    const record = errorRecord(
      {
        kind: "transactionOnOtherDatabase",
        database: "core",
        expectedInstallationId: INSTALLATION_ID,
        found: { kind: "recorded", installationId: HOLDER_TASK_ID },
      },
      "USABLE_NOTHING_WRITTEN",
      "NEVER",
    );

    const error = errorOf((await sendIn({ script: { recheck: { kind: "refusalStands" }, answer: { kind: "record", record: { kind: "failed", error: record } } } })).sent);

    assert.equal(error.kind, "transactionOnOtherDatabase");
    assert.deepEqual(error.kind === "transactionOnOtherDatabase" ? error.found : {}, {
      kind: "recorded",
      installationId: HOLDER_TASK_ID,
    });
  });

  test("a row outside the contract is ROW_REFUSED, and the statement may have written", async () => {
    const record = errorRecord({ kind: "rowRefused", database: "core", detail: "outcome \"LATER\"" }, "MAY_HAVE_WRITTEN", "NEVER");
    const error = errorOf((await sendIn({ script: { answer: { kind: "record", record: { kind: "failed", error: record } } } })).sent);

    assert.equal(error.kind, "rowRefused");
    assert.equal(error.kind === "rowRefused" ? error.transactionAfter : "", "MAY_HAVE_WRITTEN");
  });

});

/** The id that the handle read again after an installation reset. */
const RESET_INSTALLATION_ID = "0190a5b2-7c3d-7e4f-8a9b-0c1d2e3f4a62";

/** The statement of the same send on the id after a reset. */
const AGAIN_STATEMENT: CallerStatementRecord = { ...STATEMENT, name: "send_in_again" };

describe("a send whose statement found another installation id", () => {
  const sendAgain: SendInRecheckRecord = { kind: "sendAgain", statement: AGAIN_STATEMENT, installationId: RESET_INSTALLATION_ID };

  async function sendWithStatements(script: CoreScript): Promise<{
    readonly sent: Sent;
    readonly statements: string[];
    readonly calls: ReturnType<typeof sendInHarness>["calls"];
  }> {
    const { context, calls } = sendInHarness({ script });
    const { transaction, ran } = fakeTransaction();
    const outcome = await sendTaskIn<null, never>(context, { transaction, database: "core" }, receipt, { orderId: 42 }, {});

    const sent: Sent = outcome.ok ? { ok: true, commandId: outcome.value.commandId.text } : { ok: false, error: outcome.error };

    return { sent, statements: ran.map((statement) => statement.name), calls };
  }

  test("a reset: the same send runs once more in the same transaction on the new id, and is Queued", async () => {
    const { sent, statements, calls } = await sendWithStatements({
      answer: OTHER_INSTALLATION_ANSWER,
      secondAnswer: { kind: "record", record: QUEUED },
      recheck: sendAgain,
    });

    assert.ok(sent.ok);
    assert.deepEqual(statements, ["send_in", "send_in_again"]);
    assert.equal(calls.rechecks.length, 1);
    assert.deepEqual(calls.rechecks[0]?.found, { kind: "recorded", installationId: HOLDER_TASK_ID });
    assert.equal(calls.answers.length, 2);
    assert.equal(calls.answers[0]?.installationId, INSTALLATION_ID);
    assert.equal(calls.answers[1]?.installationId, RESET_INSTALLATION_ID);
  });

  test("a second reset in the same call is TRANSACTION_ON_OTHER_DATABASE, and the recheck ran once", async () => {
    const { sent, statements, calls } = await sendWithStatements({
      answer: OTHER_INSTALLATION_ANSWER,
      secondAnswer: OTHER_INSTALLATION_ANSWER,
      recheck: sendAgain,
    });

    assert.equal(errorOf(sent).kind, "transactionOnOtherDatabase");
    assert.deepEqual(statements, ["send_in", "send_in_again"]);
    assert.equal(calls.rechecks.length, 1);
  });

  test("a handle whose database does not hold the found id: the first error stands, and one statement ran", async () => {
    const { sent, statements, calls } = await sendWithStatements({
      answer: OTHER_INSTALLATION_ANSWER,
      recheck: { kind: "refusalStands" },
    });

    const error = errorOf(sent);

    assert.equal(error.kind, "transactionOnOtherDatabase");
    assert.equal(error.kind === "transactionOnOtherDatabase" ? error.transactionAfter : "", "USABLE_NOTHING_WRITTEN");
    assert.deepEqual(statements, ["send_in"]);
    assert.equal(calls.rechecks.length, 1);
  });

  test("a recheck that cannot read the id is HANDLE_CONNECT_FAILED, and one statement ran", async () => {
    const failed = errorRecord(
      {
        kind: "handleConnectFailed",
        cause: { kind: "connection", subject: "send_in", message: "connection refused", retryable: true },
      },
      "UNCHANGED",
      "WHEN_CAUSE_CLEARS",
    );

    const { sent, statements } = await sendWithStatements({
      answer: OTHER_INSTALLATION_ANSWER,
      recheck: { kind: "failed", error: failed },
    });

    const error = errorOf(sent);

    assert.equal(error.kind, "handleConnectFailed");
    assert.equal(error.kind === "handleConnectFailed" ? error.retry : "", "WHEN_CAUSE_CLEARS");
    assert.deepEqual(statements, ["send_in"]);
  });

  test("another first error asks for no recheck", async () => {
    const conflict = errorRecord(
      { kind: "refused", commandId: TASK_ID, refusal: { kind: "taskKeyConflict", holderTaskId: HOLDER_TASK_ID } },
      "USABLE_ANSWER_WRITTEN",
      "NEVER",
    );

    const { sent, calls } = await sendWithStatements({ answer: { kind: "record", record: { kind: "failed", error: conflict } } });

    assert.equal(errorOf(sent).kind, "refused");
    assert.equal(calls.rechecks.length, 0);
  });
});

describe("a statement that the caller's driver fails", () => {
  const driverError = Object.assign(new Error("could not serialize access"), { severity: "ERROR", code: "40001" });

  test("the core classifies the SQLSTATE, and STATEMENT_FAILED carries the driver's error", async () => {
    const answer: TransactionAnswer = {
      kind: "result",
      result: { ok: false, error: { kind: "driverFailed", driverError, sqlState: { kind: "database", code: "40001" } } },
    };

    const record = errorRecord(
      { kind: "statementFailed", database: "core", sqlState: { kind: "database", code: "40001" } },
      "ABORTED",
      "WHOLE_TRANSACTION",
    );

    const { sent, calls } = await sendIn({ script: { failure: { kind: "failed", error: record } } }, answer);
    const error = errorOf(sent);

    assert.deepEqual(calls.failures, [{ database: "core", sqlState: { kind: "database", code: "40001" } }]);
    assert.equal(calls.answers.length, 0);
    assert.equal(error.kind, "statementFailed");
    assert.equal(error.kind === "statementFailed" ? error.driverError : undefined, driverError);
    assert.equal(error.kind === "statementFailed" ? error.retry : "", "WHOLE_TRANSACTION");
  });

  test("a lost connection goes to the core as connectionLost, and STATEMENT_FAILED takes the core's rule", async () => {
    const lost = Object.assign(new Error("Connection terminated unexpectedly"), { code: "ECONNRESET" });

    const answer: TransactionAnswer = {
      kind: "result",
      result: { ok: false, error: { kind: "driverFailed", driverError: lost, sqlState: { kind: "connectionLost" } } },
    };

    const record = errorRecord(
      { kind: "statementFailed", database: "core", sqlState: { kind: "connectionLost" } },
      "ABORTED",
      "WHOLE_TRANSACTION",
    );

    const { sent, calls } = await sendIn({ script: { failure: { kind: "failed", error: record } } }, answer);
    const error = errorOf(sent);

    assert.deepEqual(calls.failures, [{ database: "core", sqlState: { kind: "connectionLost" } }]);
    assert.ok(error.kind === "statementFailed");
    assert.equal(error.code, "STATEMENT_FAILED");
    assert.deepEqual(error.sqlState, { kind: "connectionLost" });
    assert.equal(error.driverError, lost);
    assert.equal(error.transactionAfter, "ABORTED");
    assert.equal(error.retry, "WHOLE_TRANSACTION");
  });

  test("a record whose core code is not the code of its class is a TypeError", async () => {
    const record = { ...errorRecord({ kind: "rowRefused", database: "core", detail: "outcome" }, "MAY_HAVE_WRITTEN", "NEVER"), code: "REFUSED" as const };

    await assert.rejects(sendIn({ script: { answer: { kind: "record", record: { kind: "failed", error: record } } } }), TypeError);
  });

  test("a missing function or table is HORSIES_SCHEMA_MISSING when the line has not moved", async () => {
    const answer: TransactionAnswer = {
      kind: "result",
      result: { ok: false, error: { kind: "driverFailed", driverError, sqlState: { kind: "database", code: "42883" } } },
    };

    const record = errorRecord({ kind: "horsiesSchemaMissing", database: "core", sqlState: "42883" }, "ABORTED", "NEVER");
    const error = errorOf((await sendIn({ script: { failure: { kind: "failed", error: record } } }, answer)).sent);

    assert.deepEqual(error, {
      kind: "horsiesSchemaMissing",
      code: "HORSIES_SCHEMA_MISSING",
      message: record.message,
      transactionAfter: "ABORTED",
      retry: "NEVER",
      database: "core",
      sqlState: "42883",
    });
  });

  test("a missing function after an advance is RELEASE_LINE_NEWER, seen through the missing function", async () => {
    const answer: TransactionAnswer = {
      kind: "result",
      result: { ok: false, error: { kind: "driverFailed", driverError, sqlState: { kind: "database", code: "42883" } } },
    };

    const record = errorRecord(
      {
        kind: "releaseLineNewer",
        stored: { kind: "settled", line: 2 },
        ownLine: 1,
        seen: { kind: "missingFunction", sqlState: "42883" },
      },
      "ABORTED",
      "NEVER",
    );

    const error = errorOf((await sendIn({ script: { failure: { kind: "failed", error: record } } }, answer)).sent);

    assert.deepEqual(error.kind === "releaseLineNewer" ? error.seen : {}, { kind: "missingFunction", sqlState: "42883" });
  });

  test("a line read that fails after a missing function is RELEASE_LINE_NOT_READ with its cause", async () => {
    const answer: TransactionAnswer = {
      kind: "result",
      result: { ok: false, error: { kind: "driverFailed", driverError, sqlState: { kind: "database", code: "42P01" } } },
    };

    const record = errorRecord(
      {
        kind: "releaseLineNotRead",
        database: "core",
        sqlState: "42P01",
        cause: { kind: "connection", subject: "send_in", message: "connection lost", retryable: true },
      },
      "ABORTED",
      "WHEN_CAUSE_CLEARS",
    );

    const error = errorOf((await sendIn({ script: { failure: { kind: "failed", error: record } } }, answer)).sent);

    assert.equal(error.kind, "releaseLineNotRead");
    assert.deepEqual(error.kind === "releaseLineNotRead" ? error.cause : {}, {
      kind: "coreFailure",
      failure: "connection",
      subject: "send_in",
      message: "connection lost",
      retryable: true,
    });
  });

  test("a throw of the transaction is the driver's failure, with the SQLSTATE of the pg and postgres.js rule", async () => {
    const { calls } = await sendIn({}, { kind: "throw", cause: driverError });

    assert.deepEqual(calls.failures, [{ database: "core", sqlState: { kind: "database", code: "40001" } }]);
  });

  test("a throw of a value that is not an Error did not come from a server reply", async () => {
    const { calls } = await sendIn({}, { kind: "throw", cause: "socket hang up" });

    assert.deepEqual(calls.failures, [{ database: "core", sqlState: { kind: "notADatabaseError" } }]);
  });
});

describe("a caller's connection that cannot hold the statement", () => {
  const cases: readonly [CallerConnectionState, string][] = [
    [{ kind: "idle" }, "NO_OPEN_TRANSACTION"],
    [{ kind: "failedTransaction" }, "FAILED_TRANSACTION"],
    [{ kind: "notConnected" }, "NOT_CONNECTED"],
    [{ kind: "unrecognized", status: "X" }, "NO_OPEN_TRANSACTION"],
    [{ kind: "notATransaction" }, "NO_OPEN_TRANSACTION"],
  ];

  for (const [state, reason] of cases) {
    test(`${state.kind} is TRANSACTION_NOT_USABLE ${reason}, and nothing ran`, async () => {
      const answer: TransactionAnswer = { kind: "result", result: { ok: false, error: { kind: "noOpenTransaction", state } } };
      const { sent, calls } = await sendIn({}, answer);
      const error = errorOf(sent);

      assert.equal(error.kind, "transactionNotUsable");
      assert.equal(error.code, "TRANSACTION_NOT_USABLE");
      assert.equal(error.kind === "transactionNotUsable" ? error.reason : "", reason);
      assert.equal(error.kind === "transactionNotUsable" ? error.transactionAfter : "", "UNCHANGED");
      assert.equal(calls.answers.length + calls.failures.length, 0);
    });
  }

  test("a result in binary format is RESULT_NOT_TEXT, and the statement may have written", async () => {
    const answer: TransactionAnswer = {
      kind: "result",
      result: { ok: false, error: { kind: "resultNotText", column: "outcome", format: "binary" } },
    };

    const error = errorOf((await sendIn({}, answer)).sent);

    assert.equal(error.kind === "transactionNotUsable" ? error.reason : "", "RESULT_NOT_TEXT");
    assert.equal(error.kind === "transactionNotUsable" ? error.transactionAfter : "", "MAY_HAVE_WRITTEN");
  });

  test("a row that the adapter refuses is ROW_REFUSED, and the statement may have written", async () => {
    const answer: TransactionAnswer = { kind: "result", result: { ok: false, error: { kind: "rowRefused", detail: "2 rows" } } };
    const error = errorOf((await sendIn({}, answer)).sent);

    assert.equal(error.kind, "rowRefused");
    assert.equal(error.code, "ROW_REFUSED");
    assert.equal(error.kind === "rowRefused" ? error.transactionAfter : "", "MAY_HAVE_WRITTEN");
  });
});

describe("a send refused before any statement", () => {
  test("an app database that the app does not declare is APP_DATABASE_NOT_DECLARED with the declared names", async () => {
    const { sent, ran, calls } = await sendIn({}, undefined, "billing");

    assert.deepEqual(errorOf(sent), {
      kind: "appDatabaseNotDeclared",
      code: "APP_DATABASE_NOT_DECLARED",
      message: 'the app declares no app database "billing"; it declares ["core"]',
      transactionAfter: "UNCHANGED",
      retry: "NEVER",
      database: "billing",
      declared: ["core"],
    });
    assert.equal(ran + calls.prepares.length, 0);
  });

  test("an app with no app databases refuses every name", async () => {
    const error = errorOf((await sendIn({ appDatabases: NO_APP_DATABASES })).sent);

    assert.equal(error.kind === "appDatabaseNotDeclared" ? error.declared.length : -1, 0);
  });

  test("a task that the app does not list is VALIDATION_FAILED", async () => {
    const { sent, calls } = await sendIn({}, undefined, "core", unlisted);

    assert.equal(errorOf(sent).kind, "validationFailed");
    assert.equal(calls.prepares.length, 0);
  });

  test("a suppressed process is SEND_SUPPRESSED", async () => {
    const error = errorOf((await sendIn({ suppression: { kind: "suppressed", reason: "checkCommand" } })).sent);

    assert.equal(error.kind, "suppressed");
  });

  test("a send that the core's check refuses is its class of the task send catalog, and nothing ran", async () => {
    const { sent, ran } = await sendIn({ script: { prepare: { kind: "refused", error: rawValidationFailed("bad key") } } });

    assert.equal(errorOf(sent).kind, "validationFailed");
    assert.equal(ran, 0);
  });

  test("a handle that cannot give the installation id is HANDLE_CONNECT_FAILED, and nothing ran", async () => {
    const record = errorRecord(
      {
        kind: "handleConnectFailed",
        cause: { kind: "connection", subject: "send_in", message: "connection refused", retryable: true },
      },
      "UNCHANGED",
      "WHEN_CAUSE_CLEARS",
    );

    const { sent, ran } = await sendIn({ script: { prepare: { kind: "failed", error: record } } });
    const error = errorOf(sent);

    assert.equal(error.kind, "handleConnectFailed");
    assert.equal(error.kind === "handleConnectFailed" ? error.retry : "", "WHEN_CAUSE_CLEARS");
    assert.equal(ran, 0);
  });

  test("a name that the sending handle does not declare is APP_DATABASE_NOT_DECLARED, and nothing ran", async () => {
    const record = errorRecord({ kind: "appDatabaseNotDeclared", database: "core", declared: [] }, "UNCHANGED", "NEVER");
    const { sent, ran } = await sendIn({ script: { prepare: { kind: "failed", error: record } } });
    const error = errorOf(sent);

    assert.equal(error.kind, "appDatabaseNotDeclared");
    assert.deepEqual(error.kind === "appDatabaseNotDeclared" ? error.declared : undefined, []);
    assert.equal(ran, 0);
  });

  test("SEAT_RELAY_FULL at the prepare sent nothing", async () => {
    const { sent, ran } = await sendIn({ script: { prepare: RELAY_FULL } });

    assert.equal(errorOf(sent).kind, "seatRelayFull");
    assert.equal(ran, 0);
  });

  test("SEAT_RELAY_FULL at the start sent nothing, and nothing ends", async () => {
    const { sent, ran, calls } = await sendIn({ script: { start: RELAY_FULL } });

    assert.equal(errorOf(sent).kind, "seatRelayFull");
    assert.equal(ran + calls.prepares.length, 0);
    assert.deepEqual(calls.lifecycle, ["start"]);
  });
});

describe("the start and the end of a send", () => {
  const notOpen: TransactionAnswer = { kind: "result", result: { ok: false, error: { kind: "noOpenTransaction", state: { kind: "idle" } } } };

  const driverFailed: TransactionAnswer = {
    kind: "result",
    result: { ok: false, error: { kind: "driverFailed", driverError: new Error("gone"), sqlState: { kind: "notADatabaseError" } } },
  };

  const outcomes: readonly [string, HarnessParts, TransactionAnswer | undefined][] = [
    ["a queued send", {}, undefined],
    ["a prepare that the core refused", { script: { prepare: { kind: "refused", error: rawValidationFailed("bad key") } } }, undefined],
    ["a prepare past the relay's bound", { script: { prepare: RELAY_FULL } }, undefined],
    ["a connection with no open transaction", {}, notOpen],
    ["a failed statement", {}, driverFailed],
  ];

  for (const [name, parts, answer] of outcomes) {
    test(`${name} starts once and ends once`, async () => {
      const { calls } = await sendIn(parts, answer);

      assert.deepEqual(calls.lifecycle, ["start", "end"]);
    });
  }

  test("a throw after the statement ends the send, and the throw reaches the caller", async () => {
    const thrown = new Error("the core stopped");
    const { context, calls } = sendInHarness({ script: { answer: { kind: "throw", cause: thrown } } });
    const { transaction } = fakeTransaction();

    await assert.rejects(sendTaskIn(context, { transaction, database: "core" }, receipt, { orderId: 1 }, {}), thrown);
    assert.deepEqual(calls.lifecycle, ["start", "end"]);
  });
});

describe("the answer of a command", () => {
  const access = { kind: "addon", producer: fakeProducer(), handle: fakeCoreHandle() } as const;
  const commandId = taskSendCommandId<null, never>(TASK_ID, readFormOf(receipt));

  test("commandApplied taskEnqueued gives a handle of the task", async () => {
    const { core, calls } = fakeSendInCore({
      read: { kind: "read", result: { kind: "commandApplied", answer: { kind: "taskEnqueued", taskId: TASK_ID } } },
    });

    const result = await readCommandResult(core, access, commandId);

    assert.deepEqual(calls.reads, [TASK_ID]);
    assert.ok(result.ok && result.value.kind === "commandApplied");
    assert.equal(result.value.answer.kind, "taskEnqueued");
    assert.equal(result.value.answer.handle.taskId, TASK_ID);
  });

  test("commandApplied taskKeyReplayed gives a handle of the first task of the key", async () => {
    const { core } = fakeSendInCore({
      read: { kind: "read", result: { kind: "commandApplied", answer: { kind: "taskKeyReplayed", taskId: HOLDER_TASK_ID } } },
    });

    const result = await readCommandResult(core, access, commandId);

    assert.ok(result.ok && result.value.kind === "commandApplied");
    assert.equal(result.value.answer.kind, "taskKeyReplayed");
    assert.equal(result.value.answer.handle.taskId, HOLDER_TASK_ID);
  });

  test("commandRefused taskKeyConflict names the holder", async () => {
    const { core } = fakeSendInCore({
      read: { kind: "read", result: { kind: "commandRefused", refusal: { kind: "taskKeyConflict", holderTaskId: HOLDER_TASK_ID } } },
    });

    assert.deepEqual(await readCommandResult(core, access, commandId), {
      ok: true,
      value: { kind: "commandRefused", refusal: { kind: "taskKeyConflict", holderTaskId: HOLDER_TASK_ID } },
    });
  });

  test("commandNotRecorded and commandPending are their own answers", async () => {
    for (const kind of ["commandNotRecorded", "commandPending"] as const) {
      const { core } = fakeSendInCore({ read: { kind: "read", result: { kind } } });

      assert.deepEqual(await readCommandResult(core, access, commandId), { ok: true, value: { kind } });
    }
  });

  test("a failed read is READ_FAILED with its cause and its retry rule", async () => {
    const { core } = fakeSendInCore({
      read: {
        kind: "failed",
        code: "READ_FAILED",
        message: "the command read failed",
        retry: "WHEN_CAUSE_CLEARS",
        error: { kind: "readFailed", cause: { kind: "connection", subject: "command_result", message: "lost", retryable: true } },
      },
    });

    const result = await readCommandResult(core, access, commandId);

    assert.ok(!result.ok);
    assert.equal(result.error.kind, "readFailed");
    assert.equal(result.error.code, "READ_FAILED");
    assert.equal(result.error.message, "the command read failed");
    assert.equal(result.error.kind === "readFailed" ? result.error.retry : undefined, "WHEN_CAUSE_CLEARS");
  });

  test("a handle that could not connect is HANDLE_CONNECT_FAILED with the core's retry rule", async () => {
    const { core } = fakeSendInCore({
      read: {
        kind: "failed",
        code: "HANDLE_CONNECT_FAILED",
        message: "the app's handle could not connect",
        retry: "NEVER",
        error: { kind: "handleConnectFailed", cause: { kind: "preconditionFailed", subject: "command_result", message: "closed", retryable: false } },
      },
    });

    const result = await readCommandResult(core, access, commandId);

    assert.ok(!result.ok && result.error.kind === "handleConnectFailed");
    assert.equal(result.error.code, "HANDLE_CONNECT_FAILED");
    assert.equal(result.error.retry, "NEVER");
  });

  test("a read whose core code is not the code of its class is a TypeError", async () => {
    const { core } = fakeSendInCore({
      read: {
        kind: "failed",
        code: "READ_FAILED",
        message: "the answer does not decode",
        retry: "NEVER",
        error: { kind: "answerUnreadable", commandId: TASK_ID, detail: "answer \"LATER\"" },
      },
    });

    await assert.rejects(readCommandResult(core, access, commandId), TypeError);
  });

  test("an unreadable answer is ANSWER_UNREADABLE and not retryable", async () => {
    const { core } = fakeSendInCore({
      read: {
        kind: "failed",
        code: "ANSWER_UNREADABLE",
        message: "the answer does not decode",
        retry: "NEVER",
        error: { kind: "answerUnreadable", commandId: TASK_ID, detail: "answer \"LATER\"" },
      },
    });

    const result = await readCommandResult(core, access, commandId);

    assert.ok(!result.ok && result.error.kind === "answerUnreadable");
    assert.equal(result.error.code, "ANSWER_UNREADABLE");
    assert.equal(result.error.retry, "NEVER");
  });

  test("a command id that no send and no parse made is a TypeError", async () => {
    // SAFETY: a JavaScript caller can pass any value; the test passes a plain object on purpose.
    const forged = { text: TASK_ID, toString: () => TASK_ID } as CommandId<never, never>;

    assert.throws(() => commandKindOf(forged), TypeError);
    await assert.rejects(readCommandResult(fakeSendInCore().core, access, forged), TypeError);
  });
});

describe("the command id of a stored text", () => {
  const form = readFormOf(receipt);

  test("the canonical text of a UUIDv7 is a command id with the same text", () => {
    const parsed = parseTaskSendCommandId(TASK_ID, form);

    assert.ok(parsed.ok);
    assert.equal(parsed.value.text, TASK_ID);
    assert.equal(String(parsed.value), TASK_ID);
    assert.ok(parseCommandIdOf(receipt, TASK_ID).ok);
  });

  test("another form of a UUID is notCanonical", () => {
    assert.deepEqual(parseTaskSendCommandId(TASK_ID.toUpperCase(), form), { ok: false, error: { kind: "notCanonical" } });
    assert.deepEqual(parseTaskSendCommandId(TASK_ID.replaceAll("-", ""), form), { ok: false, error: { kind: "notCanonical" } });
  });

  test("a text that is no UUID is notAUuid", () => {
    assert.deepEqual(parseTaskSendCommandId("order-42", form), { ok: false, error: { kind: "notAUuid" } });
  });

  test("a UUID of another version is notVersion7 with its version", () => {
    assert.deepEqual(parseTaskSendCommandId("6f1c2d3e-4b5a-4c6d-8e7f-0a1b2c3d4e5f", form), {
      ok: false,
      error: { kind: "notVersion7", version: 4 },
    });
  });
});
