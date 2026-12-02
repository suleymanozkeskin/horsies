// The harness of the send-in and rerun-in tests: a send context with a fake producer, a fake send-in core that answers
// from a script and records each call (and each start and end of a send or a rerun), the fake addon calls of a main
// thread, and a fake caller transaction that answers from a script and records each statement.

import assert from "node:assert/strict";

import { checkContractList, contractLookup } from "../../../horsies/src/app/contract-list.ts";
import { NO_OP_OBSERVER } from "../../../horsies/src/app/observers.ts";
import { SuppressionState, type SendSuppression } from "../../../horsies/src/app/suppression.ts";
import type { CallerQueryFailure, CallerRow, CallerStatement, CallerTransaction } from "../../../horsies/src/caller/caller.ts";
import { parseKeyHorizon } from "../../../horsies/src/config/key-horizon.ts";
import { defineTask } from "../../../horsies/src/contract/public.ts";
import type { CallerStatementRecord } from "../../../horsies/src/native/facades/rerun.ts";
import type { EnqueueRequest } from "../../../horsies/src/native/sends/addon.ts";
import type {
  CommandRead,
  ReleaseLineStageRecord,
  SendInAnswerRecord,
  SendInErrorRecord,
  SendInLineRecord,
  SendInPreparation,
  SendInRecheckRecord,
  SqlStateRecord,
} from "../../../horsies/src/native/sends/send-in.ts";
import type {
  RerunCommandRead,
  RerunInAnswerRecord,
  RerunInDecision,
  RerunInErrorRecord,
  RerunInFacts,
  RerunInLineRecord,
  RerunInPreparation,
} from "../../../horsies/src/native/sends/rerun-in.ts";
import type { TraceArgument } from "../../../horsies/src/native/values/records.ts";
import { AppDatabase, type AppDatabases, parseAppDatabases } from "../../../horsies/src/send-in/app-databases.ts";
import type {
  RerunInFailureRead,
  RerunInOperations,
  RerunInReadRow,
  RerunInRequest,
  RerunInWriteRow,
  SendInAddonCalls,
  SendInCore,
  SendInFailureRead,
  SendInOperations,
  SendInRecheckArgs,
  SendInRow,
} from "../../../horsies/src/send-in/core.ts";
import type { SendInContext } from "../../../horsies/src/send-in/send-in.ts";
import type { SendContext } from "../../../horsies/src/send/send.ts";
import type { SeatRelayFullOutcome } from "../../../horsies/src/seats/relay-full.ts";
import { seatRelayFull } from "../../../horsies/src/seats/relay-full.ts";
import { h } from "../../../horsies/src/wire/public.ts";
import type { Result } from "../../../horsies/src/wire/result.ts";
import { fakeCoreHandle, fakeProducer, SENT_AT_MICROS, TASK_ID } from "../app/support.ts";

/** The task of the tests. */
export const receipt = defineTask({ name: "send_receipt", input: { orderId: h.int() }, output: h.null() });

/** A task that the harness app does not list. */
export const unlisted = defineTask({ name: "unlisted", input: {}, output: h.null() });

/** The installation id that the fake prepare gives. */
export const INSTALLATION_ID = "0190a5b2-7c3d-7e4f-8a9b-0c1d2e3f4a60";

/** The holder of a key in the refusals of the tests. */
export const HOLDER_TASK_ID = "0190a5b2-7c3d-7e4f-8a9b-0c1d2e3f4a61";

/** The trace carrier of the tests. */
export const TRACE: TraceArgument = { kind: "noCarrier" };

/** The statement that the fake prepare gives. */
export const STATEMENT: CallerStatementRecord = {
  name: "send_in",
  sql: "SELECT outcome FROM horsies_send_in($1::integer)",
  parameters: [{ kind: "text", text: "1" }],
  columns: [{ name: "outcome", valueType: "text" }],
};

/** The row that the fake transaction gives by default. */
export const ROW: CallerRow = { cells: ["ENQUEUED"] };

/** The prepared answer of the fake prepare. */
export const PREPARED_SEND_IN: SendInPreparation = { kind: "prepared", statement: STATEMENT, installationId: INSTALLATION_ID };

/** A queued answer of the core. */
export const QUEUED: SendInAnswerRecord = { kind: "queued", commandId: TASK_ID };

/** The core's code of each class of a record (`TaskSendInError::code`). */
export const CODE_OF_DETAIL: { readonly [K in SendInErrorRecord["error"]["kind"]]: SendInErrorRecord["code"] } = {
  appDatabaseNotDeclared: "APP_DATABASE_NOT_DECLARED",
  handleConnectFailed: "HANDLE_CONNECT_FAILED",
  releaseLineNewer: "RELEASE_LINE_NEWER",
  releaseLineSuperseded: "RELEASE_LINE_SUPERSEDED",
  releaseLineNotYetAdvanced: "RELEASE_LINE_NOT_YET_ADVANCED",
  releaseLineMigrationFailed: "RELEASE_LINE_MIGRATION_FAILED",
  transactionOnOtherDatabase: "TRANSACTION_ON_OTHER_DATABASE",
  refused: "REFUSED",
  horsiesSchemaMissing: "HORSIES_SCHEMA_MISSING",
  releaseLineNotRead: "RELEASE_LINE_NOT_READ",
  statementFailed: "STATEMENT_FAILED",
  rowRefused: "ROW_REFUSED",
};

/** A record of a core error with `detail`, `transactionAfter` and `retry`, and the core's code of its class. */
export function errorRecord(
  error: SendInErrorRecord["error"],
  transactionAfter: SendInErrorRecord["transactionAfter"],
  retry: SendInErrorRecord["retry"],
): SendInErrorRecord {
  return { code: CODE_OF_DETAIL[error.kind], message: `core text of ${error.kind}`, transactionAfter, retry, error };
}

/** The answer of the fake core to the row: a record, or a throw (a `CoreError` of the call, a defect). */
export type AnswerScript = { readonly kind: "record"; readonly record: SendInAnswerRecord } | { readonly kind: "throw"; readonly cause: Error };

/** The first answer of a statement that found the installation `HOLDER_TASK_ID`. */
export const OTHER_INSTALLATION_ANSWER: AnswerScript = {
  kind: "record",
  record: {
    kind: "failed",
    error: errorRecord(
      {
        kind: "transactionOnOtherDatabase",
        database: "core",
        expectedInstallationId: INSTALLATION_ID,
        found: { kind: "recorded", installationId: HOLDER_TASK_ID },
      },
      "USABLE_NOTHING_WRITTEN",
      "NEVER",
    ),
  },
};

/** The answers of the fake core to the operations of a rerun. */
export type RerunScript = {
  /** The start of a rerun: a relay at its bound of admitted commands. Without it, the rerun starts. */
  readonly start?: SeatRelayFullOutcome;
  readonly prepare?: RerunInPreparation | SeatRelayFullOutcome;
  readonly decide?: RerunInDecision;
  readonly answer?: RerunInAnswerRecord | { readonly kind: "throw"; readonly cause: Error };
  readonly failure?: RerunInFailureRead;
  /** The answer of the line record read; `refusalStands` when left out. */
  readonly lineRecord?: RerunInLineRecord;
  readonly read?: RerunCommandRead | SeatRelayFullOutcome;
};

/** The answers of the fake core. */
export type CoreScript = {
  /** The start of a send: a relay at its bound of admitted sends. Without it, the send starts. */
  readonly start?: SeatRelayFullOutcome;
  readonly prepare?: SendInPreparation | SeatRelayFullOutcome;
  readonly answer?: AnswerScript;
  /** The answer to the row of the second statement (after a recheck that said `sendAgain`); `answer` when left out. */
  readonly secondAnswer?: AnswerScript;
  /** The answer of the recheck; without it the recheck is a defect of the test. */
  readonly recheck?: SendInRecheckRecord;
  readonly failure?: SendInFailureRead;
  /** The answer of the line record read; `refusalStands` when left out. */
  readonly lineRecord?: SendInLineRecord;
  readonly read?: CommandRead | SeatRelayFullOutcome;
  readonly rerun?: RerunScript;
};

/** The rerun calls that the fake core recorded. */
export type RerunCalls = {
  readonly prepares: RerunInRequest[];
  readonly decides: RerunInReadRow[];
  readonly answers: RerunInWriteRow[];
  readonly failures: { readonly database: string; readonly sqlState: SqlStateRecord }[];
  readonly lineRecords: ReleaseLineStageRecord[];
  readonly reads: string[];
};

/** The calls that the fake core recorded; `lifecycle` holds each start and each end of a send or a rerun, in order. */
export type CoreCalls = {
  readonly lifecycle: ("start" | "startRerun" | "end")[];
  readonly prepares: { readonly request: EnqueueRequest; readonly trace: TraceArgument; readonly database: string }[];
  readonly answers: SendInRow[];
  readonly rechecks: SendInRecheckArgs[];
  readonly failures: { readonly database: string; readonly sqlState: SqlStateRecord }[];
  readonly lineRecords: ReleaseLineStageRecord[];
  readonly reads: string[];
  readonly rerun: RerunCalls;
};

/** The answer of the fake core to the failure of a statement on `database` with `sqlState`. */
function statementFailedRead(database: string, sqlState: SqlStateRecord): SendInFailureRead {
  return { kind: "failed", error: errorRecord({ kind: "statementFailed", database, sqlState }, "ABORTED", "DRIVER_RULE") };
}

/** The operations of one send of the fake core. */
function fakeOperations(script: CoreScript, calls: CoreCalls): SendInOperations {
  return {
    prepare: async (request, trace, database) => {
      calls.prepares.push({ request, trace, database });

      return script.prepare ?? PREPARED_SEND_IN;
    },
    answer: async (row) => {
      calls.answers.push(row);

      const first = script.answer ?? { kind: "record", record: QUEUED };
      const answer = calls.answers.length > 1 ? (script.secondAnswer ?? first) : first;

      if (answer.kind === "throw") {
        throw answer.cause;
      }

      return answer.record;
    },
    recheck: async (row) => {
      calls.rechecks.push(row);

      assert.ok(script.recheck !== undefined, "the test scripted no recheck");

      return script.recheck;
    },
    failure: async (database, sqlState) => {
      calls.failures.push({ database, sqlState });

      return script.failure ?? statementFailedRead(database, sqlState);
    },
    lineRecord: async (stored) => {
      calls.lineRecords.push(stored);

      return script.lineRecord ?? { kind: "refusalStands" };
    },
    end: () => {
      calls.lifecycle.push("end");
    },
  };
}

/** The operations of one rerun of the fake core. */
function fakeRerunOperations(script: RerunScript, calls: CoreCalls): RerunInOperations {
  return {
    prepare: async (request) => {
      calls.rerun.prepares.push(request);

      return script.prepare ?? PREPARED_RERUN;
    },
    decide: async (row) => {
      calls.rerun.decides.push(row);

      return script.decide ?? RERUN_WRITE;
    },
    answer: async (row) => {
      calls.rerun.answers.push(row);

      const answer = script.answer ?? RERUN_QUEUED;

      if (answer.kind === "throw") {
        throw answer.cause;
      }

      return answer;
    },
    failure: async (database, sqlState) => {
      calls.rerun.failures.push({ database, sqlState });

      return script.failure ?? rerunStatementFailedRead(database, sqlState);
    },
    lineRecord: async (stored) => {
      calls.rerun.lineRecords.push(stored);

      return script.lineRecord ?? { kind: "refusalStands" };
    },
    end: () => {
      calls.lifecycle.push("end");
    },
  };
}

/** A send-in core that answers from `script` and records each call. */
export function fakeSendInCore(script: CoreScript = {}): { readonly core: SendInCore; readonly calls: CoreCalls } {
  const calls: CoreCalls = {
    lifecycle: [],
    prepares: [],
    answers: [],
    rechecks: [],
    failures: [],
    lineRecords: [],
    reads: [],
    rerun: { prepares: [], decides: [], answers: [], failures: [], lineRecords: [], reads: [] },
  };

  const send = fakeOperations(script, calls);
  const rerun = fakeRerunOperations(script.rerun ?? {}, calls);

  const core: SendInCore = {
    start: () => {
      calls.lifecycle.push("start");

      return script.start ?? { kind: "started", send };
    },
    startRerun: () => {
      calls.lifecycle.push("startRerun");

      return script.rerun?.start ?? { kind: "started", rerun };
    },
    commandResult: async (commandId) => {
      calls.reads.push(commandId);

      return script.read ?? { kind: "read", result: { kind: "commandNotRecorded" } };
    },
    rerunCommandResult: async (commandId) => {
      calls.rerun.reads.push(commandId);

      return script.rerun?.read ?? { kind: "read", result: { kind: "commandNotRecorded" } };
    },
  };

  return { core, calls };
}

/**
 * The addon calls of a main thread, answered at once: the prepared statement, `QUEUED`, a statement failure, no record;
 * for a rerun the prepared read, the write, `RERUN_QUEUED`, a statement failure, no record.
 */
export function fakeAddonCalls(): SendInAddonCalls {
  return {
    prepare: async () => PREPARED_SEND_IN,
    answer: async () => QUEUED,
    recheck: async () => ({ kind: "refusalStands" }),
    failure: async (database, sqlState) => statementFailedRead(database, sqlState),
    lineRecord: async () => ({ kind: "refusalStands" }),
    commandResult: async () => ({ kind: "read", result: { kind: "commandNotRecorded" } }),
    rerunPrepare: async () => PREPARED_RERUN,
    rerunDecide: async () => RERUN_WRITE,
    rerunAnswer: async () => RERUN_QUEUED,
    rerunFailure: async (database, sqlState) => rerunStatementFailedRead(database, sqlState),
    rerunLineRecord: async () => ({ kind: "refusalStands" }),
    rerunCommandResult: async () => ({ kind: "read", result: { kind: "commandNotRecorded" } }),
  };
}

/** The facts that the fake prepare of a rerun gives: the command id is `TASK_ID`. */
export const RERUN_FACTS: RerunInFacts = { commandId: TASK_ID, installationId: INSTALLATION_ID, sentAtMicros: SENT_AT_MICROS };

/** The first statement of a rerun that the fake prepare gives. */
export const RERUN_READ_STATEMENT: CallerStatementRecord = {
  name: "rerun_in_read",
  sql: "SELECT outcome FROM horsies_rerun_in_read($1::integer)",
  parameters: [{ kind: "text", text: "1" }],
  columns: [{ name: "outcome", valueType: "text" }],
};

/** The second statement of a rerun that the fake decision gives. */
export const RERUN_WRITE_STATEMENT: CallerStatementRecord = {
  name: "rerun_in",
  sql: "SELECT outcome FROM horsies_rerun_in($1::integer)",
  parameters: [{ kind: "text", text: "1" }],
  columns: [{ name: "outcome", valueType: "text" }],
};

/** The prepared answer of the fake prepare of a rerun. */
export const PREPARED_RERUN: RerunInPreparation = { kind: "prepared", statement: RERUN_READ_STATEMENT, facts: RERUN_FACTS };

/** The decision of the fake core: the second statement. */
export const RERUN_WRITE: RerunInDecision = { kind: "write", statement: RERUN_WRITE_STATEMENT };

/** A queued rerun of the core. */
export const RERUN_QUEUED: RerunInAnswerRecord = { kind: "queued", commandId: TASK_ID };

/** The core's code of each class of a rerun record (`RerunInError::code`). */
export const RERUN_CODE_OF_DETAIL: { readonly [K in RerunInErrorRecord["error"]["kind"]]: RerunInErrorRecord["code"] } = {
  appDatabaseNotDeclared: "APP_DATABASE_NOT_DECLARED",
  handleConnectFailed: "HANDLE_CONNECT_FAILED",
  releaseLineNewer: "RELEASE_LINE_NEWER",
  releaseLineSuperseded: "RELEASE_LINE_SUPERSEDED",
  releaseLineNotYetAdvanced: "RELEASE_LINE_NOT_YET_ADVANCED",
  releaseLineMigrationFailed: "RELEASE_LINE_MIGRATION_FAILED",
  transactionOnOtherDatabase: "TRANSACTION_ON_OTHER_DATABASE",
  refused: "REFUSED",
  clientFamilyMismatch: "CLIENT_FAMILY_MISMATCH",
  unknownStoredFamily: "UNKNOWN_STORED_FAMILY",
  idempotencyKeyRefused: "IDEMPOTENCY_KEY_REFUSED",
  retryCodeNotDeclared: "RETRY_CODE_NOT_DECLARED",
  taskNotRegistered: "TASK_NOT_REGISTERED",
  horsiesSchemaMissing: "HORSIES_SCHEMA_MISSING",
  releaseLineNotRead: "RELEASE_LINE_NOT_READ",
  statementFailed: "STATEMENT_FAILED",
  rowRefused: "ROW_REFUSED",
};

/** A record of a core rerun error with `detail`, `transactionAfter` and `retry`, and the core's code of its class. */
export function rerunErrorRecord(
  error: RerunInErrorRecord["error"],
  transactionAfter: RerunInErrorRecord["transactionAfter"],
  retry: RerunInErrorRecord["retry"],
): RerunInErrorRecord {
  return { code: RERUN_CODE_OF_DETAIL[error.kind], message: `core text of ${error.kind}`, transactionAfter, retry, error };
}

/** The answer of the fake core to the failure of a rerun statement on `database` with `sqlState`. */
function rerunStatementFailedRead(database: string, sqlState: SqlStateRecord): RerunInFailureRead {
  return { kind: "failed", error: rerunErrorRecord({ kind: "statementFailed", database, sqlState }, "ABORTED", "DRIVER_RULE") };
}

/** The answer of a fake transaction: a result, or a throw. */
export type TransactionAnswer =
  | { readonly kind: "result"; readonly result: Result<CallerRow, CallerQueryFailure> }
  | { readonly kind: "throw"; readonly cause: unknown };

/** A caller transaction that answers with `answer` and records each statement. */
export function fakeTransaction(
  answer: TransactionAnswer = { kind: "result", result: { ok: true, value: ROW } },
): { readonly transaction: CallerTransaction; readonly ran: CallerStatement[] } {
  const ran: CallerStatement[] = [];

  const transaction: CallerTransaction = {
    queryOne: async (statement) => {
      ran.push(statement);

      if (answer.kind === "throw") {
        throw answer.cause;
      }

      return answer.result;
    },
  };

  return { transaction, ran };
}

/** The app databases of the harness: `core`, in the horsies database. */
export function coreDatabases(): AppDatabases {
  return parseAppDatabases({ core: AppDatabase.sameAsHorsiesDatabase() });
}

/** The parts of a harness. */
export type HarnessParts = {
  readonly script?: CoreScript;
  readonly suppression?: SendSuppression;
  readonly appDatabases?: AppDatabases;
  /** The trace carrier of the caller's active context; `TRACE` when left out. */
  readonly activeCarrier?: () => TraceArgument;
};

/** A send-in context of the listed task `receipt`, with a fake core. */
export function sendInHarness(parts: HarnessParts = {}): { readonly context: SendInContext; readonly calls: CoreCalls } {
  const list = checkContractList([receipt], { kind: "default" });

  assert.deepEqual(list.refusals, []);

  const horizon = parseKeyHorizon(Temporal.Duration.from({ days: 1 }));

  assert.ok(horizon.ok);

  const send: SendContext = {
    contracts: contractLookup(list.entries),
    resendOnTransientError: false,
    keyHorizon: horizon.value,
    core: { kind: "addon", producer: fakeProducer(), handle: fakeCoreHandle() },
    observer: NO_OP_OBSERVER,
    suppression: new SuppressionState(parts.suppression ?? { kind: "open" }, () => undefined),
    pause: async () => {},
    now: () => Temporal.Instant.fromEpochNanoseconds(SENT_AT_MICROS * 1000n),
  };

  const { core, calls } = fakeSendInCore(parts.script);

  const context: SendInContext = {
    send,
    appDatabases: parts.appDatabases ?? coreDatabases(),
    core,
    activeCarrier: parts.activeCarrier ?? (() => TRACE),
  };

  return { context, calls };
}

/** A request of a send, as the prepare of a plain send gives it. */
export const REQUEST: EnqueueRequest = {
  taskId: TASK_ID,
  taskName: "send_receipt",
  queueName: "default",
  priority: 100,
  inputJson: '{"orderId":1}',
  sentAtMicros: SENT_AT_MICROS,
  deadline: { kind: "noDeadline" },
  delay: { kind: "noDelay" },
  taskOptions: { kind: "none" },
  idempotencyKey: { kind: "unkeyed" },
  retention: { kind: "forever" },
};

/** The row answer of `REQUEST`. */
export const SEND_IN_ROW: SendInRow = {
  request: REQUEST,
  trace: TRACE,
  installationId: INSTALLATION_ID,
  database: "core",
  row: { cells: [{ kind: "text", text: "ENQUEUED" }] },
};

/** The relay at its bound. */
export const RELAY_FULL: SeatRelayFullOutcome = { kind: "seatRelayFull", error: seatRelayFull("the relay holds its bound; retry") };
