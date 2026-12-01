// The public values of the records that the addon gives: the outcome and the errors of a rerun in the app's
// transaction and their causes, and the caller statement and row in text form.

import type { CoreFailure } from "../_catalog/error_detail.ts";
import { RerunErrorCode } from "../_catalog/history.ts";
import { type TaskId, taskIdFromCore } from "../contract/ids.ts";
import { unreachable } from "../native/call/never.ts";
import { coreFailureOf } from "../send/catalog-value.ts";
import type {
  AppRerunFailure,
  CallerRowArg,
  CallerStatementRecord,
  RerunOutcomeRecord,
  SqlTextValue,
} from "../native/facades/rerun.ts";
import type { CallerRow, CallerStatement, SqlText } from "../caller/caller.ts";
import { contractViolation, invalidPolicy, type RerunError, type RerunStepRefused } from "./errors.ts";
import type { RerunOutcome } from "./types.ts";

/** The public outcome of an outcome record: the same fields, each id as a `TaskId`. Pure. */
export function rerunOutcome(record: RerunOutcomeRecord): RerunOutcome {
  const id = (text: string): TaskId => taskIdFromCore(text, "rerun");

  switch (record.kind) {
    case "enqueued":
      return {
        kind: "enqueued",
        newTaskId: id(record.newTaskId),
        sourceTaskId: id(record.sourceTaskId),
        rerunRootTaskId: id(record.rerunRootTaskId),
      };
    case "sourceLive":
      return { kind: "sourceLive", sourceTaskId: id(record.sourceTaskId) };
    case "sourceAbsent":
      return { kind: "sourceAbsent", sourceTaskId: id(record.sourceTaskId), reason: record.reason };
    case "sourceCorrupt":
      return { kind: "sourceCorrupt", sourceTaskId: id(record.sourceTaskId), detail: record.detail };
    case "notEligible":
      return { kind: "notEligible", sourceTaskId: id(record.sourceTaskId), reason: record.reason };
    case "inputUnavailable":
      return { kind: "inputUnavailable", sourceTaskId: id(record.sourceTaskId), disposition: record.disposition };
    case "inputCorrupt":
      return { kind: "inputCorrupt", sourceTaskId: id(record.sourceTaskId), detail: record.detail };
    case "keyConflict":
      return { kind: "keyConflict", sourceTaskId: id(record.sourceTaskId), ownerTaskId: id(record.ownerTaskId) };
    case "keyReplay":
      return { kind: "keyReplay", existingTaskId: id(record.existingTaskId) };
    default:
      return unreachable(record);
  }
}

/** The public error of a failure of the rerun in the app's transaction. Pure. */
export function appRerunError(failure: AppRerunFailure): RerunError {
  switch (failure.code) {
    case RerunErrorCode.CONNECT_FAILED: {
      const cause = coreFailureOf(failure.cause);

      return { kind: "connectFailed", code: failure.code, retryable: failureRetryable(cause), message: failure.message, cause };
    }

    case RerunErrorCode.FAMILY_CHECK_FAILED: {
      const cause = coreFailureOf(failure.cause);

      return {
        kind: "familyCheckFailed",
        code: failure.code,
        retryable: failureRetryable(cause),
        message: failure.message,
        cause,
      };
    }

    case RerunErrorCode.STATEMENT_FAILED: {
      const cause = coreFailureOf(failure.cause);

      return {
        kind: "statementFailed",
        code: RerunErrorCode.STATEMENT_FAILED,
        retryable: failureRetryable(cause),
        message: failure.message,
        stateAfter: failure.outcome,
        cause,
      };
    }

    case RerunErrorCode.INVALID_POLICY:
      return invalidPolicy(failure.message);
    case RerunErrorCode.CLASS_NOT_REGISTERED:
    case RerunErrorCode.IDEMPOTENCY_KEY_REFUSED:
    case RerunErrorCode.VALIDATION_FAILED:
    case RerunErrorCode.CLIENT_FAMILY_MISMATCH:
    case RerunErrorCode.UNKNOWN_STORED_FAMILY:
    case RerunErrorCode.RETRY_CODE_NOT_DECLARED:
    case RerunErrorCode.TASK_NOT_REGISTERED:
    case RerunErrorCode.CONTRACT_VIOLATION:
      return stepRefused(failure);
    default:
      return unreachable(failure);
  }
}

/** A failure of the rerun in the app's transaction that refuses a step: nothing is written. */
type StepRefusal = Extract<AppRerunFailure, { readonly code: RerunStepRefused["code"] }>;

/** The public error of a refusal of the rerun steps. Nothing is retryable: nothing is written. Pure. */
function stepRefused(refusal: StepRefusal): RerunStepRefused {
  switch (refusal.code) {
    case RerunErrorCode.CLASS_NOT_REGISTERED:
      return {
        kind: "classNotRegistered",
        code: refusal.code,
        retryable: false,
        message: refusal.message,
        classKey: refusal.classKey,
      };
    case RerunErrorCode.CLIENT_FAMILY_MISMATCH:
      return {
        kind: "clientFamilyMismatch",
        code: refusal.code,
        retryable: false,
        message: refusal.message,
        stored: refusal.stored,
      };
    case RerunErrorCode.UNKNOWN_STORED_FAMILY:
      return {
        kind: "unknownStoredFamily",
        code: refusal.code,
        retryable: false,
        message: refusal.message,
        stored: refusal.stored,
      };
    case RerunErrorCode.RETRY_CODE_NOT_DECLARED:
      return {
        kind: "retryCodeNotDeclared",
        code: refusal.code,
        retryable: false,
        message: refusal.message,
        taskName: refusal.taskName,
        retryCode: refusal.retryCode,
      };
    case RerunErrorCode.TASK_NOT_REGISTERED:
      return {
        kind: "taskNotRegistered",
        code: refusal.code,
        retryable: false,
        message: refusal.message,
        taskName: refusal.taskName,
      };
    case RerunErrorCode.IDEMPOTENCY_KEY_REFUSED:
      return { kind: "idempotencyKeyRefused", code: refusal.code, retryable: false, message: refusal.message };
    case RerunErrorCode.VALIDATION_FAILED:
      return { kind: "validationFailed", code: refusal.code, retryable: false, message: refusal.message };
    case RerunErrorCode.CONTRACT_VIOLATION:
      return contractViolation(refusal.message);
    default:
      return unreachable(refusal);
  }
}

/** Whether the cause may clear. A contract violation never clears. Pure. */
function failureRetryable(failure: CoreFailure): boolean {
  switch (failure.failure) {
    case "server":
    case "connection":
    case "preconditionFailed":
      return failure.retryable;
    case "contractViolation":
      return false;
    default:
      return unreachable(failure);
  }
}

/** The public statement of a statement record. Pure. */
export function callerStatement(record: CallerStatementRecord): CallerStatement {
  return {
    name: record.name,
    sql: record.sql,
    parameters: record.parameters.map(sqlText),
    columns: record.columns.map((column) => ({ name: column.name, type: column.valueType })),
  };
}

/** The text of one SQL value. Pure. */
function sqlText(value: SqlTextValue): SqlText {
  switch (value.kind) {
    case "text":
      return value.text;
    case "null":
      return null;
    default:
      return unreachable(value);
  }
}

/** The row record of a caller row. Pure. */
export function callerRowArg(row: CallerRow): CallerRowArg {
  return { cells: row.cells.map((cell): SqlTextValue => (cell === null ? { kind: "null" } : { kind: "text", text: cell })) };
}
