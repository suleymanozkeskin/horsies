// The errors of a rerun in the app's transaction (`RerunError`): a closed union told apart by `kind`, the code in
// `code` in camelCase. The refusals of the command and the policy, the family values and the stored family are shared
// with the errors of a rerun in the caller's transaction (`rerun-in-errors.ts`).

import type { CoreFailure } from "../_catalog/error_detail.ts";
import { RerunErrorCode } from "../_catalog/history.ts";
import type { ClientFamily } from "../_catalog/send_in.ts";
import type { SeatRelayFull } from "../seats/relay-full.ts";

/** The app's handle could not connect, install the schema, or open its closed pools again. Nothing ran. */
export interface RerunConnectFailed {
  readonly kind: "connectFailed";
  readonly code: typeof RerunErrorCode.CONNECT_FAILED;
  readonly retryable: boolean;
  readonly message: string;
  readonly cause: CoreFailure;
}

/** Whether a failed statement of the app's transaction may have committed the rerun. */
export type RerunStatementOutcome = "notCommitted" | "unknown";

/**
 * A statement of the app's transaction failed. `stateAfter` is `notCommitted`, or `unknown` when the
 * reply to `COMMIT` was lost: then a keyed rerun sent again answers `keyReplay` if the first one
 * committed.
 */
export interface RerunStatementFailed {
  readonly kind: "statementFailed";
  readonly code: typeof RerunErrorCode.STATEMENT_FAILED;
  readonly retryable: boolean;
  readonly message: string;
  readonly stateAfter: RerunStatementOutcome;
  readonly cause: CoreFailure;
}

/** The check of the database's client family could not read the family row. Nothing was read or written. */
export interface RerunFamilyCheckFailed {
  readonly kind: "familyCheckFailed";
  readonly code: typeof RerunErrorCode.FAMILY_CHECK_FAILED;
  readonly retryable: boolean;
  readonly message: string;
  readonly cause: CoreFailure;
}

/** The command breaks a rule of its fields. Nothing ran. */
export interface RerunInvalidCommand {
  readonly kind: "invalidCommand";
  readonly code: typeof RerunErrorCode.INVALID_COMMAND;
  readonly retryable: false;
  readonly message: string;
}

/** The policy breaks a rule of its fields. Nothing ran. */
export interface RerunInvalidPolicy {
  readonly kind: "invalidPolicy";
  readonly code: typeof RerunErrorCode.INVALID_POLICY;
  readonly retryable: false;
  readonly message: string;
}

/** The retention class of the new task has no class row: register its period first. Nothing is written. */
export interface RerunClassNotRegistered {
  readonly kind: "classNotRegistered";
  readonly code: typeof RerunErrorCode.CLASS_NOT_REGISTERED;
  readonly retryable: false;
  readonly message: string;
  readonly classKey: string;
}

/** The idempotency key is not valid: empty, or more than 255 UTF-8 bytes. Nothing is written. */
export interface RerunIdempotencyKeyRefused {
  readonly kind: "idempotencyKeyRefused";
  readonly code: typeof RerunErrorCode.IDEMPOTENCY_KEY_REFUSED;
  readonly retryable: false;
  readonly message: string;
}

/**
 * The stored retry list of the source names the custom code `retryCode`, and the app's contract for the task `taskName`
 * does not declare it: the new task would not retry on it. Nothing is written. The same call meets it again until the
 * contract declares the code in `errorCodes`.
 */
export interface RerunRetryCodeNotDeclared {
  readonly kind: "retryCodeNotDeclared";
  readonly code: typeof RerunErrorCode.RETRY_CODE_NOT_DECLARED;
  readonly retryable: false;
  readonly message: string;
  readonly taskName: string;
  readonly retryCode: string;
}

/**
 * The stored retry list of the source names a custom code, and the app does not list the task `taskName`, so the code
 * cannot be checked. Nothing is written. The same call meets it again until the app lists the task's contract.
 */
export interface RerunTaskNotRegistered {
  readonly kind: "taskNotRegistered";
  readonly code: typeof RerunErrorCode.TASK_NOT_REGISTERED;
  readonly retryable: false;
  readonly message: string;
  readonly taskName: string;
}

/** The core refused the rerun for a failed check, here the mint of the new task's id. Nothing is written. */
export interface RerunValidationFailed {
  readonly kind: "validationFailed";
  readonly code: typeof RerunErrorCode.VALIDATION_FAILED;
  readonly retryable: false;
  readonly message: string;
}

/** A client family, by its stored value: the generated catalog `ClientFamily`. */
export type RerunClientFamily = ClientFamily;

/** What the database records about the client family that installed it. */
export type RerunStoredFamily =
  | { readonly kind: "recorded"; readonly family: RerunClientFamily }
  | { readonly kind: "notRecorded" };

/** Another client family installed the database, or it records none. Nothing is written. */
export interface RerunClientFamilyMismatch {
  readonly kind: "clientFamilyMismatch";
  readonly code: typeof RerunErrorCode.CLIENT_FAMILY_MISMATCH;
  readonly retryable: false;
  readonly message: string;
  readonly stored: RerunStoredFamily;
}

/** The family row holds a value that is not a client family: corrupt stored data. Nothing is written. */
export interface RerunUnknownStoredFamily {
  readonly kind: "unknownStoredFamily";
  readonly code: typeof RerunErrorCode.UNKNOWN_STORED_FAMILY;
  readonly retryable: false;
  readonly message: string;
  readonly stored: string;
}

/** A row or stored data broke the rerun's contract. Nothing committed; the same call meets it again. */
export interface RerunContractViolation {
  readonly kind: "contractViolation";
  readonly code: typeof RerunErrorCode.CONTRACT_VIOLATION;
  readonly retryable: false;
  readonly message: string;
}

/** A refusal of the command or the policy, before any call. */
export type RerunRequestRefused = RerunInvalidCommand | RerunInvalidPolicy;

/** A refusal of the rerun steps: nothing is written. */
export type RerunStepRefused =
  | RerunClassNotRegistered
  | RerunIdempotencyKeyRefused
  | RerunValidationFailed
  | RerunClientFamilyMismatch
  | RerunUnknownStoredFamily
  | RerunRetryCodeNotDeclared
  | RerunTaskNotRegistered
  | RerunContractViolation;

/**
 * Why a rerun in the app's transaction failed. `SEAT_RELAY_FULL` comes in a `SHARED_THREAD` body only: the seat relay
 * held its bound and sent nothing.
 */
export type RerunError =
  | RerunConnectFailed
  | RerunStatementFailed
  | RerunFamilyCheckFailed
  | RerunRequestRefused
  | RerunStepRefused
  | SeatRelayFull;

/** The refusal of a command field. Pure. */
export function invalidCommand(message: string): RerunInvalidCommand {
  return { kind: "invalidCommand", code: RerunErrorCode.INVALID_COMMAND, retryable: false, message };
}

/** The refusal of a policy field. Pure. */
export function invalidPolicy(message: string): RerunInvalidPolicy {
  return { kind: "invalidPolicy", code: RerunErrorCode.INVALID_POLICY, retryable: false, message };
}

/** The contract violation of a row. Pure. */
export function contractViolation(message: string): RerunContractViolation {
  return { kind: "contractViolation", code: RerunErrorCode.CONTRACT_VIOLATION, retryable: false, message };
}
