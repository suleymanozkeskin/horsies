// The errors of a send: the task send catalog of the core, generated (`src/_catalog/task_send_errors.ts`), told apart
// by `kind`. The errors that `resend` takes carry the contract's types and hold the prepared payload in a member that
// is not enumerable, so `JSON.stringify` of an error never holds the input.

import type { CoreCause, NoCause } from "../_catalog/error_detail.ts";
import {
  type NativeTaskSendCoreError,
  type TaskSendCoreError,
  taskSendCoreErrorFromNative,
  type TaskSendEnqueueFailed,
  type TaskSendIdempotencyKeyConflict,
  type TaskSendPayloadMismatch,
  type TaskSendPayloadTooLarge,
  type TaskSendReleaseLineMigrationFailed,
  type TaskSendReleaseLineNewer,
  type TaskSendReleaseLineNotYetAdvanced,
  type TaskSendReleaseLineSuperseded,
  type TaskSendSuppressed,
  type TaskSendValidationFailed,
} from "../_catalog/task_send_errors.ts";
import type { RawCatalogError } from "../native/values/records.ts";
import type { SeatRelayFull } from "../seats/relay-full.ts";
import { nativeCatalogValue } from "./catalog-value.ts";

/** Type-only key of the types of a sent task. It does not exist at run time. */
export declare const sentTypes: unique symbol;

/** The output and code types of the task of a send error. */
export type SentTypes<O, E extends string> = { readonly output: O; readonly code: E };

/** A send error that carries the types of its task, for the handle that `resend` gives. */
export type WithSentTypes<V, O, E extends string> = V & { readonly [sentTypes]?: SentTypes<O, E> };

/**
 * A send error that `resend` takes: the row may or may not exist (`ENQUEUE_FAILED`), or the database does not admit
 * the release line of this build yet (`RELEASE_LINE_NOT_YET_ADVANCED`; nothing was written, and the resend succeeds
 * after the advance settles). It leaves out `IDEMPOTENCY_KEY_CONFLICT`, `RELEASE_LINE_NEWER`,
 * `RELEASE_LINE_SUPERSEDED` and `RELEASE_LINE_MIGRATION_FAILED` (`retryable: false`): a repeat of the same send does
 * not complete either.
 */
export type RetryableSendError<O, E extends string> = WithSentTypes<
  TaskSendEnqueueFailed | TaskSendReleaseLineNotYetAdvanced,
  O,
  E
>;

/** A send error of the task send catalog, or the seat relay at its bound. */
export type SendFailure =
  | TaskSendSuppressed
  | TaskSendValidationFailed
  | TaskSendEnqueueFailed
  | TaskSendPayloadMismatch
  | TaskSendPayloadTooLarge
  | TaskSendIdempotencyKeyConflict
  | TaskSendReleaseLineNewer
  | TaskSendReleaseLineSuperseded
  | TaskSendReleaseLineNotYetAdvanced
  | TaskSendReleaseLineMigrationFailed
  | SeatRelayFull;

/** The error of a send, told apart by `kind`. */
export type TaskSendError<O, E extends string> =
  | TaskSendSuppressed
  | TaskSendValidationFailed
  | TaskSendPayloadMismatch
  | TaskSendPayloadTooLarge
  | TaskSendIdempotencyKeyConflict
  | TaskSendReleaseLineMigrationFailed
  | TaskSendReleaseLineNewer
  | TaskSendReleaseLineSuperseded
  | SeatRelayFull
  | RetryableSendError<O, E>;

/** The public send error of a raw record of the task send catalog. An unknown class throws (a build defect). */
export function sendErrorOfRaw(raw: RawCatalogError): SendFailure {
  // SAFETY: the bridge builds the slots of a task send class from the core's slot list of that class
  // (`ErrorClassValues`), the list from which the codegen renders `NativeTaskSendCoreError`; the generated converter
  // throws for a class name that it does not know.
  return taskSendCoreErrorFromNative(nativeCatalogValue(raw) as unknown as NativeTaskSendCoreError);
}

/** `SEND_SUPPRESSED`: the process does not send now. Nothing is written. Pure. */
export function suppressedError(message: string): TaskSendSuppressed {
  const error = taskSendCoreErrorFromNative({ class: "TaskSendSuppressed", slots: { message } });

  return error.kind === "suppressed" ? error : wrongClass(error);
}

/** `VALIDATION_FAILED`: the send breaks a rule; nothing is written. Pure. */
export function validationFailed(message: string, cause: CoreCause | NoCause): TaskSendValidationFailed {
  const error = taskSendCoreErrorFromNative({ class: "TaskSendValidationFailed", slots: { message, cause } });

  return error.kind === "validationFailed" ? error : wrongClass(error);
}

/** The cause of a value that a rule of the client refuses (Python's `ValueError`). Pure. */
export function ruleRefused(message: string): CoreCause {
  return Object.freeze({ kind: "ruleRefused", message });
}

/** The cause of a send that the app's state refuses: a task that the app does not list. Pure. */
export function preconditionFailed(message: string): CoreCause {
  return Object.freeze({
    kind: "coreFailure",
    failure: "preconditionFailed",
    subject: "send",
    message,
    retryable: false,
  });
}

function wrongClass(error: TaskSendCoreError): never {
  throw new TypeError(`taskSendCoreErrorFromNative: the converter gave the kind ${error.kind} for another class`);
}
