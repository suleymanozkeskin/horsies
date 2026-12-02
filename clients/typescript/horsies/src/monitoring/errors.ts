// The error unions of the monitoring reads, the health reads, the cancel and the schema install.
//
// - The core catalog errors come from the generated converters (`monitoring_errors.ts`, `broker_errors.ts`).
// - `invalidInput` (`INVALID_INPUT`) is one variant per union: an argument that the call refuses before any connect.
//   Nothing ran. A monitoring read gives `QueryRefused` (the field and the rule). A health read gives
//   `HealthInputRefused` (the read and the cause), for the client's own check of a worker id and for the core's check of
//   a count, a wait or a threshold alike.
// - `SEAT_RELAY_FULL` comes in a `SHARED_THREAD` body only: the seat relay held its bound and sent nothing.
// - Each health read, and the schema install, lists only the database codes that the call can give. A code outside the
//   list is a defect of the core: it crashes loud.

import type {
  DatabaseCoreError,
  DatabaseListenerDisabled,
  DatabaseOperationFailed,
  DatabaseReleaseLineMigrationFailed,
  DatabaseReleaseLineNewer,
  DatabaseReleaseLineNotYetAdvanced,
  DatabaseReleaseLineSuperseded,
  NativeDatabaseCoreError,
} from "../_catalog/broker_errors.ts";
import { databaseCoreErrorFromNative } from "../_catalog/broker_errors.ts";
import { MonitoringQueryRefusalCode } from "../_catalog/monitoring.ts";
import type {
  MonitoringQueryCoreError,
  NativeMonitoringQueryCoreError,
  NativeTaskActionCoreError,
  TaskActionCoreError,
} from "../_catalog/monitoring_errors.ts";
import { monitoringQueryCoreErrorFromNative, taskActionCoreErrorFromNative } from "../_catalog/monitoring_errors.ts";
import { raiseDefect } from "../native/call/defect.ts";
import { unreachable } from "../native/call/never.ts";
import { nativeCatalogValue } from "../send/catalog-value.ts";
import type { RawCatalogError } from "../native/values/records.ts";
import type { SeatRelayFull } from "../seats/relay-full.ts";
import { ClientDefect } from "../thrown-errors.ts";

/** The argument that a call refuses before any connect. */
export type QueryRefusedField =
  | "window"
  | "page"
  | "limit"
  | "taskNames"
  | "queues"
  | "workers"
  | "errorCodes"
  | "workflowName"
  | "nodeIndex";

/**
 * An argument that the call refuses before any connect: no statement ran. `reason` names the rule; `message` is
 * `<field>: <reason>`.
 */
export interface QueryRefused {
  readonly kind: "invalidInput";
  readonly code: typeof MonitoringQueryRefusalCode.INVALID_INPUT;
  readonly retryable: false;
  readonly message: string;
  readonly field: QueryRefusedField;
  readonly reason: string;
}

/** The health read that refused its input. */
export type HealthInputSubject = "pingWorkers" | "worker" | "workerHistory" | "staleTasks";

/**
 * An argument of a health read that the read refuses before any connect: no statement ran. `subject` names the read;
 * `cause` names the argument and the rule that it breaks; `message` is `<subject>: <cause>`.
 */
export interface HealthInputRefused {
  readonly kind: "invalidInput";
  readonly code: "INVALID_INPUT";
  readonly retryable: false;
  readonly message: string;
  readonly subject: HealthInputSubject;
  readonly cause: string;
}

/** The error of a monitoring read with no query to refuse. */
export type MonitoringQueryError = MonitoringQueryCoreError | SeatRelayFull;

/** The error of a monitoring read with a query that the read can refuse. */
export type MonitoringReadError = MonitoringQueryError | QueryRefused;

/**
 * The error of a cancel. `databaseOperationFailed`: nothing changed. `outcomeUnknown`: the statement was sent and its
 * reply was lost; the cancel may have committed, and a repeat tells which.
 */
export type CancelTaskError = TaskActionCoreError | SeatRelayFull;

/** The error of a database ping. */
export type PingDatabaseError = DatabaseOperationFailed<"DATABASE_PING_FAILED"> | SeatRelayFull;

/**
 * The error of a schema install. The stored release line refused this build before any schema statement, so nothing
 * was written: `releaseLineNotYetAdvanced` (retryable; run `upgrade` with this build), `releaseLineNewer` and
 * `releaseLineSuperseded` (not retryable; run a build of the database's line, `toLine` for an advance), and
 * `releaseLineMigrationFailed` (not retryable: a migration of the advance failed for good; fix the cause that it names,
 * then run `upgrade` with a build of `toLine`). Every other failure is `schemaInitFailed` (`SCHEMA_INIT_FAILED`), with
 * the retry rule of its cause; migrations that committed before it stay committed.
 */
export type InstallSchemaError =
  | DatabaseReleaseLineNotYetAdvanced
  | DatabaseReleaseLineNewer
  | DatabaseReleaseLineSuperseded
  | DatabaseReleaseLineMigrationFailed
  | DatabaseOperationFailed<"SCHEMA_INIT_FAILED">
  | SeatRelayFull;

/**
 * The error of a worker ping. `LISTENER_DISABLED`: the app's `schemaMode` is `ASSUME_INITIALIZED`, so its handle has no
 * listener to take the answers; the ping sent nothing.
 */
export type PingWorkersError =
  | HealthInputRefused
  | DatabaseListenerDisabled
  | DatabaseOperationFailed<"WORKER_PING_FAILED">
  | SeatRelayFull;

/** The error of a health read with no argument to refuse. */
export type HealthReadError = DatabaseOperationFailed<"MONITORING_QUERY_FAILED"> | SeatRelayFull;

/** The error of a health read with an argument that the core checks: the limit of `workerHistory`, the threshold of `staleTasks`. */
export type HealthInputError = HealthInputRefused | DatabaseOperationFailed<"MONITORING_QUERY_FAILED"> | SeatRelayFull;

/** The error of a health read of one worker: its worker id. */
export type WorkerReadError = HealthReadError | HealthInputRefused;

/** The error of the history read of one worker: its limit, and its worker id. */
export type WorkerHistoryError = HealthInputError;

/** The frozen `invalidInput` refusal of `field`. Pure. */
export function queryRefused(field: QueryRefusedField, reason: string): QueryRefused {
  return Object.freeze({
    kind: "invalidInput",
    code: MonitoringQueryRefusalCode.INVALID_INPUT,
    retryable: false,
    message: `${field}: ${reason}`,
    field,
    reason,
  });
}

/** The frozen `invalidInput` refusal of the health read `subject`. Pure. */
export function healthInputRefused(subject: HealthInputSubject, cause: string): HealthInputRefused {
  return Object.freeze({
    kind: "invalidInput",
    code: "INVALID_INPUT",
    retryable: false,
    message: `${subject}: ${cause}`,
    subject,
    cause,
  });
}

/** The monitoring query error of a raw record of the core. */
export function monitoringQueryError(raw: RawCatalogError): MonitoringQueryCoreError {
  // SAFETY: the read gives the record of a value of the core's `MonitoringQueryError`; the generated native types
  // name the classes and slots of the same core catalog, and the converter throws for a class it does not know.
  return monitoringQueryCoreErrorFromNative(nativeCatalogValue(raw) as NativeMonitoringQueryCoreError);
}

/** The task action error of a raw record of the core. */
export function taskActionError(raw: RawCatalogError): TaskActionCoreError {
  // SAFETY: the cancel gives the record of a value of the core's `TaskActionError`; the generated native types name
  // the classes and slots of the same core catalog, and the converter throws for a class it does not know.
  return taskActionCoreErrorFromNative(nativeCatalogValue(raw) as NativeTaskActionCoreError);
}

/** The database error of a raw record of the core. */
export function databaseError(raw: RawCatalogError): DatabaseCoreError {
  // SAFETY: the health reads give the record of a value of the core's `DatabaseOperationError`; the generated native
  // types name the classes and slots of the same core catalog, and the converter throws for a class it does not know.
  return databaseCoreErrorFromNative(nativeCatalogValue(raw) as NativeDatabaseCoreError);
}

/** The error of a database ping. Another code is a defect. */
export function pingDatabaseError(raw: RawCatalogError): PingDatabaseError {
  return readError("pingDatabase", databaseError(raw), PING_DATABASE_CODES);
}

/** The error of a schema install. Another code is a defect. */
export function installSchemaError(raw: RawCatalogError): Exclude<InstallSchemaError, SeatRelayFull> {
  return readError("installSchema", databaseError(raw), INSTALL_SCHEMA_CODES);
}

/** The error of a worker ping. Another code is a defect. */
export function pingWorkersError(raw: RawCatalogError): PingWorkersError {
  const error = readError("pingWorkers", databaseError(raw), PING_WORKERS_CODES);

  switch (error.code) {
    case "INVALID_INPUT":
      return healthInputRefused("pingWorkers", error.message);
    case "LISTENER_DISABLED":
    case "WORKER_PING_FAILED":
      return error;
    default:
      return unreachable(error);
  }
}

/** The error of a health read with no argument to refuse. Another code is a defect. */
export function healthReadError(read: string, raw: RawCatalogError): HealthReadError {
  return readError(read, databaseError(raw), HEALTH_READ_CODES);
}

/** The error of a health read with an argument that the core checks. Another code is a defect. */
export function healthInputError(read: HealthInputSubject, raw: RawCatalogError): HealthInputError {
  const error = readError(read, databaseError(raw), HEALTH_INPUT_CODES);

  switch (error.code) {
    case "INVALID_INPUT":
      return healthInputRefused(read, error.message);
    case "MONITORING_QUERY_FAILED":
      return error;
    default:
      return unreachable(error);
  }
}

/** A code of the core's database catalog. */
type DatabaseCode = DatabaseCoreError["code"];

/**
 * The database errors whose code is one of `Code`. `DatabaseOperationFailed` is a union by code, so it keeps only the
 * operation codes of `Code`.
 */
type DatabaseErrorWith<Code extends DatabaseCode> = Extract<DatabaseCoreError, { readonly code: Code }>;

/** The one code that a database ping can give. */
const PING_DATABASE_CODES: readonly "DATABASE_PING_FAILED"[] = ["DATABASE_PING_FAILED"];

/** The codes that a schema install can give: the four release line refusals, and `SCHEMA_INIT_FAILED`. */
const INSTALL_SCHEMA_CODES: readonly (
  | "RELEASE_LINE_NOT_YET_ADVANCED"
  | "RELEASE_LINE_NEWER"
  | "RELEASE_LINE_SUPERSEDED"
  | "RELEASE_LINE_MIGRATION_FAILED"
  | "SCHEMA_INIT_FAILED"
)[] = [
  "RELEASE_LINE_NOT_YET_ADVANCED",
  "RELEASE_LINE_NEWER",
  "RELEASE_LINE_SUPERSEDED",
  "RELEASE_LINE_MIGRATION_FAILED",
  "SCHEMA_INIT_FAILED",
];

/** The codes that a worker ping can give. */
const PING_WORKERS_CODES: readonly ("INVALID_INPUT" | "LISTENER_DISABLED" | "WORKER_PING_FAILED")[] = [
  "INVALID_INPUT",
  "LISTENER_DISABLED",
  "WORKER_PING_FAILED",
];

/** The one code that a health read with no argument to refuse can give. */
const HEALTH_READ_CODES: readonly "MONITORING_QUERY_FAILED"[] = ["MONITORING_QUERY_FAILED"];

/** The codes that a health read with a count or a threshold can give. */
const HEALTH_INPUT_CODES: readonly ("INVALID_INPUT" | "MONITORING_QUERY_FAILED")[] = [
  "INVALID_INPUT",
  "MONITORING_QUERY_FAILED",
];

/** `error` narrowed to the codes `codes` that the read `read` can give; another code is a defect. */
function readError<Code extends DatabaseCode>(
  read: string,
  error: DatabaseCoreError,
  codes: readonly Code[],
): DatabaseErrorWith<Code> {
  return hasCodeIn(error, codes) ? error : unexpectedCode(read, error);
}

/** Whether the code of `error` is one of `codes`. Pure. */
function hasCodeIn<Code extends DatabaseCode>(error: DatabaseCoreError, codes: readonly Code[]): error is DatabaseErrorWith<Code> {
  return codes.some((code) => code === error.code);
}

/** The defect of a database code that the read `read` cannot give. */
function unexpectedCode(read: string, error: DatabaseCoreError): never {
  return raiseDefect(
    new ClientDefect({ subject: read, rule: `the core answered ${error.code}, which this read cannot give` }),
  );
}
