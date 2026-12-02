// The caller-transaction outcome of the L47/L48 `ctl` (`send-in-tx`, `rerun-in-tx`): its phases, the kind of a
// phase error, and the parse of its arguments. Pure; `main.ts` runs the transactions. The connection signals and the
// SQLSTATE reading are the product adapters' own (`clients/typescript/horsies/src/caller/`).

import {
  CONNECTION_GONE,
  CONNECTION_NOT_KNOWN_GONE,
  type DriverConnectionAfter,
  driverSqlState,
  type SqlStateOf,
} from "../../../../clients/typescript/horsies/src/caller/caller.ts";
import type { RerunInError } from "../../../../clients/typescript/horsies/src/rerun/rerun-in-errors.ts";
import type { TaskSendInError } from "../../../../clients/typescript/horsies/src/send-in/errors.ts";

/** The SQLSTATE class of a lost connection. */
export const CONNECTION_SQLSTATE_CLASS = "08";
/** The SQLSTATEs of a server shutdown (admin, crash, cannot connect now): the connection ends with it. */
export const SERVER_SHUTDOWN_SQLSTATES: ReadonlySet<string> = new Set(["57P01", "57P02", "57P03"]);
/** The argument text of an absent order key, marker, gate or gate wait. */
export const ABSENT_ARG = "-";

/**
 * The error codes after which a `pg` connection is gone, and the start of the message of its "Connection terminated"
 * error: the signals that the product's `pg` adapter reads (`clients/typescript/horsies/src/caller/pg.ts`).
 */
export const PG_CONNECTION_GONE_CODES: ReadonlySet<string> = new Set(["ECONNRESET", "EPIPE"]);
export const PG_CONNECTION_TERMINATED = "Connection terminated";
/** The error codes after which a `postgres.js` connection is gone, as `caller/postgres.ts` reads them. */
export const POSTGRES_CONNECTION_GONE_CODES: ReadonlySet<string> = new Set([
  "CONNECTION_CLOSED",
  "CONNECTION_ENDED",
  "CONNECTION_DESTROYED",
  "ECONNRESET",
  "EPIPE",
]);

export type TxPhase = "connect" | "begin" | "insert" | "send_in" | "commit";
/**
 * `connection`: the caller's connection is lost or never opened (SQLSTATE class `08`, a server shutdown, or the
 * driver reports it gone), or the app's handle could not connect. `sql`: the server refused a statement with another SQLSTATE or none.
 * `refused`: horsies refused the command. `driver`: the driver failed with no server reply and no lost connection.
 */
export type TxErrorKind = "connection" | "sql" | "refused" | "driver";

export interface TxPhaseError {
  readonly phase: TxPhase;
  readonly kind: TxErrorKind;
  readonly sqlstate: string | null;
  readonly detail: string;
}

export type TxOutcome =
  | { readonly outcome: "not_opened"; readonly error: TxPhaseError }
  | { readonly outcome: "send_not_queued"; readonly error: TxPhaseError }
  | { readonly outcome: "gate_not_released"; readonly command_id: string }
  | { readonly outcome: "committed"; readonly command_id: string }
  | { readonly outcome: "commit_failed"; readonly command_id: string; readonly error: TxPhaseError };

export type TxDriver = "pg" | "postgres-js";
export type OrderInsert =
  | { readonly kind: "skip" }
  | { readonly kind: "insert"; readonly orderKey: string; readonly onConflict: "fail" | "doNothing" };
export type TxGate =
  | { readonly kind: "ungated" }
  | {
      readonly kind: "gated";
      readonly runId: string;
      readonly readyMarker: string;
      readonly commitGate: string;
      readonly waitS: number;
    };

export function causeText(cause: unknown): string {
  return cause instanceof Error ? `${cause.name}: ${cause.message}` : String(cause);
}

/** The kind and SQLSTATE text of a driver error, from the product's SQLSTATE reading. Pure. */
export function kindOfSqlState(state: SqlStateOf): readonly [TxErrorKind, string | null] {
  switch (state.kind) {
    case "database":
      return [
        state.code.startsWith(CONNECTION_SQLSTATE_CLASS) || SERVER_SHUTDOWN_SQLSTATES.has(state.code)
          ? "connection"
          : "sql",
        state.code,
      ];
    case "databaseCodeAbsent":
    case "databaseCodeMalformed":
      return ["sql", null];
    case "connectionLost":
      return ["connection", null];
    case "notADatabaseError":
      return ["driver", null];
  }
}

/** What `driver` reports about its connection after `error`, by the product adapter's signals. Pure. */
export function connectionAfter(driver: TxDriver, error: Error): DriverConnectionAfter {
  const raw: unknown = Reflect.get(error, "code");
  const code = typeof raw === "string" ? raw : undefined;
  switch (driver) {
    case "pg":
      return (code !== undefined && PG_CONNECTION_GONE_CODES.has(code)) ||
        error.message.startsWith(PG_CONNECTION_TERMINATED)
        ? CONNECTION_GONE
        : CONNECTION_NOT_KNOWN_GONE;
    case "postgres-js":
      return code !== undefined && POSTGRES_CONNECTION_GONE_CODES.has(code) ? CONNECTION_GONE : CONNECTION_NOT_KNOWN_GONE;
  }
}

/** The SQLSTATE reading of a rejection of `driver`: a value that is not an `Error` is no server reply. Pure. */
export function driverErrorState(driver: TxDriver, cause: unknown): SqlStateOf {
  return cause instanceof Error ? driverSqlState(cause, connectionAfter(driver, cause)) : { kind: "notADatabaseError" };
}

export function phaseError(driver: TxDriver, phase: TxPhase, cause: unknown): TxPhaseError {
  const [kind, sqlstate] = kindOfSqlState(driverErrorState(driver, cause));
  return { phase, kind, sqlstate, detail: causeText(cause) };
}

/** A failed connect: no connection exists, so every cause is a connection error. */
export function connectError(cause: unknown): TxPhaseError {
  return { phase: "connect", kind: "connection", sqlstate: null, detail: causeText(cause) };
}

/**
 * The kind of a failed send or rerun in the caller's transaction: a failed statement by its SQLSTATE, a handle that
 * could not connect as a connection error. Every other member of the closed error unions is a refusal of horsies.
 */
export function sendErrorKind(error: TaskSendInError | RerunInError): readonly [TxErrorKind, string | null] {
  switch (error.kind) {
    case "statementFailed":
      return kindOfSqlState(error.sqlState);
    case "handleConnectFailed":
      return ["connection", null];
    default:
      return ["refused", null];
  }
}

export function sendPhaseError(error: TaskSendInError | RerunInError): TxPhaseError {
  const [kind, sqlstate] = sendErrorKind(error);
  return { phase: "send_in", kind, sqlstate, detail: `${error.kind}: ${error.message}` };
}

export function parseTxDriver(raw: string): TxDriver {
  switch (raw) {
    case "pg":
    case "postgres-js":
      return raw;
    default:
      throw new Error(`unsupported ts caller driver ${JSON.stringify(raw)}`);
  }
}

export function parseOrderInsert(orderKey: string, onConflictRaw: string): OrderInsert {
  const onConflict = parseFlag(onConflictRaw, "on_conflict_do_nothing") ? "doNothing" : "fail";
  return orderKey === ABSENT_ARG ? { kind: "skip" } : { kind: "insert", orderKey, onConflict };
}

/** The gate of a ctl run: marker, gate and wait all absent (`-`) or all given; the wait is positive seconds. */
export function parseTxGate(runId: string, readyMarker: string, commitGate: string, waitRaw: string): TxGate {
  const absent = [readyMarker, commitGate, waitRaw].filter((arg) => arg === ABSENT_ARG).length;
  switch (absent) {
    case 3:
      return { kind: "ungated" };
    case 0: {
      return { kind: "gated", runId, readyMarker, commitGate, waitS: parsePositiveSeconds(waitRaw, "gate wait") };
    }
    default:
      throw new Error(
        `ready marker, commit gate and gate wait must be all given or all ${ABSENT_ARG}: ` +
          JSON.stringify([readyMarker, commitGate, waitRaw]),
      );
  }
}

/** `"true"` or `"false"`; any other text throws. */
function parseFlag(raw: string, label: string): boolean {
  switch (raw) {
    case "true":
      return true;
    case "false":
      return false;
    default:
      throw new Error(`bad ${label} ${JSON.stringify(raw)}`);
  }
}

/** A finite number of seconds above 0; any other text throws. */
function parsePositiveSeconds(raw: string, label: string): number {
  const value = Number(raw);
  if (raw.trim() === "" || !Number.isFinite(value) || value <= 0) {
    throw new Error(`${label} ${JSON.stringify(raw)} must be a positive number of seconds`);
  }
  return value;
}
