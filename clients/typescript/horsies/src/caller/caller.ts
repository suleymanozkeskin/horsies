// A core statement in a transaction that the caller owns, and the one method that a transaction
// needs to run it. The `pg` and `postgres.js` adapters implement `CallerTransaction` (the entries
// `horsies/caller/pg` and `horsies/caller/postgres`); a caller can write an adapter for another driver.
// `app.sendIn` and `app.rerunTaskIn` take a transaction of this interface.
//
// The core builds each statement. Its SQL text is positional (`$1`, `$2`, ...) with a cast on each
// parameter, and each parameter and each result column has a built-in PostgreSQL type, so a driver
// infers nothing and needs no type extension. Every value crosses in the PostgreSQL text form.

import type { Result } from "../wire/result.ts";
import { err, ok } from "../wire/result.ts";
import { thrownFacts } from "../native/call/thrown-facts.ts";
import { isString } from "../codec/values.ts";
import { unreachable } from "../wire/unreachable.ts";

/** The text form of one SQL value: its PostgreSQL text input or output, or `null` for SQL NULL. */
export type SqlText = string | null;

/** A built-in PostgreSQL type of a caller statement, by its SQL name. */
export type CallerType = "bool" | "int2" | "int4" | "int8" | "text" | "bytea" | "uuid" | "timestamptz";

/** One result column of a caller statement. */
export interface CallerColumn {
  readonly name: string;
  readonly type: CallerType;
}

/** One core statement for a transaction that the caller owns. */
export interface CallerStatement {
  /** The statement's name, for errors and logs. */
  readonly name: string;
  /** Positional SQL text (`$1`, `$2`, ...) with a cast on each parameter. */
  readonly sql: string;
  /**
   * One value per parameter, `$1` first, as PostgreSQL text input: `int8` as decimal text,
   * `timestamptz` as RFC 3339 text with microseconds, `bytea` as `\x` and hexadecimal digits, `uuid` as
   * lower-case hyphenated text, `bool` as `true` or `false`. Send each one as text: the cast in the
   * SQL text gives its type on the server.
   */
  readonly parameters: readonly SqlText[];
  /** The result columns, in the order of the row. */
  readonly columns: readonly CallerColumn[];
}

/**
 * The one row of a caller statement: one cell per result column, in column order, each the text that
 * the server sends in text format (`bytea` in its hex or its escape output, `timestamptz` under
 * `DateStyle` ISO), or `null` for SQL NULL.
 */
export interface CallerRow {
  readonly cells: readonly SqlText[];
}

/** The state of the caller's connection when it has no open transaction for a statement. */
export type CallerConnectionState =
  | {
      /** No transaction is open: no `BEGIN` ran, or the transaction ended. */
      readonly kind: "idle";
    }
  | {
      /** A statement of the transaction failed: the server runs only `ROLLBACK` in it. */
      readonly kind: "failedTransaction";
    }
  | {
      /** The client has not connected. */
      readonly kind: "notConnected";
    }
  | {
      /** The driver gives a transaction status that is not one of the protocol's: `status`. */
      readonly kind: "unrecognized";
      readonly status: string;
    }
  | {
      /**
       * The value is a pool or a root handle, not one transaction (for `postgres.js`, the root `sql`): each of its
       * queries can run on another connection, outside the caller's transaction.
       */
      readonly kind: "notATransaction";
    };

/**
 * What a driver error says about its SQLSTATE: the five-character code of the server's refusal, a server refusal with
 * no code or with a code outside the SQLSTATE form, an error with no SQLSTATE after which the driver reports its
 * connection gone, or another error that did not come from a server reply (an encoding failure). The core reads it to
 * name a missing horsies schema and the retry rule of a failed statement: after `connectionLost` the server rolled the
 * transaction back, and the core's rule is to run the whole transaction again.
 */
export type SqlStateOf =
  | { readonly kind: "database"; readonly code: string }
  | { readonly kind: "databaseCodeAbsent" }
  | { readonly kind: "databaseCodeMalformed" }
  | { readonly kind: "connectionLost" }
  | { readonly kind: "notADatabaseError" };

/**
 * What the driver reports about its connection after an error with no SQLSTATE: gone (closed, ended or broken), or
 * not known to be gone. Each adapter reads it by the signals of its driver.
 */
export type DriverConnectionAfter = { readonly kind: "gone" } | { readonly kind: "notKnownGone" };

/** A connection that the driver reports gone. */
export const CONNECTION_GONE: DriverConnectionAfter = Object.freeze({ kind: "gone" });

/** A connection that the driver does not report gone. */
export const CONNECTION_NOT_KNOWN_GONE: DriverConnectionAfter = Object.freeze({ kind: "notKnownGone" });

/** Why a transaction could not give the row of a statement. */
export type CallerQueryFailure =
  | {
      /** The driver refused or failed the statement. The caller's transaction is aborted. */
      readonly kind: "driverFailed";
      readonly driverError: Error;
      /** The SQLSTATE of `driverError`, by the rule of the adapter. */
      readonly sqlState: SqlStateOf;
    }
  | {
      /**
       * The connection has no open transaction, so the statement did not run: without a transaction
       * it would commit by itself.
       */
      readonly kind: "noOpenTransaction";
      readonly state: CallerConnectionState;
    }
  | {
      /**
       * The driver gave the result column `column` in the format `format`, not in text format, for
       * example a `pg` client with `binary: true`. The statement ran.
       */
      readonly kind: "resultNotText";
      readonly column: string;
      readonly format: string;
    }
  | {
      /** The result is not one row in text form. */
      readonly kind: "rowRefused";
      readonly detail: string;
    };

/**
 * A database transaction that the caller owns. It runs one statement and gives its one row. It never
 * commits and never rolls back: the caller does, after the call.
 */
export interface CallerTransaction {
  queryOne(statement: CallerStatement): Promise<Result<CallerRow, CallerQueryFailure>>;
}

/** The one row of `rows`, the result of `statement`, or the refusal of another count of rows. Pure. */
export function oneRowOf(
  statement: CallerStatement,
  rows: readonly (readonly SqlText[])[],
): Result<CallerRow, CallerQueryFailure> {
  const [row, ...others] = rows;

  return row !== undefined && others.length === 0
    ? ok({ cells: row })
    : err({ kind: "rowRefused", detail: `statement ${statement.name} gave ${rows.length} rows; it gives one row` });
}

/** The rule of a SQLSTATE: five ASCII digits or upper-case letters (the core's `SqlStateCode`). */
const SQL_STATE_RULE = /^[0-9A-Z]{5}$/u;

/**
 * The SQLSTATE of an error of `pg` or of `postgres.js`, after which the driver reports its connection as `connection`.
 * Both drivers give a server refusal as an error with a text `severity` (the `S` field of the server's error message)
 * and the SQLSTATE in `code`; a SQLSTATE wins over the state of the connection (`57P01` after `pg_terminate_backend`
 * stays `57P01`). An error with no `severity` did not come from a server reply, so its `code` (for example
 * `ECONNRESET` or `CONNECTION_CLOSED`) is not a SQLSTATE: it is `connectionLost` when the connection is gone, else
 * `notADatabaseError`. Pure.
 */
export function driverSqlState(error: Error, connection: DriverConnectionAfter): SqlStateOf {
  const severity: unknown = Reflect.get(error, "severity");

  if (!isString(severity)) {
    return noSqlState(connection);
  }

  const code: unknown = Reflect.get(error, "code");

  if (!isString(code)) {
    return Object.freeze({ kind: "databaseCodeAbsent" });
  }

  return SQL_STATE_RULE.test(code) ? Object.freeze({ kind: "database", code }) : Object.freeze({ kind: "databaseCodeMalformed" });
}

/**
 * The SQLSTATE of an error that a `CallerTransaction` threw instead of giving a failure: the rule of `driverSqlState`
 * with no driver to read the connection from, so an error with no `severity` is `notADatabaseError`. Pure.
 */
export function thrownSqlState(error: Error): SqlStateOf {
  return driverSqlState(error, CONNECTION_NOT_KNOWN_GONE);
}

/** The SQLSTATE of an error that did not come from a server reply, and whose connection is not known to be gone. */
const NOT_A_DATABASE_ERROR: SqlStateOf = Object.freeze({ kind: "notADatabaseError" });

/** The SQLSTATE of an error with no SQLSTATE, after which the driver reports its connection gone. */
const CONNECTION_LOST: SqlStateOf = Object.freeze({ kind: "connectionLost" });

/** The SQLSTATE of an error that did not come from a server reply, by the state of its connection. Pure. */
function noSqlState(connection: DriverConnectionAfter): SqlStateOf {
  switch (connection.kind) {
    case "gone":
      return CONNECTION_LOST;
    case "notKnownGone":
      return NOT_A_DATABASE_ERROR;
    default:
      return unreachable(connection, "driver connection after an error");
  }
}

/** The text `code` of a driver error, or nothing when it has none. Pure. */
export function driverErrorCode(error: Error): string | undefined {
  const code: unknown = Reflect.get(error, "code");

  return isString(code) ? code : undefined;
}

/**
 * The failure of a driver that threw or rejected with `cause`, with its SQLSTATE by `sqlStateOf`. A value that is not
 * an `Error` is wrapped in one and did not come from a server reply.
 */
export function driverFailed(cause: unknown, sqlStateOf: (error: Error) => SqlStateOf): CallerQueryFailure {
  if (cause instanceof Error) {
    return { kind: "driverFailed", driverError: cause, sqlState: sqlStateOf(cause) };
  }

  return { kind: "driverFailed", driverError: new Error(thrownFacts(cause).message), sqlState: NOT_A_DATABASE_ERROR };
}
