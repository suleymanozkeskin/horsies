// Unit tests of the caller-transaction classification and argument parse of the TypeScript fault `ctl`.
// Run: node --test faults/tier1/clients/typescript/caller-tx.test.ts (Node 26; no addon, no driver).

import assert from "node:assert/strict";
import { test } from "node:test";

import {
  connectError,
  kindOfSqlState,
  parseOrderInsert,
  parseTxDriver,
  parseTxGate,
  phaseError,
  sendErrorKind,
} from "./caller-tx.ts";

/** An error as a driver gives it: `code` and, for a server reply, `severity`. */
function driverError(message: string, fields: { code?: string; severity?: string }): Error {
  return Object.assign(new Error(message), fields);
}

test("a SQLSTATE of class 08 or of a server shutdown is a connection error, any other a SQL error", () => {
  assert.deepEqual(kindOfSqlState({ kind: "database", code: "08006" }), ["connection", "08006"]);
  assert.deepEqual(kindOfSqlState({ kind: "database", code: "57P01" }), ["connection", "57P01"]);
  assert.deepEqual(kindOfSqlState({ kind: "database", code: "23505" }), ["sql", "23505"]);
  assert.deepEqual(kindOfSqlState({ kind: "database", code: "57014" }), ["sql", "57014"]);
  assert.deepEqual(kindOfSqlState({ kind: "databaseCodeAbsent" }), ["sql", null]);
  assert.deepEqual(kindOfSqlState({ kind: "databaseCodeMalformed" }), ["sql", null]);
  assert.deepEqual(kindOfSqlState({ kind: "connectionLost" }), ["connection", null]);
  assert.deepEqual(kindOfSqlState({ kind: "notADatabaseError" }), ["driver", null]);
});

test("pg: the adapter's lost-connection signals are connection errors, other errors are not", () => {
  const terminated = phaseError("pg", "commit", new Error("Connection terminated unexpectedly"));
  assert.equal(terminated.kind, "connection");
  assert.equal(phaseError("pg", "commit", driverError("read ECONNRESET", { code: "ECONNRESET" })).kind, "connection");
  assert.equal(phaseError("pg", "commit", driverError("write EPIPE", { code: "EPIPE" })).kind, "connection");
  // The word "socket" alone is no lost connection.
  assert.equal(phaseError("pg", "commit", new Error("socket hang up in a parser")).kind, "driver");
  const unique = driverError("duplicate key", { code: "23505", severity: "ERROR" });
  assert.deepEqual(
    [phaseError("pg", "insert", unique).kind, phaseError("pg", "insert", unique).sqlstate],
    ["sql", "23505"],
  );
  const admin = driverError("terminating connection", { code: "57P01", severity: "FATAL" });
  assert.equal(phaseError("pg", "commit", admin).kind, "connection");
  assert.equal(phaseError("pg", "commit", "not an error").kind, "driver");
});

test("postgres.js: the adapter's lost-connection codes are connection errors, other errors are not", () => {
  for (const code of ["CONNECTION_CLOSED", "CONNECTION_ENDED", "CONNECTION_DESTROYED", "ECONNRESET", "EPIPE"]) {
    assert.equal(phaseError("postgres-js", "commit", driverError("gone", { code })).kind, "connection", code);
  }
  assert.equal(phaseError("postgres-js", "commit", driverError("timeout", { code: "CONNECT_TIMEOUT" })).kind, "driver");
  assert.equal(phaseError("postgres-js", "commit", new Error("Connection terminated unexpectedly")).kind, "driver");
});

test("a failed connect is a connection error of the connect phase", () => {
  assert.deepEqual(connectError(new Error("refused")), {
    phase: "connect",
    kind: "connection",
    sqlstate: null,
    detail: "Error: refused",
  });
});

test("a failed send: a statement by its SQLSTATE, a handle that could not connect, else a refusal", () => {
  const failed = (sqlState: unknown): never => ({ kind: "statementFailed", sqlState, message: "m" }) as never;
  assert.deepEqual(sendErrorKind(failed({ kind: "connectionLost" })), ["connection", null]);
  assert.deepEqual(sendErrorKind(failed({ kind: "database", code: "08003" })), ["connection", "08003"]);
  assert.deepEqual(sendErrorKind(failed({ kind: "database", code: "42P01" })), ["sql", "42P01"]);
  assert.deepEqual(sendErrorKind(failed({ kind: "notADatabaseError" })), ["driver", null]);
  assert.deepEqual(sendErrorKind({ kind: "handleConnectFailed", message: "m" } as never), ["connection", null]);
  assert.deepEqual(sendErrorKind({ kind: "refused", message: "m" } as never), ["refused", null]);
  assert.deepEqual(sendErrorKind({ kind: "validationFailed", message: "m" } as never), ["refused", null]);
});

test("the gate arguments are all absent or all given, with a positive wait", () => {
  assert.deepEqual(parseTxGate("r", "-", "-", "-"), { kind: "ungated" });
  assert.deepEqual(parseTxGate("r", "open.json", "go", "45"), {
    kind: "gated",
    runId: "r",
    readyMarker: "open.json",
    commitGate: "go",
    waitS: 45,
  });
  for (const args of [
    ["open.json", "-", "45"],
    ["-", "go", "-"],
    ["open.json", "go", "-"],
    ["open.json", "go", "0"],
    ["open.json", "go", "-3"],
    ["open.json", "go", "soon"],
    ["open.json", "go", ""],
  ] as const) {
    assert.throws(() => parseTxGate("r", args[0], args[1], args[2]), undefined, JSON.stringify(args));
  }
});

test("the order and driver arguments", () => {
  assert.deepEqual(parseOrderInsert("-", "false"), { kind: "skip" });
  assert.deepEqual(parseOrderInsert("k1", "true"), { kind: "insert", orderKey: "k1", onConflict: "doNothing" });
  assert.deepEqual(parseOrderInsert("k1", "false"), { kind: "insert", orderKey: "k1", onConflict: "fail" });
  assert.throws(() => parseOrderInsert("k1", "maybe"));
  assert.equal(parseTxDriver("pg"), "pg");
  assert.equal(parseTxDriver("postgres-js"), "postgres-js");
  assert.throws(() => parseTxDriver("knex"));
});
