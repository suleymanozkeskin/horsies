// The SQLSTATE of a driver error by the rule of the `pg` and `postgres.js` adapters, and the failure of a driver that
// threw.

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import {
  CONNECTION_GONE,
  CONNECTION_NOT_KNOWN_GONE,
  driverFailed,
  driverSqlState,
  thrownSqlState,
} from "../../../horsies/src/caller/caller.ts";

describe("the SQLSTATE of a driver error", () => {
  test("a server refusal with a SQLSTATE in code is a database error", () => {
    const error = Object.assign(new Error("relation does not exist"), { severity: "ERROR", code: "42P01" });

    assert.deepEqual(driverSqlState(error, CONNECTION_NOT_KNOWN_GONE), { kind: "database", code: "42P01" });
  });

  test("a server refusal with no code is databaseCodeAbsent", () => {
    const error = Object.assign(new Error("refused"), { severity: "FATAL" });

    assert.deepEqual(driverSqlState(error, CONNECTION_NOT_KNOWN_GONE), { kind: "databaseCodeAbsent" });
  });

  test("a server refusal with a code outside the SQLSTATE form is databaseCodeMalformed", () => {
    const error = Object.assign(new Error("refused"), { severity: "ERROR", code: "42p01" });

    assert.deepEqual(driverSqlState(error, CONNECTION_NOT_KNOWN_GONE), { kind: "databaseCodeMalformed" });
  });

  test("an error with no severity on a connection not known to be gone is notADatabaseError, whatever its code", () => {
    for (const code of ["ECONNRESET", "CONNECTION_CLOSED", "40001"]) {
      const error = Object.assign(new Error("lost"), { code });

      assert.deepEqual(driverSqlState(error, CONNECTION_NOT_KNOWN_GONE), { kind: "notADatabaseError" }, code);
    }
  });

  test("an error with no severity on a connection that the driver reports gone is connectionLost", () => {
    const error = Object.assign(new Error("Connection terminated unexpectedly"), { code: "ECONNRESET" });

    assert.deepEqual(driverSqlState(error, CONNECTION_GONE), { kind: "connectionLost" });
  });

  test("a SQLSTATE wins over a connection that is gone: 57P01 after pg_terminate_backend stays 57P01", () => {
    const error = Object.assign(new Error("terminating connection due to administrator command"), {
      severity: "FATAL",
      code: "57P01",
    });

    assert.deepEqual(driverSqlState(error, CONNECTION_GONE), { kind: "database", code: "57P01" });
  });

  test("a throw of a transaction has no driver to read the connection from: notADatabaseError", () => {
    const error = Object.assign(new Error("Connection terminated"), { code: "ECONNRESET" });

    assert.deepEqual(thrownSqlState(error), { kind: "notADatabaseError" });
  });
});

describe("the failure of a driver that threw", () => {
  test("an Error keeps its identity and its SQLSTATE by the given rule", () => {
    const error = Object.assign(new Error("deadlock detected"), { severity: "ERROR", code: "40P01" });

    assert.deepEqual(driverFailed(error, thrownSqlState), {
      kind: "driverFailed",
      driverError: error,
      sqlState: { kind: "database", code: "40P01" },
    });
  });

  test("a value that is not an Error is wrapped and did not come from a server reply", () => {
    const failure = driverFailed("socket hang up", (error) => driverSqlState(error, CONNECTION_GONE));

    assert.equal(failure.kind, "driverFailed");
    assert.deepEqual(failure.kind === "driverFailed" ? failure.sqlState : {}, { kind: "notADatabaseError" });
  });
});
