// The SQLSTATE of a driver error by the rule of the `pg` and `postgres.js` adapters, and the failure of a driver that
// threw.

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import { driverFailed, driverSqlState } from "../../../horsies/src/caller/caller.ts";

describe("the SQLSTATE of a driver error", () => {
  test("a server refusal with a SQLSTATE in code is a database error", () => {
    const error = Object.assign(new Error("relation does not exist"), { severity: "ERROR", code: "42P01" });

    assert.deepEqual(driverSqlState(error), { kind: "database", code: "42P01" });
  });

  test("a server refusal with no code is databaseCodeAbsent", () => {
    assert.deepEqual(driverSqlState(Object.assign(new Error("refused"), { severity: "FATAL" })), { kind: "databaseCodeAbsent" });
  });

  test("a server refusal with a code outside the SQLSTATE form is databaseCodeMalformed", () => {
    const error = Object.assign(new Error("refused"), { severity: "ERROR", code: "42p01" });

    assert.deepEqual(driverSqlState(error), { kind: "databaseCodeMalformed" });
  });

  test("an error with no severity did not come from a server reply, whatever its code", () => {
    for (const code of ["ECONNRESET", "CONNECTION_CLOSED", "40001"]) {
      assert.deepEqual(driverSqlState(Object.assign(new Error("lost"), { code })), { kind: "notADatabaseError" }, code);
    }
  });
});

describe("the failure of a driver that threw", () => {
  test("an Error keeps its identity and its SQLSTATE by the given rule", () => {
    const error = Object.assign(new Error("deadlock detected"), { severity: "ERROR", code: "40P01" });

    assert.deepEqual(driverFailed(error, driverSqlState), {
      kind: "driverFailed",
      driverError: error,
      sqlState: { kind: "database", code: "40P01" },
    });
  });

  test("a value that is not an Error is wrapped and did not come from a server reply", () => {
    const failure = driverFailed("socket hang up", driverSqlState);

    assert.equal(failure.kind, "driverFailed");
    assert.deepEqual(failure.kind === "driverFailed" ? failure.sqlState : {}, { kind: "notADatabaseError" });
  });
});
