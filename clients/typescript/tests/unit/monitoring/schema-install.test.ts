// The schema install of the app's handle with a fake addon: each answer of the core becomes its frozen value, each
// release line refusal is its own variant with its lines, every other failure is `SCHEMA_INIT_FAILED`, and a code that
// the install cannot give is a defect.

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import type { DatabaseCoreSchemaInstallError, DatabaseOperationFailed } from "../../../horsies/src/_catalog/broker_errors.ts";
import type { InstallSchemaError } from "../../../horsies/src/monitoring/errors.ts";
import { installSchema } from "../../../horsies/src/monitoring/health.ts";
import type { NativeEnvelope } from "../../../horsies/src/native/call/envelope.ts";
import type { InstallOutcome } from "../../../horsies/src/native/handle/addon.ts";
import type { RawCatalogError } from "../../../horsies/src/native/values/records.ts";
import type { SeatRelayFull } from "../../../horsies/src/seats/relay-full.ts";
import { brokerOperationFailed, brokerReleaseLineRefused, valueEnvelope } from "./support/fakes.ts";

/** The schema version of the fake answers. */
const VERSION = 1_006n;

/** The codes of the core's union of a schema install: its release line refusals and its one operation code. */
type CoreInstallCode = Exclude<DatabaseCoreSchemaInstallError, DatabaseOperationFailed>["code"] | "SCHEMA_INIT_FAILED";

/** The codes of the client's union of a schema install, without the seat relay's. */
type ClientInstallCode = Exclude<InstallSchemaError, SeatRelayFull>["code"];

/** `true` when `A` and `B` are the same set of types. */
type SameSet<A, B> = [A] extends [B] ? ([B] extends [A] ? true : false) : false;

/** The install of a fake handle that answers `outcome`. */
function answering(outcome: InstallOutcome): () => Promise<NativeEnvelope<InstallOutcome>> {
  return async () => valueEnvelope<InstallOutcome>(outcome);
}

/** The error of an install whose core failed with `raw`. */
async function failureOf(raw: RawCatalogError): Promise<InstallSchemaError> {
  const answered = await installSchema(answering({ kind: "failed", error: raw }));

  if (answered.ok) {
    return assert.fail("the failed install answered a success");
  }

  return answered.error;
}

describe("installSchema", () => {
  test("an installed answer keeps the schema version, frozen", async () => {
    const answered = await installSchema(answering({ kind: "installed", version: VERSION }));

    assert.deepEqual(answered, { ok: true, value: { kind: "installed", version: VERSION } });
    assert.ok(answered.ok && Object.isFrozen(answered.value));
  });

  test("a schema mode that runs no install answers notRun, frozen", async () => {
    const answered = await installSchema(answering({ kind: "notRun" }));

    assert.deepEqual(answered, { ok: true, value: { kind: "notRun" } });
    assert.ok(answered.ok && Object.isFrozen(answered.value));
  });

  test("a database that does not admit the build's line yet is releaseLineNotYetAdvanced, retryable", async () => {
    const error = await failureOf(brokerReleaseLineRefused("DatabaseReleaseLineNotYetAdvanced"));

    assert.deepEqual(error, {
      kind: "releaseLineNotYetAdvanced",
      code: "RELEASE_LINE_NOT_YET_ADVANCED",
      retryable: true,
      stored: "Settled(1)",
      ownLine: 2,
    });
    assert.equal(error.message, "Schema install refused: the release line refused this build");
  });

  test("a database at a newer line is releaseLineNewer, not retryable", async () => {
    const error = await failureOf(brokerReleaseLineRefused("DatabaseReleaseLineNewer"));

    assert.deepEqual(error, {
      kind: "releaseLineNewer",
      code: "RELEASE_LINE_NEWER",
      retryable: false,
      stored: "Settled(3)",
      ownLine: 2,
    });
  });

  test("an advance away from the build's line is releaseLineSuperseded with both lines as numbers", async () => {
    const error = await failureOf(brokerReleaseLineRefused("DatabaseReleaseLineSuperseded"));

    assert.deepEqual(error, {
      kind: "releaseLineSuperseded",
      code: "RELEASE_LINE_SUPERSEDED",
      retryable: false,
      ownLine: 2,
      toLine: 3,
    });
  });

  test("a recorded failed migration of the advance is releaseLineMigrationFailed with its record, not retryable", async () => {
    const error = await failureOf(brokerReleaseLineRefused("DatabaseReleaseLineMigrationFailed"));

    assert.deepEqual(error, {
      kind: "releaseLineMigrationFailed",
      code: "RELEASE_LINE_MIGRATION_FAILED",
      retryable: false,
      fromLine: 1,
      toLine: 2,
      ownLine: 2,
      version: 1_031n,
      sqlstate: "23505",
      failure: "duplicate key value",
      failedAt: "2026-12-02 08:30:00 UTC",
    });
  });

  test("every other failure is schemaInitFailed with the retry rule and the cause of the core", async () => {
    const error = await failureOf(brokerOperationFailed("SCHEMA_INIT_FAILED", "install_schema"));

    assert.ok(error.code === "SCHEMA_INIT_FAILED");
    assert.equal(error.kind, "schemaInitFailed");
    assert.equal(error.retryable, true);
    assert.deepEqual(error.cause, {
      kind: "coreFailure",
      failure: "connection",
      subject: "install_schema",
      message: "connection refused",
      retryable: true,
    });
  });

  test("a code that a schema install cannot give is a defect", async () => {
    const answered = installSchema(answering({ kind: "failed", error: brokerOperationFailed("DATABASE_PING_FAILED", "ping_database") }));

    await assert.rejects(answered, { name: "ClientDefect", subject: "installSchema" });
  });

  test("the client's codes are the codes of the core's install union", () => {
    const same: SameSet<CoreInstallCode, ClientInstallCode> = true;

    assert.equal(same, true);
  });
});
