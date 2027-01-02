// The closed code types of the public API are written by hand. Each one has the texts of its list in the core, and no other.

import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { describe, it } from "node:test";

import type * as catalog from "../../perennial/src/_catalog/catalog.ts";
import type { FireRefusalNotice, HeldCallReasonNotice } from "../../perennial/src/_catalog/events.ts";
import type * as wire from "../../perennial/src/_catalog/wire_ops.ts";
import { TRANSIENT_CODE_OF_SQLSTATE } from "../../perennial/src/engine/caller_tx.ts";
import type * as api from "../../perennial/src/index.ts";

type Same<A, B> = [A] extends [B] ? ([B] extends [A] ? true : false) : false;

/** The compiler checks each member: a type that lacks a text of the core, or has another one, gives `false`. */
interface EachTypeIsTheListOfTheCore {
  readonly builtInCode: Same<api.BuiltInCode, catalog.BuiltInCode>;
  readonly cancelCause: Same<api.CancelCause, catalog.CancelCause>;
  readonly codecRole: Same<api.CodecRole, wire.ReadTaskStateAnsRunIdempotencyKeyErasedErased["role"]>;
  readonly deadlineCause: Same<api.DeadlineCause, catalog.DeadlineCause>;
  readonly deployCode: Same<api.DeployCode, catalog.DeployCode>;
  readonly fireRefusal: Same<api.FireRefusalCode, FireRefusalNotice>;
  readonly healthCheckName: Same<api.HealthCheckName, wire.ReadHealthAnsChecksItem["name"]>;
  readonly heldCallRefusal: Same<api.HeldCallRefusalCode, HeldCallReasonNotice>;
  readonly pauseReason: Same<api.PauseReason, NonNullable<wire.ReadWorkflowStateAnsRun["pauseReason"]>>;
  readonly quarantineReason: Same<api.QuarantineReason, catalog.QuarantineReason>;
  readonly quarantineReasonOfAnAnswer: Same<api.QuarantineReason, wire.ReadWorkflowStateAnsRunQuarantine["reason"]>;
  readonly replayCouldNotTest: Same<api.ReplayCouldNotTestReason, wire.ReplayTestAnsCouldNotTestItem["reason"]>;
  readonly runForm: Same<api.RunForm, wire.ListLimitRunsAnsRunsItemSummary["form"]>;
  readonly stateChangeCause: Same<api.StateChangeCause, catalog.WorkflowStateChangeCause>;
  readonly stepKind: Same<api.StepKind, wire.ReadStepsAnsItemsItem["kind"]>;
  readonly stepState: Same<api.StepStateCode, wire.ReadStepsAnsItemsItem["state"]>;
  readonly wakeUpEnd: Same<api.WakeUpEndCode, catalog.WakeUpEndCode>;
}

type AllTrue<T extends { readonly [K in keyof T]: true }> = T;

export type EachPublicCodeTypeIsTheListOfTheCore = AllTrue<EachTypeIsTheListOfTheCore>;

/** The rows of the core table whose arm gives one transient code, by SQLSTATE. */
function transientRowsOfTheCore(): Map<string, string> {
  const source = readFileSync(new URL("../../../../core/db/src/db/failure.rs", import.meta.url), "utf8");
  const start = source.indexOf("pub fn classify_transient_or_deploy(");
  const table = source.slice(start, source.indexOf("\n}\n", start));
  const rows = new Map<string, string>();

  for (const [, sqlstate, variant] of table.matchAll(/"([0-9A-Z]{5})"(?: \| \w+)? => (?:\{\s*)?SqlStateClassification::Transient\(\s*TransientCode::(\w+)/gu)) {
    rows.set(sqlstate ?? "", (variant ?? "").replaceAll(/(?<=[a-z])(?=[A-Z])/gu, "_").toUpperCase());
  }

  return rows;
}

describe("the transient code of a SQLSTATE", () => {
  it("is the one of the core table", () => {
    const expected = transientRowsOfTheCore();

    // Two arms of the core have no plain text: a transaction with an unknown end, which is transient for a BEGIN, and the
    // constant of an internal error.
    expected.set("08007", "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN");
    expected.set("XX000", "DATABASE_SERVER_INTERNAL_ERROR");

    assert.ok(expected.size > 20, `the core table was read: ${String(expected.size)} rows`);
    assert.deepEqual(new Map([...TRANSIENT_CODE_OF_SQLSTATE].sort()), new Map([...expected].sort()));
  });
});
