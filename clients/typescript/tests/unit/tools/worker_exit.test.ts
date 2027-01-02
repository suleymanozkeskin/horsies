// The exit status of `perennial worker` for each refusal that `serve` gives: the status of `WorkerExitCode` that a
// supervisor reads (the table of the worker setup page).

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import type { ServeFaults } from "../../../perennial/src/sets.ts";
import { workerExitStatusOf } from "../../../perennial/src/tools/worker-exit.ts";

const COMMON = { subject: { call: "SERVE" }, detail: "the detail" } as const;

const REFUSALS: readonly (readonly [status: number, name: string, refusal: ServeFaults])[] = [
  [4, "TRANSIENT_ERROR", { kind: "TRANSIENT_ERROR", code: "DATABASE_UNREACHABLE", retry: "LATER", ...COMMON }],
  [3, "DEPLOYMENT_PROBLEM", { kind: "DEPLOY_ERROR", code: "DATABASE_SCHEMA_NEWER_THAN_CLIENT", retry: "AFTER_DEPLOYMENT_CHANGE", ...COMMON }],
  [9, "DEPLOYMENT_PROBLEM_MAY_CLEAR", { kind: "DEPLOY_ERROR", code: "CHILD_START_HOOK_FAILED", retry: "AFTER_DEPLOYMENT_CHANGE", ...COMMON }],
  [2, "WORKER_CONFIG_MISSING", { kind: "INVALID_CALL", code: "WORKER_CONFIG_MISSING", retry: "AFTER_CALL_CHANGE", ...COMMON }],
  [1, "CONFIG_INVALID", { kind: "INVALID_CALL", code: "WORKER_ENTRY_NOT_RERUNNABLE", retry: "AFTER_CALL_CHANGE", ...COMMON }],
];

describe("the exit status of the worker command", () => {
  for (const [status, name, refusal] of REFUSALS) {
    test(`is ${String(status)} (${name}) when serve refuses with ${refusal.code}`, () => {
      assert.equal(workerExitStatusOf(refusal), status);
    });
  }
});
