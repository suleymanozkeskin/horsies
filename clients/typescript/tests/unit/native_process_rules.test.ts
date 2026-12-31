// The process-wide rules of the addon, each in a child process (`tests/support/process_rule_case.ts`): the panic rule is
// fixed by its first set, a defect of the package is thrown under `STOP_CORE` and aborts the process under
// `ABORT_PROCESS`, and a background panic aborts a task child that has not read its core yet.

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import { runAbortingChildCase, runChildCase } from "../support/run_child_case.ts";

/** The longest time a child case may take. */
const CHILD_CASE_BOUND_MS = 30_000;

/** The longest time a test that runs one child case may take: the child bound, and the time to read its end. */
const CHILD_TEST_BOUND_MS = CHILD_CASE_BOUND_MS + 5_000;

const ABORT_SIGNAL = "SIGABRT";

const SCRIPT = "process_rule_case.ts";

describe("the process-wide rules of the addon", () => {
  test("one Node-API environment registered the addon", () => {
    assert.equal(runChildCase(SCRIPT, "environment-count", CHILD_CASE_BOUND_MS).stdout, '{"kind":"value","value":1}');
  });

  test("a handle that never connected closes at once, with no connection to its database", () => {
    assert.equal(runChildCase(SCRIPT, "never-connected-close", CHILD_CASE_BOUND_MS).stdout, 'closed {"kind":"NEVER_CONNECTED"}');
  });

  test("another panic rule after a set one is refused with the rule in force", () => {
    assert.equal(
      runChildCase(SCRIPT, "panic-rule-fixed", CHILD_CASE_BOUND_MS).stdout,
      "set | set | thrown PANIC_RULE_FIXED STOP_CORE",
    );
  });

  test("a defect under STOP_CORE throws its class", () => {
    assert.equal(runChildCase(SCRIPT, "defect-under-stop-core", CHILD_CASE_BOUND_MS).stdout, "ClientDefect");
  });

  test("a defect under ABORT_PROCESS writes its line and aborts the process", { timeout: CHILD_TEST_BOUND_MS }, () => {
    const child = runAbortingChildCase(SCRIPT, "defect-under-abort-process", CHILD_CASE_BOUND_MS);

    assert.equal(child.signal, ABORT_SIGNAL, child.stderr);
    assert.match(child.stderr, /aborts: defect CLIENT_DEFECT of the Perennial package: a defect of the Perennial package: taskId: a UUID/u);
    assert.equal(child.stdout, "");
  });

  test("a background panic in a task child before the first read of its core aborts the child", { timeout: CHILD_TEST_BOUND_MS }, () => {
    const child = runAbortingChildCase(SCRIPT, "task-child-panic-before-read", CHILD_CASE_BOUND_MS);

    assert.equal(child.signal, ABORT_SIGNAL, child.stderr);
    assert.match(child.stderr, /aborts: panic in core background task thread perennial-log-forwarder: planned forwarder panic/u);
    assert.equal(child.stdout, "");
  });

  test("a defect in a task child after the first read of its core still aborts", { timeout: CHILD_TEST_BOUND_MS }, () => {
    const child = runAbortingChildCase(SCRIPT, "task-child-defect-after-read", CHILD_CASE_BOUND_MS);

    assert.equal(child.signal, ABORT_SIGNAL, child.stderr);
    assert.match(child.stderr, /aborts: defect CLIENT_DEFECT of the Perennial package/u);
    assert.equal(child.stdout, "");
  });
});
