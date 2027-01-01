// The child host entry of the addon in child processes (one process for each case, `tests/support/child_host_case.ts`):
// a socket that is not open, a parent that is gone, the backstop, a second serve, the loop marks before a serve, and the
// task child rule after the first read of the core. No case connects to a database.

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import { runChildCase } from "../support/run_child_case.ts";

/** The longest time a child case may take. */
const CHILD_CASE_BOUND_MS = 30_000;

const SCRIPT = "child_host_case.ts";

describe("the child host entry of the addon", () => {
  test("a socket descriptor that is not open ends the serve with 73", () => {
    const ended = runChildCase(SCRIPT, "socket-not-open", CHILD_CASE_BOUND_MS);

    assert.equal(ended.stdout, "exit 73", ended.stderr);
    assert.match(ended.stderr, /the child socket descriptor is not open/u);
  });

  test("a worker pid that is not the parent ends the serve with 71", () => {
    const ended = runChildCase(SCRIPT, "parent-gone", CHILD_CASE_BOUND_MS);

    assert.equal(ended.stdout, "exit 71", ended.stderr);
  });

  test("the host thread ends a process whose JavaScript thread does not exit, with the host's code", () => {
    const ended = runChildCase(SCRIPT, "backstop", CHILD_CASE_BOUND_MS);

    assert.equal(ended.stdout, "exit 73", ended.stderr);
    assert.equal(ended.status, 73);
  });

  test("a second serve in a process is a defect that ends the process with its cause", () => {
    const ended = runChildCase(SCRIPT, "second-serve", CHILD_CASE_BOUND_MS);

    assert.equal(ended.signal, null, ended.stderr);
    assert.notEqual(ended.status, 0, ended.stderr);
    assert.equal(ended.stdout, "", "the second serve gives the program nothing back");
    assert.match(
      ended.stderr,
      /the host of this child ended with a defect: PerennialDefect: serve_child: serveChild called more than once in the same process/u,
    );
  });

  test("a loop mark before the serve is a client defect, and the package raises it", () => {
    const raw = runChildCase(SCRIPT, "marks-before-serve", CHILD_CASE_BOUND_MS);

    assert.match(raw.stdout, /"code":"CLIENT_DEFECT".*"rule":"the loop marks start after the serve of the child"/u, raw.stderr);

    const raised = runChildCase(SCRIPT, "unwrap-marks", CHILD_CASE_BOUND_MS);

    assert.equal(raised.stdout, "threw PerennialDefect", raised.stderr);
  });

  // No body began in the child, so the defect is one of Perennial alone: 86, not 80.
  test("a background panic after the first read of the core stops it, and a core call ends the child with 86 before any body", () => {
    const ended = runChildCase(SCRIPT, "task-child-panic-after-read", CHILD_CASE_BOUND_MS);

    assert.equal(ended.status, 86, ended.stderr);
    assert.equal(ended.stdout, "");
    assert.match(ended.stderr, /perennial: the core stopped in process \d+: panic in thread perennial-log-forwarder: planned forwarder panic/u);
    assert.match(
      ended.stderr,
      /perennial: At a core call of this child: the core of this child stopped after a panic in a core background task \(thread perennial-log-forwarder: planned forwarder panic.*; the child ends itself with exit code 86/u,
    );
  });
});
