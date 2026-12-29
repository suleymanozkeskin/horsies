// `STOP_REQUEST_NOT_READ`: a task that leaves a stop request to its body, and whose body never asks for it.

import assert from "node:assert/strict";
import { describe, it } from "node:test";

import { parseWithAcorn } from "../../perennial/src/check/acorn_parser.ts";
import { defineTask, Definitions, Duration, h, implement, ok } from "../../perennial/src/index.ts";
import type { Attempt, OnStopRequest, TaskImplementation } from "../../perennial/src/index.ts";
import { serializeDefinitions } from "../../perennial/src/engine/serialize.ts";

const isolated = (onStopRequest: OnStopRequest) =>
  defineTask({
    name: "rounds",
    input: h.int(),
    output: h.int(),
    execution: "ISOLATED",
    timeout: Duration.minutes(5),
    onStopRequest,
  });

const LeftToTheBody = isolated("LEAVE_TO_BODY");
const Killed = isolated("KILL_AFTER_GRACE");

function problemsOf(body: TaskImplementation): readonly { readonly code: string; readonly detail: string }[] {
  const { bundleJson } = serializeDefinitions(Definitions({ tasks: [body] }), { parseProgram: parseWithAcorn });

  // SAFETY: the bundle is the JSON object that the serializer writes.
  return (JSON.parse(bundleJson) as { readonly host_problems: readonly { readonly code: string; readonly detail: string }[] }).host_problems;
}

const roundsOf = (_attempt: Attempt, rounds: number): number => rounds;

describe("a task that leaves a stop request to its body", () => {
  it("is a finding when the body never asks for the stop request", () => {
    const [problem, ...others] = problemsOf(implement(LeftToTheBody, async (attempt, rounds) => ok(attempt.number + rounds)));

    assert.deepEqual(others, []);
    assert.equal(problem?.code, "STOP_REQUEST_NOT_READ");
    assert.match(problem.detail, /the body never calls attempt\.stopRequest\(\)/u);
  });

  it("is a finding that names the limit of the check when the body gives its attempt to other code", () => {
    const [problem, ...others] = problemsOf(implement(LeftToTheBody, async (attempt, rounds) => ok(roundsOf(attempt, rounds))));

    assert.deepEqual(others, []);
    assert.equal(problem?.code, "STOP_REQUEST_NOT_READ");
    assert.match(problem.detail, /gives its attempt to code that the check does not read/u);
  });

  it("has no finding when the body asks for the stop request", () => {
    const body = implement(LeftToTheBody, async (attempt, rounds) => {
      for (let round = 0; round < rounds; round += 1) {
        const request = attempt.stopRequest();

        if (request.kind === "STOP_REQUESTED") {
          return request;
        }
      }

      return ok(rounds);
    });

    assert.deepEqual(problemsOf(body), []);
  });

  it("has no finding when the body uses the stop signal", () => {
    const body = implement(LeftToTheBody, async (attempt, rounds) => {
      const stopped = new Promise((resolve) => {
        attempt.stopSignal.addEventListener("abort", resolve);
      });

      await stopped;

      return ok(rounds);
    });

    assert.deepEqual(problemsOf(body), []);
  });

  it("has no finding when Perennial stops the body itself", () => {
    assert.deepEqual(problemsOf(implement(Killed, async (_attempt, rounds) => ok(rounds))), []);
  });
});
