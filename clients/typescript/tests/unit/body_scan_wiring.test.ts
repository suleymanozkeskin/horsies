// The wiring of the body scan into the serializer: a parser given to `serializeDefinitions` scans the durable
// bodies and graph builders and writes the findings as host problems; no parser, no scan.
// Needs the addon for the text-form parses: set HORSIES_NATIVE_ADDON_PATH.

import assert from "node:assert/strict";
import { describe, it } from "node:test";

import { parseWithAcorn } from "../../horsies/src/check/acorn_parser.ts";
import type { ParseProgram } from "../../horsies/src/check/body_scan.ts";
import { check } from "../../horsies/src/engine/app.ts";
import { Definitions, defineDurableFunction, implement } from "../../horsies/src/engine/definitions.ts";
import { h } from "../../horsies/src/engine/schema.ts";
import { serializeDefinitions } from "../../horsies/src/engine/serialize.ts";
import { ok } from "../../horsies/src/engine/results.ts";
import { Duration } from "../../horsies/src/engine/units.ts";

const parseProgram: ParseProgram = parseWithAcorn;

const reader = defineDurableFunction({
  name: "reads_clock",
  version: 1,
  input: h.none(),
  output: h.none(),
  execution: "SHARED_ASYNC",
  deadline: Duration.hours(1),
});

const readerBody = implement(reader, async (_ctx, _input) => {
  const now = Date.now();

  return ok(now > 0 ? null : null);
});

const definitions = Definitions({ workflows: [readerBody] });

function hostProblems(options?: { readonly parseProgram?: ParseProgram }): readonly { readonly code: string; readonly subject: unknown }[] {
  const bundle: unknown = JSON.parse(serializeDefinitions(definitions, options).bundleJson);

  // SAFETY: the bundle is the JSON object that the serializer writes.
  return (bundle as { readonly host_problems: readonly { readonly code: string; readonly subject: unknown }[] }).host_problems;
}

describe("body scan wiring", () => {
  it("a durable body that reads the clock is a host problem when a parser is given", () => {
    const problems = hostProblems({ parseProgram });

    assert.equal(problems.length >= 1, true);
    assert.deepEqual(problems[0]?.subject, { kind: "WORKFLOW_VERSION", name: "reads_clock", version: 1 });
  });

  it("no parser, no scan", () => {
    assert.deepEqual(hostProblems(), []);
  });

  it("a parser that fails on the source gives BODY_SOURCE_NOT_AVAILABLE and WAIT_TARGETS_NOT_DECLARED, not a throw", () => {
    const problems = hostProblems({
      parseProgram: () => {
        throw new SyntaxError("cannot parse");
      },
    });

    assert.deepEqual(problems.map((p) => p.code), ["BODY_SOURCE_NOT_AVAILABLE", "WAIT_TARGETS_NOT_DECLARED"]);
  });

  it("check scans the durable bodies with acorn: a body that reads the clock fails the check", () => {
    const result = check(definitions);

    assert.equal(result.kind, "ERR");

    assert.equal(
      result.error.problems.some((problem) => problem.code === "DURABLE_BODY_READS_CLOCK"),
      true,
    );
  });
});
