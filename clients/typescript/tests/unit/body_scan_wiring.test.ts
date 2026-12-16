// The wiring of the body scan into the serializer: a parser given to `serializeDefinitions` scans the durable
// bodies and graph builders and writes the findings as host problems; no parser, no scan.
// Needs the addon for the text-form parses: set HORSIES_NATIVE_ADDON_PATH.

import assert from "node:assert/strict";
import { describe, it } from "node:test";

import { parse } from "../../node_modules/.bun/acorn@8.19.0/node_modules/acorn/dist/acorn.mjs";

import { installBodyParser, installedBodyParser } from "../../horsies/src/check/parser_slot.ts";
import type { AstNode, ParseProgram } from "../../horsies/src/check/body_scan.ts";
import { Definitions, defineDurableFunction, implement } from "../../horsies/src/v9/definitions.ts";
import { h } from "../../horsies/src/v9/schema.ts";
import { serializeDefinitions } from "../../horsies/src/v9/serialize.ts";
import { ok } from "../../horsies/src/v9/results.ts";
import { Duration } from "../../horsies/src/v9/units.ts";

const parseProgram: ParseProgram = (source) =>
  // SAFETY: acorn gives an ESTree `Program` whose nodes carry `type` and `loc`.
  parse(source, { ecmaVersion: "latest", locations: true }) as unknown as AstNode;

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

function hostProblems(options?: { readonly parseProgram?: ParseProgram }): readonly { readonly code: string; readonly subject: string }[] {
  const bundle: unknown = JSON.parse(serializeDefinitions(definitions, options).bundleJson);

  // SAFETY: the bundle is the JSON object that the serializer writes.
  return (bundle as { readonly host_problems: readonly { readonly code: string; readonly subject: string }[] }).host_problems;
}

describe("body scan wiring", () => {
  it("a durable body that reads the clock is a host problem when a parser is given", () => {
    const problems = hostProblems({ parseProgram });

    assert.equal(problems.length >= 1, true);
    assert.equal(problems[0]?.subject, "reads_clock@1");
  });

  it("no parser, no scan", () => {
    assert.deepEqual(hostProblems(), []);
  });

  it("a parser that fails on the source gives BODY_SOURCE_NOT_AVAILABLE as a finding, not a throw", () => {
    const problems = hostProblems({
      parseProgram: () => {
        throw new SyntaxError("cannot parse");
      },
    });

    assert.deepEqual(problems.map((p) => p.code), ["BODY_SOURCE_NOT_AVAILABLE"]);
  });

  it("the parser slot installs and removes a parser", () => {
    installBodyParser(parseProgram);
    assert.equal(installedBodyParser(), parseProgram);
    installBodyParser(undefined);
    assert.equal(installedBodyParser(), undefined);
  });
});
