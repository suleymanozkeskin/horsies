// The wiring of the body scan into the serializer: a parser given to `serializeDefinitions` scans the durable
// bodies and graph builders and writes the findings as host problems; no parser, no scan.
// Needs the addon for the text-form parses: set PERENNIAL_NATIVE_ADDON_PATH.

import assert from "node:assert/strict";
import { describe, it } from "node:test";

import { parseWithAcorn } from "../../perennial/src/check/acorn_parser.ts";
import type { ParseProgram } from "../../perennial/src/check/body_scan.ts";
import { check } from "../../perennial/src/engine/app.ts";
import { Definitions, defineDurableFunction, implement, Patch, RunDeadline } from "../../perennial/src/engine/definitions.ts";
import { h } from "../../perennial/src/engine/schema.ts";
import { serializeDefinitions } from "../../perennial/src/engine/serialize.ts";
import { ok } from "../../perennial/src/engine/results.ts";
import { Duration } from "../../perennial/src/engine/units.ts";
import type { WorkflowImplementation } from "../../perennial/src/index.ts";

const parseProgram: ParseProgram = parseWithAcorn;

const reader = defineDurableFunction({
  name: "reads_clock",
  version: 1,
  input: h.none(),
  output: h.none(),
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.hours(1)),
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

describe("a patch that the body names and the definition does not declare", () => {
  const FLOW = { version: 1, input: h.none(), output: h.none(), execution: "SHARED_ASYNC", deadline: RunDeadline.NO_DEADLINE } as const;
  const NEW_TAX = Patch("new_tax");
  const withoutPatches = defineDurableFunction({ name: "without_patches", ...FLOW });
  const withPatch = defineDurableFunction({ name: "with_patch", ...FLOW, patches: [NEW_TAX] });

  function problemsOf(body: WorkflowImplementation): readonly { readonly code: string; readonly detail: string }[] {
    // SAFETY: the bundle is the JSON object that the serializer writes.
    const bundle = JSON.parse(serializeDefinitions(Definitions({ workflows: [body] }), { parseProgram }).bundleJson) as {
      readonly host_problems: readonly { readonly code: string; readonly detail: string }[];
    };

    return bundle.host_problems;
  }

  it("is PATCH_NOT_DECLARED for each question when the definition declares no patch", () => {
    const problems = problemsOf(
      implement(withoutPatches, async (ctx) => {
        if (await ctx.patchApplies(NEW_TAX)) {
          await ctx.patchApplies(Patch("new_rounding"));
        }

        return ok(null);
      }),
    );

    assert.deepEqual(problems.map((problem) => problem.code), ["PATCH_NOT_DECLARED", "PATCH_NOT_DECLARED"]);
    assert.match(problems[0]?.detail ?? "", /`NEW_TAX`.*declares no patch/u);
    assert.match(problems[1]?.detail ?? "", /`new_rounding`.*declares no patch/u);
  });

  it("is PATCH_NOT_DECLARED when the patch is made in place and its name is not in the list", () => {
    const problems = problemsOf(
      implement(withPatch, async (ctx) => {
        if (await ctx.patchApplies(Patch("new_tax"))) {
          await ctx.patchApplies(Patch("new_rounding"));
        }

        return ok(null);
      }),
    );

    assert.deepEqual(problems.map((problem) => problem.code), ["PATCH_NOT_DECLARED"]);
    assert.match(problems[0]?.detail ?? "", /`new_rounding`.*declares new_tax/u);
  });

  it("is no problem for a declared patch, and is not judged for a variable beside a declared patch", () => {
    const other = Patch("other");

    const problems = problemsOf(
      implement(withPatch, async (ctx) => {
        await ctx.patchApplies(NEW_TAX);
        await ctx.patchApplies(other);

        return ok(null);
      }),
    );

    assert.deepEqual(problems, []);
  });
});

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
