// The wait edges that the client sends for a program, and what `check` answers. Needs the addon for `check`:
// set PERENNIAL_NATIVE_ADDON_PATH.
//
// The edges are the same in every client for the same program: a durable function lists the targets of its call
// sites and its `otherTargets`; a graph lists the targets of its nodes and its `otherTargets`.

import assert from "node:assert/strict";
import { describe, it } from "node:test";

import { parseWithAcorn } from "../../perennial/src/check/acorn_parser.ts";
import { check } from "../../perennial/src/engine/app.ts";
import { serializeDefinitions } from "../../perennial/src/engine/serialize.ts";
import type { Definitions } from "../../perennial/src/index.ts";
import { LIMIT_CYCLE, LIMIT_CYCLE_THROUGH_UNLIMITED, UNLIMITED_DURABLE_PARENT, UNLIMITED_GRAPH_PARENT } from "../support/wait_edge_programs.ts";

interface SentEdges {
  readonly step: readonly string[];
  readonly observed: readonly string[];
}

interface WireTarget {
  readonly name: string;
}

/** A workflow version of the bundle: a durable function holds its observed runs in its body; a graph observes none. */
interface WireVersion {
  readonly workflow_name: string;
  readonly step_definitions: readonly WireTarget[];
  readonly body: { readonly kind: "GRAPH" } | { readonly kind: "DURABLE_FUNCTION"; readonly observed_definitions: readonly WireTarget[] };
}

function sentEdges(definitions: Definitions): Readonly<Record<string, SentEdges>> {
  // SAFETY: the bundle is the JSON object that the serializer writes.
  const bundle = JSON.parse(serializeDefinitions(definitions, { parseProgram: parseWithAcorn }).bundleJson) as {
    readonly definitions: { readonly workflow_versions: readonly WireVersion[] };
  };

  return Object.fromEntries(
    bundle.definitions.workflow_versions.map((version) => [
      version.workflow_name,
      {
        step: version.step_definitions.map((target) => target.name),
        observed: version.body.kind === "DURABLE_FUNCTION" ? version.body.observed_definitions.map((target) => target.name) : [],
      },
    ]),
  );
}

function problemCodes(definitions: Definitions): readonly string[] {
  const result = check(definitions);

  return result.kind === "ERR" ? result.error.problems.map((problem) => problem.code) : [];
}

describe("the wait edges of a durable parent with no run limit that runs a durable child with one", () => {
  it("lists the child for the parent, and the task for the child, and no observed edge", () => {
    assert.deepEqual(sentEdges(UNLIMITED_DURABLE_PARENT), {
      we_parent: { step: ["we_limited_child"], observed: [] },
      we_limited_child: { step: ["we_task"], observed: [] },
    });
  });

  it("passes the check", () => {
    assert.deepEqual(problemCodes(UNLIMITED_DURABLE_PARENT), []);
  });
});

describe("the wait edges of a graph parent with no run limit that starts a durable child with one", () => {
  it("lists the child for the graph, and the task for the child, and no observed edge", () => {
    assert.deepEqual(sentEdges(UNLIMITED_GRAPH_PARENT), {
      we_graph_parent: { step: ["we_limited_child"], observed: [] },
      we_limited_child: { step: ["we_task"], observed: [] },
    });
  });

  it("passes the check", () => {
    assert.deepEqual(problemCodes(UNLIMITED_GRAPH_PARENT), []);
  });
});

describe("the wait edges of two limited durable functions that run each other", () => {
  it("lists the other function for each", () => {
    assert.deepEqual(sentEdges(LIMIT_CYCLE), {
      we_cycle_a: { step: ["we_cycle_b"], observed: [] },
      we_cycle_b: { step: ["we_cycle_a"], observed: [] },
    });
  });

  it("fails the check with RUN_LIMIT_WAIT_CYCLE for each limit", () => {
    assert.deepEqual(problemCodes(LIMIT_CYCLE), ["RUN_LIMIT_WAIT_CYCLE", "RUN_LIMIT_WAIT_CYCLE"]);
  });
});

describe("the wait edges of a limited durable function that runs an unlimited one that runs it back", () => {
  it("lists each for the other", () => {
    assert.deepEqual(sentEdges(LIMIT_CYCLE_THROUGH_UNLIMITED), {
      we_through_a: { step: ["we_through_unlimited"], observed: [] },
      we_through_unlimited: { step: ["we_through_a"], observed: [] },
    });
  });

  it("fails the check with RUN_LIMIT_WAIT_CYCLE", () => {
    assert.deepEqual(problemCodes(LIMIT_CYCLE_THROUGH_UNLIMITED), ["RUN_LIMIT_WAIT_CYCLE"]);
  });
});
