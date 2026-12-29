// The nesting walk of `check`: which chains of child graphs cannot end, and how many times it asks a builder.

import assert from "node:assert/strict";
import { describe, it } from "node:test";

import {
  CHILD_NESTING_WALK_DEPTH_MAXIMUM,
  walkChildNesting,
  type NestedGraphRun,
  type NestingWalk,
} from "../../perennial/src/check/child_nesting.ts";

const runOf = (name: string): NestedGraphRun => ({ workflowName: name, version: 1, inputJson: "{}" });

/** Walks from `root` in a program whose graph `name` starts the graphs `starts[name]`; a name with no entry is no graph
 * of the program. `asked` lists the runs whose builder the walk asked. */
function walkOf(starts: Readonly<Record<string, readonly string[]>>, root: string): { readonly walk: NestingWalk; readonly asked: readonly string[] } {
  const asked: string[] = [];

  const walk = walkChildNesting(runOf(root), (run) => {
    asked.push(run.workflowName);

    return starts[run.workflowName]?.map(runOf) ?? "NOT_FOLLOWED";
  });

  return { walk, asked };
}

/** The starts of a chain `g0`, `g1`, .. of `levels` child starts; each graph starts the next one `width` times. */
const chainOf = (levels: number, width = 1): Record<string, readonly string[]> =>
  Object.fromEntries(Array.from({ length: levels }, (_, level) => [`g${level}`, Array.from({ length: width }, () => `g${level + 1}`)]));

describe("the nesting walk of check", () => {
  it("ends for a chain as deep as a run can nest", () => {
    assert.equal(walkOf(chainOf(CHILD_NESTING_WALK_DEPTH_MAXIMUM), "g0").walk.kind, "ENDS");
  });

  it("names the first start below the depth that a run can nest", () => {
    assert.deepEqual(walkOf(chainOf(CHILD_NESTING_WALK_DEPTH_MAXIMUM + 1), "g0").walk, {
      kind: "CANNOT_END",
      at: runOf(`g${CHILD_NESTING_WALK_DEPTH_MAXIMUM + 1}`),
    });
  });

  it("names the run that comes back on its own chain", () => {
    assert.deepEqual(walkOf({ a: ["b"], b: ["c"], c: ["b"] }, "a").walk, { kind: "CANNOT_END", at: runOf("b") });
  });

  it("does not name the first run when it starts itself: the core reports it", () => {
    assert.equal(walkOf({ a: ["a", "b"], b: [] }, "a").walk.kind, "ENDS");
  });

  it("names a run below the first one that starts itself", () => {
    assert.deepEqual(walkOf({ a: ["b"], b: ["b"] }, "a").walk, { kind: "CANNOT_END", at: runOf("b") });
  });

  it("asks the builder of a run one time, for each graph that starts the next one two times", () => {
    const levels = 12;

    const { walk, asked } = walkOf(chainOf(levels, 2), "g0");

    assert.equal(walk.kind, "ENDS");
    assert.deepEqual(asked, Array.from({ length: levels + 1 }, (_, level) => `g${level}`));
  });

  it("names a start that is too deep on a long way, also when a short way reached it first", () => {
    const deepest = `g${CHILD_NESTING_WALK_DEPTH_MAXIMUM - 1}`;
    const long = chainOf(CHILD_NESTING_WALK_DEPTH_MAXIMUM - 1);

    const { walk } = walkOf({ ...long, g0: ["shared", "g1"], [deepest]: ["shared"], shared: ["last"] }, "g0");

    assert.deepEqual(walk, { kind: "CANNOT_END", at: runOf("last") });
  });
});
