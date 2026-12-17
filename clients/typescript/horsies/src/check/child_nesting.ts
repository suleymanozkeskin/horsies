// The nesting walk of `CHILD_NESTING_CANNOT_END`: a graph whose check input starts child graphs with no wait and no
// bound input, down a chain that comes back to a graph with the same input, or that is deeper than a run can nest.

/** The deepest nesting that the walk follows (the bound `CHILD_NESTING_WALK_DEPTH_MAXIMUM` of the core contract). */
export const CHILD_NESTING_WALK_DEPTH_MAXIMUM = 32;

/** A graph run to follow: the graph version and its input as canonical JSON text. */
export interface NestedGraphRun {
  readonly workflowName: string;
  readonly version: number;
  readonly inputJson: string;
}

/**
 * What the builder of `run` starts at once as child graphs (a child node with no `waitsFor` and no bound input), or
 * `NOT_FOLLOWED` when the run is not a graph of these definitions or its builder fails (the builder run reports its
 * own failure).
 */
export type ChildStarts = readonly NestedGraphRun[] | "NOT_FOLLOWED";

/** The result of one walk. */
export type NestingWalk =
  | { readonly kind: "ENDS" }
  | { readonly kind: "CANNOT_END"; readonly at: NestedGraphRun };

function keyOf(run: NestedGraphRun): string {
  return `${run.workflowName}@${run.version}:${run.inputJson}`;
}

function sameRun(left: NestedGraphRun, right: NestedGraphRun): boolean {
  return keyOf(left) === keyOf(right);
}

/**
 * Follows the child starts of `root`. A child that is `root` itself is not reported (the core answers
 * `GRAPH_NESTS_ITSELF_WITHOUT_WAITS_FOR` for it). Reports the first run that is already on the chain, or the first
 * start that passes `CHILD_NESTING_WALK_DEPTH_MAXIMUM`. Effects: calls `childStartsOf`. Bounded by the depth maximum.
 */
export function walkChildNesting(root: NestedGraphRun, childStartsOf: (run: NestedGraphRun) => ChildStarts): NestingWalk {
  return follow(root, childStartsOf, new Set([keyOf(root)]), 0);
}

function follow(
  run: NestedGraphRun,
  childStartsOf: (run: NestedGraphRun) => ChildStarts,
  onChain: ReadonlySet<string>,
  depth: number,
): NestingWalk {
  const starts = childStartsOf(run);

  if (starts === "NOT_FOLLOWED") {
    return { kind: "ENDS" };
  }

  for (const child of starts) {
    if (sameRun(child, run)) {
      continue;
    }

    if (onChain.has(keyOf(child)) || depth + 1 > CHILD_NESTING_WALK_DEPTH_MAXIMUM) {
      return { kind: "CANNOT_END", at: child };
    }

    const walked = follow(child, childStartsOf, new Set([...onChain, keyOf(child)]), depth + 1);

    if (walked.kind === "CANNOT_END") {
      return walked;
    }
  }

  return { kind: "ENDS" };
}
