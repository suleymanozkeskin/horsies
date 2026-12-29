// The nesting walk of `CHILD_NESTING_CANNOT_END`: a graph whose check input starts child graphs with no wait and no
// bound input, down a chain that comes back to a graph with the same input, or that is deeper than a run can nest.

import { CHILD_NESTING_WALK_DEPTH_MAXIMUM } from "../_catalog/defaults.ts";

export { CHILD_NESTING_WALK_DEPTH_MAXIMUM };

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

/** The result of one walk. `levels`: how many child starts the longest chain below the run has. */
export type NestingWalk =
  | { readonly kind: "ENDS"; readonly levels: number }
  | { readonly kind: "CANNOT_END"; readonly at: NestedGraphRun };

function keyOf(run: NestedGraphRun): string {
  return `${run.workflowName}@${run.version}:${run.inputJson}`;
}

/**
 * Follows the child starts of `root`. A start of `root` by `root` itself is not reported (the core answers
 * `GRAPH_NESTS_ITSELF_WITHOUT_WAITS_FOR` for it). Reports the first run that is already on the chain, or the first
 * start that passes `CHILD_NESTING_WALK_DEPTH_MAXIMUM`. Effects: calls `childStartsOf`, one time for each run, however
 * many chains reach it, and once more for the runs of a chain that is too deep. Bounded by the depth maximum.
 */
export function walkChildNesting(root: NestedGraphRun, childStartsOf: (run: NestedGraphRun) => ChildStarts): NestingWalk {
  /** The levels below each run whose chains all end. */
  const levelsBelow = new Map<string, number>();
  const onChain = new Set<string>();

  function follow(run: NestedGraphRun, depth: number): NestingWalk {
    const key = keyOf(run);
    const starts = childStartsOf(run);
    let levels = 0;

    onChain.add(key);

    for (const child of starts === "NOT_FOLLOWED" ? [] : starts) {
      const childKey = keyOf(child);

      if (depth === 0 && childKey === key) {
        continue;
      }

      if (onChain.has(childKey) || depth + 1 > CHILD_NESTING_WALK_DEPTH_MAXIMUM) {
        return { kind: "CANNOT_END", at: child };
      }

      const known = levelsBelow.get(childKey);

      // A run that ended on a shorter chain is followed again when this chain is too long for it: the walk then finds the
      // start that is too deep.
      const walked: NestingWalk =
        known !== undefined && depth + 1 + known <= CHILD_NESTING_WALK_DEPTH_MAXIMUM
          ? { kind: "ENDS", levels: known }
          : follow(child, depth + 1);

      if (walked.kind === "CANNOT_END") {
        return walked;
      }

      levels = Math.max(levels, walked.levels + 1);
    }

    onChain.delete(key);
    levelsBelow.set(key, levels);

    return { kind: "ENDS", levels };
  }

  return follow(root, 0);
}
