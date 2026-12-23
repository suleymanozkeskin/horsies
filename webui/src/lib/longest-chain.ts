// The longest chain of a graph run: the nodes that decided when the run ended.

import { instantMs } from '@/lib/time-text';
import type { GraphNode, Step } from '@/types/api';

/** The step numbers of the longest chain, from its first node to its last one.
 * It starts at the node that ended last, and goes back to the dependency that
 * ended last, until a node waits for nothing. A node that still runs ends after
 * every other one. Empty: no node has started. */
export function longestChain(graph: GraphNode[], stepOf: ReadonlyMap<number, Step>): number[] {
  const endMs = (stepSeq: number): number | null => {
    const step = stepOf.get(stepSeq);
    if (step === undefined || step.started_at === null) {
      return null;
    }
    return step.ended_at === null ? Number.POSITIVE_INFINITY : instantMs(step.ended_at);
  };
  const latest = (stepSeqs: number[]): number | null =>
    stepSeqs.reduce<number | null>((best, each) => {
      const end = endMs(each);
      return end !== null && (best === null || end > endMs(best)!) ? each : best;
    }, null);
  const before = new Map(graph.map(node => [node.step_seq, node.depends_on.map(edge => edge.from_step_seq)]));
  const chain: number[] = [];
  let at = latest(graph.map(node => node.step_seq));
  // A graph has no cycle, so a chain is never longer than the graph.
  while (at !== null && chain.length < graph.length) {
    chain.unshift(at);
    at = latest(before.get(at) ?? []);
  }
  return chain;
}
