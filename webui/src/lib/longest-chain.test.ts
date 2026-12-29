import { describe, expect, it } from 'vitest';

import { longestChain } from '@/lib/longest-chain';
import { waitingGraphRun } from '@/test/server-views';
import type { GraphNode, Step } from '@/types/api';

const at = (seconds: number): string => new Date(Date.parse('2026-12-23T10:00:00Z') + seconds * 1_000).toISOString();

const node = (step_seq: number, ...from: number[]): GraphNode => ({
  step_seq,
  node_id: `n${step_seq}`,
  kind: 'TASK',
  depends_on: from.map(from_step_seq => ({ from_step_seq, allow_failure: false })),
});

/** The steps with the second of their end; `open` still runs, `null` did not start. */
const steps = (ends: (number | 'open' | null)[]): Map<number, Step> =>
  new Map(
    ends.map((end, place) => [
      place + 1,
      {
        ...waitingGraphRun.steps[0]!,
        step_seq: place + 1,
        started_at: end === null ? null : at(0),
        ended_at: typeof end === 'number' ? at(end) : null,
      },
    ])
  );

/** One node, a fan-out to two, and a join. */
const DIAMOND = [node(1), node(2, 1), node(3, 1), node(4, 2, 3)];

describe('the longest chain', () => {
  it('goes back over the dependency that ended last', () => {
    expect(longestChain(DIAMOND, steps([1, 5, 3, 6]))).toEqual([1, 2, 4]);
    expect(longestChain(DIAMOND, steps([1, 3, 5, 6]))).toEqual([1, 3, 4]);
  });

  it('ends at the node that still runs', () => {
    expect(longestChain(DIAMOND, steps([1, 'open', 3, null]))).toEqual([1, 2]);
  });

  it('leaves out a node that never started', () => {
    expect(longestChain(DIAMOND, steps([1, 2, 3, null]))).toEqual([1, 3]);
  });

  it('is empty before the first start', () => {
    expect(longestChain(DIAMOND, steps([null, null, null, null]))).toEqual([]);
    expect(longestChain(DIAMOND, new Map())).toEqual([]);
  });
});
