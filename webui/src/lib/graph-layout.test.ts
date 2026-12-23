import { describe, expect, it } from 'vitest';

import { layoutGraph, NODE_HEIGHT, NODE_WIDTH } from '@/lib/graph-layout';
import type { GraphNode } from '@/types/api';

/** A task node that waits for the nodes `from`. */
function node(stepSeq: number, ...from: number[]): GraphNode {
  return {
    step_seq: stepSeq,
    node_id: `n${stepSeq}`,
    kind: 'TASK',
    depends_on: from.map(seq => ({ from_step_seq: seq, allow_failure: false })),
  };
}

/** The step numbers of each column of the drawing, from left to right, each
 * column from top to bottom. */
function columnsOf(nodes: GraphNode[]): number[][] {
  const byX = new Map<number, [number, number][]>();
  for (const [seq, { x, y }] of layoutGraph(nodes).positions) {
    byX.set(x, [...(byX.get(x) ?? []), [y, seq]]);
  }
  return [...byX.entries()]
    .sort(([left], [right]) => left - right)
    .map(([, column]) => column.sort(([left], [right]) => left - right).map(([, seq]) => seq));
}

describe('the layout of a graph', () => {
  it('puts a node to the right of each node that it waits for', () => {
    expect(columnsOf([node(1), node(2, 1), node(3, 1), node(4, 2, 3)])).toEqual([[1], [2, 3], [4]]);
  });

  it('places a node after its longest path, not its shortest', () => {
    // 4 waits for the root and for the end of a chain.
    expect(columnsOf([node(1), node(2, 1), node(3, 2), node(4, 1, 3)])).toEqual([[1], [2], [3], [4]]);
  });

  it('reads a node before the nodes that it waits for', () => {
    expect(columnsOf([node(3, 2), node(2, 1), node(1)])).toEqual([[1], [2], [3]]);
  });

  it('keeps a node near the nodes that it waits for, so edges do not cross', () => {
    expect(columnsOf([node(1), node(2), node(3, 2), node(4, 1)])).toEqual([
      [1, 2],
      [4, 3],
    ]);
  });

  it('keeps a layer that fits in one column, and wraps one that does not', () => {
    const fanOut = (count: number): GraphNode[] => [
      node(1),
      ...Array.from({ length: count }, (_, index) => node(index + 2, 1)),
    ];
    expect(columnsOf(fanOut(6)).map(column => column.length)).toEqual([1, 6]);
    expect(columnsOf(fanOut(12)).map(column => column.length)).toEqual([1, 4, 4, 4]);
  });

  it('lets the edges of a column pass between the cards of the next one', () => {
    const nodes = [node(1), ...Array.from({ length: 12 }, (_, index) => node(index + 2, 1))];
    const { positions } = layoutGraph(nodes);
    const [, first, second] = columnsOf(nodes).map(column => column.map(seq => positions.get(seq)!));
    expect(second!.length).toBeGreaterThan(1);
    for (const { y } of first!) {
      const line = y + NODE_HEIGHT / 2;
      expect(second!.some(card => line > card.y && line < card.y + NODE_HEIGHT)).toBe(false);
    }
  });

  it('wraps a wide layer into columns and overlaps no card', () => {
    const wide = [node(1), ...Array.from({ length: 40 }, (_, index) => node(index + 2, 1)), node(42, 2)];
    const { positions, height, width } = layoutGraph(wide);
    const cards = [...positions.values()];

    expect(positions.size).toBe(42);
    expect(columnsOf(wide).map(column => column.length)).toEqual([1, 6, 6, 6, 6, 6, 6, 4, 1]);
    for (const [index, card] of cards.entries()) {
      expect(card.x >= 0 && card.x + NODE_WIDTH <= width && card.y >= 0 && card.y + NODE_HEIGHT <= height).toBe(true);
      const overlapped = cards
        .slice(index + 1)
        .filter(other => Math.abs(other.x - card.x) < NODE_WIDTH && Math.abs(other.y - card.y) < NODE_HEIGHT);
      expect(overlapped).toEqual([]);
    }
  });

  it('lays a long chain out', () => {
    const chain = Array.from({ length: 5_000 }, (_, index) => (index === 0 ? node(1) : node(index + 1, index)));
    expect(layoutGraph(chain).positions.get(5_000)!.x).toBeGreaterThan(4_998 * NODE_WIDTH);
  });

  it('draws nothing for no node, and drops an edge from a node that is not there', () => {
    expect(layoutGraph([])).toEqual({ positions: new Map(), width: 0, height: 0, zoom: 1 });
    expect(columnsOf([node(2, 1)])).toEqual([[2]]);
  });
});
