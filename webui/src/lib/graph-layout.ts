import type { GraphNode } from '@/types/api';

/** The size of one node card, in px. */
export const NODE_WIDTH = 200;
export const NODE_HEIGHT = 60;

/** The space between two layers, between two cards of a column, and between
 * two columns of one layer, in px. */
const LAYER_GAP = 64;
const CARD_GAP = 14;
const COLUMN_GAP = 26;
/** How much lower each second column of a layer starts, in px: half a card and
 * its gap. The edges of a column then pass between the cards of the next
 * column, not into them as if they ended there. */
const COLUMN_SHIFT = (NODE_HEIGHT + CARD_GAP) / 2;

/** The most cards of one column that the layout tries, from the highest column
 * down. A layer with more cards goes on in the next column, so a large fan-out
 * stays on the screen. Layout tuning: more numbers here find a tighter fit,
 * and every one gives a correct drawing. */
const COLUMN_HEIGHTS = [32, 24, 16, 12, 8, 6, 4];

/** The space that the layout fits, in px: about that of the drawing of a run
 * without its padding. Another size changes only which column height wins. */
const FITTED = { width: 1_200, height: 470 };

/** The left top corner of a card, in px. */
export interface CardPosition {
  x: number;
  y: number;
}

export interface GraphLayout {
  /** The position of each node, by its step number. */
  positions: ReadonlyMap<number, CardPosition>;
  width: number;
  height: number;
  /** The zoom that shows the drawing whole, at most 1. */
  zoom: number;
}

/** The nodes that wait for each node, and how many nodes each node waits for,
 * by step number. An edge from a node that `nodes` does not hold is no edge. */
function edgesOf(nodes: readonly GraphNode[]): {
  followers: Map<number, number[]>;
  waitsFor: Map<number, number[]>;
} {
  const followers = new Map<number, number[]>(nodes.map(node => [node.step_seq, []]));
  const waitsFor = new Map<number, number[]>();
  for (const node of nodes) {
    const parents = node.depends_on.map(edge => edge.from_step_seq).filter(from => followers.has(from));
    waitsFor.set(node.step_seq, parents);
    for (const parent of parents) {
      followers.get(parent)?.push(node.step_seq);
    }
  }
  return { followers, waitsFor };
}

/** The layer of each node: the length of the longest path to it from a node
 * that waits for nothing. The core refuses a graph with a cycle; the nodes of
 * a cycle would stay in layer 0. Each edge is read once. */
function layersOf(
  followers: ReadonlyMap<number, readonly number[]>,
  waitsFor: ReadonlyMap<number, readonly number[]>,
): Map<number, number> {
  const layers = new Map<number, number>([...waitsFor.keys()].map(seq => [seq, 0]));
  const openEdges = new Map<number, number>([...waitsFor].map(([seq, parents]) => [seq, parents.length]));
  const ready = [...waitsFor.keys()].filter(seq => openEdges.get(seq) === 0);
  for (let at = 0; at < ready.length; at += 1) {
    const seq = ready[at]!;
    for (const follower of followers.get(seq) ?? []) {
      layers.set(follower, Math.max(layers.get(follower)!, layers.get(seq)! + 1));
      const left = openEdges.get(follower)! - 1;
      openEdges.set(follower, left);
      if (left === 0) ready.push(follower);
    }
  }
  return layers;
}

/** The step numbers of each layer. A node stands near the mean row of the
 * nodes that it waits for, so fewer edges cross. */
function orderedLayers(
  layers: ReadonlyMap<number, number>,
  waitsFor: ReadonlyMap<number, readonly number[]>,
): number[][] {
  const members: number[][] = [];
  for (const [seq, layer] of layers) {
    (members[layer] ??= []).push(seq);
  }
  const rows = new Map<number, number>();
  const meanRow = (seq: number): number => {
    const parents = waitsFor.get(seq) ?? [];
    return parents.length === 0 ? seq : parents.reduce((sum, from) => sum + rows.get(from)!, 0) / parents.length;
  };
  for (const layer of members) {
    layer.sort((left, right) => meanRow(left) - meanRow(right) || left - right);
    layer.forEach((seq, row) => rows.set(seq, row));
  }
  return members;
}

/** The sizes of one layer: its rows, and its width and height in px. */
interface LayerSize {
  rows: number;
  width: number;
  height: number;
}

/** The size of a layer of `count` cards with at most `most` cards in a column. */
function layerSize(count: number, most: number): LayerSize {
  const columns = Math.ceil(count / most);
  const rows = Math.ceil(count / columns);
  return {
    rows,
    width: columns * (NODE_WIDTH + COLUMN_GAP) - COLUMN_GAP,
    height: rows * (NODE_HEIGHT + CARD_GAP) - CARD_GAP + (columns > 1 ? COLUMN_SHIFT : 0),
  };
}

/** The width and the height of a drawing with these layers, in px. */
function drawingSize(sizes: readonly LayerSize[]): { width: number; height: number } {
  return {
    width: sizes.reduce((sum, size) => sum + size.width + LAYER_GAP, -LAYER_GAP),
    height: sizes.reduce((tallest, size) => Math.max(tallest, size.height), 0),
  };
}

/** The sizes of the layers with the column height that shows the drawing
 * largest in `FITTED`, at most at its full size. Of two that show it equally
 * large, the higher column wins: it has fewer edges behind cards. */
function fittedSizes(members: readonly (readonly number[])[]): { sizes: LayerSize[]; zoom: number } {
  let best: { sizes: LayerSize[]; zoom: number } | null = null;
  for (const most of COLUMN_HEIGHTS) {
    const sizes = members.map(layer => layerSize(layer.length, most));
    const { width, height } = drawingSize(sizes);
    const zoom = Math.min(1, FITTED.width / width, FITTED.height / height);
    if (best === null || zoom > best.zoom) {
      best = { sizes, zoom };
    }
  }
  return best!;
}

/** Lays the nodes out from left to right by layer. Pure. */
export function layoutGraph(nodes: readonly GraphNode[]): GraphLayout {
  if (nodes.length === 0) {
    return { positions: new Map(), width: 0, height: 0, zoom: 1 };
  }
  const { followers, waitsFor } = edgesOf(nodes);
  const members = orderedLayers(layersOf(followers, waitsFor), waitsFor);
  const { sizes, zoom } = fittedSizes(members);
  const { width, height } = drawingSize(sizes);
  const positions = new Map<number, CardPosition>();
  let left = 0;
  members.forEach((layer, at) => {
    const size = sizes[at]!;
    const top = (height - size.height) / 2;
    layer.forEach((seq, index) => {
      const column = Math.floor(index / size.rows);
      positions.set(seq, {
        x: left + column * (NODE_WIDTH + COLUMN_GAP),
        y: top + (index % size.rows) * (NODE_HEIGHT + CARD_GAP) + (column % 2) * COLUMN_SHIFT,
      });
    });
    left += size.width + LAYER_GAP;
  });
  return { positions, width, height, zoom };
}
