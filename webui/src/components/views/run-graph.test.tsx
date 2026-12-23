import { fireEvent, render, screen, within } from '@testing-library/react';
import { describe, expect, it, vi } from 'vitest';

import { cardTime, cardWords, edgeKey, edgeState, foundNodes, RunGraph, wrapped } from '@/components/views/run-graph';
import type { GraphNode, Step } from '@/types/api';

const START = '2026-12-12T10:00:00.000000Z';
const TEN_SECONDS_LATER = '2026-12-12T10:00:10.000000Z';
const NOW_MS = Date.parse('2026-12-12T10:01:00Z');

function step(stepSeq: number, facts: Partial<Step> = {}): Step {
  return {
    step_seq: stepSeq,
    node_id: `n${stepSeq}`,
    kind: 'QUEUED_TASK',
    state: 'SUCCEEDED',
    name: 'charge',
    segment: null,
    turn: { kind: 'ENDED', generation: 1 },
    wait_members: [],
    child: null,
    task_run_id: `tr_${stepSeq}`,
    child_workflow_run_id: null,
    due_at: null,
    started_at: START,
    ended_at: TEN_SECONDS_LATER,
    recorded_at: START,
    remaining_dependencies: 0,
    error_code: null,
    ...facts,
  };
}

function node(stepSeq: number, facts: Partial<GraphNode> = {}): GraphNode {
  return { step_seq: stepSeq, node_id: `n${stepSeq}`, kind: 'TASK', depends_on: [], ...facts };
}

/** Load fails, and pack still runs: it accepts the failure. Ship is skipped. */
const GRAPH: GraphNode[] = [
  node(1, { node_id: 'load' }),
  node(2, { node_id: 'pack', kind: 'CHILD_WORKFLOW', depends_on: [{ from_step_seq: 1, allow_failure: true }] }),
  node(3, { node_id: 'ship', depends_on: [{ from_step_seq: 1, allow_failure: false }] }),
  node(4, { node_id: 'gate', kind: 'SIGNAL_WAIT', depends_on: [{ from_step_seq: 2, allow_failure: false }] }),
];
const STEPS: Step[] = [
  step(1, { node_id: 'load', state: 'FAILED', error_code: 'NO_STOCK' }),
  step(2, {
    node_id: 'pack',
    kind: 'CHILD_WORKFLOW',
    task_run_id: null,
    child_workflow_run_id: 'wr_child',
    state: 'STARTED',
    ended_at: null,
  }),
  step(3, { node_id: 'ship', state: 'SKIPPED', task_run_id: null, started_at: null, ended_at: null }),
  step(4, { node_id: 'gate', kind: 'SIGNAL_WAIT', state: 'PENDING', task_run_id: null, started_at: null, ended_at: null }),
];

describe('the words of a card', () => {
  it('gives the time that the step took, takes, or waits for', () => {
    expect(cardTime(step(1), NOW_MS)).toBe('10.0s');
    expect(cardTime(step(1, { state: 'STARTED', ended_at: null }), NOW_MS)).toBe('1m 0.0s so far');
    expect(cardTime(step(1, { state: 'PENDING', started_at: null, ended_at: null }), NOW_MS)).toBeNull();
    const sleep = step(1, { kind: 'SLEEP', state: 'STARTED', ended_at: null, due_at: TEN_SECONDS_LATER });
    expect(cardTime(sleep, NOW_MS)).toMatch(/^wakes /);
  });

  it('names the node, its state and its error', () => {
    expect(cardWords(GRAPH[0]!, STEPS[0]!, NOW_MS)).toBe('load: task, failed, error NO_STOCK, 10.0s');
    expect(cardWords(GRAPH[2]!, STEPS[2]!, NOW_MS)).toBe('ship: task, skipped');
    expect(cardWords(GRAPH[3]!, null, NOW_MS)).toBe('gate: signal wait, no step yet');
  });
});

describe('the edges', () => {
  it('are met by a success, and by any end when the next node accepts a failure', () => {
    expect(edgeState(step(1), false)).toBe('met');
    for (const state of ['FAILED', 'CANCELLED', 'SKIPPED'] as const) {
      expect(edgeState(step(1, { state }), false)).toBe('not met');
      expect(edgeState(step(1, { state }), true)).toBe('met');
    }
    for (const state of ['PENDING', 'READY', 'STARTED'] as const) {
      expect(edgeState(step(1, { state }), true)).toBe('open');
    }
    expect(edgeState(null, false)).toBe('open');
  });

  it('have a key entry for each look that the drawing has', () => {
    const labels = (graph: GraphNode[], steps: Step[]): string[] =>
      edgeKey(graph, new Map(steps.map(each => [each.step_seq, each]))).map(item => item.label);

    expect(labels(GRAPH, STEPS)).toEqual(['needs success', 'accepts a failure', 'not met']);
    expect(labels([node(1), node(2, { depends_on: [{ from_step_seq: 1, allow_failure: false }] })], [step(1)])).toEqual([
      'needs success',
    ]);
    expect(labels([node(1)], [step(1)])).toEqual([]);
  });
});

describe('the search and the jumps', () => {
  it('find a node by a part of its name, and go round', () => {
    expect(foundNodes(GRAPH, ' PA ')).toEqual([2]);
    expect(foundNodes(GRAPH, 'x')).toEqual([]);
    expect(foundNodes(GRAPH, ' ')).toBeNull();
    expect([wrapped(3, 3), wrapped(-1, 3), wrapped(1, 3)]).toEqual([0, 2, 1]);
  });
});

describe('the drawing', () => {
  const card = (name: RegExp): HTMLElement => screen.getByLabelText(name, { selector: 'a, [role=img]' });

  it('has a card for each node, and a card with a run opens it', () => {
    const onOpen = vi.fn();
    render(<RunGraph graph={GRAPH} steps={STEPS} onOpen={onOpen} />);

    expect(screen.getByText('4 nodes')).toBeTruthy();
    fireEvent.click(card(/^pack: child workflow, started/));
    expect(onOpen).toHaveBeenCalledWith({ kind: 'WORKFLOW_RUN', runId: 'wr_child', label: 'pack' });
    fireEvent.click(card(/^load: task, failed, error NO_STOCK/));
    expect(onOpen).toHaveBeenLastCalledWith({ kind: 'TASK_RUN', runId: 'tr_1', label: 'load' });
    // A node with no run of its own is no link.
    expect(card(/^gate: /).getAttribute('role')).toBe('img');
  });

  it('jumps from one failed node to the next', () => {
    const failedToo = [STEPS[0]!, STEPS[1]!, step(3, { node_id: 'ship', state: 'FAILED' }), STEPS[3]!];
    render(<RunGraph graph={GRAPH} steps={failedToo} onOpen={vi.fn()} />);
    const focused = (): string[] =>
      screen
        .getAllByLabelText(/^\w+: /, { selector: 'a, [role=img]' })
        .filter(each => each.style.outline !== '')
        .map(each => each.getAttribute('aria-label')!.split(':')[0]!);

    expect(focused()).toEqual([]);
    const next = screen.getByRole('button', { name: 'Next failed node' });
    fireEvent.click(next);
    expect(focused()).toEqual(['load']);
    fireEvent.click(next);
    expect(focused()).toEqual(['ship']);
    fireEvent.click(next);
    expect(focused()).toEqual(['load']);
    fireEvent.click(screen.getByRole('button', { name: 'Previous failed node' }));
    expect(focused()).toEqual(['ship']);
  });

  it('shows no failure count for a run with no failed node, and fades what a search does not find', () => {
    render(<RunGraph graph={[node(1), node(2)]} steps={[step(1), step(2)]} onOpen={vi.fn()} />);
    expect(screen.queryByRole('button', { name: 'Next failed node' })).toBeNull();

    fireEvent.change(screen.getByRole('searchbox'), { target: { value: 'n2' } });
    expect(card(/^n1: /).style.opacity).toBe('0.35');
    expect(card(/^n2: /).style.opacity).toBe('1');
    fireEvent.change(screen.getByRole('searchbox'), { target: { value: 'n9' } });
    expect(screen.getByText('no node has this name')).toBeTruthy();
  });

  it('has a key entry for each state and each edge look', () => {
    render(<RunGraph graph={GRAPH} steps={STEPS} onOpen={vi.fn()} />);
    const key = within(screen.getByRole('list', { name: 'Key' }));
    for (const label of ['pending', 'started', 'failed', 'skipped', 'needs success', 'accepts a failure', 'not met']) {
      expect(key.getByText(label)).toBeTruthy();
    }
  });
});
