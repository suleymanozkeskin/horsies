// The attempts of a task run, drawn from the JSON examples that the core
// writes (`test/server-views.ts`).

import { cleanup, render, screen, within } from '@testing-library/react';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

import { attemptEndText, AttemptPanel, attemptsText, outputCutWords, panelKey, phaseWords } from '@/components/views/attempt-panel';
import { attemptPhases } from '@/lib/attempt-phases';
import { instantMs } from '@/lib/time-text';
import { completedTask, failedTask, runningTask } from '@/test/server-views';
import type { Attempt, TaskDetail } from '@/types/api';

const DUE_MS = instantMs(failedTask.run.due_at);
/** The examples have fixed times: the drawing is made one hour after them. */
const NOW_MS = DUE_MS + 3_600_000;
const show = ({ attempts, run }: TaskDetail): void => {
  render(<AttemptPanel attempts={attempts} dueAt={run.due_at} />);
};
const rows = (): HTMLElement[] => within(screen.getByRole('list', { name: 'Attempts' })).getAllByRole('listitem');

beforeEach(() => {
  vi.useFakeTimers({ now: NOW_MS });
});
afterEach(() => {
  vi.useRealTimers();
});

describe('the attempts of a task run', () => {
  it('have a row for each phase, with its time, and a mark of how they ended', () => {
    show(failedTask);
    const [first] = rows();
    expect([...first!.querySelectorAll('[data-phase]')].map(row => row.getAttribute('data-phase'))).toEqual([
      'queue wait',
      'seat wait',
      'running',
      'retry wait',
    ]);
    expect(first!.textContent).toMatch(/^1/);
    expect(first!.textContent).toContain('running4.00s');
    expect(within(first!).getByLabelText('retried')).toBeTruthy();
    expect(within(rows().at(-1)!).getByLabelText('failed')).toBeTruthy();
  });

  it('say once for each attempt that its output was cut, and after which chunk', () => {
    const cut = (attempt: Attempt, output_cut_after: number | null): Attempt => ({ ...attempt, output_cut_after });
    const [first] = failedTask.attempts;
    const uncut = failedTask.attempts.map(attempt => cut(attempt, null));
    show({ ...failedTask, attempts: uncut });
    expect(screen.queryByText(/output cut/)).toBeNull();
    cleanup();

    // A drain gave the first entry back: the same attempt goes on in the second one.
    const given = { ...cut(first!, 8_412), status: { kind: 'released_at_drain' as const } };
    show({ ...failedTask, attempts: [given, cut(first!, 8_412), ...uncut.slice(1)] });
    expect(screen.getAllByText('output cut after chunk 8,412')).toHaveLength(1);
    expect(outputCutWords(8_412).hint).toContain('The chunks up to 8,412 are stored');
    expect(outputCutWords(0).words).toBe('output cut before the first chunk');
  });

  it('have the same phases in the strip, in the order of their time', () => {
    show(failedTask);
    const strip = screen.getByRole('group', { name: 'The time of the attempts, in order' });
    const phases = attemptPhases(failedTask.attempts, DUE_MS, NOW_MS);
    expect(strip.children).toHaveLength(phases.length);
    expect(strip.textContent).toContain(phaseWords(phases[0]!, failedTask.attempts[0]!, DUE_MS));
  });

  it('have a key entry with the whole time of each phase that the drawing has, and for no other', () => {
    const phases = attemptPhases(failedTask.attempts, DUE_MS, NOW_MS);
    const queueOnly = phases.filter(phase => phase.kind === 'queue wait').slice(0, 1);

    expect(panelKey(phases).map(item => item.label)).toEqual(['queue wait', 'seat wait', 'running', 'retry wait']);
    expect(panelKey(queueOnly)).toHaveLength(1);
    expect(panelKey(queueOnly)[0]!.value).toMatch(/s$/);
  });

  it('show each error once, with the attempts that had it', () => {
    show(failedTask);
    const errors = screen.getByRole('list', { name: 'Errors of the attempts' });
    expect(errors.textContent).toContain('TASK_TIMEOUTattempt 1the attempt passed its timeout of 30 s');
    expect(errors.textContent).toContain('ATTEMPT_CRASHED_ITS_CHILD_PROCESSattempt 3');
    expect([attemptsText([2]), attemptsText([1, 2, 5])]).toEqual(['attempt 2', 'attempts 1, 2, 5']);
  });

  it('show no error list for a run with no error, and say what a live attempt does', () => {
    show(completedTask);
    expect(screen.queryByRole('list', { name: 'Errors of the attempts' })).toBeNull();
    expect(attemptEndText(runningTask.attempts.at(-1)!)).toBe('begun');
    expect(attemptEndText(failedTask.attempts.at(-1)!)).toBe('failed by recovery · signal 9');
  });
});
