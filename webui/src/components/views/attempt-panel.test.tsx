// The attempts of a task run, drawn from the JSON examples that the core
// writes (`test/server-views.ts`).

import { render, screen, within } from '@testing-library/react';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

import { attemptEndText, AttemptPanel, attemptsText, panelKey, phaseWords } from '@/components/views/attempt-panel';
import { attemptPhases } from '@/lib/attempt-phases';
import { instantMs } from '@/lib/time-text';
import { completedTask, failedTask, runningTask } from '@/test/server-views';
import type { TaskDetail } from '@/types/api';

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
  it('have a row with the worker, the time of the run and the end', () => {
    show(failedTask);
    const [first] = rows();
    expect(first!.textContent).toMatch(/^1worker 7/);
    expect(first!.textContent).toContain('4.00s');
    expect(first!.textContent).toMatch(/retried$/);
    expect(rows().at(-1)!.textContent).toMatch(/failed by recovery · signal 9$/);
  });

  it('have a bar for each phase, and the strip has the same phases in order', () => {
    show(failedTask);
    expect([...rows()[0]!.querySelectorAll('[data-phase]')].map(bar => bar.getAttribute('data-phase'))).toEqual([
      'queue wait',
      'seat wait',
      'running',
      'retry wait',
    ]);
    const strip = screen.getByRole('group', { name: 'The time of the attempts, in order' });
    const phases = attemptPhases(failedTask.attempts, DUE_MS, NOW_MS);
    expect(strip.children).toHaveLength(phases.length);
    expect(strip.textContent).toContain(phaseWords(phases[0]!, failedTask.attempts[0]!, DUE_MS));
  });

  it('have a key entry for each mark that the drawing has, and for no other', () => {
    const labels = ({ attempts, run }: TaskDetail): string[] =>
      panelKey(attempts, attemptPhases(attempts, instantMs(run.due_at), NOW_MS)).map(item => item.label);
    expect(labels(failedTask)).toEqual(['retried', 'failed', 'queue wait', 'seat wait', 'retry wait']);
    expect(labels(runningTask)).toContain('released at a drain');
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
  });
});
