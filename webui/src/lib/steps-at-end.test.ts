import { describe, expect, it } from 'vitest';

import { stepsAtEnd } from '@/lib/steps-at-end';
import { waitingGraphRun } from '@/test/server-views';
import type { AttemptTimes, Step, StepKind, StepState } from '@/types/api';

const [anyStep] = waitingGraphRun.steps;
const step = (step_seq: number, kind: StepKind, state: StepState): Step => ({ ...anyStep!, step_seq, kind, state });
const attempt = (began_at: string | null): AttemptTimes => ({
  attempt: 1,
  due_at: '2026-12-23T10:00:00Z',
  claimed_at: null,
  began_at,
  worker_id: null,
  end: { kind: 'OPEN' },
});
const began = attempt('2026-12-23T10:00:01Z');

const STEPS = [
  step(1, 'QUEUED_TASK', 'SUCCEEDED'),
  step(2, 'QUEUED_TASK', 'STARTED'),
  step(3, 'QUEUED_TASK', 'STARTED'),
  step(4, 'SIGNAL_WAIT', 'STARTED'),
  step(5, 'QUEUED_TASK', 'PENDING'),
  step(6, 'CHILD_WORKFLOW', 'STARTED'),
  step(7, 'CHILD_WORKFLOW', 'PENDING'),
];
const TIMING = {
  steps: [
    { step_seq: 2, attempts: [began] },
    { step_seq: 3, attempts: [attempt(null)] },
  ],
  attempts_truncated: false,
};

describe('the steps at the end of a run', () => {
  it('finishes only the task whose body runs', () => {
    expect(stepsAtEnd(STEPS, false, TIMING)).toEqual({ kind: 'COUNTED', finishing: 1, stopping: 4, children: 1 });
  });

  it('stops a task that waits for its retry', () => {
    const retried = { ...began, end: { kind: 'RETRIED', ended_at: '2026-12-23T10:00:02Z', error_code: 'E' } } as const;
    const timing = { steps: [{ step_seq: 2, attempts: [retried, attempt(null)] }], attempts_truncated: false };
    expect(stepsAtEnd(STEPS.slice(1, 2), false, timing)).toEqual({ kind: 'COUNTED', finishing: 0, stopping: 1, children: 0 });
  });

  it('counts nothing without every step and every attempt', () => {
    expect(stepsAtEnd(STEPS, true, TIMING)).toEqual({ kind: 'NOT_COUNTED' });
    expect(stepsAtEnd(STEPS, false, undefined)).toEqual({ kind: 'NOT_COUNTED' });
  });
});
