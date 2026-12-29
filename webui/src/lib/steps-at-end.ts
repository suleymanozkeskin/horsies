// What a cancel or a fail does with the open steps of a run, when the running
// ones may finish.

import type { Step, StepKind, StepTiming } from '@/types/api';

export type StepsAtEnd =
  | {
      kind: 'COUNTED';
      /** Task steps whose body runs: they finish. */
      finishing: number;
      /** Every other open step but a child run: it stops. */
      stopping: number;
      /** Child runs that go on or end, as the start of each says. */
      children: number;
    }
  /** The page has not read every open step or every attempt. */
  | { kind: 'NOT_COUNTED' };

const TASK_KINDS: ReadonlySet<StepKind> = new Set(['QUEUED_TASK', 'INLINE_TASK', 'DATABASE_TASK']);

const isOpen = ({ state }: Step): boolean => state === 'PENDING' || state === 'READY' || state === 'STARTED';

/** `timing` is `undefined` while the page has not read it. */
export function stepsAtEnd(steps: readonly Step[], stepsTruncated: boolean, timing: StepTiming | undefined): StepsAtEnd {
  if (stepsTruncated || timing === undefined) {
    return { kind: 'NOT_COUNTED' };
  }
  const bodyRuns = new Set(
    timing.steps
      .filter(({ attempts }) => attempts.some(attempt => attempt.end.kind === 'OPEN' && attempt.began_at !== null))
      .map(step => step.step_seq)
  );
  const open = steps.filter(isOpen);
  const finishing = open.filter(step => TASK_KINDS.has(step.kind) && bodyRuns.has(step.step_seq)).length;
  const children = open.filter(step => step.kind === 'CHILD_WORKFLOW' && step.state === 'STARTED').length;
  return { kind: 'COUNTED', finishing, children, stopping: open.length - finishing - children };
}
