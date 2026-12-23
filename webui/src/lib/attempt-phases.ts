// The times of the attempts of a task run as phases in time order: the wait
// for a worker, the wait for a seat, the run of the body, and the wait for the
// retry. Pure: no React, no DOM, no clock.

import { instantMs } from '@/lib/time-text';
import type { Attempt } from '@/types/api';

export const PHASE_KINDS = ['queue wait', 'seat wait', 'running', 'retry wait'] as const;
export type PhaseKind = (typeof PHASE_KINDS)[number];

/** One phase of one attempt. */
export interface Phase {
  /** The place of the attempt in the list of the run. */
  entry: number;
  kind: PhaseKind;
  fromMs: number;
  toMs: number;
  /** The phase goes on: `toMs` is the time of the drawing. */
  isOpen: boolean;
}

const msOf = (text: string | null): number | null => (text === null ? null : instantMs(text));

/** The phase from `fromMs` to `toMs`. A live attempt with no `toMs` is still in
 * it. `null`: a time that the record does not have, or no time at all between
 * the two. */
function phase(
  at: { entry: number; isLive: boolean; nowMs: number },
  kind: PhaseKind,
  fromMs: number | null,
  toMs: number | null
): Phase | null {
  if (fromMs === null) {
    return null;
  }
  const isOpen = at.isLive && toMs === null;
  const endMs = isOpen ? at.nowMs : toMs;
  return endMs === null || endMs <= fromMs ? null : { entry: at.entry, kind, fromMs, toMs: endMs, isOpen };
}

/** The phases of `attempts` in time order. The first attempt is due at `dueMs`;
 * a later one is due when the attempt before it gives its retry time, else when
 * that attempt ended. No phase reaches past `nowMs`. */
export function attemptPhases(attempts: readonly Attempt[], dueMs: number, nowMs: number): Phase[] {
  const phases: (Phase | null)[] = [];
  let readyMs: number | null = dueMs;
  attempts.forEach((attempt, entry) => {
    const at = { entry, isLive: attempt.status.kind === 'live', nowMs };
    const claimedMs = msOf(attempt.claimed_at);
    const beganMs = msOf(attempt.began_at);
    const endedMs = msOf(attempt.ended_at);
    const retryMs = msOf(attempt.retry_due_at);
    phases.push(
      phase(at, 'queue wait', readyMs, claimedMs),
      // A step that runs inside a turn has the claim of the turn, which is
      // before the step is due: no attempt waits for a seat before that.
      phase(at, 'seat wait', claimedMs === null ? null : Math.max(claimedMs, readyMs ?? claimedMs), beganMs ?? endedMs),
      phase(at, 'running', beganMs, endedMs),
      phase(at, 'retry wait', endedMs, retryMs === null ? null : Math.min(retryMs, nowMs))
    );
    readyMs = retryMs ?? endedMs;
  });
  return phases.filter(each => each !== null);
}

/** The time of a phase, in ms. */
export const phaseMs = (each: Phase): number => each.toMs - each.fromMs;

/** One error of the attempts, with the numbers of the attempts that had it. */
export interface AttemptError {
  code: string;
  message: string | null;
  attempts: number[];
}

/** The errors of `attempts`, each once, in the order of their first attempt.
 * Two errors are the same when their code and their message are. */
export function attemptErrors(attempts: readonly Attempt[]): AttemptError[] {
  const errors: AttemptError[] = [];
  for (const { attempt, error_code: code, error_message: message } of attempts) {
    if (code === null) {
      continue;
    }
    const same = errors.find(each => each.code === code && each.message === message);
    if (same === undefined) {
      errors.push({ code, message, attempts: [attempt] });
    } else if (!same.attempts.includes(attempt)) {
      same.attempts.push(attempt);
    }
  }
  return errors;
}
