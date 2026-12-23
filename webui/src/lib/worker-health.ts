// What is wrong with a worker that is up, in marks for its card and its line.
// Pure.

import { settingTime } from '@/lib/started-with';
import { statusLabel } from '@/lib/status-utils';
import { instantMs } from '@/lib/time-text';
import type { ChildFacts, ExecutionMode, Worker } from '@/types/api';

export const MODE_WORDS: Record<ExecutionMode, string> = { ISOLATED: 'isolated', SHARED_ASYNC: 'async', SHARED_THREAD: 'thread' };

export type HealthKind = 'draining' | 'child' | 'seats_down';

export interface HealthMark {
  /** Unique in the marks of one worker. */
  key: string;
  kind: HealthKind;
  tone: 'error' | 'warning';
  /** `async 4711: 1 stuck, killed in 25s` */
  words: string;
  /** The words where the row has little room: `1 stuck, killed in 25s` */
  short: string;
  hint: string;
}

const MS_PER_SECOND = 1_000;

/** A time in whole seconds: `1m 12s`. A time that is over is `0s`. */
export const wholeSeconds = (ms: number): string => settingTime(Math.max(Math.round(ms / MS_PER_SECOND), 0) * MS_PER_SECOND);

function childMark(child: ChildFacts, nowMs: number): HealthMark | null {
  if (child.state === 'SERVING' && child.stuck === 0) {
    return null;
  }
  const state = child.stuck > 0 ? `${child.stuck} stuck` : statusLabel(child.state);
  const end = child.drain.kind === 'running' ? `, killed in ${wholeSeconds(instantMs(child.drain.deadline) - nowMs)}` : '';
  const isLost = child.stuck > 0 || child.state === 'KILLED';
  return {
    key: `child ${child.pid}`,
    kind: 'child',
    tone: isLost ? 'error' : 'warning',
    words: `${MODE_WORDS[child.mode]} ${child.pid}: ${state}${end}`,
    short: `${state}${end}`,
    hint: isLost
      ? 'An occupant of this child process did not end in time. The worker kills the process and starts a new one.'
      : 'This child process takes no new work. The worker starts a new one after its end.',
  };
}

/** The marks of `worker`: its drain, its child processes in trouble, and its
 * seats out of service. */
export function healthMarks({ liveness, snapshot }: Worker, nowMs: number): HealthMark[] {
  const marks: HealthMark[] = [];
  if (liveness.kind === 'draining') {
    const words = `draining for ${wholeSeconds(nowMs - instantMs(liveness.requested_at))}`;
    marks.push({
      key: 'draining',
      kind: 'draining',
      tone: 'warning',
      words,
      short: words,
      hint: 'The worker claims nothing new. Its running work ends, and then the worker ends.',
    });
  }
  marks.push(...(snapshot?.children ?? []).flatMap(child => childMark(child, nowMs) ?? []));
  const down = snapshot?.seats.down ?? 0;
  if (down > 0) {
    const words = `${down.toLocaleString('en-US')} ${down === 1 ? 'seat' : 'seats'} down`;
    marks.push({ key: 'seats down', kind: 'seats_down', tone: 'warning', words, short: words, hint: 'Seats that take no work until their child process is replaced.' });
  }
  return marks;
}

/** The marks of a group of workers in short: `1 draining`, `2 with a child in trouble`. */
export function groupMarks(workers: readonly Worker[], nowMs: number): HealthMark[] {
  const all = workers.map(worker => healthMarks(worker, nowMs));
  const words: Record<HealthKind, string> = { draining: 'draining', child: 'with a child in trouble', seats_down: 'with seats down' };
  return (['draining', 'child', 'seats_down'] as const).flatMap(kind => {
    const own = all.flatMap(marks => marks.find(mark => mark.kind === kind) ?? []);
    return own.length === 0 ? [] : [{ ...own[0]!, key: kind, words: `${own.length} ${words[kind]}`, short: `${own.length} ${words[kind]}` }];
  });
}

const BYTES_PER_MIB = 1_048_576;

/** The memory of the worker and its child processes: `911 MiB`. `null`: a part
 * of it was not measured. */
export function memoryText({ snapshot }: Worker): string | null {
  if (snapshot === null || snapshot.memory_bytes === null || snapshot.children_memory_bytes === null) {
    return null;
  }
  return `${Math.round((snapshot.memory_bytes + snapshot.children_memory_bytes) / BYTES_PER_MIB).toLocaleString('en-US')} MiB`;
}

/** The stuck occupants of the seats of `execution`. */
export const stuckOf = ({ snapshot }: Worker, execution: ExecutionMode): number =>
  (snapshot?.children ?? []).filter(child => child.mode === execution).reduce((sum, child) => sum + child.stuck, 0);
