// What is wrong with a worker that is up, in marks for its card and its line.
// Pure.

import type { ReadClock } from '@/lib/read-clock';
import { settingTime } from '@/lib/started-with';
import { statusLabel } from '@/lib/status-utils';
import { instantMs } from '@/lib/time-text';
import type { ChildFacts, ExecutionMode, Worker, WorkerStart } from '@/types/api';

export const MODE_WORDS: Record<ExecutionMode, string> = { ISOLATED: 'isolated', SHARED_ASYNC: 'async', SHARED_THREAD: 'thread' };

export type HealthKind = 'late' | 'draining' | 'child' | 'seats_down' | 'relay_polls';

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
    words: `${MODE_WORDS[child.execution]} ${child.pid}: ${state}${end}`,
    short: `${state}${end}`,
    hint: isLost
      ? 'An occupant of this child process did not end in time. The worker kills the process and starts a new one.'
      : 'This child process takes no new work. The worker starts a new one after its end.',
  };
}

/** A beat is late after this many beat intervals: one is the normal age of the
 * last beat, and the second one leaves time for a slow write. Engine tuning: the
 * mark is only for the eye, and the death span alone decides over the worker. */
const LATE_AFTER_BEATS = 2;

/** The age of the last beat when the workers were read. Between two reads the
 * page does not see the new beats, so a later age says nothing. */
export const beatAgeMs = ({ last_beat_at }: Worker, { readMs }: ReadClock): number => readMs - instantMs(last_beat_at);

/** Whether `worker` is up and its last beat was late when the workers were read. */
export function isLate(worker: Worker, clock: ReadClock): boolean {
  const {
    liveness,
    start: { profile },
  } = worker;
  const isUp = liveness.kind === 'live' || liveness.kind === 'draining';
  return isUp && profile !== null && beatAgeMs(worker, clock) > LATE_AFTER_BEATS * profile.beat_interval_ms;
}

function lateMark(worker: Worker, nowMs: number): HealthMark {
  const left = instantMs(worker.last_beat_at) + worker.start.death_span_ms - nowMs;
  return {
    key: 'late',
    kind: 'late',
    tone: 'error',
    words: `declared dead in ${wholeSeconds(left)}`,
    short: `dead in ${wholeSeconds(left)}`,
    hint: 'Its beat is late. When no beat comes, another worker declares it dead at about this time. Its work runs again elsewhere after that.',
  };
}

/** `draining for 40s, at most 4m 20s more` */
function drainWords(requestedMs: number, { profile }: WorkerStart, nowMs: number): string {
  const words = `draining for ${wholeSeconds(nowMs - requestedMs)}`;
  return profile === null ? words : `${words}, at most ${wholeSeconds(requestedMs + profile.drain_timeout_ms - nowMs)} more`;
}

/** The marks of `worker`: its late beat, its drain, its child processes in trouble, and its
 * seats out of service, and its relays that poll. */
export function healthMarks(worker: Worker, clock: ReadClock): HealthMark[] {
  const { nowMs } = clock;
  const { liveness, snapshot, start } = worker;
  const marks: HealthMark[] = isLate(worker, clock) ? [lateMark(worker, nowMs)] : [];
  if (liveness.kind === 'draining') {
    const requestedMs = instantMs(liveness.requested_at);
    marks.push({
      key: 'draining',
      kind: 'draining',
      tone: 'warning',
      words: drainWords(requestedMs, start, nowMs),
      short: `draining for ${wholeSeconds(nowMs - requestedMs)}`,
      hint: 'The worker claims nothing new. Its running work ends, and then the worker ends.',
    });
  }
  marks.push(...(snapshot?.children ?? []).flatMap(child => childMark(child, nowMs) ?? []));
  const down = snapshot?.seats.down ?? 0;
  if (down > 0) {
    const words = `${down.toLocaleString('en-US')} ${down === 1 ? 'seat' : 'seats'} down`;
    marks.push({ key: 'seats down', kind: 'seats_down', tone: 'warning', words, short: words, hint: 'Seats that take no work until their child process is replaced.' });
  }
  // A stopped or dead worker has no relay: its last snapshot says what was.
  const isUp = liveness.kind === 'live' || liveness.kind === 'draining';
  const polled = isUp ? (snapshot?.app_databases_without_listen ?? []) : [];
  if (polled.length > 0) {
    marks.push({
      key: 'relay polls',
      kind: 'relay_polls',
      tone: 'warning',
      words: `relay polls: ${polled.map(({ name, since }) => `${name} for ${wholeSeconds(nowMs - instantMs(since))}`).join(', ')}`,
      short: polled.length === 1 ? 'relay polls' : `relay polls ${polled.length}`,
      hint: 'The relay of these app databases has no LISTEN, so it looks for held calls about every 5 seconds. While an app database does not answer, its held calls wait. The worker tries the LISTEN again.',
    });
  }
  return marks;
}

/** The words of each kind in a group. A kind with no words does not pass the type check. */
const WORDS_OF_KIND: Record<HealthKind, string> = {
  late: 'late',
  draining: 'draining',
  child: 'with a child in trouble',
  seats_down: 'with seats down',
  relay_polls: 'with a relay that polls',
};

/** Every kind with its words, in the order of the marks: from the record itself, so that no kind is left out. */
const GROUP_WORDS = Object.entries(WORDS_OF_KIND) as [HealthKind, string][];

/** The marks of a group of workers in short: `1 draining`, `2 with a child in trouble`. */
export function groupMarks(workers: readonly Worker[], clock: ReadClock): HealthMark[] {
  const all = workers.map(worker => healthMarks(worker, clock));
  return GROUP_WORDS.flatMap(([kind, words]) => {
    const own = all.flatMap(marks => marks.find(mark => mark.kind === kind) ?? []);
    return own.length === 0 ? [] : [{ ...own[0]!, key: kind, words: `${own.length} ${words}`, short: `${own.length} ${words}` }];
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
  (snapshot?.children ?? []).filter(child => child.execution === execution).reduce((sum, child) => sum + child.stuck, 0);
