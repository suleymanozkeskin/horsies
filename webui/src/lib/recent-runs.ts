// What the page shows of the newest task runs: the state of a row, its times,
// and the query of the filters. Pure: no React, no DOM.

import { assertNever } from '@/lib/exhaustive';
import type { QueryParams } from '@/lib/http';
import { instantMs } from '@/lib/time-text';
import type { ErrorFamily, RunStatus, StatusCount, TaskEntry } from '@/types/api';

/** The states of a run that has not ended, in the order of its life. */
export const LIVE_STATUSES = [
  'WAITING',
  'WAITS_FOR_PLACE',
  'WAITS_FOR_WORKFLOW_RUN',
  'CLAIMED',
  'RUNNING',
  'CANCELLING',
] as const satisfies readonly RunStatus[];

/** The ends of a run. */
export const END_STATUSES = [
  'COMPLETED',
  'FAILED',
  'CANCELLED',
  'DEADLINE_PASSED',
] as const satisfies readonly RunStatus[];

/** The live states that a page of ordinary runs shows even at zero. The
 * others show only when a run is in them. */
const ALWAYS_SHOWN: ReadonlySet<RunStatus> = new Set([
  'WAITING',
  'WAITS_FOR_PLACE',
  'CLAIMED',
  'RUNNING',
  ...END_STATUSES,
]);

export const SORT_KEYS = [
  'SENT_AT',
  'ENDED_AT',
  'TASK',
  'QUEUE',
  'WORKER',
  'STATUS',
  'ATTEMPT',
  'WAIT',
  'RUN_TIME',
] as const;
export type SortKey = (typeof SORT_KEYS)[number];

export interface RecentFilters {
  task: string | null;
  queue: string | null;
  worker: string | null;
  errorCode: string | null;
  status: RunStatus | null;
  retriedOnly: boolean;
}

export interface RecentSort {
  key: SortKey;
  dir: 'ASC' | 'DESC';
}

export const NO_FILTERS: RecentFilters = {
  task: null,
  queue: null,
  worker: null,
  errorCode: null,
  status: null,
  retriedOnly: false,
};

export const NEWEST_FIRST: RecentSort = { key: 'SENT_AT', dir: 'DESC' };

/** The rows that one request asks for. */
export const PAGE_ROWS = 50;

/** The most rows of one answer: the page bound of the server. */
export const ROWS_MAXIMUM = 1_000;

export const recentQuery = (filters: RecentFilters, sort: RecentSort, rows: number): QueryParams => ({
  task: filters.task,
  queue: filters.queue,
  worker: filters.worker,
  error_code: filters.errorCode,
  status: filters.status,
  retried: filters.retriedOnly ? true : null,
  sort: sort.key,
  dir: sort.dir,
  size: rows,
});

/** The order after a click on the head of the column `key`: the largest value
 * first, then the smallest. */
export const sortAfter = (sort: RecentSort, key: SortKey): RecentSort => ({
  key,
  dir: sort.key === key && sort.dir === 'DESC' ? 'ASC' : 'DESC',
});

export const countOf = (counts: StatusCount[], status: RunStatus): number =>
  counts.find(count => count.status === status)?.count ?? 0;

/** The states of `among` that the page shows, each with its count. */
export const shownCounts = (counts: StatusCount[], among: readonly RunStatus[]): StatusCount[] =>
  among
    .map(status => ({ status, count: countOf(counts, status) }))
    .filter(({ status, count }) => count > 0 || ALWAYS_SHOWN.has(status));

/** Every run of a group of counts. */
export const totalOf = (counts: StatusCount[]): number =>
  counts.reduce((total, { count }) => total + count, 0);

export interface RowTimes {
  /** From the due time to the latest claim, or to now while no worker has it. */
  waitedMs: number;
  /** From the begin of the latest attempt to its end, or to now. `null`: no
   * attempt began. */
  ranMs: number | null;
}

export function rowTimes(entry: TaskEntry, nowMs: number): RowTimes {
  const endMs = entry.ended_at === null ? nowMs : instantMs(entry.ended_at);
  const claimedMs = entry.claimed_at === null ? endMs : instantMs(entry.claimed_at);
  return {
    waitedMs: Math.max(claimedMs - instantMs(entry.due_at), 0),
    ranMs: entry.began_at === null ? null : Math.max(endMs - instantMs(entry.began_at), 0),
  };
}

export const FAMILY_WORDS: Record<ErrorFamily, { label: string; hint: string }> = {
  DECLARED: { label: 'declared', hint: 'The task returned an error that the app declares.' },
  OPERATIONAL: { label: 'operational', hint: 'Code raised, a worker or a child process died, or the database failed.' },
  CONTRACT: { label: 'contract', hint: 'A value of the task or of its call does not fit the definition.' },
  RETRIEVAL: { label: 'retrieval', hint: 'A read of another run gave no result.' },
  OUTCOME: { label: 'outcome', hint: 'The run was cancelled, timed out, passed its deadline, or a run below it failed.' },
  OTHER: { label: 'other', hint: 'A code of horsies outside the four families.' },
};

export function familyColor(family: ErrorFamily): string {
  switch (family) {
    case 'DECLARED':
      return 'var(--muted-foreground)';
    case 'OPERATIONAL':
      return 'var(--error)';
    case 'CONTRACT':
      return 'var(--warning-dark)';
    case 'RETRIEVAL':
      return 'var(--info)';
    case 'OUTCOME':
      return 'var(--cancelled)';
    case 'OTHER':
      return 'var(--border)';
    default:
      return assertNever(family, 'error family');
  }
}
