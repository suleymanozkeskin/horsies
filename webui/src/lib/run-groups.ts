// The runs that share a task, a queue or a worker, as rows: how many are live,
// how many failed, and the share of the ended ones that failed.

import { END_STATUSES, LIVE_STATUSES } from '@/lib/recent-runs';
import type { RunGroup, RunStatus, StatusCount } from '@/types/api';

export type FailedShare =
  /** No run of the group ended, so no share exists. */
  | { kind: 'NONE_ENDED' }
  /** From 0 to 1. */
  | { kind: 'OF_ENDED'; share: number };

export interface GroupRow {
  name: string;
  /** The states with a run, in the order of the life of a run. */
  counts: StatusCount[];
  runs: number;
  live: number;
  failed: number;
  failedShare: FailedShare;
}

const LIFE_ORDER: readonly RunStatus[] = [...LIVE_STATUSES, ...END_STATUSES];

const sumOf = (counts: readonly StatusCount[], among: readonly RunStatus[]): number =>
  counts.reduce((sum, { status, count }) => sum + (among.includes(status) ? count : 0), 0);

function groupRow({ name, counts }: RunGroup): GroupRow {
  const live = sumOf(counts, LIVE_STATUSES);
  const ended = sumOf(counts, END_STATUSES);
  const failed = sumOf(counts, ['FAILED']);
  return {
    name,
    counts: LIFE_ORDER.flatMap(status => counts.filter(count => count.status === status && count.count > 0)),
    runs: live + ended,
    live,
    failed,
    failedShare: ended === 0 ? { kind: 'NONE_ENDED' } : { kind: 'OF_ENDED', share: failed / ended },
  };
}

const shareOf = ({ failedShare }: GroupRow): number => (failedShare.kind === 'NONE_ENDED' ? 0 : failedShare.share);

/** The rows, the highest share of failed runs first. Equal ones keep their order. */
export const groupRows = (groups: readonly RunGroup[]): GroupRow[] => groups.map(groupRow).sort((a, b) => shareOf(b) - shareOf(a));

/** The end of the axis of the shares: a half, or the whole when one passes it. */
export const shareAxisEnd = (rows: readonly GroupRow[]): 0.5 | 1 => (rows.some(row => shareOf(row) > 0.5) ? 1 : 0.5);
