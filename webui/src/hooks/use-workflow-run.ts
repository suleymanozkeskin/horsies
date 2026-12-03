import { useMemo } from 'react';

import { useQuery, useQueryClient } from '@tanstack/react-query';

import { fallbackInterval, useLiveMode } from '@/events/live-provider';
import { readClockOf, type ReadClock } from '@/hooks/use-draw-time';
import { assertNever } from '@/lib/exhaustive';
import { runPollRate } from '@/lib/run-state';
import { queryKeys } from '@/lib/query-keys';
import { getWorkflowRun } from '@/services/workflows-api';
import type { WorkflowRunDetail } from '@/types/workflows';

const POLL_WHILE_ACTIVE_MS = 4_000;
const POLL_WHILE_HELD_MS = 15_000;

function hasOpenSegment(detail: WorkflowRunDetail): boolean {
  switch (detail.timing.kind) {
    case 'unavailable':
      return false;
    case 'composed':
      return detail.timing.open_segments;
    default:
      return assertNever(detail.timing, 'run timing');
  }
}

/**
 * The base interval of the run view, before the live mode applies; `false`
 * means no poll. The rate of the run state decides:
 * - `FAST`: the run advances by itself.
 * - `SLOW`: an operator action may change it, from another client; an open
 *   segment still polls fast.
 * - `NONE`: only an open segment or an open pause (a CANCELLED run whose
 *   nodes drain) polls.
 */
export function runViewPollMs(detail: WorkflowRunDetail): number | false {
  const rate = runPollRate(detail.run.status);
  switch (rate) {
    case 'FAST':
      return POLL_WHILE_ACTIVE_MS;
    case 'SLOW':
      return hasOpenSegment(detail) ? POLL_WHILE_ACTIVE_MS : POLL_WHILE_HELD_MS;
    case 'NONE':
      return hasOpenSegment(detail) ? POLL_WHILE_ACTIVE_MS : false;
    default:
      return assertNever(rate, 'run poll rate');
  }
}

/** True while the run view polls the run. */
export function runIsChanging(detail: WorkflowRunDetail): boolean {
  return runViewPollMs(detail) !== false;
}

/**
 * One run's DAG. `boostInterval` overrides the cadence while an action settles
 * in fallback mode; `workflowId` null disables the query. `readClock` is the
 * clock of the current `detail` (its `as_of` and its arrival time); it is
 * undefined exactly when `detail` is.
 */
export function useWorkflowRun(
  workflowId: string | null,
  boostInterval: number | false = false
): {
  detail: WorkflowRunDetail | undefined;
  readClock: ReadClock | undefined;
  isLoading: boolean;
  isError: boolean;
  reread: () => Promise<WorkflowRunDetail | undefined>;
} {
  const mode = useLiveMode();
  const queryClient = useQueryClient();
  const { data, dataUpdatedAt, isLoading, isError } = useQuery({
    queryKey: queryKeys.workflowRun(workflowId),
    enabled: workflowId !== null,
    queryFn: () => getWorkflowRun(workflowId as string),
    refetchInterval: query => {
      if (boostInterval !== false) {
        return boostInterval;
      }
      const detail = query.state.data;
      if (detail === undefined) {
        return false;
      }
      const pollMs = runViewPollMs(detail);
      return pollMs === false ? false : fallbackInterval(mode, pollMs);
    },
  });

  const readClock = useMemo(
    () => (data === undefined ? undefined : readClockOf(data.timing, dataUpdatedAt)),
    [data, dataUpdatedAt]
  );

  const reread = async (): Promise<WorkflowRunDetail | undefined> => {
    if (workflowId === null) {
      return undefined;
    }
    return queryClient.fetchQuery({
      queryKey: queryKeys.workflowRun(workflowId),
      queryFn: () => getWorkflowRun(workflowId),
    });
  };

  return { detail: data, readClock, isLoading, isError, reread };
}
