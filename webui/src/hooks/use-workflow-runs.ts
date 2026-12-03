import { keepPreviousData, useQuery } from '@tanstack/react-query';

import { fallbackInterval, useLiveMode } from '@/events/live-provider';
import { runPollRate } from '@/lib/run-state';
import { queryKeys } from '@/lib/query-keys';
import { getWorkflowNames, listWorkflowRuns } from '@/services/workflows-api';
import type { CoreRunState, WorkflowRunSummary } from '@/types/workflows';

const POLL_WHILE_ACTIVE_MS = 5_000;
const POLL_WHILE_HELD_MS = 15_000;

/** The interval of the run list: the fastest rate that one listed run needs. */
function listInterval(
  runs: WorkflowRunSummary[] | undefined,
  mode: Parameters<typeof fallbackInterval>[0]
): number | false {
  if (runs === undefined) {
    return false;
  }
  const rates = runs.map(run => runPollRate(run.status));
  if (rates.includes('FAST')) {
    return fallbackInterval(mode, POLL_WHILE_ACTIVE_MS);
  }
  return rates.includes('SLOW') ? fallbackInterval(mode, POLL_WHILE_HELD_MS) : false;
}

/** Distinct root-workflow names for the picker filter. Fetched once. */
export function useWorkflowNames(): { names: string[] } {
  const { data } = useQuery({
    queryKey: queryKeys.workflowNames(),
    queryFn: getWorkflowNames,
    staleTime: Infinity,
  });
  return { names: data ?? [] };
}

export function useWorkflowRuns(
  name: string | null,
  status: CoreRunState | null
): { runs: WorkflowRunSummary[]; isLoading: boolean; isError: boolean } {
  const mode = useLiveMode();
  const { data, isLoading, isError } = useQuery({
    queryKey: queryKeys.workflowRuns(name, status),
    queryFn: () =>
      listWorkflowRuns({
        ...(name === null ? {} : { name }),
        ...(status === null ? {} : { status }),
      }),
    refetchInterval: query => listInterval(query.state.data, mode),
    // The filters are part of the key: keep the rail populated across a filter
    // change so it does not blank and lose its scroll position.
    placeholderData: keepPreviousData,
  });
  return { runs: data ?? [], isLoading, isError };
}
