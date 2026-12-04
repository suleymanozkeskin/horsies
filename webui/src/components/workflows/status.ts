import { assertNever } from '@/lib/exhaustive';
import {
  CORE_RUN_STATES,
  type CoreRunState,
  type WorkflowStatus,
} from '@/types/workflows';

/** Node statuses in display order: the order of the status counts of a run. */
export const NODE_STATUS_ORDER: WorkflowStatus[] = [
  'COMPLETED',
  'RUNNING',
  'FAILED',
  'PENDING',
  'READY',
  'ENQUEUED',
  'SKIPPED',
  'PAUSED',
  'CANCELLED',
  'EXPIRED',
];

/** Run states offered as run-list filters, in display order: the core states. */
export const RUN_STATUS_FILTERS: readonly CoreRunState[] = CORE_RUN_STATES;

/** The outcome of reading a run-list filter value from the select. */
export type RunStatusFilterParse =
  | { kind: 'any' }
  | { kind: 'state'; state: CoreRunState }
  | { kind: 'unknown'; value: string };

/** Parses the select value: `null` is "any status"; a non-filter text is `unknown`. */
export function parseRunStatusFilter(value: string | null): RunStatusFilterParse {
  if (value === null) {
    return { kind: 'any' };
  }
  const state = RUN_STATUS_FILTERS.find(candidate => candidate === value);
  return state === undefined ? { kind: 'unknown', value } : { kind: 'state', state };
}

/**
 * The filter a parse outcome selects: `null` for any status. The `unknown`
 * outcome is a defect (the select gives only its option values or `null`), so
 * it throws an Error that names the refused text.
 */
export function runStatusFilterOf(parsed: RunStatusFilterParse): CoreRunState | null {
  switch (parsed.kind) {
    case 'any':
      return null;
    case 'state':
      return parsed.state;
    case 'unknown':
      throw new Error(
        `run status filter: the select gave '${parsed.value}', which is no core run state`
      );
    default:
      return assertNever(parsed, 'run status filter');
  }
}

/** The number of nodes in one status. */
export interface StatusCount {
  status: WorkflowStatus;
  count: number;
}

/** The statuses of the nodes with their counts: the statuses of
 * NODE_STATUS_ORDER first, in that order, then any other status in name
 * order. A status with no node is left out. */
export function nodeStatusCounts(statuses: readonly WorkflowStatus[]): StatusCount[] {
  const counts = new Map<WorkflowStatus, number>();
  for (const status of statuses) {
    counts.set(status, (counts.get(status) ?? 0) + 1);
  }
  const known = NODE_STATUS_ORDER.filter(status => counts.has(status));
  const other = [...counts.keys()].filter(status => !NODE_STATUS_ORDER.includes(status)).sort();
  return [...known, ...other].map(status => ({ status, count: counts.get(status) ?? 0 }));
}
