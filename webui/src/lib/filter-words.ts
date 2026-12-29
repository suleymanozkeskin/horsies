// What a filter leaves out, in words, for a list that shows no row.

import type { RecentFilters } from '@/lib/recent-runs';
import { statusLabel } from '@/lib/status-utils';
import type { WorkflowFilters } from '@/lib/workflow-list';

const joined = (words: (string | null)[]): string => words.filter(word => word !== null).join(' ');

/** `no failed run of print_label`. `null`: no filter is set. */
export function recentFilterWords({ status, task, queue, worker, errorCode, retriedOnly }: RecentFilters): string | null {
  const words = [
    status === null ? null : statusLabel(status),
    'run',
    task === null ? null : `of ${task}`,
    queue === null ? null : `in ${queue}`,
    worker === null ? null : `on worker ${worker}`,
    errorCode === null ? null : `with ${errorCode}`,
    retriedOnly ? 'with a retry' : null,
  ];
  return joined(words) === 'run' ? null : `no ${joined(words)}`;
}

const FORM_WORDS = { GRAPH: 'graph', DURABLE_FUNCTION: 'durable function' } as const;

/** `no paused graph run of order_fulfillment`. `null`: no filter is set. */
export function workflowFilterWords({ state, form, name }: WorkflowFilters): string | null {
  const words = [
    state === null ? null : statusLabel(state),
    // The list of the quarantined runs has no filter by form.
    form === null || state === 'QUARANTINED' ? null : FORM_WORDS[form],
    'run',
    name === null ? null : `of ${name}`,
  ];
  return joined(words) === 'run' ? null : `no ${joined(words)}`;
}
