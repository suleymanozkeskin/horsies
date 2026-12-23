// The list of workflow runs: its state filter and what a row says. Pure: no
// React, no DOM.

import type { QueryParams } from '@/lib/http';
import type { QuarantineReason, WorkflowForm, WorkflowRunState } from '@/types/api';

/** What the state filter takes. `QUARANTINED` is every quarantined run, also a
 * paused one and one that ends; the server has a list of them with their
 * reasons. */
export const STATE_CHOICES = [
  { value: 'OPEN', label: 'open' },
  { value: 'QUARANTINED', label: 'quarantined' },
  { value: 'PAUSED', label: 'paused' },
  { value: 'ENDING', label: 'ending' },
  { value: 'COMPLETED', label: 'completed' },
  { value: 'FAILED', label: 'failed' },
  { value: 'CANCELLED', label: 'cancelled' },
  { value: 'EXPIRED', label: 'deadline passed' },
] as const;
export type StateChoice = (typeof STATE_CHOICES)[number]['value'];

export const isStateChoice = (text: string): text is StateChoice =>
  STATE_CHOICES.some(({ value }) => value === text);

/** The rows of one page of the list. */
const PAGE_ROWS = 50;

/** The filters of the list; `null`: the filter is off. */
export interface WorkflowFilters {
  name: string | null;
  form: WorkflowForm | null;
  state: StateChoice | null;
}

export const isWorkflowForm = (text: string): text is WorkflowForm => text === 'GRAPH' || text === 'DURABLE_FUNCTION';

/** The query of the list of runs in the state `state`; `null`: every run. */
export function workflowQuery(
  { name, form }: Pick<WorkflowFilters, 'name' | 'form'>,
  state: Exclude<StateChoice, 'QUARANTINED'> | null
): QueryParams {
  return {
    workflow_name: name,
    form,
    open_only: state === 'OPEN' ? true : null,
    state: state === null || state === 'OPEN' ? null : state,
    size: PAGE_ROWS,
  };
}

/** One run in the list. */
export interface ListedRun {
  runId: string;
  name: string;
  version: number;
  state: WorkflowRunState;
  startedAt: string;
  /** `null`: the run is open. */
  endedAt: string | null;
  /** Why the run is quarantined, when the list says so. */
  reason: QuarantineReason | null;
}
