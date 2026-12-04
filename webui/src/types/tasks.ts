// Mirrors the horsies.monitoring task response models.
// TaskRow and TaskAttempt are shared with the workflow viewer (same horsies
// rows) and re-used from types/workflows.

import type { TaskRow, TaskAttempt } from '@/types/workflows';

/** horsies task lifecycle status. Open union so unseen values still render. */
export type TaskStatus =
  | 'PENDING'
  | 'CLAIMED'
  | 'RUNNING'
  | 'COMPLETED'
  | 'FAILED'
  | 'CANCELLED'
  | 'EXPIRED'
  | (string & {});

/** Where a task row came from, closed. Only `PLAIN` is a task that a user sent
 * on its own; every other origin is owned by a run. */
export const TASK_ORIGINS = ['PLAIN', 'GRAPH_NODE', 'RUN_ACTION', 'RUN_REACTION'] as const;

export type TaskOrigin = (typeof TASK_ORIGINS)[number];

/** Error-code taxonomy family. Mirrors the backend `error_category`. */
export type ErrorCategory =
  | 'OPERATIONAL'
  | 'CONTRACT'
  | 'RETRIEVAL'
  | 'OUTCOME'
  | 'CUSTOM';

/** One leaf task row, shaped for the list view. */
export interface TaskSummary {
  task_id: string;
  task_name: string;
  queue: string;
  status: TaskStatus;
  priority: number;
  retry_count: number;
  max_retries: number;
  task_origin: TaskOrigin;
  error_code: string | null;
  error_category: ErrorCategory | null;
  worker_hostname: string | null;
  worker_id: string | null;
  enqueued_at: string | null;
  started_at: string | null;
  completed_at: string | null;
  failed_at: string | null;
  /** Queue wait in seconds, exact to the microsecond. */
  queue_seconds: number | null;
  /** Execution time in seconds, exact to the microsecond. */
  execution_seconds: number | null;
}

/** A paginated slice of tasks plus the total matching the active filters. */
export interface TaskListPage {
  rows: TaskSummary[];
  total: number;
}

/** Count of tasks in one status, for the overview cards. */
export interface StatusCount {
  status: TaskStatus;
  count: number;
}

/** A distinct filter value and how many tasks carry it under the scope. */
export interface FacetValue {
  value: string;
  count: number;
}

/** An error-code facet, tagged with its taxonomy category. */
export interface ErrorFacet extends FacetValue {
  category: ErrorCategory;
}

/** Scoped distinct values (with counts) that drive the filter comboboxes.
 * `error_codes` is capped for the dropdown; `error_category_totals` is the
 * accurate, uncapped per-category rollup for the taxonomy summary. */
export interface Facets {
  workers: FacetValue[];
  task_names: FacetValue[];
  queues: FacetValue[];
  error_codes: ErrorFacet[];
  error_category_totals: Partial<Record<ErrorCategory, number>>;
}

/** What the breakdown pivot groups tasks by. */
export type GroupBy = 'worker' | 'task_name' | 'queue';

/** Sortable list columns. Matches the backend allowlist exactly. */
export type TaskSortBy =
  | 'enqueued_at'
  | 'started_at'
  | 'completed_at'
  | 'failed_at'
  | 'status'
  | 'task_name'
  | 'queue'
  | 'priority'
  | 'retry_count'
  | 'queue_seconds'
  | 'execution_seconds';

export type SortDir = 'asc' | 'desc';

/** What one breakdown group holds: one stored value (a worker id, task name or
 * queue name), or, for the worker grouping only, the tasks no worker claimed.
 * A worker whose id is 'unknown' is a value group of its own. */
export type BreakdownGroup =
  | { kind: 'value'; value: string }
  | { kind: 'unclaimed' };

/** Per-status counts, the task total, and the tasks retried at least once. */
export interface BreakdownCounts {
  total: number;
  pending: number;
  claimed: number;
  running: number;
  completed: number;
  failed: number;
  cancelled: number;
  expired: number;
  retried: number;
}

/** One group's per-status counts. */
export interface GroupRow extends BreakdownCounts {
  group: BreakdownGroup;
}

/** Per-group status pivot plus the counts of every group. `groups` is capped;
 * `group_count` is the true number of distinct groups (for truncation UX). */
export interface Breakdown {
  group_by: GroupBy;
  groups: GroupRow[];
  total: BreakdownCounts;
  group_count: number;
}

/** The active filter selection shared by list / facets / breakdown calls. Each
 * value dimension is multi-select: values OR within a dimension, dimensions AND
 * across. An absent/empty array means "no filter on this dimension". */
export interface TaskFilters {
  status?: string[];
  task_name?: string[];
  queue?: string[];
  worker?: string[];
  error_code?: string[];
  /** Taxonomy families. The server expands each to the codes it covers — the
   * code lists are the library's, never the client's. */
  error_category?: string[];
  retried_only?: boolean;
}

/** A single task's execution detail plus its full attempt history. */
export interface TaskDetail {
  task_row: TaskRow;
  task_name: string;
  queue: string;
  priority: number;
  task_origin: TaskOrigin;
  error_category: ErrorCategory | null;
  attempts: TaskAttempt[];
  /** Owning run when `task_origin` is not `PLAIN`; null for a standalone task, and null
   * on any server that predates this field. */
  workflow_id: string | null;
  /** The row's node index within that run — the deep-link target. */
  workflow_node_index: number | null;
}
