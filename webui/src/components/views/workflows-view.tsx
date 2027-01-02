// The workflow runs, graphs and durable functions in one list, and beside it
// the run that the reader opened, or the newest one.

import { useState, type ReactNode } from 'react';

import { useQuery } from '@tanstack/react-query';

import { Hint } from '@/components/ui/hint';
import { SelectCombobox } from '@/components/ui/select-combobox';
import { QuarantineReasons } from '@/components/views/quarantine-reasons';
import { OpenedRun, useOpenedRuns } from '@/components/views/run-detail-view';
import { RunLink, type RunToOpen } from '@/components/views/run-trail';
import { PagedList, type SetFilter } from '@/components/views/read-states';
import { StateMark } from '@/components/views/state-mark';
import { FORM_LABEL } from '@/components/views/workflow-detail';
import { useNow } from '@/hooks/use-now';
import { usePages, type PagesRead } from '@/hooks/use-pages';
import { useQuarantines } from '@/hooks/use-quarantines';
import { workflowFilterWords } from '@/lib/filter-words';
import { formatMilliseconds, formatTime } from '@/lib/format-duration';
import { statusLabel } from '@/lib/status-utils';
import { instantMs } from '@/lib/time-text';
import { cn } from '@/lib/utils';
import { startsNewWork } from '@/lib/run-timers';
import {
  isStateChoice,
  isWorkflowForm,
  STATE_CHOICES,
  workflowQuery,
  type ListedRun,
  type WorkflowFilters,
} from '@/lib/workflow-list';
import { getNames, listWorkflows } from '@/services/api';
import type { Quarantine, WorkflowEntry } from '@/types/api';

const listedRun = (entry: WorkflowEntry): ListedRun => ({
  runId: entry.workflow_run_id,
  name: entry.workflow_name,
  version: entry.version,
  state: entry.state,
  startedAt: entry.started_at,
  endedAt: entry.ended_at,
  reason: null,
});

const quarantinedRun = (entry: Quarantine): ListedRun => ({
  runId: entry.workflow_run_id,
  name: entry.workflow_name,
  version: entry.version,
  state: entry.state,
  startedAt: entry.started_at,
  endedAt: null,
  reason: entry.reason,
});

export const asRunToOpen = (run: ListedRun): RunToOpen => ({ kind: 'WORKFLOW_RUN', runId: run.runId, label: run.name });

/** The words over a listed run: every fact of its row. */
export function rowWords(run: ListedRun): string {
  const reason = run.reason === null ? '' : `: ${statusLabel(run.reason)}`;
  return `${run.name} v${run.version}, ${statusLabel(run.state)}${reason}, started ${formatTime(run.startedAt)}`;
}

function Row({ run, on, nowMs, onOpen }: { run: ListedRun; on: boolean; nowMs: number; onOpen: (run: RunToOpen) => void }): ReactNode {
  const endMs = run.endedAt === null ? nowMs : instantMs(run.endedAt);
  return (
    <li>
      <Hint text={rowWords(run)} className="block">
        <RunLink
          run={asRunToOpen(run)}
          onOpen={onOpen}
          aria-current={on ? 'true' : undefined}
          className={cn(
            'grid grid-cols-[1rem_minmax(0,1fr)_auto] items-center gap-x-1.5 rounded-lg px-2.5 py-1.5 text-sm focus-visible:outline-2 focus-visible:outline-ring',
            on ? 'bg-accent-surface' : 'hover:bg-surface-hover'
          )}
        >
          <StateMark state={run.state} />
          <span className="col-span-2 truncate font-medium">{run.name}</span>
          <span className="col-start-2 truncate font-mono text-xs text-muted-foreground tabular-nums">
            {run.reason === null ? formatTime(run.startedAt) : statusLabel(run.reason)}
          </span>
          <span className="font-mono text-xs text-muted-foreground tabular-nums">
            {formatMilliseconds(Math.max(endMs - instantMs(run.startedAt), 0))}
          </span>
        </RunLink>
      </Hint>
    </li>
  );
}

/** The rows of one list, and its end. */
function RunRows<T>({
  pages,
  filter,
  rowOf,
  shown,
  onOpen,
}: {
  pages: PagesRead<T>;
  filter: SetFilter | null;
  rowOf: (entry: T) => ListedRun;
  shown: string | undefined;
  onOpen: (run: RunToOpen) => void;
}): ReactNode {
  const nowMs = useNow();
  return (
    <PagedList pages={pages} noun="no run" filter={filter}>
      <ul className="flex flex-col gap-0.5" aria-label="Workflow runs">
        {pages.entries.map(rowOf).map(run => (
          <Row key={run.runId} run={run} on={run.runId === shown} nowMs={nowMs} onOpen={onOpen} />
        ))}
      </ul>
    </PagedList>
  );
}

const EVERY_RUN: WorkflowFilters = { name: null, form: null, state: null };

const FORM_CHOICES = [
  { value: 'DURABLE_FUNCTION', label: FORM_LABEL.DURABLE_FUNCTION },
  { value: 'GRAPH', label: FORM_LABEL.GRAPH },
];

function Filters({ filters, onFilter }: { filters: WorkflowFilters; onFilter: (change: Partial<WorkflowFilters>) => void }): ReactNode {
  const names = useQuery({ queryKey: ['names', 'WORKFLOW'], queryFn: () => getNames('WORKFLOW') });
  return (
    <div className="flex flex-wrap gap-1.5" role="group" aria-label="Filters">
      <SelectCombobox
        look="pill"
        label="workflow"
        emptyLabel="every workflow"
        options={(names.data?.names ?? []).map(value => ({ value }))}
        value={filters.name}
        onChange={name => onFilter({ name })}
        className="max-w-52"
      />
      <SelectCombobox
        look="pill"
        label="state"
        emptyLabel="every state"
        options={[...STATE_CHOICES]}
        value={filters.state}
        onChange={state => onFilter({ state: state !== null && isStateChoice(state) ? state : null })}
      />
      {/* The list of the quarantined runs has no filter by form. */}
      {filters.state !== 'QUARANTINED' && (
        <SelectCombobox
          look="pill"
          label="form"
          emptyLabel="every form"
          options={FORM_CHOICES}
          value={filters.form}
          onChange={form => onFilter({ form: form !== null && isWorkflowForm(form) ? form : null })}
        />
      )}
    </div>
  );
}

/** The runs of a filter, and the first of them for the place beside the list. */
function useListedRuns(filters: WorkflowFilters) {
  const { name, state } = filters;
  const isQuarantined = state === 'QUARANTINED';
  const runs = usePages<WorkflowEntry>(
    ['workflows'],
    workflowQuery(filters, state === 'QUARANTINED' ? null : state),
    listWorkflows,
    run => startsNewWork(run.state),
    { enabled: !isQuarantined }
  );
  const quarantined = useQuarantines(name, isQuarantined);
  const first = isQuarantined ? quarantined.entries.slice(0, 1).map(quarantinedRun) : runs.entries.slice(0, 1).map(listedRun);
  return { isQuarantined, runs, quarantined, first: first[0] };
}

/** The runs in one page: the list at the left, a run at the right. On a narrow
 * window an opened run takes the place of the list. */
export function WorkflowsView(): ReactNode {
  const [filters, setFilters] = useState<WorkflowFilters>(EVERY_RUN);
  const { runId, opened, show } = useOpenedRuns('/workflows');
  const { isQuarantined, runs, quarantined, first } = useListedRuns(filters);
  const open = (run: RunToOpen): void => show([run]);
  const noRows = workflowFilterWords(filters);
  const filter = noRows === null ? null : { noRows, onClear: () => setFilters(EVERY_RUN) };
  // Before the reader opens a run, the first one of the list has the place.
  const place = runId ?? first?.runId;
  const trail = runId === undefined && first !== undefined ? [asRunToOpen(first)] : opened;
  const shown = trail[0]?.runId ?? place;
  return (
    <div className="grid items-start gap-5 lg:grid-cols-[14.5rem_minmax(0,1fr)]">
      <aside className={cn('flex flex-col gap-2 lg:sticky lg:top-0 lg:max-h-(--shell-page-height) lg:overflow-y-auto', runId !== undefined && 'max-lg:hidden')} aria-label="Runs">
        <h1 className="sr-only">Workflows</h1>
        <Filters filters={filters} onFilter={change => setFilters({ ...filters, ...change })} />
        {isQuarantined ? (
          <>
            {quarantined.entries.length > 0 && <QuarantineReasons entries={quarantined.entries} />}
            <RunRows pages={quarantined} filter={filter} rowOf={quarantinedRun} shown={shown} onOpen={open} />
          </>
        ) : (
          <RunRows pages={runs} filter={filter} rowOf={listedRun} shown={shown} onOpen={open} />
        )}
      </aside>
      <div className={cn('min-w-0 lg:min-h-(--shell-page-height) lg:border-l lg:border-hairline lg:pl-5', runId === undefined && 'max-lg:hidden')}>
        {place !== undefined && <OpenedRun runId={place} opened={trail} onTrail={show} besideList />}
      </div>
    </div>
  );
}
