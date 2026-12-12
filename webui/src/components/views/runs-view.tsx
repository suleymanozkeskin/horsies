// Runs: the unified run lists of the operations read. One list at a time; the
// filters that the chosen list takes are the only ones sent.

import { useState, type ReactNode } from 'react';

import { PageHeader } from '@/components/ui/page-header';
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '@/components/ui/table';
import { Button } from '@/components/ui/button';
import { Hint } from '@/components/ui/hint';
import { RunDetailView } from '@/components/views/run-detail-view';
import { ListStates, ShortId, StateChip } from '@/components/views/shared';
import { usePages } from '@/hooks/use-pages';
import { formatRelative } from '@/lib/format-duration';
import { listRuns } from '@/services/api';
import type { RunList, RunSummary } from '@/types/api';

/** The lists, the words for each, and the filters that each takes. */
export const RUN_LISTS: {
  list: RunList;
  label: string;
  hint: string;
  takes: ReadonlyArray<'name' | 'end'>;
}[] = [
  {
    list: 'TASK_RUNS',
    label: 'Task runs',
    hint: 'Open task runs, then ended runs that did not complete.',
    takes: ['name'],
  },
  {
    list: 'LIVE_TASK_RUNS',
    label: 'Claimed and running',
    hint: 'Task runs that a worker holds now. Read from a bounded scan of the open entries.',
    takes: ['name'],
  },
  {
    list: 'WORKFLOW_RUNS',
    label: 'Workflow runs',
    hint: 'Every workflow run, newest first.',
    takes: ['name'],
  },
  {
    list: 'NOT_COMPLETED_WORKFLOW_RUNS',
    label: 'Not completed',
    hint: 'Ended workflow runs that failed, were cancelled, or passed their deadline.',
    takes: ['name', 'end'],
  },
  {
    list: 'QUARANTINED',
    label: 'Quarantined',
    hint: 'Workflow runs the engine stopped and that wait for an operator.',
    takes: ['name'],
  },
];

const END_CHOICES = ['', 'FAILED', 'CANCELLED', 'DEADLINE_PASSED'] as const;

/** The query values of a list: only the filters that the list takes. */
export function runFilters(
  list: RunList,
  name: string,
  end: string
): Record<string, string | number | null> {
  const entry = RUN_LISTS.find(candidate => candidate.list === list);
  const takes = entry?.takes ?? [];
  const nameKey = list === 'TASK_RUNS' || list === 'LIVE_TASK_RUNS' ? 'task_name' : 'workflow_name';
  return {
    list,
    size: 100,
    [nameKey]: takes.includes('name') && name.trim() !== '' ? name.trim() : null,
    end: takes.includes('end') && end !== '' ? end : null,
  };
}

function RunRow({ run, onOpen }: { run: RunSummary; onOpen: (run: RunSummary) => void }): ReactNode {
  return (
    <TableRow>
      <TableCell>
        <StateChip state={run.state} hint="Where the run stands." />
      </TableCell>
      <TableCell className="font-mono">
        {run.name}
        {run.workflow_version !== null && (
          <Hint text="The workflow version of this run.">
            <span className="text-muted-foreground"> v{run.workflow_version}</span>
          </Hint>
        )}
      </TableCell>
      <TableCell>
        <ShortId id={run.run_id} />
      </TableCell>
      <TableCell>{run.end === null ? 'open' : run.end.toLowerCase().replaceAll('_', ' ')}</TableCell>
      <TableCell>
        {run.quarantine === null ? '' : run.quarantine.reason.toLowerCase().replaceAll('_', ' ')}
      </TableCell>
      <TableCell>{formatRelative(run.sent_at)}</TableCell>
      <TableCell>
        <Hint text="Its steps, child runs and reruns.">
          <Button variant="ghost" size="sm" onClick={() => onOpen(run)}>
            Open {run.name}
          </Button>
        </Hint>
      </TableCell>
    </TableRow>
  );
}

export function RunsView(): ReactNode {
  const [opened, setOpened] = useState<RunSummary | null>(null);
  const [list, setList] = useState<RunList>('TASK_RUNS');
  const [name, setName] = useState('');
  const [end, setEnd] = useState('');
  const entry = RUN_LISTS.find(candidate => candidate.list === list);
  const takes = entry?.takes ?? [];
  const pages = usePages<RunSummary>('runs', runFilters(list, name, end), listRuns);
  if (opened !== null) {
    return <RunDetailView run={opened} onOpen={setOpened} onBack={() => setOpened(null)} />;
  }
  return (
    <div className="flex flex-col gap-4">
      <PageHeader title="Runs">{pages.entries.length} loaded</PageHeader>
      <div className="flex flex-wrap items-center gap-2" role="group" aria-label="List">
        {RUN_LISTS.map(choice => (
          <Hint key={choice.list} text={choice.hint}>
            <button
              type="button"
              aria-pressed={choice.list === list}
              onClick={() => setList(choice.list)}
              className={`rounded-full border border-hairline-strong px-3 py-1 text-sm ${
                choice.list === list ? 'bg-nav-on font-semibold' : 'hover:bg-surface-hover'
              }`}
            >
              {choice.label}
            </button>
          </Hint>
        ))}
      </div>
      <div className="flex flex-wrap items-center gap-3 text-sm">
        {takes.includes('name') && (
          <label className="flex items-center gap-2">
            name
            <input
              value={name}
              onChange={event => setName(event.target.value)}
              placeholder="any"
              className="rounded-md border border-input bg-glass-field px-2 py-1"
            />
          </label>
        )}
        {takes.includes('end') && (
          <label className="flex items-center gap-2">
            ended as
            <select
              value={end}
              onChange={event => setEnd(event.target.value)}
              className="rounded-md border border-input bg-glass-field px-2 py-1"
            >
              {END_CHOICES.map(choice => (
                <option key={choice} value={choice}>
                  {choice === '' ? 'any' : choice.toLowerCase().replaceAll('_', ' ')}
                </option>
              ))}
            </select>
          </label>
        )}
      </div>
      <ListStates
        isLoading={pages.isLoading}
        error={pages.error}
        count={pages.entries.length}
        emptyText="No run matches."
        hasMore={pages.hasMore}
        isLoadingMore={pages.isLoadingMore}
        onLoadMore={pages.loadMore}
        onRetry={pages.refetch}
      >
        <Table>
          <TableHeader>
            <TableRow>
              <TableHead>state</TableHead>
              <TableHead>name</TableHead>
              <TableHead>run</TableHead>
              <TableHead>end</TableHead>
              <TableHead>quarantine</TableHead>
              <TableHead>sent</TableHead>
              <TableHead />
            </TableRow>
          </TableHeader>
          <TableBody>
            {pages.entries.map(run => (
              <RunRow key={run.run_id} run={run} onOpen={setOpened} />
            ))}
          </TableBody>
        </Table>
      </ListStates>
    </div>
  );
}
