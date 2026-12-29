// Task runs: the newest ones with their counts, or all of them in the order of
// sending, and the run that a row opens.

import { useState, type ReactNode } from 'react';

import { PageHeader } from '@/components/ui/page-header';
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '@/components/ui/table';
import { ToggleGroup, ToggleGroupItem } from '@/components/ui/toggle-group';
import { RecentGroups, RecentTaskRuns } from '@/components/views/recent-tasks';
import { RunOpener } from '@/components/views/run-detail-view';
import type { GroupBy } from '@/components/views/run-groups';
import { RunName, type RunToOpen } from '@/components/views/run-trail';
import { PagedList } from '@/components/views/read-states';
import { StateChip } from '@/components/views/shared';
import { usePages } from '@/hooks/use-pages';
import { formatRelative, formatTime } from '@/lib/format-duration';
import { NO_FILTERS, type RecentFilters } from '@/lib/recent-runs';
import { statusLabel } from '@/lib/status-utils';
import { listTasks } from '@/services/api';
import type { TaskEntry } from '@/types/api';

/** Every task run, the newest first, page after page. */
function AllTaskRuns({ onOpen }: { onOpen: (run: RunToOpen) => void }): ReactNode {
  const [liveOnly, setLiveOnly] = useState(false);
  const pages = usePages<TaskEntry>(['tasks'], { live_only: liveOnly, size: 50 }, listTasks, run => run.state !== 'ENDED');
  return (
    <div className="flex flex-col gap-4">
      <label className="flex items-center gap-2 text-sm">
        <input
          type="checkbox"
          checked={liveOnly}
          onChange={event => setLiveOnly(event.target.checked)}
        />
        queued and running only
      </label>
      <PagedList pages={pages} noun="no run" filter={liveOnly ? { noRows: 'no queued or running run', onClear: () => setLiveOnly(false) } : null}>
        <Table>
          <TableHeader>
            <TableRow>
              <TableHead>state</TableHead>
              <TableHead>task</TableHead>
              <TableHead>origin</TableHead>
              <TableHead>sent</TableHead>
              <TableHead>ended</TableHead>
            </TableRow>
          </TableHeader>
          <TableBody>
            {pages.entries.map(entry => (
              <TableRow key={entry.task_run_id}>
                <TableCell>
                  <StateChip state={entry.end_outcome ?? entry.state} />
                </TableCell>
                <TableCell>
                  <RunName
                    run={{ kind: 'TASK_RUN', runId: entry.task_run_id, label: entry.task_name }}
                    onOpen={onOpen}
                  />
                </TableCell>
                <TableCell>{statusLabel(entry.origin)}</TableCell>
                <TableCell title={formatTime(entry.sent_at)}>{formatRelative(entry.sent_at)}</TableCell>
                <TableCell>{formatRelative(entry.ended_at)}</TableCell>
              </TableRow>
            ))}
          </TableBody>
        </Table>
      </PagedList>
    </div>
  );
}

type Scope = 'runs' | GroupBy | 'all';

const SCOPES: { scope: Scope; label: string; hint: string }[] = [
  { scope: 'runs', label: 'runs', hint: 'The newest runs, with their counts, filters and sort.' },
  { scope: 'task', label: 'by task', hint: 'The states of the newest runs of each task, and the share that failed.' },
  { scope: 'queue', label: 'by queue', hint: 'The states of the newest runs of each queue, and the share that failed.' },
  { scope: 'worker', label: 'by worker', hint: 'The states of the newest runs of each worker, and the share that failed.' },
  { scope: 'all', label: 'all, in the order of sending', hint: 'Every run that the database holds, page after page.' },
];

const isScope = (text: string): text is Scope => SCOPES.some(({ scope }) => scope === text);

function ScopeToggle({ scope, onScope }: { scope: Scope; onScope: (scope: Scope) => void }): ReactNode {
  return (
    <ToggleGroup
      type="single"
      value={scope}
      // A click on the chosen item gives an empty value: it stays chosen.
      onValueChange={next => isScope(next) && onScope(next)}
      variant="segment"
      size="segment"
      className="segment-track gap-0.5 rounded-full p-0.75"
      aria-label="Which runs"
    >
      {SCOPES.map(({ scope: value, label, hint }) => (
        <ToggleGroupItem key={value} value={value} title={hint} className="w-auto px-3">
          {label}
        </ToggleGroupItem>
      ))}
    </ToggleGroup>
  );
}

function RunsOfScope({ scope, onScope, onOpen }: { scope: Scope; onScope: (scope: Scope) => void; onOpen: (run: RunToOpen) => void }): ReactNode {
  const [filters, setFilters] = useState<RecentFilters>(NO_FILTERS);
  const showRunsOf = (picked: RecentFilters): void => {
    setFilters(picked);
    onScope('runs');
  };
  switch (scope) {
    case 'runs':
      return <RecentTaskRuns filters={filters} onFilters={setFilters} onOpen={onOpen} />;
    case 'task':
    case 'queue':
    case 'worker':
      return <RecentGroups by={scope} onPick={showRunsOf} />;
    case 'all':
      return <AllTaskRuns onOpen={onOpen} />;
  }
}

function TaskRuns({ onOpen }: { onOpen: (run: RunToOpen) => void }): ReactNode {
  const [scope, setScope] = useState<Scope>('runs');
  return (
    <div className="flex flex-col gap-4">
      <div className="flex flex-wrap items-center gap-4">
        <PageHeader title="Tasks" />
        <ScopeToggle scope={scope} onScope={setScope} />
      </div>
      <RunsOfScope scope={scope} onScope={setScope} onOpen={onOpen} />
    </div>
  );
}

/** The task runs, or the run that the reader opened from them. */
export function TasksView(): ReactNode {
  return <RunOpener page="/tasks" list={open => <TaskRuns onOpen={open} />} />;
}
