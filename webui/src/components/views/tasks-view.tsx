// Task runs: the list, and the run that a row opens.

import { useState, type ReactNode } from 'react';

import { PageHeader } from '@/components/ui/page-header';
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '@/components/ui/table';
import { RunOpener } from '@/components/views/run-detail-view';
import { RunName, type RunToOpen } from '@/components/views/run-trail';
import { ListStates, StateChip } from '@/components/views/shared';
import { usePages } from '@/hooks/use-pages';
import { formatRelative, formatTime } from '@/lib/format-duration';
import { statusLabel } from '@/lib/status-utils';
import { listTasks } from '@/services/api';
import type { TaskEntry } from '@/types/api';

function TaskRuns({ onOpen }: { onOpen: (run: RunToOpen) => void }): ReactNode {
  const [liveOnly, setLiveOnly] = useState(false);
  const pages = usePages<TaskEntry>(['tasks'], { live_only: liveOnly, size: 50 }, listTasks, run => run.state !== 'ENDED');
  return (
    <div className="flex flex-col gap-4">
      <PageHeader title="Task runs">{pages.entries.length} loaded</PageHeader>
      <label className="flex items-center gap-2 text-sm">
        <input
          type="checkbox"
          checked={liveOnly}
          onChange={event => setLiveOnly(event.target.checked)}
        />
        queued and running only
      </label>
      <ListStates
        isLoading={pages.isLoading}
        error={pages.error}
        count={pages.entries.length}
        emptyText="No task run matches."
        hasMore={pages.hasMore}
        isLoadingMore={pages.isLoadingMore}
        onLoadMore={pages.loadMore}
        onRetry={pages.refetch}
      >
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
      </ListStates>
    </div>
  );
}

/** The task runs, or the run that the reader opened from them. */
export function TasksView(): ReactNode {
  return <RunOpener page="/tasks" list={open => <TaskRuns onOpen={open} />} />;
}
