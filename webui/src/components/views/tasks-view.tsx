// Task runs: the list, and the detail of the run that a row selects.

import { useState, type ReactNode } from 'react';

import { useQuery } from '@tanstack/react-query';

import { CommandButton } from '@/components/views/command-button';
import { useMeta } from '@/hooks/use-meta';
import { cancelTask } from '@/services/api';
import { PageHeader } from '@/components/ui/page-header';
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '@/components/ui/table';
import { ATTEMPT_KEY, AttemptStrip, Drawing } from '@/components/views/marks';
import { ErrorState } from '@/components/views/error-state';
import { errorText, ListStates, ShortId, StateChip } from '@/components/views/shared';
import { usePages } from '@/hooks/use-pages';
import { formatRelative, formatTime } from '@/lib/format-duration';
import { getTask, listTasks } from '@/services/api';
import type { EndedRun, LiveAttempt, TaskDetail, TaskEntry, ValueView } from '@/types/api';

/** A stored value as words: its size, or its erasure. The value is never shown. */
export function valueText(value: ValueView | null): string {
  if (value === null) {
    return 'none';
  }
  switch (value.kind) {
    case 'stored':
      return `${value.bytes} bytes stored`;
    case 'erased':
      return 'erased: the key of its run tree was destroyed';
  }
}

function LiveFacts({ live }: { live: LiveAttempt }): ReactNode {
  return (
    <dl className="grid grid-cols-[max-content_1fr] gap-x-4 gap-y-1 text-sm">
      <dt className="text-muted-foreground">queue state</dt>
      <dd>{live.state.toLowerCase().replaceAll('_', ' ')}</dd>
      <dt className="text-muted-foreground">attempt</dt>
      <dd>
        {live.attempt}, claimed {live.claims} times
      </dd>
      <dt className="text-muted-foreground">limit place</dt>
      <dd>{live.limit_place.toLowerCase().replaceAll('_', ' ')}</dd>
      <dt className="text-muted-foreground">worker</dt>
      <dd>{live.worker_id === null ? 'none' : `worker ${live.worker_id}`}</dd>
      <dt className="text-muted-foreground">lease until</dt>
      <dd>{formatTime(live.lease_until)}</dd>
    </dl>
  );
}

function EndedFacts({ ended }: { ended: EndedRun }): ReactNode {
  return (
    <dl className="grid grid-cols-[max-content_1fr] gap-x-4 gap-y-1 text-sm">
      <dt className="text-muted-foreground">ended</dt>
      <dd>
        {formatTime(ended.ended_at)} by {ended.ended_by.toLowerCase().replaceAll('_', ' ')}
      </dd>
      <dt className="text-muted-foreground">result</dt>
      <dd>{valueText(ended.result)}</dd>
      {ended.error_code !== null && (
        <>
          <dt className="text-muted-foreground">error</dt>
          <dd>
            <span className="font-mono">{ended.error_code}</span>
            {ended.error_message !== null && `: ${ended.error_message}`}
          </dd>
          <dt className="text-muted-foreground">error data</dt>
          <dd>{valueText(ended.error_data)}</dd>
        </>
      )}
      {ended.exit_kind !== null && (
        <>
          <dt className="text-muted-foreground">child exit</dt>
          <dd>
            kind {ended.exit_kind}, value {ended.exit_value ?? 'none'}
          </dd>
        </>
      )}
    </dl>
  );
}

export function TaskDetailPanel({ taskRunId }: { taskRunId: string }): ReactNode {
  const query = useQuery({ queryKey: ['task', taskRunId], queryFn: () => getTask(taskRunId) });
  if (query.error !== null) {
    return <ErrorState message={errorText(query.error)} onRetry={() => void query.refetch()} />;
  }
  if (query.data === undefined) {
    return <p className="p-4 text-sm text-muted-foreground">Loading…</p>;
  }
  return <TaskDetailBody detail={query.data} />;
}

function TaskDetailBody({ detail }: { detail: TaskDetail }): ReactNode {
  const { run, attempts, published_values } = detail;
  const { meta } = useMeta();
  const canAct = meta?.actions === 'ENABLED' && meta.can_act;
  const state = run.lifecycle.kind === 'live' ? run.lifecycle.state_code : 'ENDED';
  return (
    <section className="content-surface flex flex-col gap-3 rounded-xl p-4" aria-label="Task run detail">
      <header className="flex flex-wrap items-center gap-3">
        <h2 className="font-mono text-base font-semibold">{run.task_name}</h2>
        <StateChip state={state} hint="Where the run stands: queued, running, or ended." />
        {run.lifecycle.kind === 'ended' && (
          <StateChip state={run.lifecycle.outcome} hint="How the run ended." />
        )}
        <ShortId id={run.task_run_id} />
        {run.lifecycle.kind === 'live' && (
          <CommandButton
            label="Cancel run"
            hint="Cancel this task run. A running body is asked to stop."
            enabled={canAct && run.workflow_run_id === null}
            send={reason => cancelTask(run.task_run_id, reason)}
            refreshKeys={['task', 'tasks']}
          />
        )}
      </header>
      {run.lifecycle.kind === 'live' ? (
        <LiveFacts live={run.lifecycle} />
      ) : (
        <EndedFacts ended={run.lifecycle} />
      )}
      <Drawing legend={ATTEMPT_KEY}>
        <AttemptStrip attempts={attempts} />
      </Drawing>
      {published_values.length > 0 && (
        <Table>
          <TableHeader>
            <TableRow>
              <TableHead>value name id</TableHead>
              <TableHead>publishes</TableHead>
              <TableHead>attempt</TableHead>
              <TableHead>stored</TableHead>
            </TableRow>
          </TableHeader>
          <TableBody>
            {published_values.map(value => (
              <TableRow key={value.value_name_id}>
                <TableCell>{value.value_name_id}</TableCell>
                <TableCell>{value.publish_count}</TableCell>
                <TableCell>{value.attempt}</TableCell>
                <TableCell>{valueText(value.value)}</TableCell>
              </TableRow>
            ))}
          </TableBody>
        </Table>
      )}
    </section>
  );
}

export function TasksView(): ReactNode {
  const [liveOnly, setLiveOnly] = useState(false);
  const [selected, setSelected] = useState<string | null>(null);
  const pages = usePages<TaskEntry>('tasks', { live_only: liveOnly, size: 50 }, listTasks);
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
              <TableRow
                key={entry.task_run_id}
                className="cursor-pointer"
                data-selected={selected === entry.task_run_id}
                onClick={() => setSelected(entry.task_run_id)}
              >
                <TableCell>
                  <StateChip state={entry.end_outcome ?? entry.state} />
                </TableCell>
                <TableCell className="font-mono">{entry.task_name}</TableCell>
                <TableCell>{entry.origin.toLowerCase().replaceAll('_', ' ')}</TableCell>
                <TableCell title={formatTime(entry.sent_at)}>{formatRelative(entry.sent_at)}</TableCell>
                <TableCell>{formatRelative(entry.ended_at)}</TableCell>
              </TableRow>
            ))}
          </TableBody>
        </Table>
      </ListStates>
      {selected !== null && <TaskDetailPanel taskRunId={selected} />}
    </div>
  );
}
