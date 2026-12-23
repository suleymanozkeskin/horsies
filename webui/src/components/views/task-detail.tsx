// The detail of one task run: where it stands or how it ended, its attempts
// and its published values.

import type { ReactNode } from 'react';

import { useQuery } from '@tanstack/react-query';

import { AttemptPanel } from '@/components/views/attempt-panel';
import { CommandButton } from '@/components/views/command-button';
import { ErrorState } from '@/components/views/error-state';
import { PublishedValues } from '@/components/views/published-values';
import { errorText, ShortId, StateChip } from '@/components/views/shared';
import { useMeta } from '@/hooks/use-meta';
import { exitText } from '@/lib/exit-text';
import { formatTime } from '@/lib/format-duration';
import { LIVE_DETAIL_REFRESH_MS, whileLive } from '@/lib/refresh-timers';
import { cancelTask, getTask } from '@/services/api';
import type { Attempt, EndedRun, LiveAttempt, TaskDetail, ValueView } from '@/types/api';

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

/** How the run ended. `isErrorOfAttempt`: an attempt below shows the error of
 * the run, so it does not show here a second time. */
function EndedFacts({ ended, isErrorOfAttempt }: { ended: EndedRun; isErrorOfAttempt: boolean }): ReactNode {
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
          {!isErrorOfAttempt && (
            <>
              <dt className="text-muted-foreground">error</dt>
              <dd>
                <span className="font-mono">{ended.error_code}</span>
                {ended.error_message !== null && `: ${ended.error_message}`}
              </dd>
            </>
          )}
          <dt className="text-muted-foreground">error data</dt>
          <dd>{valueText(ended.error_data)}</dd>
        </>
      )}
      {ended.exit_kind !== null && (
        <>
          <dt className="text-muted-foreground">child process</dt>
          <dd>{exitText(ended.exit_kind, ended.exit_value)}</dd>
        </>
      )}
    </dl>
  );
}

/** Whether an attempt has the error that the run ended with. */
const hasError = (attempts: Attempt[], ended: EndedRun): boolean =>
  attempts.some(
    attempt => attempt.error_code === ended.error_code && attempt.error_message === ended.error_message
  );

export function TaskDetailPanel({ taskRunId }: { taskRunId: string }): ReactNode {
  const query = useQuery({
    queryKey: ['task', taskRunId],
    queryFn: () => getTask(taskRunId),
    refetchInterval: ({ state }) =>
      whileLive(state.data?.run.lifecycle.kind === 'live', LIVE_DETAIL_REFRESH_MS),
  });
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
        <EndedFacts ended={run.lifecycle} isErrorOfAttempt={hasError(attempts, run.lifecycle)} />
      )}
      {attempts.length > 0 && <AttemptPanel attempts={attempts} dueAt={run.due_at} />}
      {published_values.length > 0 && <PublishedValues values={published_values} />}
    </section>
  );
}
