// The detail of one task run: where its time went, how each attempt ended, who
// sent it, and its published values. Beside a list it is one column.

import type { ReactNode } from 'react';

import { useQuery } from '@tanstack/react-query';

import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '@/components/ui/table';
import { attemptEndText, AttemptMark, AttemptPanel } from '@/components/views/attempt-panel';
import { CommandButton, Effect } from '@/components/views/command-button';
import { ErrorState } from '@/components/views/error-state';
import { PublishedValues } from '@/components/views/published-values';
import { RunLink, type RunToOpen } from '@/components/views/run-trail';
import { errorText, shortIdText, StateChip } from '@/components/views/shared';
import { useMeta } from '@/hooks/use-meta';
import { clockTextFrom } from '@/lib/clock-text';
import { exitText } from '@/lib/exit-text';
import { formatTime } from '@/lib/format-duration';
import { LIVE_DETAIL_REFRESH_MS, whileLive } from '@/lib/refresh-timers';
import { instantMs } from '@/lib/time-text';
import { traceLinkOf } from '@/lib/trace-link';
import { cn } from '@/lib/utils';
import { cancelTask, getTask } from '@/services/api';
import type { Attempt, EndedRun, LiveAttempt, StartedBy, TaskDetail, ValueView } from '@/types/api';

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

/** One fact of the run. */
function Fact({ name, children }: { name: string; children: ReactNode }): ReactNode {
  return (
    <>
      <dt className="text-muted-foreground">{name}</dt>
      <dd className="min-w-0 break-words">{children}</dd>
    </>
  );
}

const words = (code: string): string => code.toLowerCase().replaceAll('_', ' ');

function LiveFacts({ live }: { live: LiveAttempt }): ReactNode {
  return (
    <>
      <Fact name="queue state">{words(live.state)}</Fact>
      <Fact name="claims">{live.claims}</Fact>
      {live.limit_place !== 'NO_RUN_LIMIT' && <Fact name="limit place">{words(live.limit_place)}</Fact>}
      {live.worker_id !== null && <Fact name="worker">worker {live.worker_id}</Fact>}
      {live.lease_until !== null && <Fact name="lease until">{formatTime(live.lease_until)}</Fact>}
    </>
  );
}

/** How the run ended. `isErrorOfAttempt`: an attempt shows the error of the
 * run, so it does not show here a second time. */
function EndedFacts({ ended, isErrorOfAttempt }: { ended: EndedRun; isErrorOfAttempt: boolean }): ReactNode {
  return (
    <>
      <Fact name="ended">
        {formatTime(ended.ended_at)} by {words(ended.ended_by)}
      </Fact>
      {ended.error_code === null ? (
        <Fact name="result">{valueText(ended.result)}</Fact>
      ) : (
        <>
          {!isErrorOfAttempt && (
            <Fact name="error">
              <span className="font-mono">{ended.error_code}</span>
              {ended.error_message !== null && `: ${ended.error_message}`}
            </Fact>
          )}
          <Fact name="error data">{valueText(ended.error_data)}</Fact>
        </>
      )}
      {ended.exit_kind !== null && <Fact name="child process">{exitText(ended.exit_kind, ended.exit_value)}</Fact>}
    </>
  );
}

/** Who started a run, with a link to a run that did. */
export function Starter({ by, onOpen }: { by: StartedBy; onOpen: (run: RunToOpen) => void }): ReactNode {
  const link = (run: RunToOpen): ReactNode => (
    <RunLink run={run} onOpen={onOpen} className="font-mono underline underline-offset-2">
      {run.label}
    </RunLink>
  );
  switch (by.kind) {
    case 'APP':
      return 'the app';
    case 'SCHEDULE':
      return (
        <>
          schedule <span className="font-mono">{by.name}</span>
        </>
      );
    case 'TASK_RUN':
      return link({ kind: 'TASK_RUN', runId: by.run_id, label: shortIdText(by.run_id) });
    case 'WORKFLOW_RUN':
      return (
        <>
          {link({ kind: 'WORKFLOW_RUN', runId: by.run_id, label: shortIdText(by.run_id) })}
          {by.step_seq === null ? ', at its end' : `, step ${by.step_seq}`}
        </>
      );
    case 'NONE':
      return 'not recorded';
  }
}

/** The trace of a run, as a link when the deployment names its trace page. */
export function TraceId({ id }: { id: string }): ReactNode {
  const { meta } = useMeta();
  const template = meta?.trace_link_template ?? null;
  const text = 'font-mono text-xs break-all';
  return template === null ? (
    <span className={text}>{id}</span>
  ) : (
    <a href={traceLinkOf(template, id)} target="_blank" rel="noreferrer" className={cn(text, 'underline underline-offset-2')}>
      {id}
    </a>
  );
}

function RunFacts({ detail, onOpen }: { detail: TaskDetail; onOpen: (run: RunToOpen) => void }): ReactNode {
  const { run, attempts } = detail;
  const attempt = attempts.at(-1)?.attempt;
  return (
    <dl className="grid grid-cols-[max-content_minmax(0,1fr)] gap-x-4 gap-y-1.5 text-sm" aria-label="Facts">
      {run.queue_name !== null && <Fact name="queue">{run.queue_name}</Fact>}
      <Fact name="priority">{run.priority}</Fact>
      <Fact name="attempts">{attempt === undefined ? `none of ${run.max_attempts}` : `${attempt} of ${run.max_attempts}`}</Fact>
      <Fact name="sent">{formatTime(run.sent_at)}</Fact>
      <Fact name="sent by">
        <Starter by={run.started_by} onOpen={onOpen} />
      </Fact>
      {run.deadline !== null && <Fact name="deadline">{formatTime(run.deadline)}</Fact>}
      {run.lifecycle.kind === 'live' ? (
        <LiveFacts live={run.lifecycle} />
      ) : (
        <EndedFacts ended={run.lifecycle} isErrorOfAttempt={hasError(attempts, run.lifecycle)} />
      )}
      {run.trace_id !== null && (
        <Fact name="trace">
          <TraceId id={run.trace_id} />
        </Fact>
      )}
      <Fact name="run id">
        <span className="font-mono text-xs break-all">{run.task_run_id}</span>
      </Fact>
    </dl>
  );
}

/** Whether an attempt has the error that the run ended with. */
const hasError = (attempts: Attempt[], ended: EndedRun): boolean =>
  attempts.some(
    attempt => attempt.error_code === ended.error_code && attempt.error_message === ended.error_message
  );

/** The attempts in words: the worker, the times and the end of each. */
function AttemptTable({ attempts, dueAt }: { attempts: Attempt[]; dueAt: string }): ReactNode {
  const baseMs = instantMs(dueAt);
  const clock = (time: string | null): string => (time === null ? '' : clockTextFrom(baseMs, instantMs(time)));
  return (
    <Table aria-label="Attempts in words" className="max-w-5xl">
      <TableHeader>
        <TableRow>
          {['attempt', 'end', 'error', 'worker', 'began', 'ended'].map(head => (
            <TableHead key={head} className="h-9 px-3">
              {head}
            </TableHead>
          ))}
        </TableRow>
      </TableHeader>
      <TableBody>
        {attempts.map((attempt, entry) => (
          <TableRow key={entry}>
            <TableCell className="px-3 py-1.5 tabular-nums">{attempt.attempt}</TableCell>
            <TableCell className="px-3 py-1.5">
              <span className="inline-flex items-center gap-1.5">
                <AttemptMark attempt={attempt} />
                {attemptEndText(attempt)}
              </span>
            </TableCell>
            <TableCell className="px-3 py-1.5 font-mono text-xs">{attempt.error_code}</TableCell>
            <TableCell className="px-3 py-1.5 text-muted-foreground">
              {attempt.worker_id !== null && `worker ${attempt.worker_id}`}
            </TableCell>
            <TableCell className="px-3 py-1.5 font-mono text-xs tabular-nums">{clock(attempt.began_at)}</TableCell>
            <TableCell className="px-3 py-1.5 font-mono text-xs tabular-nums">{clock(attempt.ended_at)}</TableCell>
          </TableRow>
        ))}
      </TableBody>
    </Table>
  );
}

/** Where the detail stands: a page of its own, one column beside a list, or
 * below the graph whose node it is: the node is its title there. */
export type DetailLayout = 'page' | 'side' | 'below';

export function TaskDetailPanel({
  taskRunId,
  layout,
  onOpen,
}: {
  taskRunId: string;
  layout: DetailLayout;
  onOpen: (run: RunToOpen) => void;
}): ReactNode {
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
  return <TaskDetailBody detail={query.data} layout={layout} onOpen={onOpen} />;
}

function TaskDetailHeader({ detail: { run }, isPage, onOpen }: { detail: TaskDetail; isPage: boolean; onOpen: (run: RunToOpen) => void }): ReactNode {
  const { meta } = useMeta();
  const canAct = meta?.actions === 'ENABLED' && meta.can_act;
  const state = run.lifecycle.kind === 'live' ? run.lifecycle.state_code : run.lifecycle.outcome;
  return (
    <header className="flex flex-wrap items-center gap-3">
      <h2 className={cn('font-mono font-semibold', isPage ? 'text-xl tracking-tight' : 'text-base')}>
        {isPage ? (
          run.task_name
        ) : (
          <RunLink run={{ kind: 'TASK_RUN', runId: run.task_run_id, label: run.task_name }} onOpen={onOpen} className="underline-offset-2 hover:underline">
            {run.task_name}
          </RunLink>
        )}
      </h2>
      <StateChip state={state} hint="Where the run stands, or how it ended." />
      {run.lifecycle.kind === 'live' && (
        <CommandButton
          label="Cancel run"
          hint="Cancel this task run. A running body is asked to stop."
          enabled={canAct && run.workflow_run_id === null}
          isFinal
          subject={run.task_name}
          title={`Cancel ${run.task_name}`}
          effects={
            <>
              {run.lifecycle.state_code === 'RUNNING' || run.lifecycle.state_code === 'CANCELLING' ? (
                <Effect is="stops">the running body gets a stop request</Effect>
              ) : (
                <Effect is="stops">no attempt starts any more</Effect>
              )}
              <Effect is="ends">the task run ends as cancelled</Effect>
            </>
          }
          confirm="cancel the run"
          done={run.lifecycle.state_code === 'RUNNING' ? 'asked to stop' : 'cancelled'}
          send={request => cancelTask(run.task_run_id, request)}
          refreshKeys={['task', 'tasks', 'recent-tasks']}
        />
      )}
    </header>
  );
}

function TaskDetailBody({ detail, layout, onOpen }: { detail: TaskDetail; layout: DetailLayout; onOpen: (run: RunToOpen) => void }): ReactNode {
  const { run, attempts, published_values } = detail;
  const isPage = layout === 'page';
  const isWide = layout !== 'side';
  return (
    <section
      className={cn('flex flex-col gap-4', !isWide && 'border-l border-hairline pl-5 max-xl:border-l-0 max-xl:pl-0')}
      aria-label="Task run detail"
    >
      {layout !== 'below' && <TaskDetailHeader detail={detail} isPage={isPage} onOpen={onOpen} />}
      <div className={cn('grid gap-6', isWide && 'lg:grid-cols-[minmax(0,2fr)_minmax(18rem,1fr)]')}>
        {attempts.length > 0 ? (
          <AttemptPanel attempts={attempts} dueAt={run.due_at} />
        ) : (
          <p className="text-sm text-muted-foreground">No worker has claimed the run yet.</p>
        )}
        <div className={cn(isWide && 'lg:border-l lg:border-hairline lg:pl-5')}>
          <RunFacts detail={detail} onOpen={onOpen} />
        </div>
      </div>
      {isPage && attempts.length > 0 && <AttemptTable attempts={attempts} dueAt={run.due_at} />}
      {published_values.length > 0 && <PublishedValues values={published_values} />}
    </section>
  );
}
