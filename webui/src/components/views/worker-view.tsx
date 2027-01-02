// One worker: its child processes and the runs on it at the left, its load over
// time at the right.

import type { ReactNode } from 'react';

import { useQuery } from '@tanstack/react-query';
import { Link, useNavigate, useParams } from '@tanstack/react-router';

import { Hint } from '@/components/ui/hint';
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '@/components/ui/table';
import { ChildProcesses, SEATS_KEY, SeatsAge } from '@/components/views/child-processes';
import { CommandButton, Effect } from '@/components/views/command-button';
import { NoRows, ReadPart } from '@/components/views/read-states';
import { RunName, type RunToOpen } from '@/components/views/run-trail';
import { Chip, Key, StateChip } from '@/components/views/shared';
import { StartedWith } from '@/components/views/started-with';
import { BEAT_HINT } from '@/components/views/worker-card';
import { WorkerLoadPanel } from '@/components/views/worker-load';
import { livenessLook } from '@/components/views/worker-liveness';
import { useMeta } from '@/hooks/use-meta';
import { useNow } from '@/hooks/use-now';
import { commandAccess } from '@/lib/command-access';
import { formatMilliseconds, formatTime } from '@/lib/format-duration';
import { readClock } from '@/lib/read-clock';
import { LIVE_LIST_REFRESH_MS, SNAPSHOT_REFRESH_MS } from '@/lib/refresh-timers';
import { PAGE_OF_KIND } from '@/lib/run-address';
import { instantMs } from '@/lib/time-text';
import { beatAgeMs, wholeSeconds } from '@/lib/worker-health';
import { drainWorker, getRecentTasks, listWorkers } from '@/services/api';
import type { TaskEntry, Worker } from '@/types/api';

/** How many running runs the page lists. */
const SHOWN_RUNS = 50;

function RunningRuns({ entries, nowMs, onOpen }: { entries: TaskEntry[]; nowMs: number; onOpen: (run: RunToOpen) => void }): ReactNode {
  return (
    <Table>
      <TableHeader>
        <TableRow>
          <TableHead className="h-8">state</TableHead>
          <TableHead className="h-8">task</TableHead>
          <TableHead className="h-8">queue</TableHead>
          <TableHead className="h-8">for</TableHead>
        </TableRow>
      </TableHeader>
      <TableBody>
        {entries.map(entry => (
          <TableRow key={entry.task_run_id}>
            <TableCell className="py-1.5">
              <StateChip state={entry.state} />
            </TableCell>
            <TableCell className="py-1.5">
              <RunName run={{ kind: 'TASK_RUN', runId: entry.task_run_id, label: entry.task_name }} onOpen={onOpen} />
            </TableCell>
            <TableCell className="py-1.5 text-muted-foreground">{entry.queue_name ?? '–'}</TableCell>
            <TableCell className="py-1.5 font-mono tabular-nums">{entry.began_at === null ? '–' : formatMilliseconds(Math.max(nowMs - instantMs(entry.began_at), 0))}</TableCell>
          </TableRow>
        ))}
      </TableBody>
    </Table>
  );
}

function RunsOnIt({ workerId, onOpen }: { workerId: number; onOpen: (run: RunToOpen) => void }): ReactNode {
  const nowMs = useNow(1_000);
  const query = useQuery({
    queryKey: ['recent-tasks', 'of-worker', workerId],
    queryFn: () => getRecentTasks({ worker: workerId, status: 'RUNNING', size: SHOWN_RUNS }),
    refetchInterval: LIVE_LIST_REFRESH_MS,
  });
  const { data } = query;
  return (
    <section className="flex flex-col gap-1.5" aria-label="Runs on it now">
      <h2 className="flex items-baseline gap-2 text-sm font-semibold">
        Runs on it now
        {data !== undefined && <span className="font-normal text-muted-foreground tabular-nums">{data.matching.toLocaleString('en-US')}</span>}
        {data?.window.kind === 'NEWEST' && data.window.full && (
          <Hint text="An older run that still runs is not in this list." className="text-xs font-normal text-muted-foreground">
            of the newest {data.window.runs.toLocaleString('en-US')} task runs
          </Hint>
        )}
      </h2>
      <ReadPart query={query}>{({ entries }) => (entries.length === 0 ? <NoRows noun="none" filter={null} /> : <RunningRuns entries={entries} nowMs={nowMs} onOpen={onOpen} />)}</ReadPart>
    </section>
  );
}

function WorkerHead({ worker, databaseTime, receivedMs }: { worker: Worker; databaseTime: string; receivedMs: number }): ReactNode {
  const clock = readClock(databaseTime, receivedMs, useNow());
  const { meta } = useMeta();
  const access = commandAccess(meta);
  const { snapshot, liveness } = worker;
  const { color, hint } = livenessLook(liveness);
  const isUp = liveness.kind === 'live' || liveness.kind === 'draining';
  return (
    <header className="flex flex-wrap items-center gap-x-4 gap-y-2">
      <h1 className="text-xl font-semibold tracking-tight">worker {worker.worker_id}</h1>
      <Chip label={liveness.kind} color={color} hint={hint} />
      {snapshot !== null && (
        <span className="font-mono text-xs text-muted-foreground">
          {snapshot.profile_name ?? 'no profile'} · {snapshot.hostname} · pid {snapshot.pid}
        </span>
      )}
      {isUp ? (
        <span className="text-xs text-muted-foreground">up {formatMilliseconds(Math.max(clock.nowMs - instantMs(worker.started_at), 0))}</span>
      ) : (
        <span className="text-xs text-muted-foreground">started {formatTime(worker.started_at)}</span>
      )}
      <Hint text={BEAT_HINT} className="text-xs text-muted-foreground">
        beat {wholeSeconds(beatAgeMs(worker, clock))} ago
      </Hint>
      {liveness.kind === 'live' && (
        <span className="ml-auto">
          <CommandButton
            label="Drain worker"
            hint="Ask this worker to stop its claims and end its running attempts. It ends by itself."
            access={access}
            isFinal
            subject={`worker ${worker.worker_id}`}
            title={`Drain worker ${worker.worker_id}`}
            effects={
              <>
                <Effect is="stops">it claims nothing new</Effect>
                <Effect is="finishes">its running work gets the time of its drain limits</Effect>
                <Effect is="ends">then the worker process ends</Effect>
              </>
            }
            confirm="drain the worker"
            done="asked to drain"
            send={request => drainWorker(worker.worker_id, request)}
            refreshKeys={['workers']}
          />
        </span>
      )}
    </header>
  );
}

function Snapshot({ worker }: { worker: Worker }): ReactNode {
  const { snapshot } = worker;
  if (snapshot === null) {
    return <p className="text-sm text-muted-foreground">no snapshot yet</p>;
  }
  return (
    <section className="flex flex-col gap-2" aria-label="Seats">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <h2 className="text-sm font-semibold">
          Child processes
          <span className="font-normal text-muted-foreground tabular-nums">
            <SeatsAge snapshotAt={snapshot.snapshot_at} />
          </span>
        </h2>
        <Key items={SEATS_KEY} />
      </div>
      <ChildProcesses snapshot={snapshot} start={worker.start} />
      {snapshot.tasks_without_body_count > 0 && (
        <Hint text="The worker does not claim these tasks: its program has no code for them." className="text-xs text-warning-dark">
          {snapshot.tasks_without_body_count} tasks without code: {snapshot.tasks_without_body.join(', ')}
        </Hint>
      )}
    </section>
  );
}

/** The worker that the address names. */
export function WorkerView(): ReactNode {
  const { workerId: text } = useParams({ strict: false });
  const navigate = useNavigate();
  const workerId = Number(text);
  const query = useQuery({
    queryKey: ['workers', 'all'],
    queryFn: () => listWorkers({ dead: true }),
    refetchInterval: SNAPSHOT_REFRESH_MS,
  });
  const worker = query.data?.workers.find(each => each.worker_id === workerId);
  const open = (run: RunToOpen): void => void navigate({ to: `${PAGE_OF_KIND[run.kind]}/$runId`, params: { runId: run.runId } });
  return (
    <div className="flex flex-col gap-4">
      <nav className="flex items-center gap-2 text-sm text-muted-foreground" aria-label="Trail">
        <Link to="/workers" className="hover:underline focus-visible:outline-2 focus-visible:outline-ring">
          Workers
        </Link>
        › <span className="font-semibold text-foreground">worker {text}</span>
      </nav>
      {(query.error !== null || query.isLoading) && <ReadPart query={query}>{() => null}</ReadPart>}
      {query.data !== undefined && worker === undefined && (
        <>
          <p className="text-sm text-muted-foreground">
            <Hint text="It never registered, or it ended some time ago. The page can still show its load.">worker {text} is not listed</Hint>
          </p>
          {Number.isSafeInteger(workerId) && <WorkerLoadPanel workerId={workerId} startedAt={null} />}
        </>
      )}
      {query.data !== undefined && worker !== undefined && (
        <>
          <WorkerHead worker={worker} databaseTime={query.data.database_time} receivedMs={query.dataUpdatedAt} />
          <div className="grid gap-x-8 gap-y-6 lg:grid-cols-[minmax(0,2fr)_minmax(0,3fr)]">
            <div className="flex min-w-0 flex-col gap-6">
              <Snapshot worker={worker} />
              <RunsOnIt workerId={worker.worker_id} onOpen={open} />
            </div>
            <div className="flex min-w-0 flex-col gap-6">
              <WorkerLoadPanel workerId={worker.worker_id} startedAt={worker.started_at} />
              <StartedWith workerId={worker.worker_id} served={worker.snapshot?.queues ?? null} />
            </div>
          </div>
        </>
      )}
    </div>
  );
}
