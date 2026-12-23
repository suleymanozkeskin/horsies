// Workers: the typed facts of each worker, its seats and its child
// processes, and the queues that an operator paused.

import { useState, type ReactNode } from 'react';

import { useQuery } from '@tanstack/react-query';

import { Button } from '@/components/ui/button';
import { Hint } from '@/components/ui/hint';
import { PageHeader } from '@/components/ui/page-header';
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '@/components/ui/table';
import { ErrorState } from '@/components/views/error-state';
import { childCounts, SEAT_KEY, SeatBar } from '@/components/views/marks';
import { Chip, errorText, Key } from '@/components/views/shared';
import { formatRelative } from '@/lib/format-duration';
import { SNAPSHOT_REFRESH_MS } from '@/lib/refresh-timers';
import { statusLabel } from '@/lib/status-utils';
import { CommandButton } from '@/components/views/command-button';
import { WorkerLoadPanel } from '@/components/views/worker-load';
import { useMeta } from '@/hooks/use-meta';
import { drainWorker, listPausedQueues, listWorkers } from '@/services/api';
import type { ChildFacts, ChildState, Worker, WorkerLiveness } from '@/types/api';

/** The chip of a liveness: its color, and the words that explain it. */
export function livenessChip(liveness: WorkerLiveness): { color: string; hint: string } {
  switch (liveness.kind) {
    case 'live':
      return { color: 'var(--success)', hint: 'The worker beats and claims work.' };
    case 'draining':
      return {
        color: 'var(--warning)',
        hint: `A drain was requested ${formatRelative(liveness.requested_at)}: the worker stops its claims and ends its running attempts.`,
      };
    case 'stopped':
      return {
        color: 'var(--muted-foreground)',
        hint: `The worker finished its drain and stopped ${formatRelative(liveness.stopped_at)}. It holds nothing.`,
      };
    case 'dead':
      return {
        color: 'var(--error)',
        hint: `The reaper declared the worker dead ${formatRelative(liveness.dead_at)}; entries of it may wait for the reaper.`,
      };
  }
}

/** The words for each state of a child process. */
const CHILD_STATE_HINTS: Record<ChildState, string> = {
  SERVING: 'The child takes work.',
  CLOSING: 'The child takes no new work; its healthy occupants finish.',
  DRAINING: 'An occupant is stuck: the drain clock runs, and the worker kills the child at its deadline.',
  KILLED: 'The worker killed the child; its exit is not seen yet.',
};

/** The state of a child, with the deadline of its drain clock while one runs. */
function ChildStateCell({ child }: { child: ChildFacts }): ReactNode {
  return (
    <Hint text={CHILD_STATE_HINTS[child.state]}>
      {statusLabel(child.state)}
      {child.drain.kind === 'running' && (
        <span style={{ color: 'var(--warning-dark)' }}>, deadline {formatRelative(child.drain.deadline)}</span>
      )}
    </Hint>
  );
}

function Children({ worker }: { worker: Worker }): ReactNode {
  const children = worker.snapshot?.children ?? [];
  if (children.length === 0) {
    return null;
  }
  return (
    <Table>
      <TableHeader>
        <TableRow>
          <TableHead>child pid</TableHead>
          <TableHead>mode</TableHead>
          <TableHead>state</TableHead>
          <TableHead>occupants</TableHead>
          <TableHead>stuck</TableHead>
        </TableRow>
      </TableHeader>
      <TableBody>
        {children.map(child => (
          <TableRow key={child.pid}>
            <TableCell className="font-mono">{child.pid}</TableCell>
            <TableCell>{child.mode.toLowerCase().replaceAll('_', ' ')}</TableCell>
            <TableCell>
              <ChildStateCell child={child} />
            </TableCell>
            <TableCell>{child.occupants}</TableCell>
            <TableCell>{child.stuck}</TableCell>
          </TableRow>
        ))}
      </TableBody>
    </Table>
  );
}

function WorkerCard({ worker }: { worker: Worker }): ReactNode {
  const chip = livenessChip(worker.liveness);
  const snapshot = worker.snapshot;
  const { meta } = useMeta();
  const canAct = meta?.actions === 'ENABLED' && meta.can_act;
  const counts = snapshot === null ? null : childCounts(snapshot.children);
  const [withLoad, setWithLoad] = useState(false);
  return (
    <section className="content-surface flex flex-col gap-2 rounded-xl p-4" aria-label={`Worker ${worker.worker_id}`}>
      <header className="flex flex-wrap items-center gap-3">
        <h2 className="text-base font-semibold">
          worker {worker.worker_id}
        </h2>
        <Chip label={worker.liveness.kind} color={chip.color} hint={chip.hint} />
        {snapshot !== null && (
          <span className="font-mono text-xs text-muted-foreground">
            {snapshot.hostname} pid {snapshot.pid}
          </span>
        )}
        <span className="text-xs text-muted-foreground">beat {formatRelative(worker.last_beat_at)}</span>
        {worker.liveness.kind === 'live' && (
          <CommandButton
            label="Drain worker"
            hint="Ask this worker to stop its claims and end its running attempts. It ends by itself."
            enabled={canAct}
            send={reason => drainWorker(worker.worker_id, reason)}
            refreshKeys={['workers']}
          />
        )}
      </header>
      {snapshot === null ? (
        <p className="text-sm text-muted-foreground">This worker wrote no snapshot yet.</p>
      ) : (
        <>
          <SeatBar seats={snapshot.seats} />
          <p className="text-sm">
            {snapshot.attempts_running} attempts running, {snapshot.attempts_claimed} claimed,{' '}
            {snapshot.wake_ups_running} wake-ups. Queues: {snapshot.queues.join(', ') || 'none'}.
          </p>
          {counts !== null && snapshot.children.length > 0 && (
            <p className="text-xs text-muted-foreground">
              Child processes: {counts.SERVING} serving, {counts.CLOSING} closing, {counts.DRAINING} draining,{' '}
              {counts.KILLED} killed.
            </p>
          )}
          <Children worker={worker} />
        </>
      )}
      <Button
        variant="outline"
        size="sm"
        className="h-6 self-start px-2 text-xs"
        aria-expanded={withLoad}
        onClick={() => setWithLoad(!withLoad)}
      >
        Load over time
      </Button>
      {withLoad && <WorkerLoadPanel workerId={worker.worker_id} />}
    </section>
  );
}

export function WorkersView(): ReactNode {
  const [withGone, setWithGone] = useState(false);
  const workers = useQuery({
    queryKey: ['workers', withGone],
    queryFn: () => listWorkers({ dead: withGone }),
    refetchInterval: SNAPSHOT_REFRESH_MS,
  });
  const queues = useQuery({
    queryKey: ['paused-queues'],
    queryFn: listPausedQueues,
    refetchInterval: SNAPSHOT_REFRESH_MS,
  });
  if (workers.error !== null) {
    return <ErrorState message={errorText(workers.error)} onRetry={() => void workers.refetch()} />;
  }
  return (
    <div className="flex flex-col gap-4">
      <PageHeader title="Workers">{workers.data?.workers.length ?? 0} listed</PageHeader>
      <label className="flex items-center gap-2 text-sm">
        <input type="checkbox" checked={withGone} onChange={event => setWithGone(event.target.checked)} />
        stopped and dead workers too
      </label>
      <Key items={SEAT_KEY} />
      {queues.data !== undefined && queues.data.length > 0 && (
        <p className="text-sm" style={{ color: 'var(--warning-dark)' }} role="note">
          Paused queues: {queues.data.map(queue => queue.queue_name).join(', ')}. No worker claims from them.
        </p>
      )}
      {workers.data === undefined && <p className="p-4 text-sm text-muted-foreground">Loading…</p>}
      {workers.data?.workers.length === 0 && (
        <p className="p-4 text-sm text-muted-foreground">
          {withGone ? 'No worker has registered.' : 'No worker is live.'}
        </p>
      )}
      {workers.data?.workers.map(worker => <WorkerCard key={worker.worker_id} worker={worker} />)}
    </div>
  );
}
