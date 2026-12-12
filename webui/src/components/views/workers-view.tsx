// Workers: the typed facts of each worker, its seats and its child
// processes, and the queues that an operator paused.

import type { ReactNode } from 'react';

import { useQuery } from '@tanstack/react-query';

import { PageHeader } from '@/components/ui/page-header';
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '@/components/ui/table';
import { ErrorState } from '@/components/views/error-state';
import { childCounts, SEAT_KEY, SeatBar } from '@/components/views/marks';
import { errorText, Key, StateChip } from '@/components/views/shared';
import { formatRelative } from '@/lib/format-duration';
import { CommandButton } from '@/components/views/command-button';
import { useMeta } from '@/hooks/use-meta';
import { drainWorker, listPausedQueues, listWorkers } from '@/services/api';
import type { Worker, WorkerLiveness } from '@/types/api';

const REFRESH_MS = 10_000;

/** The state a liveness shows as a chip, and the words that explain it. */
export function livenessChip(liveness: WorkerLiveness): { state: string; hint: string } {
  switch (liveness.kind) {
    case 'live':
      return { state: 'ACTIVE', hint: 'The worker beats and claims work.' };
    case 'draining':
      return {
        state: 'PAUSED',
        hint: `A drain was requested ${formatRelative(liveness.requested_at)}: the worker stops its claims and ends its running attempts.`,
      };
    case 'dead':
      return {
        state: 'FAILED',
        hint: `The reaper declared the worker dead ${formatRelative(liveness.dead_at)}; entries of it may wait for the reaper.`,
      };
  }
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
            <TableCell>{child.state.toLowerCase()}</TableCell>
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
  return (
    <section className="content-surface flex flex-col gap-2 rounded-xl p-4" aria-label={`Worker ${worker.worker_id}`}>
      <header className="flex flex-wrap items-center gap-3">
        <h2 className="text-base font-semibold">
          worker {worker.worker_id}
        </h2>
        <StateChip state={chip.state} hint={chip.hint} />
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
              Child processes: {counts.SERVING} serving, {counts.DRAINING} draining, {counts.KILLED} killed.
            </p>
          )}
          <Children worker={worker} />
        </>
      )}
    </section>
  );
}

export function WorkersView(): ReactNode {
  const workers = useQuery({
    queryKey: ['workers'],
    queryFn: () => listWorkers({}),
    refetchInterval: REFRESH_MS,
  });
  const queues = useQuery({
    queryKey: ['paused-queues'],
    queryFn: listPausedQueues,
    refetchInterval: REFRESH_MS,
  });
  if (workers.error !== null) {
    return <ErrorState message={errorText(workers.error)} onRetry={() => void workers.refetch()} />;
  }
  return (
    <div className="flex flex-col gap-4">
      <PageHeader title="Workers">{workers.data?.workers.length ?? 0} listed</PageHeader>
      <Key items={SEAT_KEY} />
      {queues.data !== undefined && queues.data.length > 0 && (
        <p className="text-sm" style={{ color: 'var(--warning-dark)' }} role="note">
          Paused queues: {queues.data.map(queue => queue.queue_name).join(', ')}. No worker claims from them.
        </p>
      )}
      {workers.data === undefined && <p className="p-4 text-sm text-muted-foreground">Loading…</p>}
      {workers.data?.workers.length === 0 && (
        <p className="p-4 text-sm text-muted-foreground">No worker has registered.</p>
      )}
      {workers.data?.workers.map(worker => <WorkerCard key={worker.worker_id} worker={worker} />)}
    </div>
  );
}
