// The fleet: the queues and their work at the left, and at the right each
// worker with its child processes and its seats, by the profile of the workers.

import type { ReactNode } from 'react';

import { useQuery } from '@tanstack/react-query';
import { Link } from '@tanstack/react-router';

import { Hint } from '@/components/ui/hint';
import { ChildDeaths } from '@/components/views/child-deaths';
import { ChildProcesses, SEATS_KEY, SeatsAge } from '@/components/views/child-processes';
import { QueuesPanel } from '@/components/views/queues-panel';
import { NoRows, ReadPart } from '@/components/views/read-states';
import { Key } from '@/components/views/shared';
import { LoadSpark } from '@/components/views/worker-load';
import { livenessLook } from '@/components/views/worker-liveness';
import { useInView } from '@/hooks/use-in-view';
import { useMeta } from '@/hooks/use-meta';
import { useNow } from '@/hooks/use-now';
import { formatMilliseconds, formatRelative } from '@/lib/format-duration';
import { sinceStart } from '@/lib/load-chart';
import { SNAPSHOT_REFRESH_MS } from '@/lib/refresh-timers';
import { instantMs } from '@/lib/time-text';
import { endedWorkers, profilesOf, seatUse, type Profile } from '@/lib/worker-groups';
import { getWorkerHistory, listWorkers } from '@/services/api';
import type { Worker } from '@/types/api';

/** How many ended workers the page lists: the newest ones. */
const SHOWN_ENDED = 10;

const NAME_CLASS = 'font-semibold underline-offset-2 hover:underline focus-visible:outline-2 focus-visible:outline-ring';

function WorkerName({ worker }: { worker: Worker }): ReactNode {
  return (
    <Link to="/workers/$workerId" params={{ workerId: String(worker.worker_id) }} className={NAME_CLASS}>
      worker {worker.worker_id}
    </Link>
  );
}

function LivenessDot({ worker }: { worker: Worker }): ReactNode {
  const { color, hint } = livenessLook(worker.liveness);
  return (
    <Hint text={hint} className="shrink-0">
      <span className="block size-2 rounded-full" style={{ background: color }} role="img" aria-label={worker.liveness.kind} />
    </Hint>
  );
}

/** The busy seats of the last hour. A card that was never on the screen reads
 * nothing. */
function Spark({ workerId, startedAt }: { workerId: number; startedAt: string }): ReactNode {
  const { ref, wasSeen } = useInView<HTMLSpanElement>();
  const query = useQuery({
    queryKey: ['worker-history', workerId, 'HOUR'],
    queryFn: () => getWorkerHistory(workerId, 'HOUR'),
    enabled: wasSeen,
    refetchInterval: SNAPSHOT_REFRESH_MS,
  });
  return (
    <span ref={ref} className="ml-auto block h-7 w-40 shrink-0">
      {query.data !== undefined && <LoadSpark load={sinceStart(query.data, startedAt)} />}
    </span>
  );
}

function WorkerCard({ worker, nowMs }: { worker: Worker; nowMs: number }): ReactNode {
  const { snapshot, liveness } = worker;
  return (
    <li className="content-surface flex flex-col gap-2.5 rounded-xl p-3.5" aria-label={`Worker ${worker.worker_id}`}>
      <div className="flex flex-wrap items-center gap-x-3 gap-y-1 text-xs">
        <LivenessDot worker={worker} />
        <span className="text-sm">
          <WorkerName worker={worker} />
        </span>
        {liveness.kind === 'draining' && <span style={{ color: 'var(--warning-dark)' }}>draining since {formatRelative(liveness.requested_at)}</span>}
        {snapshot !== null && (
          <span className="font-mono text-muted-foreground">
            {snapshot.hostname} · {snapshot.pid}
          </span>
        )}
        <span className="text-muted-foreground">up {formatMilliseconds(Math.max(nowMs - instantMs(worker.started_at), 0))}</span>
        {snapshot !== null && snapshot.seats.down > 0 && <span style={{ color: 'var(--error)' }}>{snapshot.seats.down} seats down</span>}
        <Spark workerId={worker.worker_id} startedAt={worker.started_at} />
      </div>
      {snapshot === null ? <p className="text-xs text-muted-foreground">no snapshot yet</p> : <ChildProcesses snapshot={snapshot} />}
    </li>
  );
}

function ProfileGroup({ profile, nowMs }: { profile: Profile; nowMs: number }): ReactNode {
  const { busy, seats } = seatUse(profile.workers);
  return (
    <section className="flex flex-col gap-2" aria-label={`Profile ${profile.name}`}>
      <h2 className="flex items-baseline gap-3 font-mono text-sm font-semibold">
        {profile.name}
        <span className="font-sans text-xs font-normal text-muted-foreground tabular-nums">
          {busy} of {seats} seats busy
          <SeatsAge snapshots={profile.workers.flatMap(({ snapshot }) => (snapshot === null ? [] : [snapshot.snapshot_at]))} />
        </span>
      </h2>
      <ul className="grid gap-3 [grid-template-columns:repeat(auto-fill,minmax(min(100%,34rem),1fr))]">
        {profile.workers.map(worker => (
          <WorkerCard key={worker.worker_id} worker={worker} nowMs={nowMs} />
        ))}
      </ul>
    </section>
  );
}

function EndedWorkers({ workers }: { workers: Worker[] }): ReactNode {
  const ended = endedWorkers(workers);
  return ended.length === 0 ? null : (
    <section className="flex flex-col gap-1" aria-label="Ended workers">
      <h2 className="text-sm font-semibold">
        <Hint text="A worker leaves this list a short time after its end.">Ended workers</Hint>
      </h2>
      <ul>
        {ended.slice(0, SHOWN_ENDED).map(({ worker, atMs }) => (
          <li key={worker.worker_id} className="flex items-center gap-2.5 border-t border-hairline py-1.5 text-xs">
            <LivenessDot worker={worker} />
            <WorkerName worker={worker} />
            {worker.liveness.kind}
            <span className="text-muted-foreground">{formatRelative(new Date(atMs).toISOString())}</span>
            <span className="ml-auto font-mono text-muted-foreground tabular-nums">ran {formatMilliseconds(Math.max(atMs - instantMs(worker.started_at), 0))}</span>
          </li>
        ))}
      </ul>
      {ended.length > SHOWN_ENDED && <p className="text-xs text-muted-foreground">and {(ended.length - SHOWN_ENDED).toLocaleString('en-US')} older</p>}
    </section>
  );
}

export function WorkersView(): ReactNode {
  const nowMs = useNow();
  const { meta } = useMeta();
  const canAct = meta?.actions === 'ENABLED' && meta.can_act;
  const query = useQuery({
    queryKey: ['workers', 'all'],
    queryFn: () => listWorkers({ dead: true }),
    refetchInterval: SNAPSHOT_REFRESH_MS,
  });
  const workers = query.data?.workers ?? [];
  const profiles = profilesOf(workers);
  return (
    <div className="grid gap-x-8 gap-y-6 xl:grid-cols-[minmax(0,2fr)_minmax(0,3fr)]">
      <div className="flex min-w-0 flex-col gap-6">
        <QueuesPanel canAct={canAct} />
        <ChildDeaths />
        <EndedWorkers workers={workers} />
      </div>
      <div className="flex min-w-0 flex-col gap-4">
        <div className="flex flex-wrap items-center justify-between gap-2">
          <h1 className="text-lg font-semibold">Workers</h1>
          <Key items={SEATS_KEY} />
        </div>
        <ReadPart query={query}>
          {() => (profiles.length === 0 ? <NoRows noun="no live worker" filter={null} /> : profiles.map(profile => <ProfileGroup key={profile.name} profile={profile} nowMs={nowMs} />))}
        </ReadPart>
      </div>
    </div>
  );
}
