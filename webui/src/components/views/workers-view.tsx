// The fleet: the due work against the free seats, the queues and their work, and
// each worker that is up with its health and its seats, by profile.

import { useState, type ReactNode } from 'react';

import { useQuery } from '@tanstack/react-query';

import { Hint } from '@/components/ui/hint';
import { ToggleGroup, ToggleGroupItem } from '@/components/ui/toggle-group';
import { ChildDeaths } from '@/components/views/child-deaths';
import { SEATS_KEY } from '@/components/views/child-processes';
import { DueChart } from '@/components/views/due-chart';
import { ModeStrip } from '@/components/views/fleet-strip';
import { QueuesPanel, type ServedBy } from '@/components/views/queues-panel';
import { NoRows, ReadPart } from '@/components/views/read-states';
import { Key } from '@/components/views/shared';
import { BEAT_HINT, COMPACT_COLUMNS, HealthMarks, LivenessDot, MEMORY_HINT, WorkerCard, WorkerLine, WorkerName, type LightOf } from '@/components/views/worker-card';
import { ENDED_KEY, UP_KEY } from '@/components/views/worker-liveness';
import { useFleet } from '@/hooks/use-fleet';
import { useLocalStorage } from '@/hooks/use-local-storage';
import { useMeta } from '@/hooks/use-meta';
import { useNow } from '@/hooks/use-now';
import { commandAccess } from '@/lib/command-access';
import { formatMilliseconds, formatRelative } from '@/lib/format-duration';
import { modesOfQueue } from '@/lib/queue-load';
import { readClock, type ReadClock } from '@/lib/read-clock';
import { SNAPSHOT_REFRESH_MS } from '@/lib/refresh-timers';
import { instantMs } from '@/lib/time-text';
import { cn } from '@/lib/utils';
import { claims, endedWorkers, EXECUTIONS, modeSeats, profilesOf, seatUse, servedBy, serves, type Profile } from '@/lib/worker-groups';
import { groupMarks, healthMarks, MODE_WORDS } from '@/lib/worker-health';
import { listWorkers } from '@/services/api';
import type { Fleet, Worker } from '@/types/api';

/** How many ended workers the page lists: the newest ones. */
const SHOWN_ENDED = 10;

/** The ages of the beats and the drain clocks are in whole seconds. */
const BEAT_AGE_TICK_MS = 1_000;

/** How the page shows the workers that are up: the choice of the viewer. */
const FORMS = ['cards', 'compact'] as const;
type Form = (typeof FORMS)[number];

const FORM_KEY = 'perennial-workers-form';

/** The workers with trouble first, then by id. */
const troubleFirst = (workers: readonly Worker[], clock: ReadClock): Worker[] =>
  [...workers].sort((a, b) => Number(healthMarks(b, clock).length > 0) - Number(healthMarks(a, clock).length > 0) || a.worker_id - b.worker_id);

function CompactHead(): ReactNode {
  return (
    <div className={cn(COMPACT_COLUMNS, 'h-5 text-11 text-muted-foreground')}>
      <span>worker</span>
      <Hint text={BEAT_HINT} className="text-right">
        beat
      </Hint>
      <Hint text={MEMORY_HINT} className="text-right">
        memory
      </Hint>
      {EXECUTIONS.map(execution => (
        <span key={execution} className="px-1">
          {MODE_WORDS[execution]}
        </span>
      ))}
      <span />
    </div>
  );
}

interface GroupProps {
  profile: Profile;
  form: Form;
  fleet: Fleet | undefined;
  clock: ReadClock;
  lightOf: LightOf;
}

function ProfileGroup({ profile, form, fleet, clock, lightOf }: GroupProps): ReactNode {
  const { busy, seats } = seatUse(profile.workers.flatMap(worker => modeSeats(worker, fleet)));
  const count = profile.workers.length;
  const workers = troubleFirst(profile.workers, clock);
  return (
    <section className="flex flex-col gap-1.5" aria-label={`Profile ${profile.name}`}>
      <div className="flex flex-wrap items-baseline gap-x-3">
        <h2 className="flex items-baseline gap-3 font-mono text-sm font-semibold">
          {profile.name}
          <span className="font-sans text-xs font-normal text-muted-foreground tabular-nums">
            {count.toLocaleString('en-US')} {count === 1 ? 'worker' : 'workers'}, {busy ?? '?'} of {seats.toLocaleString('en-US')} seats busy
          </span>
        </h2>
        <HealthMarks marks={groupMarks(profile.workers, clock)} />
      </div>
      {form === 'cards' ? (
        <ul className="grid gap-3 [grid-template-columns:repeat(auto-fill,minmax(min(100%,40rem),1fr))]">
          {workers.map(worker => (
            <WorkerCard key={worker.worker_id} worker={worker} fleet={fleet} clock={clock} lightOf={lightOf} />
          ))}
        </ul>
      ) : (
        <div>
          <CompactHead />
          <ul>
            {workers.map(worker => (
              <WorkerLine key={worker.worker_id} worker={worker} fleet={fleet} clock={clock} lightOf={lightOf} />
            ))}
          </ul>
        </div>
      )}
    </section>
  );
}

function FormChoice({ form, onChange }: { form: Form; onChange: (form: Form) => void }): ReactNode {
  return (
    <ToggleGroup type="single" value={form} onValueChange={value => FORMS.filter(each => each === value).forEach(onChange)} aria-label="How to show the workers">
      {FORMS.map(each => (
        <ToggleGroupItem key={each} value={each} size="sm">
          {each}
        </ToggleGroupItem>
      ))}
    </ToggleGroup>
  );
}

/** What a selected queue lights: the modes of its work on the workers that
 * claim from it. All child processes of a mode serve the same queues. */
function lightsOf(selected: string | null, fleet: Fleet | undefined): LightOf {
  if (selected === null || fleet === undefined) {
    return () => 'NOTHING_SELECTED';
  }
  const modes = modesOfQueue(fleet, selected);
  return (worker, execution) => (claims(worker) && serves(worker, selected) && modes.has(execution) ? 'LIT' : 'DIM');
}

function EndedWorkers({ workers }: { workers: Worker[] }): ReactNode {
  const ended = endedWorkers(workers);
  return ended.length === 0 ? null : (
    <section className="flex flex-col gap-1" aria-label="Ended workers">
      <h2 className="text-sm font-semibold">
        <Hint text="A worker leaves this list a short time after its end.">Ended workers</Hint>
      </h2>
      <Key items={ENDED_KEY} />
      <ul>
        {ended.slice(0, SHOWN_ENDED).map(({ worker, atMs }) => (
          <li key={worker.worker_id} className="flex items-center gap-2.5 border-t border-hairline py-1.5 text-xs">
            <LivenessDot worker={worker} />
            <WorkerName worker={worker} />
            {worker.liveness.kind}
            <span className="text-muted-foreground">{formatRelative(new Date(atMs).toISOString())}</span>
            <Hint text="The time from the start of the worker to its end." className="ml-auto font-mono text-muted-foreground tabular-nums">
              ran {formatMilliseconds(Math.max(atMs - instantMs(worker.started_at), 0))}
            </Hint>
          </li>
        ))}
      </ul>
      {ended.length > SHOWN_ENDED && <p className="text-xs text-muted-foreground">and {(ended.length - SHOWN_ENDED).toLocaleString('en-US')} older</p>}
    </section>
  );
}

export function WorkersView(): ReactNode {
  const nowMs = useNow(BEAT_AGE_TICK_MS);
  const { meta } = useMeta();
  const access = commandAccess(meta);
  const query = useQuery({
    queryKey: ['workers', 'all'],
    queryFn: () => listWorkers({ dead: true }),
    refetchInterval: SNAPSHOT_REFRESH_MS,
  });
  const workers = query.data?.workers ?? [];
  const profiles = profilesOf(workers);
  const { data: fleet } = useFleet();
  const [selected, select] = useState<string | null>(null);
  const [stored, setForm] = useLocalStorage<string>(FORM_KEY, 'cards');
  const form: Form = stored === 'compact' ? 'compact' : 'cards';
  const lightOf = lightsOf(selected, fleet);
  const served: ServedBy = queue => (query.data === undefined || fleet === undefined ? null : servedBy(workers, queue, modesOfQueue(fleet, queue)));
  return (
    <div className="grid gap-x-8 gap-y-6 xl:grid-cols-[minmax(0,2fr)_minmax(0,3fr)]">
      {fleet !== undefined && query.data !== undefined && (
        <div className="col-span-full grid grid-cols-subgrid gap-y-4 border-b border-hairline-strong pb-4">
          <ModeStrip fleet={fleet} workers={workers} />
          <DueChart history={fleet.due_history} />
        </div>
      )}
      <div className="flex min-w-0 flex-col gap-6">
        <QueuesPanel access={access} choice={{ selected, select }} servedBy={served} />
        <ChildDeaths />
        <EndedWorkers workers={workers} />
      </div>
      <div className="flex min-w-0 flex-col gap-4">
        <div className="flex flex-wrap items-center justify-between gap-2">
          <h1 className="text-lg font-semibold">Workers</h1>
          <div className="flex flex-wrap items-center gap-x-4 gap-y-2">
            <Key items={[...UP_KEY, ...SEATS_KEY]} />
            <FormChoice form={form} onChange={setForm} />
          </div>
        </div>
        <ReadPart query={query}>
          {({ database_time }) => {
            const clock = readClock(database_time, query.dataUpdatedAt, nowMs);
            return profiles.length === 0 ? <NoRows noun="no live worker" filter={null} /> : profiles.map(profile => <ProfileGroup key={profile.name} profile={profile} form={form} fleet={fleet} clock={clock} lightOf={lightOf} />);
          }}
        </ReadPart>
      </div>
    </div>
  );
}
