// The child processes that died, by their worker and their exit. Nothing shows
// while none died.

import type { ReactNode } from 'react';

import { useQuery } from '@tanstack/react-query';
import { Link } from '@tanstack/react-router';

import { Hint } from '@/components/ui/hint';
import { ReadPart } from '@/components/views/read-states';
import { Key } from '@/components/views/shared';
import { deathsPerSquare, signalWords, squaresOf } from '@/lib/child-deaths';
import { exitText } from '@/lib/exit-text';
import { formatRelative, formatTime } from '@/lib/format-duration';
import { cn } from '@/lib/utils';
import { getChildExits } from '@/services/api';
import type { ChildExitGroup } from '@/types/api';

const COLUMNS = 'grid grid-cols-[5rem_minmax(6rem,9rem)_minmax(0,1fr)_2.5rem_5rem] items-center gap-x-3';

function Exit({ exit_kind: kind, latest_exit_value: value }: ChildExitGroup): ReactNode {
  const words = kind === 'OS_SIGNAL' && value !== null ? signalWords(value) : null;
  return (
    <Hint
      text={
        kind === 'OS_SIGNAL' && value === 9
          ? 'The kernel sends signal 9 when the memory runs out, and the worker sends it to a child that does not stop. The number is of the latest death.'
          : 'How the process ended. The number is of the latest death.'
      }
      className="flex min-w-0 flex-col"
    >
      <span className="font-mono">{exitText(kind, value)}</span>
      {words !== null && <span className="text-muted-foreground">{words}</span>}
    </Hint>
  );
}

function DeathRow({ group, perSquare }: { group: ChildExitGroup; perSquare: number }): ReactNode {
  return (
    <li className={cn(COLUMNS, 'min-h-8 border-t border-hairline py-1 text-xs')}>
      <Link to="/workers/$workerId" params={{ workerId: String(group.worker_id) }} className="font-semibold underline-offset-2 hover:underline focus-visible:outline-2 focus-visible:outline-ring">
        worker {group.worker_id}
      </Link>
      <Exit {...group} />
      <Hint text={`${group.incidents.toLocaleString('en-US')} ${group.incidents === 1 ? 'death' : 'deaths'} with this exit.`} className="flex flex-wrap gap-0.75">
        {Array.from({ length: squaresOf(group.incidents, perSquare) }, (_, place) => (
          <i key={place} className="size-2.75 rounded-xs bg-error" aria-hidden />
        ))}
      </Hint>
      <span className="text-right font-mono font-semibold tabular-nums">{group.incidents.toLocaleString('en-US')}</span>
      <span className="text-right text-muted-foreground" title={formatTime(group.latest_at)}>
        {formatRelative(group.latest_at)}
      </span>
    </li>
  );
}

export function ChildDeaths(): ReactNode {
  // A death comes by an event, so there is no timer.
  const query = useQuery({ queryKey: ['workers', 'incidents'], queryFn: getChildExits });
  if (query.data !== undefined && query.data.groups.length === 0 && query.error === null) {
    return null;
  }
  return (
    <section className="flex flex-col gap-1" aria-label="Child processes that died">
      <h2 className="text-sm font-semibold">Child processes that died</h2>
      <ReadPart query={query}>
        {({ groups }) => {
          const perSquare = deathsPerSquare(Math.max(0, ...groups.map(group => group.incidents)));
          return (
            <>
              <Key items={[{ label: perSquare === 1 ? 'one death' : `${perSquare} deaths`, color: 'var(--error)', hint: 'The deaths that the database still has a record of.' }]} />
              <ul aria-label="Child processes that died">
                {groups.map(group => (
                  <DeathRow key={`${group.worker_id} ${group.exit_kind}`} group={group} perSquare={perSquare} />
                ))}
              </ul>
            </>
          );
        }}
      </ReadPart>
    </section>
  );
}
