// What one worker started with: its seats, its queues, its times, its
// connections and when it replaces a child process.

import type { ReactNode } from 'react';

import { useQuery } from '@tanstack/react-query';

import { Hint } from '@/components/ui/hint';
import { ReadPart } from '@/components/views/read-states';
import { startedWith, type SettingGroup } from '@/lib/started-with';
import { getWorkerConfiguration } from '@/services/api';

function Group({ group }: { group: SettingGroup }): ReactNode {
  return (
    <section className="mb-4 break-inside-avoid" aria-label={group.title}>
      <h3 className="mb-0.5 text-xs text-muted-foreground">{group.title}</h3>
      <dl>
        {group.settings.map(({ label, value, hint }) => (
          <div key={label} className="flex min-h-7 items-center justify-between gap-2 border-t border-hairline text-xs">
            <dt className="min-w-0 truncate">
              <Hint text={hint}>{label}</Hint>
            </dt>
            <dd className="font-mono font-semibold whitespace-nowrap tabular-nums">{value}</dd>
          </div>
        ))}
      </dl>
    </section>
  );
}

/** `served`: the queues that the worker serves, or `null` before its first snapshot. */
export function StartedWith({ workerId, served }: { workerId: number; served: readonly string[] | null }): ReactNode {
  const query = useQuery({
    queryKey: ['worker-configuration', workerId],
    queryFn: () => getWorkerConfiguration(workerId),
    // A worker writes it once, at its start.
    staleTime: Infinity,
  });
  return (
    <section className="flex flex-col gap-2" aria-label="Started with">
      <h2 className="text-sm font-semibold">Started with</h2>
      <ReadPart query={query}>
        {configuration => (
          <div className="gap-6 [columns:2_14rem]">
            {startedWith(configuration, served).map(group => (
              <Group key={group.title} group={group} />
            ))}
          </div>
        )}
      </ReadPart>
    </section>
  );
}
