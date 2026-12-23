// Run limits: the places of each limit, held and free, and the wait line.

import { useState, type ReactNode } from 'react';

import { PageHeader } from '@/components/ui/page-header';
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '@/components/ui/table';
import { Hint } from '@/components/ui/hint';
import { NoteLine } from '@/components/ui/note-line';
import { Occupancy, OCCUPANCY_KEY } from '@/components/views/marks';
import { openable, RunOpener } from '@/components/views/run-detail-view';
import { RunName, type RunToOpen } from '@/components/views/run-trail';
import { Key, ListStates, ShortId, StateChip, type KeyItem } from '@/components/views/shared';
import { usePages } from '@/hooks/use-pages';
import { formatDuration } from '@/lib/format-duration';
import { listLimitRuns, listRunLimits } from '@/services/api';
import type { LimitedRun, RunLimit } from '@/types/api';

const WHEN_FULL_HINT: Record<RunLimit['when_full'], string> = {
  WAIT: 'A run that finds every place held waits in line for a place.',
  REFUSE: 'A run that finds every place held is refused.',
};

export const STANDING_KEY: KeyItem[] = [
  { label: 'holds a place', color: 'var(--info)', hint: 'The run holds one of the places of the key.' },
  {
    label: 'waits in line',
    color: 'var(--warning)',
    hint: 'The run waits for a place, in the order of its arrival.',
    style: 'outline',
  },
];

/** The holders of a limit first, then its waiters in arrival order. */
export function LimitRuns({ name, onOpen }: { name: string; onOpen: (run: RunToOpen) => void }): ReactNode {
  const pages = usePages<LimitedRun>(
    ['limit-runs', name],
    { size: 100 },
    params => listLimitRuns(name, params),
    // Each run that holds or waits for a place is live.
    () => true
  );
  return (
    <section className="content-surface flex flex-col gap-2 rounded-xl p-4" aria-label={`Runs of ${name}`}>
      <h2 className="font-mono text-base font-semibold">{name}</h2>
      <Key items={STANDING_KEY} />
      <ListStates
        isLoading={pages.isLoading}
        error={pages.error}
        count={pages.entries.length}
        emptyText="No run holds or awaits a place."
        hasMore={pages.hasMore}
        isLoadingMore={pages.isLoadingMore}
        onLoadMore={pages.loadMore}
        onRetry={pages.refetch}
      >
        <Table>
          <TableHeader>
            <TableRow>
              <TableHead>standing</TableHead>
              <TableHead>run</TableHead>
              <TableHead>name</TableHead>
              <TableHead>state</TableHead>
            </TableRow>
          </TableHeader>
          <TableBody>
            {pages.entries.map(item => (
              <TableRow key={item.run.run_id}>
                <TableCell>
                  <span
                    aria-hidden
                    className="mr-1.5 inline-block size-2.5 rounded-sm align-middle"
                    style={
                      item.standing.kind === 'holds_place'
                        ? { background: 'var(--info)' }
                        : { border: '1.5px solid var(--warning)' }
                    }
                  />
                  {item.standing.kind === 'holds_place'
                    ? `place ${item.standing.place}`
                    : `arrival ${item.standing.arrival_seq}`}
                  {item.line !== null && <NoteLine view={{ tone: 'warning', text: item.line }} />}
                </TableCell>
                <TableCell>
                  <ShortId id={item.run.run_id} />
                </TableCell>
                <TableCell>
                  <RunName run={openable(item.run)} onOpen={onOpen} />
                </TableCell>
                <TableCell>
                  <StateChip state={item.run.state} />
                </TableCell>
              </TableRow>
            ))}
          </TableBody>
        </Table>
      </ListStates>
    </section>
  );
}

/** The run limits, and the runs of the one that the reader selected. */
function RunLimits({ onOpen }: { onOpen: (run: RunToOpen) => void }): ReactNode {
  const [selected, setSelected] = useState<string | null>(null);
  const pages = usePages<RunLimit>(['run-limits'], { size: 100 }, listRunLimits, limit => limit.keys_in_use > 0);
  return (
    <div className="flex flex-col gap-4">
      <PageHeader title="Run limits">{pages.entries.length} loaded</PageHeader>
      <Key items={OCCUPANCY_KEY} />
      <ListStates
        isLoading={pages.isLoading}
        error={pages.error}
        count={pages.entries.length}
        emptyText="No run limit is registered."
        hasMore={pages.hasMore}
        isLoadingMore={pages.isLoadingMore}
        onLoadMore={pages.loadMore}
        onRetry={pages.refetch}
      >
        <Table>
          <TableHeader>
            <TableRow>
              <TableHead>limit</TableHead>
              <TableHead>places</TableHead>
              <TableHead>when full</TableHead>
              <TableHead>place reuse</TableHead>
              <TableHead>keys in use</TableHead>
            </TableRow>
          </TableHeader>
          <TableBody>
            {pages.entries.map(limit => (
              <TableRow key={limit.name}>
                <TableCell className="font-mono">
                  <button type="button" onClick={() => setSelected(limit.name)} className="font-mono underline-offset-2 hover:underline">
                    {limit.name}
                  </button>
                </TableCell>
                <TableCell>
                  <Occupancy maxOpen={limit.max_open} holders={limit.held + limit.cooling} waiters={limit.waiting} />
                </TableCell>
                <TableCell>
                  <Hint text={WHEN_FULL_HINT[limit.when_full]}>{limit.when_full.toLowerCase()}</Hint>
                </TableCell>
                <TableCell>
                  {limit.place_reuse_after_seconds === null
                    ? 'at the end of the holder'
                    : `${formatDuration(limit.place_reuse_after_seconds)} after the take`}
                </TableCell>
                <TableCell>{limit.keys_in_use}</TableCell>
              </TableRow>
            ))}
          </TableBody>
        </Table>
      </ListStates>
      {selected !== null && <LimitRuns key={selected} name={selected} onOpen={onOpen} />}
    </div>
  );
}

/** The run limits, or the run that the reader opened from the runs of one. */
export function RunLimitsView(): ReactNode {
  return <RunOpener page="/run-limits" list={open => <RunLimits onOpen={open} />} />;
}
