// Data schedules: when each fires next, what it last fired, and whether it
// is paused.

import { useState, type ReactNode } from 'react';

import { CommandButton } from '@/components/views/command-button';
import { useMeta } from '@/hooks/use-meta';
import { commandSchedule } from '@/services/api';
import { PageHeader } from '@/components/ui/page-header';
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '@/components/ui/table';
import { ListStates, StateChip } from '@/components/views/shared';
import { usePages } from '@/hooks/use-pages';
import { formatRelative, formatTime } from '@/lib/format-duration';
import { listSchedules } from '@/services/api';
import type { DataSchedule } from '@/types/api';

type OwnerFilter = 'DATA' | 'CODE' | '';

export function SchedulesView(): ReactNode {
  const [owner, setOwner] = useState<OwnerFilter>('DATA');
  const { meta } = useMeta();
  const canAct = meta?.actions === 'ENABLED' && meta.can_act;
  const pages = usePages<DataSchedule>(
    ['schedules'],
    { owner: owner === '' ? null : owner, size: 100 },
    listSchedules,
    // A fire comes by an event, and a schedule is no run.
    () => false
  );
  return (
    <div className="flex flex-col gap-4">
      <PageHeader title="Schedules">{pages.entries.length} loaded</PageHeader>
      <label className="flex items-center gap-2 text-sm">
        owner
        <select
          value={owner}
          onChange={event => setOwner(event.target.value as OwnerFilter)}
          className="rounded-md border border-input bg-glass-field px-2 py-1"
        >
          <option value="DATA">data (set through the app)</option>
          <option value="CODE">code (declared by the program)</option>
          <option value="">all</option>
        </select>
      </label>
      <ListStates
        isLoading={pages.isLoading}
        error={pages.error}
        count={pages.entries.length}
        emptyText="No schedule matches."
        hasMore={pages.hasMore}
        isLoadingMore={pages.isLoadingMore}
        onLoadMore={pages.loadMore}
        onRetry={pages.refetch}
      >
        <Table>
          <TableHeader>
            <TableRow>
              <TableHead>state</TableHead>
              <TableHead>schedule</TableHead>
              <TableHead>pattern</TableHead>
              <TableHead>next fire</TableHead>
              <TableHead>last fire</TableHead>
              <TableHead>fires</TableHead>
              <TableHead>skipped</TableHead>
              <TableHead>command</TableHead>
            </TableRow>
          </TableHeader>
          <TableBody>
            {pages.entries.map(schedule => (
              <TableRow key={schedule.name}>
                <TableCell>
                  <StateChip
                    state={schedule.firing_state === 'PAUSED' ? 'PAUSED' : 'ACTIVE'}
                    hint={
                      schedule.firing_state === 'PAUSED'
                        ? 'Paused: no run fires until an operator resumes it.'
                        : 'Firing: runs fire at each slot of the pattern.'
                    }
                  />
                </TableCell>
                <TableCell className="font-mono">{schedule.name}</TableCell>
                <TableCell>
                  {schedule.pattern} ({schedule.timezone})
                </TableCell>
                <TableCell title={formatTime(schedule.next_fire_at)}>
                  {formatRelative(schedule.next_fire_at)}
                </TableCell>
                <TableCell>{formatRelative(schedule.last_fire_at)}</TableCell>
                <TableCell>{schedule.fire_count}</TableCell>
                <TableCell>{schedule.skipped_since_fire}</TableCell>
                <TableCell>
                  <CommandButton
                    label={schedule.firing_state === 'PAUSED' ? 'Resume' : 'Pause'}
                    hint="Pause or resume the firing of this schedule."
                    enabled={canAct}
                    send={reason =>
                      commandSchedule(schedule.name, schedule.firing_state === 'PAUSED' ? 'resume' : 'pause', reason)
                    }
                    refreshKeys={['schedules']}
                  />
                </TableCell>
              </TableRow>
            ))}
          </TableBody>
        </Table>
      </ListStates>
    </div>
  );
}
