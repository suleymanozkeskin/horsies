// Run limits: the places of each limit, held and free, and the wait line.

import type { ReactNode } from 'react';

import { PageHeader } from '@/components/ui/page-header';
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '@/components/ui/table';
import { Hint } from '@/components/ui/hint';
import { Occupancy, OCCUPANCY_KEY } from '@/components/views/marks';
import { Key, ListStates } from '@/components/views/shared';
import { usePages } from '@/hooks/use-pages';
import { formatDuration } from '@/lib/format-duration';
import { listRunLimits } from '@/services/api';
import type { RunLimit } from '@/types/api';

const WHEN_FULL_HINT: Record<RunLimit['when_full'], string> = {
  WAIT: 'A run that finds every place held waits in line for a place.',
  REFUSE: 'A run that finds every place held is refused.',
};

export function RunLimitsView(): ReactNode {
  const pages = usePages<RunLimit>('run-limits', { size: 100 }, listRunLimits);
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
                <TableCell className="font-mono">{limit.name}</TableCell>
                <TableCell>
                  <Occupancy maxOpen={limit.max_open} holders={limit.holders} waiters={limit.waiters} />
                </TableCell>
                <TableCell>
                  <Hint text={WHEN_FULL_HINT[limit.when_full]}>{limit.when_full.toLowerCase()}</Hint>
                </TableCell>
                <TableCell>
                  {limit.place_reuse_after_seconds === null
                    ? 'at the end of the holder'
                    : `${formatDuration(limit.place_reuse_after_seconds)} after the take`}
                </TableCell>
                <TableCell>{limit.active_keys}</TableCell>
              </TableRow>
            ))}
          </TableBody>
        </Table>
      </ListStates>
    </div>
  );
}
