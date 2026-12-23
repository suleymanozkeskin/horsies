// Quarantined workflow runs: why each stands still, grouped by reason.

import type { ReactNode } from 'react';

import { CommandButton } from '@/components/views/command-button';
import { useMeta } from '@/hooks/use-meta';
import { commandWorkflow } from '@/services/api';
import { PageHeader } from '@/components/ui/page-header';
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '@/components/ui/table';
import { Hint } from '@/components/ui/hint';
import { RunOpener } from '@/components/views/run-detail-view';
import { RunName, type RunToOpen } from '@/components/views/run-trail';
import { ListStates, ShortId, StateChip } from '@/components/views/shared';
import { usePages } from '@/hooks/use-pages';
import { formatRelative, formatTime } from '@/lib/format-duration';
import { statusLabel } from '@/lib/status-utils';
import { listQuarantines } from '@/services/api';
import type { Quarantine } from '@/types/api';

/** How many of the loaded quarantines each reason holds, most first. */
export function reasonCounts(entries: Quarantine[]): { reason: string; count: number }[] {
  const counts = new Map<string, number>();
  for (const entry of entries) {
    counts.set(entry.reason, (counts.get(entry.reason) ?? 0) + 1);
  }
  return [...counts.entries()]
    .map(([reason, count]) => ({ reason, count }))
    .sort((a, b) => b.count - a.count || a.reason.localeCompare(b.reason));
}

function ReasonBars({ entries }: { entries: Quarantine[] }): ReactNode {
  const counts = reasonCounts(entries);
  const total = entries.length;
  return (
    <ul className="flex flex-col gap-1" aria-label="Quarantines by reason">
      {counts.map(({ reason, count }) => (
        <li key={reason} className="flex items-center gap-2 text-xs">
          <span className="w-72 truncate">{statusLabel(reason)}</span>
          <Hint
            text={`${count} of ${total} loaded quarantines have this reason.`}
            className="flex-1"
          >
            <span className="block h-2.5 rounded-sm bg-surface-muted">
              <span
                className="block h-full rounded-sm"
                style={{ width: `${(count / total) * 100}%`, background: 'var(--error-dark)' }}
                data-reason={reason}
              />
            </span>
          </Hint>
          <span className="w-6 text-right font-mono tabular-nums">{count}</span>
        </li>
      ))}
    </ul>
  );
}

function QuarantinedRuns({ onOpen }: { onOpen: (run: RunToOpen) => void }): ReactNode {
  const { meta } = useMeta();
  const canAct = meta?.actions === 'ENABLED' && meta.can_act;
  const pages = usePages<Quarantine>(['quarantines'], { size: 100 }, listQuarantines, () => false);
  return (
    <div className="flex flex-col gap-4">
      <PageHeader title="Quarantines">{pages.entries.length} loaded</PageHeader>
      <p className="text-sm text-muted-foreground">
        A quarantined run stands still until an operator unblocks it. Each bar counts the runs of one reason.
      </p>
      <ListStates
        isLoading={pages.isLoading}
        error={pages.error}
        count={pages.entries.length}
        emptyText="No run is quarantined."
        hasMore={pages.hasMore}
        isLoadingMore={pages.isLoadingMore}
        onLoadMore={pages.loadMore}
        onRetry={pages.refetch}
      >
        <ReasonBars entries={pages.entries} />
        <Table>
          <TableHeader>
            <TableRow>
              <TableHead>run</TableHead>
              <TableHead>workflow</TableHead>
              <TableHead>state</TableHead>
              <TableHead>reason</TableHead>
              <TableHead>since</TableHead>
              <TableHead>detail</TableHead>
              <TableHead>command</TableHead>
            </TableRow>
          </TableHeader>
          <TableBody>
            {pages.entries.map(entry => (
              <TableRow key={entry.workflow_run_id}>
                <TableCell>
                  <ShortId id={entry.workflow_run_id} />
                </TableCell>
                <TableCell>
                  <RunName
                    run={{ kind: 'WORKFLOW_RUN', runId: entry.workflow_run_id, label: entry.workflow_name }}
                    onOpen={onOpen}
                  />
                  <span className="font-mono text-muted-foreground"> v{entry.version}</span>
                </TableCell>
                <TableCell>
                  <StateChip state={entry.state} />
                </TableCell>
                <TableCell>{statusLabel(entry.reason)}</TableCell>
                <TableCell title={formatTime(entry.since)}>{formatRelative(entry.since)}</TableCell>
                <TableCell className="max-w-md truncate">
                  <Hint text={entry.detail}>{entry.detail}</Hint>
                </TableCell>
                <TableCell>
                  <CommandButton
                    label="Unblock"
                    hint="Lift this quarantine after its cause is fixed."
                    enabled={canAct}
                    send={reason =>
                      commandWorkflow(entry.workflow_run_id, 'unblock', reason, entry.quarantine_id)
                    }
                    refreshKeys={['quarantines']}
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

/** The quarantined runs, or the run that the reader opened from them. */
export function QuarantinesView(): ReactNode {
  return <RunOpener page="/quarantines" list={open => <QuarantinedRuns onOpen={open} />} />;
}
