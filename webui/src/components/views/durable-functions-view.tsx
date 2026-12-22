// Durable functions and graphs: the list of workflow runs, and the run that a
// row opens.

import { useState, type ReactNode } from 'react';

import { PageHeader } from '@/components/ui/page-header';
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '@/components/ui/table';
import { RunOpener } from '@/components/views/run-detail-view';
import { RunName, type RunToOpen } from '@/components/views/run-trail';
import { ListStates, StateChip } from '@/components/views/shared';
import { FORM_LABEL } from '@/components/views/workflow-detail';
import { usePages } from '@/hooks/use-pages';
import { formatRelative, formatTime } from '@/lib/format-duration';
import { listWorkflows } from '@/services/api';
import type { WorkflowEntry, WorkflowForm } from '@/types/api';

function WorkflowRuns({ onOpen }: { onOpen: (run: RunToOpen) => void }): ReactNode {
  const [form, setForm] = useState<WorkflowForm | ''>('');
  const [openOnly, setOpenOnly] = useState(false);
  const pages = usePages<WorkflowEntry>(
    ['workflows'],
    { form: form === '' ? null : form, open_only: openOnly, size: 50 },
    listWorkflows,
    run => run.ended_at === null
  );
  return (
    <div className="flex flex-col gap-4">
      <PageHeader title="Durable functions and graphs">{pages.entries.length} loaded</PageHeader>
      <div className="flex flex-wrap items-center gap-4 text-sm">
        <label className="flex items-center gap-2">
          form
          <select
            value={form}
            onChange={event => setForm(event.target.value as WorkflowForm | '')}
            className="rounded-md border border-input bg-glass-field px-2 py-1"
          >
            <option value="">all</option>
            <option value="DURABLE_FUNCTION">durable function</option>
            <option value="GRAPH">graph</option>
          </select>
        </label>
        <label className="flex items-center gap-2">
          <input type="checkbox" checked={openOnly} onChange={event => setOpenOnly(event.target.checked)} />
          open runs only
        </label>
      </div>
      <ListStates
        isLoading={pages.isLoading}
        error={pages.error}
        count={pages.entries.length}
        emptyText="No workflow run matches."
        hasMore={pages.hasMore}
        isLoadingMore={pages.isLoadingMore}
        onLoadMore={pages.loadMore}
        onRetry={pages.refetch}
      >
        <Table>
          <TableHeader>
            <TableRow>
              <TableHead>state</TableHead>
              <TableHead>workflow</TableHead>
              <TableHead>form</TableHead>
              <TableHead>started</TableHead>
              <TableHead>ended</TableHead>
            </TableRow>
          </TableHeader>
          <TableBody>
            {pages.entries.map(entry => (
              <TableRow key={entry.workflow_run_id}>
                <TableCell>
                  <StateChip state={entry.state} />
                </TableCell>
                <TableCell>
                  <RunName
                    run={{ kind: 'WORKFLOW_RUN', runId: entry.workflow_run_id, label: entry.workflow_name }}
                    onOpen={onOpen}
                  />
                  <span className="font-mono text-muted-foreground"> v{entry.version}</span>
                </TableCell>
                <TableCell>{FORM_LABEL[entry.form]}</TableCell>
                <TableCell title={formatTime(entry.started_at)}>{formatRelative(entry.started_at)}</TableCell>
                <TableCell>{formatRelative(entry.ended_at)}</TableCell>
              </TableRow>
            ))}
          </TableBody>
        </Table>
      </ListStates>
    </div>
  );
}

/** The workflow runs, or the run that the reader opened from them. */
export function DurableFunctionsView(): ReactNode {
  return <RunOpener page="/workflows" list={open => <WorkflowRuns onOpen={open} />} />;
}
