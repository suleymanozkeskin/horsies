// Durable functions and graphs: the list of workflow runs, and the detail of
// the run that a row selects, with its steps and its wake-up.

import { useState, type ReactNode } from 'react';

import { useQuery } from '@tanstack/react-query';

import { CommandButton } from '@/components/views/command-button';
import { useMeta } from '@/hooks/use-meta';
import { commandWorkflow } from '@/services/api';
import { PageHeader } from '@/components/ui/page-header';
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '@/components/ui/table';
import { Drawing, STEP_KEY, StepStrip } from '@/components/views/marks';
import { ErrorState } from '@/components/views/error-state';
import { errorText, ListStates, ShortId, StateChip } from '@/components/views/shared';
import { valueText } from '@/components/views/tasks-view';
import { usePages } from '@/hooks/use-pages';
import { formatRelative, formatTime } from '@/lib/format-duration';
import { getWorkflow, listWorkflows } from '@/services/api';
import type { WorkflowDetail, WorkflowEntry, WorkflowForm, WorkflowRun } from '@/types/api';

const FORM_LABEL: Record<WorkflowForm, string> = {
  GRAPH: 'graph',
  DURABLE_FUNCTION: 'durable function',
};

function words(text: string): string {
  return text.toLowerCase().replaceAll('_', ' ');
}

/** The one line that says why a run does not move, or `null` when it moves. */
export function stallLine(run: WorkflowRun): string | null {
  if (run.quarantine_reason !== null) {
    return `Quarantined: ${words(run.quarantine_reason)}. An operator unblocks it after the cause is fixed.`;
  }
  if (run.pause_reason !== null) {
    return `Paused by ${words(run.pause_reason)}: nothing new starts; running work finishes.`;
  }
  if (run.limit_place === 'WAITS_FOR_PLACE') {
    return 'Waits for a place of its run limit.';
  }
  return null;
}

function WakeUpLine({ run }: { run: WorkflowRun }): ReactNode {
  if (run.wake_up === null) {
    return <p className="text-sm text-muted-foreground">No wake-up is queued.</p>;
  }
  const wake = run.wake_up;
  return (
    <p className="text-sm">
      Wake-up {words(wake.queue_state)}, due {formatRelative(wake.due_at)}
      {wake.worker_id !== null && `, on worker ${wake.worker_id}`}. Crashes {run.wake_up_counters.crash_count}.
    </p>
  );
}

function Facts({ run }: { run: WorkflowRun }): ReactNode {
  const stall = stallLine(run);
  return (
    <div className="flex flex-col gap-2">
      <dl className="grid grid-cols-[max-content_1fr] gap-x-4 gap-y-1 text-sm">
        <dt className="text-muted-foreground">form</dt>
        <dd>
          {FORM_LABEL[run.form]}, version {run.version}
        </dd>
        <dt className="text-muted-foreground">started</dt>
        <dd>{formatTime(run.started_at)}</dd>
        <dt className="text-muted-foreground">open / failed steps</dt>
        <dd>
          {run.open_steps} / {run.failed_steps}
        </dd>
        {run.result !== null && (
          <>
            <dt className="text-muted-foreground">result</dt>
            <dd>{valueText(run.result)}</dd>
          </>
        )}
        {run.failure !== null && (
          <>
            <dt className="text-muted-foreground">failure</dt>
            <dd>
              <span className="font-mono">{run.failure.code}</span>
              {run.failure.message !== null && `: ${run.failure.message}`}
            </dd>
          </>
        )}
      </dl>
      {stall !== null && (
        <p className="text-sm" style={{ color: 'var(--warning-dark)' }} role="note">
          {stall}
        </p>
      )}
      <WakeUpLine run={run} />
    </div>
  );
}

export function WorkflowDetailPanel({ runId }: { runId: string }): ReactNode {
  const query = useQuery({ queryKey: ['workflow', runId], queryFn: () => getWorkflow(runId) });
  if (query.error !== null) {
    return <ErrorState message={errorText(query.error)} onRetry={() => void query.refetch()} />;
  }
  if (query.data === undefined) {
    return <p className="p-4 text-sm text-muted-foreground">Loading…</p>;
  }
  return <WorkflowDetailBody detail={query.data} />;
}

function WorkflowDetailBody({ detail }: { detail: WorkflowDetail }): ReactNode {
  const { run, steps } = detail;
  const { meta } = useMeta();
  const canAct = meta?.actions === 'ENABLED' && meta.can_act;
  const allowed = (command: string): boolean => canAct && run.allowed_commands.includes(command);
  return (
    <section className="content-surface flex flex-col gap-3 rounded-xl p-4" aria-label="Workflow run detail">
      <header className="flex flex-wrap items-center gap-3">
        <h2 className="font-mono text-base font-semibold">{run.workflow_name}</h2>
        <StateChip state={run.state} hint="The state of the run." />
        <ShortId id={run.workflow_run_id} />
        <CommandButton label="Pause" hint="Nothing new starts; running work finishes." enabled={allowed('PAUSE')} send={reason => commandWorkflow(run.workflow_run_id, 'pause', reason, null)} refreshKeys={['workflow', 'workflows']} />
        <CommandButton label="Resume" hint="Resume a paused or quarantined run." enabled={allowed('RESUME')} send={reason => commandWorkflow(run.workflow_run_id, 'resume', reason, null)} refreshKeys={['workflow', 'workflows']} />
        <CommandButton label="Cancel" hint="End the run as cancelled." enabled={allowed('CANCEL')} send={reason => commandWorkflow(run.workflow_run_id, 'cancel', reason, null)} refreshKeys={['workflow', 'workflows']} />
      </header>
      <Facts run={run} />
      {steps.length > 0 && (
        <Drawing legend={STEP_KEY}>
          <StepStrip steps={steps} />
        </Drawing>
      )}
      {detail.graph !== null && (
        <Table>
          <TableHeader>
            <TableRow>
              <TableHead>node</TableHead>
              <TableHead>kind</TableHead>
              <TableHead>waits for</TableHead>
            </TableRow>
          </TableHeader>
          <TableBody>
            {detail.graph.map(node => (
              <TableRow key={node.step_seq}>
                <TableCell className="font-mono">{node.node_id}</TableCell>
                <TableCell>{words(node.kind)}</TableCell>
                <TableCell>
                  {node.depends_on.length === 0
                    ? 'nothing'
                    : node.depends_on
                        .map(edge => `step ${edge.from_step_seq}${edge.allow_failure ? ' (or its failure)' : ''}`)
                        .join(', ')}
                </TableCell>
              </TableRow>
            ))}
          </TableBody>
        </Table>
      )}
    </section>
  );
}

export function DurableFunctionsView(): ReactNode {
  const [form, setForm] = useState<WorkflowForm | ''>('');
  const [openOnly, setOpenOnly] = useState(false);
  const [selected, setSelected] = useState<string | null>(null);
  const pages = usePages<WorkflowEntry>(
    'workflows',
    { form: form === '' ? null : form, open_only: openOnly, size: 50 },
    listWorkflows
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
              <TableRow
                key={entry.workflow_run_id}
                className="cursor-pointer"
                onClick={() => setSelected(entry.workflow_run_id)}
              >
                <TableCell>
                  <StateChip state={entry.state} />
                </TableCell>
                <TableCell className="font-mono">
                  {entry.workflow_name} v{entry.version}
                </TableCell>
                <TableCell>{FORM_LABEL[entry.form]}</TableCell>
                <TableCell title={formatTime(entry.started_at)}>{formatRelative(entry.started_at)}</TableCell>
                <TableCell>{formatRelative(entry.ended_at)}</TableCell>
              </TableRow>
            ))}
          </TableBody>
        </Table>
      </ListStates>
      {selected !== null && <WorkflowDetailPanel runId={selected} />}
    </div>
  );
}
