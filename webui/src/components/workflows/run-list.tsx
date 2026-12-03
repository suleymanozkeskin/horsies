import { useMemo, useState } from 'react';

import {
  SelectCombobox,
  type SelectOption,
} from '@/components/ui/select-combobox';
import { StatusChip } from '@/components/ui/status-chip';
import { useWorkflowNames, useWorkflowRuns } from '@/hooks/use-workflow-runs';
import { assertNever } from '@/lib/exhaustive';
import { formatDuration } from '@/lib/format-duration';
import { statusColorVar, statusLabel } from '@/lib/status-utils';
import { cn } from '@/lib/utils';
import type { CoreRunState, WorkflowRunSummary } from '@/types/workflows';

import { ErrorState } from '@/components/monitoring/states';
import { parseRunStatusFilter, RUN_STATUS_FILTERS } from './status';

const STATUS_OPTIONS: SelectOption[] = RUN_STATUS_FILTERS.map(status => ({
  value: status,
  label: statusLabel(status),
  adornment: (
    <span
      className="size-2 shrink-0 rounded-full"
      style={{ background: statusColorVar(status) }}
      aria-hidden
    />
  ),
}));

interface RunListProps {
  selectedRunId: string | null;
  onSelect: (run: WorkflowRunSummary) => void;
}

/** Left-rail run picker: filter by workflow name and status, newest-first. */
export function RunList({ selectedRunId, onSelect }: RunListProps) {
  const [name, setName] = useState<string>('');
  const [status, setStatus] = useState<CoreRunState | null>(null);
  const { names } = useWorkflowNames();
  const { runs, isLoading, isError } = useWorkflowRuns(
    name === '' ? null : name,
    status
  );

  const nameOptions = useMemo<SelectOption[]>(
    () => names.map(candidate => ({ value: candidate })),
    [names]
  );

  return (
    <div className="flex h-full flex-col border-r border-hairline">
      <div className="flex flex-col gap-3 border-b border-hairline pr-4 pb-3">
        <SelectCombobox
          id="workflow-name-filter"
          label="Workflow"
          emptyLabel="All workflows"
          placeholder="Search workflows…"
          options={nameOptions}
          value={name === '' ? null : name}
          onChange={next => setName(next ?? '')}
        />
        <SelectCombobox
          id="workflow-status-filter"
          label="Status"
          emptyLabel="Any status"
          placeholder="Search statuses…"
          options={STATUS_OPTIONS}
          value={status}
          onChange={next => {
            const parsed = parseRunStatusFilter(next);
            switch (parsed.kind) {
              case 'any':
                setStatus(null);
                return;
              case 'state':
                setStatus(parsed.state);
                return;
              case 'unknown':
                throw new Error(
                  `run status filter: the select gave '${parsed.value}', which is no core run state`
                );
              default:
                return assertNever(parsed, 'run status filter');
            }
          }}
        />
      </div>

      <div className="flex-1 overflow-y-auto pt-2 pr-4">
        {isError && runs.length === 0 ? (
          <div className="py-1">
            <ErrorState compact message="Could not load runs." />
          </div>
        ) : isLoading && runs.length === 0 ? (
          <p className="px-3 py-2 text-sm text-muted-foreground">Loading runs…</p>
        ) : runs.length === 0 ? (
          <p className="px-3 py-2 text-sm text-muted-foreground">No runs found.</p>
        ) : (
          <ul className="flex flex-col gap-0.5 pb-2">
            {runs.map(run => (
              <li key={run.workflow_id}>
                <button
                  type="button"
                  onClick={() => onSelect(run)}
                  className={cn(
                    'flex w-full flex-col gap-1.5 rounded-lg px-3 py-2.5 text-left transition-colors',
                    run.workflow_id === selectedRunId
                      ? 'bg-accent-surface'
                      : 'hover:bg-surface-hover'
                  )}
                >
                  <span className="truncate text-sm font-medium" title={run.workflow_name}>
                    {run.workflow_name}
                  </span>
                  <div className="flex items-center justify-between gap-2">
                    <StatusChip status={run.status} />
                    <span className="font-mono text-xs text-muted-foreground">
                      {formatDuration(run.wall_seconds)}
                    </span>
                  </div>
                  <span className="truncate font-mono text-10 text-muted-foreground">
                    {run.definition_key
                      ? `${run.definition_key} · ${run.workflow_id.slice(0, 8)}`
                      : run.workflow_id.slice(0, 8)}
                  </span>
                </button>
              </li>
            ))}
          </ul>
        )}
      </div>
    </div>
  );
}
