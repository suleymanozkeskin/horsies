// The detail of one run, the same for every list of the page: the trail of
// the runs that led to it, its facts, and the runs that it is related to. It
// takes the place of the list that opened it, and the first button leads back.
// The address of the page says which run is open.

import { useState, type ReactNode } from 'react';

import { useNavigate, useParams } from '@tanstack/react-router';

import { Button } from '@/components/ui/button';
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '@/components/ui/table';
import { ErrorState } from '@/components/views/error-state';
import { leadsAlong, RunLink, Trail, trailAt, trailTo, type RunToOpen } from '@/components/views/run-trail';
import { ListStates, ShortId, StateChip } from '@/components/views/shared';
import { TaskDetailPanel } from '@/components/views/task-detail';
import { WorkflowDetailPanel } from '@/components/views/workflow-detail';
import { usePages } from '@/hooks/use-pages';
import { formatRelative } from '@/lib/format-duration';
import type { QueryParams } from '@/lib/http';
import type { RunPage } from '@/lib/run-address';
import { statusLabel } from '@/lib/status-utils';
import { cn } from '@/lib/utils';
import { listRuns } from '@/services/api';
import type { RelatedRunList, RunSummary } from '@/types/api';

/** One relation of a run: its list, the words for it, and what an empty list means. */
export interface Relation {
  list: RelatedRunList;
  label: string;
  emptyText: string;
}

const STEPS: Relation = {
  list: 'STEPS_OF',
  label: 'Runs of its steps',
  emptyText: 'This run has no task or child run step.',
};
const CHILDREN: Relation = {
  list: 'CHILDREN_OF',
  label: 'Child runs',
  emptyText: 'This run started no child run.',
};
const RERUNS: Relation = {
  list: 'RERUNS_OF',
  label: 'Reruns',
  emptyText: 'No rerun of this run exists.',
};

/** The relations that a run of `kind` has. */
export function relationsOf(kind: RunToOpen['kind']): Relation[] {
  switch (kind) {
    case 'WORKFLOW_RUN':
      return [STEPS, CHILDREN, RERUNS];
    case 'TASK_RUN':
      return [RERUNS];
  }
}

/** The query values of one relation of `run`: the run is `of`; a rerun list also names its kind. */
export function relationFilters(relation: Relation, run: RunToOpen): QueryParams {
  return {
    list: relation.list,
    of: run.runId,
    of_kind: relation.list === 'RERUNS_OF' ? run.kind : null,
    size: 100,
  };
}

/** A listed run, as a run to open. */
export const openable = (run: RunSummary): RunToOpen => ({ kind: run.kind, runId: run.run_id, label: run.name });

function RelatedRunRow({ run, onOpen }: { run: RunSummary; onOpen: (run: RunToOpen) => void }): ReactNode {
  return (
    <TableRow>
      <TableCell>
        <StateChip state={run.state} hint="Where the run stands." />
      </TableCell>
      <TableCell className="font-mono">{run.name}</TableCell>
      <TableCell>
        <ShortId id={run.run_id} />
      </TableCell>
      <TableCell>{run.end === null ? 'open' : statusLabel(run.end)}</TableCell>
      <TableCell>{formatRelative(run.sent_at)}</TableCell>
      <TableCell>
        <Button asChild variant="ghost" size="sm">
          <RunLink run={openable(run)} onOpen={onOpen}>
            Open {run.name}
          </RunLink>
        </Button>
      </TableCell>
    </TableRow>
  );
}

function RelatedRuns({
  relation,
  run,
  onOpen,
}: {
  relation: Relation;
  run: RunToOpen;
  onOpen: (run: RunToOpen) => void;
}): ReactNode {
  const pages = usePages<RunSummary>(['run-related', run.runId], relationFilters(relation, run), listRuns, related => related.end === null);
  return (
    <section className="flex flex-col gap-2" aria-label={relation.label}>
      <h2 className="text-sm font-semibold">
        {relation.label} <span className="font-normal text-muted-foreground">{pages.entries.length} loaded</span>
      </h2>
      <ListStates
        isLoading={pages.isLoading}
        error={pages.error}
        count={pages.entries.length}
        emptyText={relation.emptyText}
        hasMore={pages.hasMore}
        isLoadingMore={pages.isLoadingMore}
        onLoadMore={pages.loadMore}
        onRetry={pages.refetch}
      >
        <Table>
          <TableHeader>
            <TableRow>
              <TableHead>state</TableHead>
              <TableHead>name</TableHead>
              <TableHead>run</TableHead>
              <TableHead>end</TableHead>
              <TableHead>sent</TableHead>
              <TableHead />
            </TableRow>
          </TableHeader>
          <TableBody>
            {pages.entries.map(related => (
              <RelatedRunRow key={related.run_id} run={related} onOpen={onOpen} />
            ))}
          </TableBody>
        </Table>
      </ListStates>
    </section>
  );
}

/** The detail of `run`, the last run of `trail`. An empty trail leads back to the list. */
export function RunDetailView({
  run,
  trail,
  onTrail,
  besideList = false,
}: {
  run: RunToOpen;
  trail: RunToOpen[];
  onTrail: (trail: RunToOpen[]) => void;
  /** The list stands beside the detail on a wide window, so the way back to it
   * shows only on a narrow one. */
  besideList?: boolean;
}): ReactNode {
  const open = (next: RunToOpen): void => onTrail(trailTo(trail, next));
  return (
    <div className="flex flex-col gap-4">
      <div className={cn('flex flex-wrap items-center gap-2', besideList && trail.length === 1 && 'lg:hidden')}>
        <Button variant="outline" size="sm" onClick={() => onTrail([])} className={cn(besideList && 'lg:hidden')}>
          Back to the list
        </Button>
        <Trail trail={trail} onTrail={onTrail} />
      </div>
      {run.kind === 'TASK_RUN' ? (
        <TaskDetailPanel taskRunId={run.runId} layout="page" onOpen={open} />
      ) : (
        <WorkflowDetailPanel runId={run.runId} onOpen={open} />
      )}
      {relationsOf(run.kind).map(relation => (
        <RelatedRuns key={`${run.runId} ${relation.list}`} relation={relation} run={run} onOpen={open} />
      ))}
    </div>
  );
}

/** The run of an address: its detail, or why the address names no run. */
export function OpenedRun({
  runId,
  opened,
  onTrail,
  besideList = false,
}: {
  runId: string;
  opened: RunToOpen[];
  onTrail: (trail: RunToOpen[]) => void;
  besideList?: boolean;
}): ReactNode {
  const trail = trailAt(opened, runId);
  const run = trail?.at(-1);
  if (trail === null || run === undefined) {
    return (
      <div className="flex flex-col items-start gap-4">
        <Button variant="outline" size="sm" onClick={() => onTrail([])}>
          Back to the list
        </Button>
        <ErrorState
          message={`"${runId}" is no run id. A run id starts with tr_ (a task run) or wr_ (a workflow run).`}
        />
      </div>
    );
  }
  return <RunDetailView key={run.runId} run={run} trail={trail} onTrail={onTrail} besideList={besideList} />;
}

/** The runs that the reader opened on the page `page`, one from another. */
export interface OpenedRuns {
  /** The run that the address names. `undefined`: the list. */
  runId: string | undefined;
  opened: RunToOpen[];
  /** Shows the last run of `trail`; an empty trail leads to the list. */
  show: (trail: RunToOpen[]) => void;
}

export function useOpenedRuns(page: RunPage): OpenedRuns {
  const navigate = useNavigate();
  const { runId } = useParams({ strict: false });
  // The address says which of the opened runs is shown, so the way back in the
  // browser shortens the trail and the way forward finds the rest of it.
  const [opened, setOpened] = useState<RunToOpen[]>([]);
  const show = (trail: RunToOpen[]): void => {
    if (!leadsAlong(opened, trail)) {
      setOpened(trail);
    }
    const run = trail.at(-1);
    void navigate(run === undefined ? { to: page } : { to: `${page}/$runId`, params: { runId: run.runId } });
  };
  return { runId, opened, show };
}

/** The list of the page `page`, or the run that the address names. `list`
 * draws the list and gets the function that opens a run. The list stays
 * mounted while a run is open, so its filters and its loaded pages are there
 * on the way back. */
export function RunOpener({
  page,
  list,
}: {
  page: RunPage;
  list: (open: (run: RunToOpen) => void) => ReactNode;
}): ReactNode {
  const { runId, opened, show } = useOpenedRuns(page);
  return (
    <>
      <div hidden={runId !== undefined}>{list(run => show([run]))}</div>
      {runId !== undefined && <OpenedRun runId={runId} opened={opened} onTrail={show} />}
    </>
  );
}
