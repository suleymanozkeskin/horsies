// The detail of one run: the runs that it is related to, one list for each
// relation that its kind has. A workflow run has steps, child runs and
// reruns; a task run has reruns.

import type { ReactNode } from 'react';

import { Button } from '@/components/ui/button';
import { PageHeader } from '@/components/ui/page-header';
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '@/components/ui/table';
import { ListStates, ShortId, StateChip } from '@/components/views/shared';
import { usePages } from '@/hooks/use-pages';
import { formatRelative } from '@/lib/format-duration';
import type { QueryParams } from '@/lib/http';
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
  label: 'Steps',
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

/** The relations that the kind of `run` has. */
export function relationsOf(run: RunSummary): Relation[] {
  switch (run.kind) {
    case 'WORKFLOW_RUN':
      return [STEPS, CHILDREN, RERUNS];
    case 'TASK_RUN':
      return [RERUNS];
  }
}

/** The query values of one relation of `run`: the run is `of`; a rerun list also names its kind. */
export function relationFilters(relation: Relation, run: RunSummary): QueryParams {
  return {
    list: relation.list,
    of: run.run_id,
    of_kind: relation.list === 'RERUNS_OF' ? run.kind : null,
    size: 100,
  };
}

function RelatedRunRow({
  run,
  onOpen,
}: {
  run: RunSummary;
  onOpen: (run: RunSummary) => void;
}): ReactNode {
  return (
    <TableRow>
      <TableCell>
        <StateChip state={run.state} hint="Where the run stands." />
      </TableCell>
      <TableCell className="font-mono">{run.name}</TableCell>
      <TableCell>
        <ShortId id={run.run_id} />
      </TableCell>
      <TableCell>{run.end === null ? 'open' : run.end.toLowerCase().replaceAll('_', ' ')}</TableCell>
      <TableCell>{formatRelative(run.sent_at)}</TableCell>
      <TableCell>
        <Button variant="ghost" size="sm" onClick={() => onOpen(run)}>
          Open {run.name}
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
  run: RunSummary;
  onOpen: (run: RunSummary) => void;
}): ReactNode {
  const pages = usePages<RunSummary>('run-related', relationFilters(relation, run), listRuns);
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

/** The detail of `run`; `onOpen` shows a related run in its place, `onBack` returns to the lists. */
export function RunDetailView({
  run,
  onOpen,
  onBack,
}: {
  run: RunSummary;
  onOpen: (run: RunSummary) => void;
  onBack: () => void;
}): ReactNode {
  return (
    <div className="flex flex-col gap-4">
      <PageHeader title={run.name}>
        {run.kind === 'WORKFLOW_RUN' ? 'workflow run' : 'task run'} <ShortId id={run.run_id} />
      </PageHeader>
      <div className="flex items-center gap-3">
        <Button variant="ghost" size="sm" onClick={onBack}>
          Back to the lists
        </Button>
        <StateChip state={run.state} hint="Where the run stands." />
      </div>
      {relationsOf(run).map(relation => (
        <RelatedRuns key={relation.list} relation={relation} run={run} onOpen={onOpen} />
      ))}
    </div>
  );
}
