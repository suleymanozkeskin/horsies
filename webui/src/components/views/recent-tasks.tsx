// The newest task runs: how they stand, when they ended, which errors they
// had, and the runs that the filters take. Every number and every row comes
// from one answer.

import { useState, type ReactNode } from 'react';

import { keepPreviousData, useQuery } from '@tanstack/react-query';
import { ArrowDown, ArrowUp, Layers } from 'lucide-react';

import { Button } from '@/components/ui/button';
import { Hint } from '@/components/ui/hint';
import { SelectCombobox, type SelectOption } from '@/components/ui/select-combobox';
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '@/components/ui/table';
import { EndsChart, endsKey } from '@/components/views/ends-chart';
import { NoRows, ReadPart } from '@/components/views/read-states';
import { RunGroups, type GroupBy } from '@/components/views/run-groups';
import { RunLink, type RunToOpen } from '@/components/views/run-trail';
import { Key, markStyle, StateChip, type KeyItem } from '@/components/views/shared';
import { TaskDetailPanel } from '@/components/views/task-detail';
import { LogAxis } from '@/components/views/log-axis';
import { useNow } from '@/hooks/use-now';
import { logDomain, logMajorTicks, logPct, type LogDomain } from '@/lib/duration-axis';
import { recentFilterWords } from '@/lib/filter-words';
import { formatMilliseconds, formatRelative, formatTime } from '@/lib/format-duration';
import {
  END_STATUSES,
  FAMILY_WORDS,
  familyColor,
  LIVE_STATUSES,
  NEWEST_FIRST,
  NO_FILTERS,
  PAGE_ROWS,
  recentQuery,
  ROWS_MAXIMUM,
  rowTimes,
  shownCounts,
  sortAfter,
  totalOf,
  type RecentFilters,
  type RecentSort,
  type SortKey,
} from '@/lib/recent-runs';
import { LIVE_LIST_REFRESH_MS, SNAPSHOT_REFRESH_MS, whileLive } from '@/lib/refresh-timers';
import { statusColorVar, statusLabel } from '@/lib/status-utils';
import { cn } from '@/lib/utils';
import { getRecentTasks, listWorkers } from '@/services/api';
import type { ErrorFamily, RecentTasks, RunGroup, RunStatus, StatusCount, TaskEntry } from '@/types/api';

/** The clock of the times that go on. */
const LIVE_TICK_MS = 1_000;

const STATUS_HINTS: Record<RunStatus, string> = {
  WAITING: 'Due, or due later, and no worker has claimed it.',
  WAITS_FOR_PLACE: 'It waits for a place of its run limit.',
  WAITS_FOR_WORKFLOW_RUN: 'It is parked until its workflow run goes on.',
  CLAIMED: 'A worker holds it, and its body has not begun.',
  RUNNING: 'Its body runs.',
  CANCELLING: 'Its body was asked to stop.',
  COMPLETED: 'It ended with a result.',
  FAILED: 'It ended with an error after its last attempt.',
  CANCELLED: 'It was cancelled.',
  DEADLINE_PASSED: 'An attempt did not begin by its latest start.',
};

const WAITED: KeyItem = {
  label: 'waited',
  color: 'var(--phase-enqueued)',
  style: 'hatched',
  hint: 'From the due time of the run to its latest claim.',
};
const RAN: KeyItem = {
  label: 'ran',
  color: 'var(--phase-running)',
  hint: 'From the begin of the latest attempt to its end.',
};
const FAILED_ATTEMPT: KeyItem = {
  label: 'failed attempt',
  color: 'var(--error)',
  hint: 'An attempt that a retry followed, or the last one of a failed run.',
};
const ATTEMPT_LEFT: KeyItem = {
  label: 'attempt left',
  color: 'var(--border)',
  style: 'outline',
  hint: 'An attempt that the run may still use, or did not need.',
};

// ---- the counts ----

function StatusCard({ count, on, onPick }: { count: StatusCount; on: boolean; onPick: () => void }): ReactNode {
  return (
    <Hint text={STATUS_HINTS[count.status]}>
      <button
        type="button"
        aria-pressed={on}
        aria-label={`${count.count.toLocaleString('en-US')} ${statusLabel(count.status)}`}
        onClick={onPick}
        className={cn(
          'content-surface inline-flex h-9 items-center gap-2 rounded-xl px-3 text-sm focus-visible:outline-hidden focus-visible:ring-2 focus-visible:ring-ring',
          on ? 'bg-accent-surface ring-2 ring-ring' : 'hover:bg-surface-hover'
        )}
      >
        <span className="size-2 rounded-full" style={{ background: statusColorVar(count.status) }} aria-hidden />
        <span className="font-semibold tabular-nums">{count.count.toLocaleString('en-US')}</span>
        <span className="text-xs text-muted-foreground">{statusLabel(count.status)}</span>
      </button>
    </Hint>
  );
}

function StatusCards({
  counts,
  chosen,
  onChoose,
}: {
  counts: StatusCount[];
  chosen: RunStatus | null;
  onChoose: (status: RunStatus | null) => void;
}): ReactNode {
  const group = (label: string, among: readonly RunStatus[]) => (
    <div className="flex flex-wrap items-center gap-2" role="group" aria-label={label}>
      <span className="text-xs text-muted-foreground">{label}</span>
      {shownCounts(counts, among).map(count => (
        <StatusCard
          key={count.status}
          count={count}
          on={chosen === count.status}
          onPick={() => onChoose(chosen === count.status ? null : count.status)}
        />
      ))}
    </div>
  );
  return (
    <div className="flex flex-wrap gap-x-5 gap-y-2">
      {group('now', LIVE_STATUSES)}
      {group('ended', END_STATUSES)}
    </div>
  );
}

/** The families of the errors, each with the runs that have one. */
function Families({ errors }: { errors: RecentTasks['errors'] }): ReactNode {
  const counts = new Map<ErrorFamily, number>();
  for (const { family, count } of errors) {
    counts.set(family, (counts.get(family) ?? 0) + count);
  }
  const families = [...counts].sort(([, a], [, b]) => b - a);
  return (
    <ul className="flex flex-wrap gap-1.5" aria-label="Error families">
      {families.map(([family, count]) => (
        <li key={family}>
          <Hint text={FAMILY_WORDS[family].hint} className="inline-flex items-center gap-1.5 rounded-full bg-surface-muted px-3 py-1 text-xs">
            <span className="size-2 rounded-full" style={{ background: familyColor(family) }} aria-hidden />
            {FAMILY_WORDS[family].label}
            <span className="font-semibold tabular-nums">{count.toLocaleString('en-US')}</span>
          </Hint>
        </li>
      ))}
    </ul>
  );
}

// ---- the filters ----

const optionsOf = (groups: RunGroup[], label: (name: string) => string = name => name): SelectOption[] =>
  groups.map(group => ({ value: group.name, label: label(group.name), count: totalOf(group.counts) }));

function Filters({
  answer,
  filters,
  onFilter,
}: {
  answer: RecentTasks;
  filters: RecentFilters;
  onFilter: (change: Partial<RecentFilters>) => void;
}): ReactNode {
  const errors = answer.errors.map(({ code, count, family }) => ({
    value: code,
    count,
    adornment: <span className="size-2 rounded-full" style={{ background: familyColor(family) }} aria-hidden />,
  }));
  return (
    <div className="flex flex-wrap items-center gap-2" role="group" aria-label="Filters">
      <SelectCombobox look="pill" label="task" emptyLabel="every task" options={optionsOf(answer.tasks)} value={filters.task} onChange={task => onFilter({ task })} />
      <SelectCombobox look="pill" label="queue" emptyLabel="every queue" options={optionsOf(answer.queues)} value={filters.queue} onChange={queue => onFilter({ queue })} />
      <SelectCombobox look="pill" label="worker" emptyLabel="every worker" options={optionsOf(answer.workers, name => `worker ${name}`)} value={filters.worker} onChange={worker => onFilter({ worker })} />
      <SelectCombobox look="pill" label="error" emptyLabel="every error" options={errors} value={filters.errorCode} onChange={errorCode => onFilter({ errorCode })} />
      <Hint text="Only the runs with a second attempt.">
        <button
          type="button"
          aria-pressed={filters.retriedOnly}
          onClick={() => onFilter({ retriedOnly: !filters.retriedOnly })}
          className={cn(
            'inline-flex h-8 items-center rounded-full border border-hairline-strong px-3 text-sm focus-visible:outline-hidden focus-visible:ring-2 focus-visible:ring-ring',
            filters.retriedOnly ? 'bg-accent-surface ring-2 ring-ring' : 'hover:bg-surface-hover'
          )}
        >
          retried
        </button>
      </Hint>
    </div>
  );
}

// ---- the rows ----

function SortHead({
  label,
  hint,
  by,
  width,
  sort,
  onSort,
}: {
  label: string;
  hint: string;
  by: SortKey;
  width?: string;
  sort: RecentSort;
  onSort: (sort: RecentSort) => void;
}): ReactNode {
  const on = sort.key === by;
  const Arrow = sort.dir === 'ASC' ? ArrowUp : ArrowDown;
  return (
    <TableHead className={width} aria-sort={on ? (sort.dir === 'ASC' ? 'ascending' : 'descending') : 'none'}>
      <Hint text={hint}>
        <button
          type="button"
          onClick={() => onSort(sortAfter(sort, by))}
          className="inline-flex items-center gap-1 focus-visible:outline-hidden focus-visible:ring-2 focus-visible:ring-ring"
        >
          {label}
          {on && <Arrow className="size-3" aria-hidden />}
        </button>
      </Hint>
    </TableHead>
  );
}

/** One box for each attempt that the run may have. */
function Attempts({ entry }: { entry: TaskEntry }): ReactNode {
  const current = entry.attempt ?? 0;
  const state = entry.end_outcome ?? entry.state;
  const words = entry.attempt === null ? 'no attempt began' : `attempt ${current} of ${entry.max_attempts}`;
  // A run with many attempts shows numbers: its boxes would not fit.
  if (entry.max_attempts > 8) {
    return <Hint text={words}><span className="tabular-nums">{current}/{entry.max_attempts}</span></Hint>;
  }
  return (
    <Hint text={words} className="inline-flex gap-0.5">
      <span className="sr-only">{words}</span>
      {Array.from({ length: entry.max_attempts }, (_, index) => {
        const attempt = index + 1;
        const item = attempt < current ? FAILED_ATTEMPT : attempt === current ? { ...RAN, color: statusColorVar(state) } : ATTEMPT_LEFT;
        return <span key={attempt} className="inline-block size-2 rounded-xs" style={markStyle(item)} aria-hidden />;
      })}
    </Hint>
  );
}

function RowBars({ entry, domain, nowMs }: { entry: TaskEntry; domain: LogDomain; nowMs: number }): ReactNode {
  const { waitedMs, ranMs } = rowTimes(entry, nowMs);
  const words = `waited ${formatMilliseconds(waitedMs)}${ranMs === null ? '' : `, ran ${formatMilliseconds(ranMs)}`}`;
  const bar = (item: KeyItem, ms: number) => (
    <span className="block h-[5px] rounded-r-xs" style={{ width: `${logPct(ms, domain)}%`, ...markStyle(item) }} aria-hidden />
  );
  return (
    <Hint text={words} className="relative mr-16 flex h-5 flex-col justify-center gap-0.5">
      <span className="sr-only">{words}</span>
      {logMajorTicks(domain).map(ms => (
        <span key={ms} className="absolute inset-y-0 w-px bg-hairline" style={{ left: `${logPct(ms, domain)}%` }} aria-hidden />
      ))}
      {bar(WAITED, waitedMs)}
      {ranMs !== null && bar(RAN, ranMs)}
    </Hint>
  );
}

function ErrorCode({ code, family }: { code: string; family: ErrorFamily }): ReactNode {
  return (
    <Hint text={`${FAMILY_WORDS[family].label}: ${FAMILY_WORDS[family].hint}`}>
      <span className="rounded-sm border-l-2 bg-surface-muted px-1.5 py-0.5 font-mono text-xs" style={{ borderColor: familyColor(family) }}>
        {code}
      </span>
    </Hint>
  );
}

/** The table of the runs. The task column has no width of its own: it gets what
 * the other columns leave. The minimum width of the table keeps 12rem for it,
 * and a narrower page scrolls the table sideways in the container of `Table`. */
function Rows({
  answer,
  sort,
  onSort,
  selected,
  onSelect,
  onOpen,
}: {
  answer: RecentTasks;
  sort: RecentSort;
  onSort: (sort: RecentSort) => void;
  selected: string | null;
  onSelect: (runId: string) => void;
  onOpen: (run: RunToOpen) => void;
}): ReactNode {
  const nowMs = useNow(answer.entries.some(isLive) ? LIVE_TICK_MS : undefined);
  const times = answer.entries.map(entry => rowTimes(entry, nowMs));
  const domain = logDomain(Math.max(0, ...times.map(({ waitedMs, ranMs }) => Math.max(waitedMs, ranMs ?? 0))));
  const families = new Map(answer.errors.map(({ code, family }) => [code, family]));
  const head = { sort, onSort };
  return (
    <Table className={cn('table-fixed [&_td]:h-8 [&_td]:px-2 [&_td]:py-1 [&_th]:h-9 [&_th]:px-2', selected === null ? 'min-w-270' : 'min-w-232')}>
      <TableHeader>
        <TableRow>
          <SortHead label="state" hint="Sort by the state." by="STATUS" width="w-28" {...head} />
          <SortHead label="task" hint="Sort by the task." by="TASK" {...head} />
          <SortHead label="queue" hint="Sort by the queue." by="QUEUE" width="w-24" {...head} />
          <SortHead label="attempts" hint="Sort by the attempt." by="ATTEMPT" width="w-20" {...head} />
          <TableHead className={selected === null ? 'w-1/5' : 'w-44'}>
            <LogAxis narrow={selected !== null} domain={domain} what="How long a run waited and how long its latest attempt ran." />
          </TableHead>
          <TableHead className={selected === null ? 'w-56' : 'w-48'}>error</TableHead>
          <SortHead label="worker" hint="Sort by the worker." by="WORKER" width={cn('w-20', selected !== null && 'max-[1700px]:hidden')} {...head} />
          <SortHead label="sent" hint="Sort by the time of sending." by="SENT_AT" width="w-20" {...head} />
        </TableRow>
      </TableHeader>
      <TableBody>
        {answer.entries.map(entry => (
          <TableRow
            key={entry.task_run_id}
            data-state={selected === entry.task_run_id ? 'selected' : undefined}
            className={cn('cursor-pointer', selected === entry.task_run_id && 'bg-accent-surface')}
            onClick={() => onSelect(entry.task_run_id)}
          >
            <TableCell>
              <StateChip state={entry.end_outcome ?? entry.state} />
            </TableCell>
            <TableCell className="font-mono text-xs">
              <span className="flex min-w-0 items-center gap-1.5">
                <RunLink
                  run={{ kind: 'TASK_RUN', runId: entry.task_run_id, label: entry.task_name }}
                  onOpen={onOpen}
                  title={entry.task_name}
                  className="min-w-0 truncate underline-offset-2 hover:underline focus-visible:outline-2 focus-visible:outline-ring"
                >
                  {entry.task_name}
                </RunLink>
                {entry.origin === 'WORKFLOW_STEP' && (
                  <Hint text="A step of a workflow run sent it." className="shrink-0">
                    <Layers className="size-3 text-muted-foreground" aria-label="of a workflow" />
                  </Hint>
                )}
              </span>
            </TableCell>
            <TableCell className="text-muted-foreground">{entry.queue_name}</TableCell>
            <TableCell>
              <Attempts entry={entry} />
            </TableCell>
            <TableCell>
              <RowBars entry={entry} domain={domain} nowMs={nowMs} />
            </TableCell>
            <TableCell>
              {entry.error_code !== null && (
                <ErrorCode code={entry.error_code} family={families.get(entry.error_code) ?? 'OTHER'} />
              )}
            </TableCell>
            <TableCell className={cn('text-muted-foreground tabular-nums', selected !== null && 'max-[1700px]:hidden')}>{entry.worker_id}</TableCell>
            <TableCell className="text-muted-foreground tabular-nums" title={formatTime(entry.sent_at)}>
              {formatRelative(entry.sent_at)}
            </TableCell>
          </TableRow>
        ))}
      </TableBody>
    </Table>
  );
}

const isLive = (entry: TaskEntry): boolean => entry.end_outcome === null;

// ---- the page ----

type NewestWindow = Extract<RecentTasks['window'], { kind: 'NEWEST' }>;

const hasRuns = (answer: RecentTasks): answer is RecentTasks & { window: NewestWindow } => answer.window.kind === 'NEWEST';

/** The database has no task run. Without a worker too, it is a new install. */
function FirstVisit(): ReactNode {
  const query = useQuery({ queryKey: ['workers', 'all'], queryFn: () => listWorkers({ dead: true }), refetchInterval: SNAPSHOT_REFRESH_MS });
  return (
    <ReadPart query={query}>
      {({ workers }) =>
        workers.length > 0 ? (
          <NoRows noun="no run was sent" filter={null} />
        ) : (
          <div className="flex flex-col items-start gap-2 text-sm">
            <Hint text="Python: perennial worker module:app. TypeScript: perennial worker app.ts. In Rust, the worker is a program of your own that serves the app.">
              <code className="font-mono">perennial worker &lt;app&gt;</code>
            </Hint>
            <span className="text-muted-foreground">no worker is up, and no run was sent</span>
          </div>
        )
      }
    </ReadPart>
  );
}

/** Which runs the page is about. */
function WindowLine({ window }: { window: NewestWindow }): ReactNode {
  const runs = window.runs.toLocaleString('en-US');
  return (
    <Hint
      text={window.full ? `The page counts the newest ${runs} runs. Older runs are in the list of all runs.` : 'The page counts every run of the database.'}
      className="text-sm text-muted-foreground"
    >
      newest <span className="font-semibold text-foreground tabular-nums">{runs}</span> since{' '}
      <span className="tabular-nums">{formatTime(window.oldest_sent_at)}</span>
    </Hint>
  );
}

/** The newest runs, their counts and their groups, for `filters`. */
function useRecentTasks(filters: RecentFilters, sort: RecentSort, rows: number) {
  const asked = recentQuery(filters, sort, rows);
  return useQuery({
    queryKey: ['recent-tasks', asked],
    queryFn: () => getRecentTasks(asked),
    // A new filter keeps the rows of the last one until its answer is here.
    placeholderData: keepPreviousData,
    refetchInterval: ({ state }) =>
      whileLive(state.data?.statuses.some(({ status, count }) => count > 0 && !END.has(status)) ?? false, LIVE_LIST_REFRESH_MS),
  });
}

/** The newest runs by their task, queue or worker. `onPick` gets the filter of
 * the group of a click. It reads the same answer as the runs with no filter. */
export function RecentGroups({ by, onPick }: { by: GroupBy; onPick: (filters: RecentFilters) => void }): ReactNode {
  const query = useRecentTasks(NO_FILTERS, NEWEST_FIRST, PAGE_ROWS);
  return (
    <ReadPart query={query}>
      {answer =>
        hasRuns(answer) ? (
          <div className="flex flex-col gap-3">
            <WindowLine window={answer.window} />
            <RunGroups answer={answer} by={by} onPick={name => onPick({ ...NO_FILTERS, [by]: name })} />
          </div>
        ) : (
          <FirstVisit />
        )
      }
    </ReadPart>
  );
}

/** The newest runs. `onOpen` opens a run on a page of its own; a click on a
 * row shows it beside the list. */
export function RecentTaskRuns({
  filters,
  onFilters,
  onOpen,
}: {
  filters: RecentFilters;
  onFilters: (filters: RecentFilters) => void;
  onOpen: (run: RunToOpen) => void;
}): ReactNode {
  const [sort, setSort] = useState<RecentSort>(NEWEST_FIRST);
  const [rows, setRows] = useState(PAGE_ROWS);
  const [selected, setSelected] = useState<string | null>(null);
  const query = useRecentTasks(filters, sort, rows);
  const change = (next: Partial<RecentFilters>): void => {
    onFilters({ ...filters, ...next });
    setRows(PAGE_ROWS);
  };
  const noRows = recentFilterWords(filters);
  const page = (answer: RecentTasks & { window: NewestWindow }): ReactNode => (
    <div className="flex flex-col gap-4">
      <div className="flex flex-wrap items-center justify-between gap-3">
        <WindowLine window={answer.window} />
        <Filters answer={answer} filters={filters} onFilter={change} />
      </div>
      <StatusCards counts={answer.statuses} chosen={filters.status} onChoose={status => change({ status })} />
      <div className="grid items-end gap-x-6 gap-y-3 lg:grid-cols-[minmax(0,1.6fr)_minmax(0,1fr)]">
        <EndsChart ends={answer.ends} />
        <div className="flex flex-col gap-2">
          <Key items={endsKey(answer.ends)} />
          <Families errors={answer.errors} />
        </div>
      </div>
      <div className={cn('grid items-start gap-5', selected !== null && 'xl:grid-cols-[minmax(0,1fr)_24rem] 2xl:grid-cols-[minmax(0,1fr)_30rem]')}>
        <div className="flex min-w-0 flex-col gap-2">
          <Key items={[WAITED, RAN, FAILED_ATTEMPT, ATTEMPT_LEFT]} />
          <Rows answer={answer} sort={sort} onSort={setSort} selected={selected} onSelect={setSelected} onOpen={onOpen} />
          {answer.entries.length === 0 && <NoRows noun="no run" filter={noRows === null ? null : { noRows, onClear: () => change(NO_FILTERS) }} />}
          <div className="flex items-center justify-center gap-3 text-sm text-muted-foreground">
            <span className="tabular-nums">
              {answer.entries.length.toLocaleString('en-US')} of {answer.matching.toLocaleString('en-US')}
            </span>
            {answer.entries.length < Math.min(answer.matching, ROWS_MAXIMUM) && (
              <Button variant="outline" size="sm" onClick={() => setRows(Math.min(rows + PAGE_ROWS, ROWS_MAXIMUM))}>
                Show more
              </Button>
            )}
          </div>
        </div>
        {selected !== null && <TaskDetailPanel taskRunId={selected} layout="side" onOpen={onOpen} />}
      </div>
    </div>
  );
  return <ReadPart query={query}>{answer => (hasRuns(answer) ? page(answer) : <FirstVisit />)}</ReadPart>;
}

const END: ReadonlySet<RunStatus> = new Set(END_STATUSES);
