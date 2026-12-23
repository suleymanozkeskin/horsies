// The run limits: the list of them with their lines, and beside it the places,
// the load over time and the busiest keys of the selected one.

import { useMemo, useState, type ReactNode } from 'react';

import { useQuery } from '@tanstack/react-query';

import { Button } from '@/components/ui/button';
import { Hint } from '@/components/ui/hint';
import { ErrorState } from '@/components/views/error-state';
import { KeySheet, LimitKeys, type OpenedKey } from '@/components/views/limit-keys';
import { IN_LINE, LimitLoadChart, LineSpark } from '@/components/views/limit-load-chart';
import { RunOpener } from '@/components/views/run-detail-view';
import type { RunToOpen } from '@/components/views/run-trail';
import { errorText, Key, ListStates } from '@/components/views/shared';
import { usePages } from '@/hooks/use-pages';
import { formatDuration, formatMilliseconds, formatTime } from '@/lib/format-duration';
import { byLine, countWords, keyFilter, keyWords, loadLines, type LoadLines } from '@/lib/limit-load';
import { LIVE_LIST_REFRESH_MS, whileLive } from '@/lib/refresh-timers';
import { instantMs } from '@/lib/time-text';
import { cn } from '@/lib/utils';
import { getBusiestKeys, getLimitLoad, listRunLimits } from '@/services/api';
import type { BusiestKeys, LimitLoad, LimitLoadAnswer, RunLimit } from '@/types/api';

const WHEN_FULL_HINT: Record<RunLimit['when_full'], string> = {
  WAIT: 'A run that finds every place held waits in line for a place.',
  REFUSE: 'A run that finds every place held is refused.',
};

const isLive = (limit: RunLimit): boolean => limit.keys_in_use > 0;

// ---- the list ----

function LimitRow({ limit, lines, on, onSelect }: { limit: RunLimit; lines: LoadLines | null; on: boolean; onSelect: () => void }): ReactNode {
  return (
    <li>
      <button
        type="button"
        onClick={onSelect}
        aria-pressed={on}
        className={cn('flex w-full flex-col gap-1 rounded-xl px-3 py-2.5 text-left focus-visible:outline-2 focus-visible:outline-ring', on ? 'bg-accent-surface' : 'hover:bg-surface-hover')}
      >
        <span className="flex w-full items-baseline gap-2">
          <span className="min-w-0 flex-1 truncate font-mono text-sm font-semibold">{limit.name}</span>
          <span className="font-semibold tabular-nums">{countWords(limit.waiting, limit)}</span>
        </span>
        <span className="text-xs text-muted-foreground tabular-nums">
          {limit.key_field === null ? 'one key' : `per ${limit.key_field}`} · {countWords(limit.full_keys, limit)} of {countWords(limit.keys_in_use, limit)} full
        </span>
        {lines !== null && <LineSpark lines={lines} />}
      </button>
    </li>
  );
}

// ---- the numbers ----

function Number({ value, label, hint }: { value: string; label: string; hint: string }): ReactNode {
  return (
    <Hint text={hint} className="flex flex-col">
      <span className="text-xl leading-tight font-semibold tracking-tight tabular-nums">{value}</span>
      <span className="text-xs whitespace-nowrap text-muted-foreground">{label}</span>
    </Hint>
  );
}

/** How long the first run in line of any key has waited. `null`: none waits. */
export function oldestWaitMs(answer: BusiestKeys | undefined): number | null {
  if (answer === undefined || answer.kind === 'NO_KEY_IN_USE') {
    return null;
  }
  const since = answer.keys.flatMap(entry => (entry.waits_since === null ? [] : [instantMs(entry.waits_since)]));
  return since.length === 0 ? null : Math.max(instantMs(answer.as_of) - Math.min(...since), 0);
}

function Numbers({ limit, keys, load }: { limit: RunLimit; keys: BusiestKeys | undefined; load: LimitLoad | undefined }): ReactNode {
  const oldest = oldestWaitMs(keys);
  const wait = load?.wait.kind === 'MEASURED' ? load.wait : null;
  return (
    <div className="flex flex-wrap justify-between gap-x-6 gap-y-3 border-y border-hairline py-3" role="group" aria-label="Numbers of the limit">
      <Number value={limit.max_open.toLocaleString('en-US')} label={limit.key_field === null ? 'open at once' : `open per ${limit.key_field}`} hint="The places of each key." />
      {limit.place_reuse_after_seconds !== null && (
        <Number value={formatDuration(limit.place_reuse_after_seconds)} label="cool-down" hint="The time from the take of a place to its next take, also when its run ends before." />
      )}
      <Number value={countWords(limit.keys_in_use, limit)} label="keys in use" hint="The keys that hold, cool down or wait." />
      <Number value={countWords(limit.full_keys, limit)} label="keys full" hint="The keys whose places are all held or cooling down." />
      <Number value={countWords(limit.waiting, limit)} label="in line" hint="The runs that wait for a place." />
      <Number value={oldest === null ? '–' : formatMilliseconds(oldest)} label="oldest wait" hint="How long the first run in line has waited." />
      <Number value={wait === null ? '–' : formatMilliseconds(wait.p50_ms)} label="wait, p50" hint="Half of the claimed task runs of the window waited no longer, from their due time to their claim." />
      <Number value={wait === null ? '–' : formatMilliseconds(wait.p99_ms)} label="wait, p99" hint="99 of 100 claimed task runs of the window waited no longer, from their due time to their claim." />
    </div>
  );
}

// ---- the selected limit ----

function Keys({ limit, onKey }: { limit: RunLimit; onKey: (opened: OpenedKey) => void }): ReactNode {
  const query = useBusiestKeys(limit);
  if (query.error !== null) {
    return <ErrorState message={errorText(query.error)} onRetry={() => void query.refetch()} />;
  }
  if (query.data === undefined) {
    return <p className="text-sm text-muted-foreground">Loading…</p>;
  }
  if (query.data.kind === 'NO_KEY_IN_USE') {
    return <p className="text-sm text-muted-foreground">no key in use</p>;
  }
  return (
    <LimitKeys
      answer={query.data}
      keyField={limit.key_field}
      onKey={({ key }) => {
        const filter = keyFilter(key);
        if (filter !== null) {
          onKey({ title: keyWords(key).name, filter });
        }
      }}
    />
  );
}

const useBusiestKeys = (limit: RunLimit) =>
  useQuery({
    queryKey: ['run-limits', 'keys', limit.name],
    queryFn: () => getBusiestKeys(limit.name, { size: 100 }),
    refetchInterval: whileLive(isLive(limit), LIVE_LIST_REFRESH_MS),
  });

function LimitDetail({ limit, answer, onOpen }: { limit: RunLimit; answer: LimitLoadAnswer | undefined; onOpen: (run: RunToOpen) => void }): ReactNode {
  const [opened, setOpened] = useState<OpenedKey | null>(null);
  const keys = useBusiestKeys(limit);
  const window = answer?.kind === 'NEWEST' ? answer : null;
  const load = window?.limits.find(each => each.name === limit.name);
  const lines = useMemo(() => (load === undefined ? null : loadLines(load.points)), [load]);
  return (
    <section className="flex min-w-0 flex-col gap-4" aria-label={`Limit ${limit.name}`}>
      <header className="flex flex-wrap items-center gap-x-3 gap-y-1">
        <h2 className="font-mono text-xl font-semibold tracking-tight">{limit.name}</h2>
        <Hint text={WHEN_FULL_HINT[limit.when_full]} className="text-sm text-muted-foreground">
          when full: {limit.when_full.toLowerCase()}
        </Hint>
        <Button variant="outline" size="sm" onClick={() => setOpened({ title: 'every key', filter: { key: 'EVERY_KEY' } })}>
          All runs
        </Button>
        {load !== undefined && window !== null && (
          <Hint text="The load and the waits are those of its runs among the newest task runs. A workflow run keeps no time of its place, so it is not in them." className="ml-auto text-xs text-muted-foreground">
            {load.runs.toLocaleString('en-US')} task runs since {formatTime(window.oldest_sent_at)}
          </Hint>
        )}
      </header>
      <Numbers limit={limit} keys={keys.data} load={load} />
      {lines !== null && window !== null && <LimitLoadChart lines={lines} windowRuns={window.runs} />}
      {window !== null && load === undefined && (
        <p className="text-xs text-muted-foreground">
          <Hint text="The load over time counts task runs only. A workflow run keeps no time of its place.">
            no task run of this limit among the newest {window.runs.toLocaleString('en-US')}
          </Hint>
        </p>
      )}
      <Keys limit={limit} onKey={setOpened} />
      {opened !== null && <KeySheet limit={limit.name} opened={opened} onClose={() => setOpened(null)} onOpen={onOpen} />}
    </section>
  );
}

/** The limits, and the one that the reader selected: at first the one with the
 * longest line. */
function RunLimits({ onOpen }: { onOpen: (run: RunToOpen) => void }): ReactNode {
  const [selected, setSelected] = useState<string | null>(null);
  const pages = usePages<RunLimit>(['run-limits', 'list'], { size: 100 }, listRunLimits, isLive);
  const anyLive = pages.entries.some(isLive);
  const load = useQuery({ queryKey: ['run-limits', 'load'], queryFn: getLimitLoad, refetchInterval: whileLive(anyLive, LIVE_LIST_REFRESH_MS) });
  const linesOf = useMemo(() => new Map(load.data?.kind === 'NEWEST' ? load.data.limits.map(each => [each.name, loadLines(each.points)]) : []), [load.data]);
  const limits = byLine(pages.entries);
  const shown = limits.find(limit => limit.name === selected) ?? limits[0];
  return (
    <div className="grid gap-6 lg:grid-cols-[17rem_minmax(0,1fr)]">
      <div className="flex min-w-0 flex-col gap-2 lg:border-r lg:border-hairline lg:pr-3">
        <div className="flex items-center justify-between gap-2 px-1">
          <h1 className="text-lg font-semibold">Limits</h1>
          <Key items={[{ ...IN_LINE, style: 'line' }]} />
        </div>
        <ListStates isLoading={pages.isLoading} error={pages.error} count={limits.length} emptyText="no run limit" hasMore={pages.hasMore} isLoadingMore={pages.isLoadingMore} onLoadMore={pages.loadMore} onRetry={pages.refetch}>
          <ul className="flex flex-col gap-1" aria-label="Run limits">
            {limits.map(limit => (
              <LimitRow key={limit.name} limit={limit} lines={linesOf.get(limit.name) ?? null} on={limit === shown} onSelect={() => setSelected(limit.name)} />
            ))}
          </ul>
        </ListStates>
      </div>
      <div className="flex min-w-0 flex-col gap-3">
        {load.error !== null && <ErrorState message={errorText(load.error)} onRetry={() => void load.refetch()} />}
        {shown !== undefined && <LimitDetail key={shown.name} limit={shown} answer={load.data} onOpen={onOpen} />}
      </div>
    </div>
  );
}

/** The run limits, or the run that the reader opened from the runs of a key. */
export function RunLimitsView(): ReactNode {
  return <RunOpener page="/run-limits" list={open => <RunLimits onOpen={open} />} />;
}
