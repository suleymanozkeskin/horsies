// The busiest keys of a run limit, and the runs of the one that is opened.

import type { ReactNode } from 'react';

import { Dialog, DialogContent, DialogDescription, DialogTitle } from '@/components/ui/dialog';
import { Hint } from '@/components/ui/hint';
import { NoteLine } from '@/components/ui/note-line';
import { COOLING, HELD, IN_LINE } from '@/components/views/limit-load-chart';
import { openable } from '@/components/views/run-detail-view';
import { RunName, type RunToOpen } from '@/components/views/run-trail';
import { Key, ListStates, markStyle, type KeyItem } from '@/components/views/shared';
import { useNow } from '@/hooks/use-now';
import { usePages } from '@/hooks/use-pages';
import { clockSecondTextFrom } from '@/lib/clock-text';
import { formatMilliseconds } from '@/lib/format-duration';
import type { QueryParams } from '@/lib/http';
import { keyFilter, keyWords } from '@/lib/limit-load';
import { instantMs } from '@/lib/time-text';
import { cn } from '@/lib/utils';
import { listLimitRuns } from '@/services/api';
import type { BusiestKeys, BusyKey, LimitedRun } from '@/types/api';

const FREE: KeyItem = { label: 'free', color: 'var(--muted-foreground)', style: 'outline', hint: 'Places that the next run can take.' };
const OLDEST: KeyItem = { label: 'oldest wait', color: 'var(--muted-foreground)', hint: 'How long the first run in line has waited.' };

/** Layout tuning: with more places than this, a key shows counts, not cells. */
const DRAWN_PLACES = 12;

const COLUMNS = 'grid grid-cols-[minmax(9rem,1.2fr)_minmax(4.5rem,auto)_minmax(0,2fr)_minmax(0,2fr)] items-center gap-x-5';

const placesWords = ({ held, cooling }: BusyKey, maxOpen: number): string => `${held} held, ${cooling} cooling down, ${Math.max(maxOpen - held - cooling, 0)} free`;

function PlaceCell({ item }: { item: KeyItem }): ReactNode {
  return <span className={cn('block size-3.5 rounded-sm', item === COOLING && 'ring-1 ring-info ring-inset')} style={markStyle(item)} aria-hidden />;
}

/** The places of a key, one cell for each. */
function Places({ entry, maxOpen }: { entry: BusyKey; maxOpen: number }): ReactNode {
  const { held, cooling } = entry;
  const words = placesWords(entry, maxOpen);
  const cells = [...Array<KeyItem>(held).fill(HELD), ...Array<KeyItem>(cooling).fill(COOLING), ...Array<KeyItem>(Math.max(maxOpen - held - cooling, 0)).fill(FREE)];
  return (
    <Hint text={words} className="flex gap-1">
      <span className="sr-only">{words}</span>
      {maxOpen > DRAWN_PLACES ? (
        <span className="font-mono text-xs tabular-nums" aria-hidden>
          {held + cooling}/{maxOpen}
        </span>
      ) : (
        cells.map((item, place) => <PlaceCell key={place} item={item} />)
      )}
    </Hint>
  );
}

function Bar({ share, item, text }: { share: number; item: KeyItem; text: string }): ReactNode {
  return (
    <span className="flex items-center gap-2 pr-16">
      <span className="block h-2.5 shrink-0 rounded-r-xs" style={{ width: `${share * 100}%`, ...markStyle(item) }} aria-hidden />
      <span className="font-mono text-xs font-semibold whitespace-nowrap tabular-nums">{text}</span>
    </span>
  );
}

/** The keys, the longest wait first. */
export function LimitKeys({ answer, keyField, onKey }: { answer: Extract<BusiestKeys, { kind: 'KEYS' }>; keyField: string | null; onKey: (entry: BusyKey) => void }): ReactNode {
  const { keys, max_open: maxOpen, as_of: asOf, more } = answer;
  const longest = Math.max(1, ...keys.map(entry => entry.waiting));
  const waitMs = (entry: BusyKey): number => (entry.waits_since === null ? 0 : Math.max(instantMs(asOf) - instantMs(entry.waits_since), 0));
  const oldest = Math.max(1, ...keys.map(waitMs));
  return (
    <section className="flex flex-col gap-1.5" aria-label="Busiest keys">
      <Key items={[HELD, ...(keys.some(entry => entry.cooling > 0) ? [COOLING] : []), FREE, IN_LINE, OLDEST]} />
      <div className={cn(COLUMNS, 'h-6 text-xs text-muted-foreground')} aria-hidden>
        <span>{keyField ?? 'key'}</span>
        <span>places</span>
        <span>in line</span>
        <span>oldest wait</span>
      </div>
      <ol>
        {keys.map(entry => {
          const { name, hint } = keyWords(entry.key);
          const isOpenable = keyFilter(entry.key) !== null;
          return (
            <li key={entry.key_digest} className={cn(COLUMNS, 'h-8 border-t border-hairline text-xs')}>
              {isOpenable ? (
                <button type="button" onClick={() => onKey(entry)} title={hint ?? name} className="truncate text-left font-mono underline-offset-2 hover:underline focus-visible:outline-2 focus-visible:outline-ring">
                  {name}
                </button>
              ) : (
                <Hint text={`${hint ?? ''} The runs of this key are in the list of all runs.`} className="truncate text-muted-foreground">
                  {name}
                </Hint>
              )}
              <Places entry={entry} maxOpen={maxOpen} />
              {entry.waiting === 0 ? <span /> : <Bar share={entry.waiting / longest} item={IN_LINE} text={entry.waiting.toLocaleString('en-US')} />}
              {entry.waits_since === null ? <span /> : <Bar share={waitMs(entry) / oldest} item={OLDEST} text={formatMilliseconds(waitMs(entry))} />}
            </li>
          );
        })}
      </ol>
      {more && <p className="text-xs text-muted-foreground">more keys are in use</p>}
    </section>
  );
}

// ---- the runs of a key ----

function Holder({ item, nowMs, onOpen }: { item: LimitedRun; nowMs: number; onOpen: (run: RunToOpen) => void }): ReactNode {
  if (item.standing.kind !== 'holds_place') {
    return null;
  }
  const takenMs = instantMs(item.standing.taken_at);
  const isCooling = takenMs > nowMs;
  return (
    <li className="flex flex-col gap-1 border-t border-hairline py-2 text-xs">
      <span className="flex items-center gap-2.5">
        <PlaceCell item={isCooling ? COOLING : HELD} />
        <RunName run={openable(item.run)} onOpen={onOpen} />
        <span className="ml-auto font-mono tabular-nums">
          {isCooling ? `starts in ${formatMilliseconds(takenMs - nowMs)}` : `since ${clockSecondTextFrom(nowMs, takenMs)}`}
        </span>
      </span>
      {item.line !== null && <NoteLine view={{ tone: 'warning', text: item.line }} />}
    </li>
  );
}

const SINCE_SEND: KeyItem = { ...IN_LINE, label: 'since the send', hint: 'How long ago the waiting run was sent.' };

function Waiters({ entries, nowMs, onOpen }: { entries: LimitedRun[]; nowMs: number; onOpen: (run: RunToOpen) => void }): ReactNode {
  const ageMs = (item: LimitedRun): number => Math.max(nowMs - instantMs(item.run.sent_at), 0);
  const oldest = Math.max(1, ...entries.map(ageMs));
  return (
    <ol aria-label="In line">
      {entries.map((item, place) => (
        <li key={item.run.run_id} className="grid h-8 grid-cols-[2rem_minmax(0,10rem)_minmax(0,1fr)] items-center gap-x-2.5 border-t border-hairline text-xs">
          <span className="font-mono font-semibold text-muted-foreground tabular-nums">{place + 1}</span>
          <RunName run={openable(item.run)} onOpen={onOpen} />
          <Bar share={ageMs(item) / oldest} item={SINCE_SEND} text={formatMilliseconds(ageMs(item))} />
        </li>
      ))}
    </ol>
  );
}

/** What the sheet shows: the runs of one key, or of the whole limit. */
export interface OpenedKey {
  title: string;
  filter: QueryParams;
}

/** The holders and the line of a key, beside the page. */
export function KeySheet({ limit, opened, onClose, onOpen }: { limit: string; opened: OpenedKey; onClose: () => void; onOpen: (run: RunToOpen) => void }): ReactNode {
  const nowMs = useNow();
  const read = (params: QueryParams) => listLimitRuns(limit, params);
  // Each run that holds or waits for a place is live.
  const holders = usePages<LimitedRun>(['limit-runs', limit], { ...opened.filter, role: 'HOLDS_PLACE', size: 100 }, read, () => true);
  const waiters = usePages<LimitedRun>(['limit-runs', limit], { ...opened.filter, role: 'WAITS_FOR_PLACE', size: 100 }, read, () => true);
  const part = (title: string, pages: typeof holders, rows: ReactNode): ReactNode => (
    <section className="flex flex-col gap-1.5" aria-label={title}>
      <h3 className="text-sm font-semibold">{title}</h3>
      <ListStates isLoading={pages.isLoading} error={pages.error} count={pages.entries.length} emptyText="none" hasMore={pages.hasMore} isLoadingMore={pages.isLoadingMore} onLoadMore={pages.loadMore} onRetry={pages.refetch}>
        {rows}
      </ListStates>
    </section>
  );
  return (
    <Dialog open onOpenChange={isOpen => !isOpen && onClose()}>
      <DialogContent className="top-0 right-0 left-auto h-dvh max-h-dvh max-w-xl translate-x-0 translate-y-0 rounded-none rounded-l-2xl">
        <DialogTitle className="pr-8 font-mono break-all">{opened.title}</DialogTitle>
        <DialogDescription className="font-mono text-xs">{limit}</DialogDescription>
        <Key items={[HELD, COOLING, SINCE_SEND]} />
        {part(
          'Places',
          holders,
          <ul aria-label="Holders">
            {holders.entries.map(item => (
              <Holder key={item.run.run_id} item={item} nowMs={nowMs} onOpen={onOpen} />
            ))}
          </ul>
        )}
        {part('In line', waiters, <Waiters entries={waiters.entries} nowMs={nowMs} onOpen={onOpen} />)}
      </DialogContent>
    </Dialog>
  );
}
