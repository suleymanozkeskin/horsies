// Pieces that every view shares: the list states, the key of a drawing, a
// short id, and the chip of a state.

import type { CSSProperties, ReactNode } from 'react';

import { ErrorState } from '@/components/views/error-state';
import { Button } from '@/components/ui/button';
import { Hint } from '@/components/ui/hint';
import { ApiError } from '@/lib/http';
import { statusColorVar, statusLabel, type ChipState } from '@/lib/status-utils';
import { cn } from '@/lib/utils';

/** The text of a failed read. A refusal shows its closed code and detail. */
export function errorText(error: unknown): string {
  if (error instanceof ApiError) {
    return `${error.code ?? `HTTP ${error.status}`}: ${error.detail ?? 'no detail'}`;
  }
  return 'The request could not be sent.';
}

/** A dot and a label. The dot is the mark; the hint says what it means. */
export function Chip({ label, color, hint }: { label: string; color: string; hint: string }): ReactNode {
  return (
    <Hint
      text={hint}
      className="inline-flex items-center gap-1.5 rounded-full border border-hairline-strong px-2 py-0.5 text-xs font-medium"
    >
      <span className="size-2 rounded-full" style={{ background: color }} aria-hidden />
      {label}
    </Hint>
  );
}

/** The state of a run as a chip. */
export function StateChip({ state, hint }: { state: ChipState; hint?: string }): ReactNode {
  return <Chip label={statusLabel(state)} color={statusColorVar(state)} hint={hint ?? 'The state of the run.'} />;
}

/** How many characters of an id tell it from the ids of other runs. */
const ID_TAIL_CHARACTERS = 8;

/** The kind prefix of a run id and its last 8 characters: `wr_…7hmq4M-A`. The
 * characters after the prefix hold the format and the time, so runs of the
 * same weeks share them. */
export function shortIdText(id: string): string {
  return `${id.slice(0, id.indexOf('_') + 1)}…${id.slice(-ID_TAIL_CHARACTERS)}`;
}

/** A run id, short; the whole id is its hint. */
export function ShortId({ id }: { id: string }): ReactNode {
  return (
    <Hint text={id}>
      <span className="font-mono text-xs">{shortIdText(id)}</span>
    </Hint>
  );
}

/** One entry of a key: a swatch and the words for it, with a hint. */
export interface KeyItem {
  label: string;
  /** A number that the key shows after the words. */
  value?: string;
  color: string;
  hint: string;
  /** `outline` draws an empty box: a free place, a step that did not start.
   * `hatched` draws stripes: a step that never runs. `line` and `dashed line`
   * draw an edge of a graph. */
  style?: 'solid' | 'outline' | 'hatched' | 'line' | 'dashed line';
  /** The form of a mark that is no bar. `bold text` is a look of the names. */
  shape?: 'dot' | 'diamond' | 'bold text';
}

/** The look of a mark and of its swatch in the key: the same for both. */
export function markStyle(item: KeyItem): CSSProperties {
  const style = item.style ?? 'solid';
  switch (style) {
    case 'solid':
      return { background: item.color };
    case 'outline':
      return { border: `1.5px solid ${item.color}` };
    case 'hatched':
      return {
        background: `repeating-linear-gradient(135deg, ${item.color} 0 2px, transparent 2px 4px)`,
      };
    case 'line':
      return { background: `linear-gradient(${item.color}, ${item.color}) center / 100% 2px no-repeat` };
    case 'dashed line':
      return {
        background: `repeating-linear-gradient(90deg, ${item.color} 0 4px, transparent 4px 6px) center / 100% 2px no-repeat`,
      };
  }
}

/** The key of a drawing. Every mark of the drawing has an entry here. */
export function Key({ items }: { items: KeyItem[] }): ReactNode {
  return (
    <ul className="flex flex-wrap gap-x-4 gap-y-1 text-xs text-muted-foreground" aria-label="Key">
      {items.map(item => (
        <li key={item.label}>
          <Hint text={item.hint} className="inline-flex items-center gap-1.5">
            {item.shape === 'bold text' ? (
              <b aria-hidden>Aa</b>
            ) : (
              <span
                className={cn(
                  'inline-block',
                  item.shape === undefined && 'size-2.5 rounded-sm',
                  item.shape === 'dot' && 'size-2.5 rounded-full',
                  item.shape === 'diamond' && 'size-2 rotate-45'
                )}
                style={markStyle(item)}
                aria-hidden
              />
            )}
            {item.label}
            {item.value !== undefined && <span className="font-mono tabular-nums">{item.value}</span>}
          </Hint>
        </li>
      ))}
    </ul>
  );
}

/** The states of a list that has not shown rows yet, and the footer of one that has. */
export function ListStates({
  isLoading,
  error,
  count,
  emptyText,
  hasMore,
  isLoadingMore,
  onLoadMore,
  onRetry,
  children,
}: {
  isLoading: boolean;
  error: unknown;
  count: number;
  emptyText: string;
  hasMore: boolean;
  isLoadingMore: boolean;
  onLoadMore: () => void;
  onRetry: () => void;
  children: ReactNode;
}): ReactNode {
  if (error !== null && error !== undefined) {
    return <ErrorState message={errorText(error)} onRetry={onRetry} />;
  }
  if (isLoading) {
    return <p className="p-4 text-sm text-muted-foreground">Loading…</p>;
  }
  if (count === 0) {
    return <p className="p-4 text-sm text-muted-foreground">{emptyText}</p>;
  }
  return (
    <>
      {children}
      {hasMore && (
        <div className="flex justify-center p-3">
          <Button variant="outline" size="sm" onClick={onLoadMore} disabled={isLoadingMore}>
            {isLoadingMore ? 'Loading…' : 'Load more'}
          </Button>
        </div>
      )}
    </>
  );
}
