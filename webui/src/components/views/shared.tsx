// Pieces that every view shares: the list states, the key of a drawing, a
// short id, and the chip of a state.

import type { ReactNode } from 'react';

import { ErrorState } from '@/components/views/error-state';
import { Button } from '@/components/ui/button';
import { Hint } from '@/components/ui/hint';
import { ApiError } from '@/lib/http';
import { statusColorVar, statusLabel } from '@/lib/status-utils';

/** The text of a failed read. A refusal shows its closed code and detail. */
export function errorText(error: unknown): string {
  if (error instanceof ApiError) {
    return `${error.code ?? `HTTP ${error.status}`}: ${error.detail ?? 'no detail'}`;
  }
  return 'The request could not be sent.';
}

/** A state as a dot and a label. The dot is the mark; its hint says what it means. */
export function StateChip({ state, hint }: { state: string; hint?: string }): ReactNode {
  const chip = (
    <span className="inline-flex items-center gap-1.5 rounded-full border border-hairline-strong px-2 py-0.5 text-xs font-medium">
      <span
        className="size-2 rounded-full"
        style={{ background: statusColorVar(state) }}
        aria-hidden
      />
      {statusLabel(state)}
    </span>
  );
  return hint === undefined ? chip : <Hint text={hint}>{chip}</Hint>;
}

/** The first 8 characters of an id; the whole id is its hint. */
export function ShortId({ id }: { id: string }): ReactNode {
  return (
    <Hint text={id}>
      <span className="font-mono text-xs">{id.slice(0, 8)}</span>
    </Hint>
  );
}

/** One entry of a key: a swatch and the words for it, with a hint. */
export interface KeyItem {
  label: string;
  color: string;
  hint: string;
  /** `outline` draws the swatch as an empty box: a free place, a missing fact. */
  style?: 'solid' | 'outline';
}

/** The key of a drawing. Every mark of the drawing has an entry here. */
export function Key({ items }: { items: KeyItem[] }): ReactNode {
  return (
    <ul className="flex flex-wrap gap-x-4 gap-y-1 text-xs text-muted-foreground" aria-label="Key">
      {items.map(item => (
        <li key={item.label}>
          <Hint text={item.hint} className="inline-flex items-center gap-1.5">
            <span
              className="inline-block size-2.5 rounded-sm"
              style={
                item.style === 'outline'
                  ? { border: `1.5px solid ${item.color}` }
                  : { background: item.color }
              }
              aria-hidden
            />
            {item.label}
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
