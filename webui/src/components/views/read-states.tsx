// What a part of the page shows for its read: the shape of the rows while the
// first answer is not here, the failure of the first read, the last answer with
// its age when a later read failed, and one noun for an answer with no rows.

import type { ReactNode } from 'react';

import { Button } from '@/components/ui/button';
import { Hint } from '@/components/ui/hint';
import { ErrorState } from '@/components/views/error-state';
import { errorText } from '@/components/views/shared';
import { useNow } from '@/hooks/use-now';
import type { PagesRead } from '@/hooks/use-pages';
import { formatMilliseconds } from '@/lib/format-duration';

/** The widths of the name and of the value of each row, in percent. */
const ROW_SHAPES = [
  [44, 16],
  [32, 18],
  [50, 14],
  [37, 17],
] as const;

export function LoadingRows(): ReactNode {
  return (
    <div role="status" aria-label="loading" className="flex animate-pulse flex-col">
      {ROW_SHAPES.map(([name, value]) => (
        <span key={name} className="flex h-9 items-center gap-3 border-t border-hairline first:border-t-0" aria-hidden>
          <i className="size-3 shrink-0 rounded-sm bg-foreground/10" />
          <i className="h-2.5 rounded-full bg-foreground/10" style={{ width: `${name}%` }} />
          <i className="ml-auto h-2.5 rounded-full bg-foreground/10" style={{ width: `${value}%` }} />
        </span>
      ))}
    </div>
  );
}

const AGE_TICK_MS = 1_000;

/** The rows below it are of the last read that had an answer. */
function OldNote({ readAtMs, error, onRetry }: { readAtMs: number; error: unknown; onRetry: () => void }): ReactNode {
  const nowMs = useNow(AGE_TICK_MS);
  return (
    <div role="alert" className="flex items-center gap-2 text-sm">
      <Hint text={`The last read failed. ${errorText(error)}`} className="inline-flex items-center gap-1.5 text-warning-dark">
        <span className="size-2 rounded-full bg-warning" aria-hidden />
        {formatMilliseconds(Math.max(nowMs - readAtMs, 0))} old
      </Hint>
      <Button variant="outline" size="sm" className="h-7" onClick={onRetry}>
        retry
      </Button>
    </div>
  );
}

/** The members of a query that its states follow from. */
export interface ReadQuery<T> {
  data: T | undefined;
  error: unknown;
  dataUpdatedAt: number;
  refetch: () => unknown;
}

/** The part that `children` draws from the answer of `query`. */
export function ReadPart<T>({ query, children }: { query: ReadQuery<T>; children: (data: T) => ReactNode }): ReactNode {
  const { data, error, dataUpdatedAt } = query;
  const retry = (): void => void query.refetch();
  if (data === undefined) {
    return error === null ? <LoadingRows /> : <ErrorState message={errorText(error)} onRetry={retry} />;
  }
  return (
    <>
      {error !== null && <OldNote readAtMs={dataUpdatedAt} error={error} onRetry={retry} />}
      {children(data)}
    </>
  );
}

/** A filter that is set: what it leaves out, and the way back. */
export interface SetFilter {
  /** `no failed run of print_label` */
  noRows: ReactNode;
  onClear: () => void;
}

/** An answer with no rows. */
export function NoRows({ noun, filter }: { noun: string; filter: SetFilter | null }): ReactNode {
  return (
    <div className="flex items-center gap-3 py-2 text-sm text-muted-foreground">
      {filter === null ? noun : <span className="min-w-0">{filter.noRows}</span>}
      {filter !== null && (
        <Button variant="outline" size="sm" className="ml-auto h-7" onClick={filter.onClear}>
          clear
        </Button>
      )}
    </div>
  );
}

/** A list in pages. `noun` stands for no row, `filter` for no row of a filter. */
export function PagedList<T>({
  pages,
  noun,
  filter = null,
  children,
}: {
  pages: PagesRead<T>;
  noun: string;
  filter?: SetFilter | null;
  children: ReactNode;
}): ReactNode {
  return (
    <ReadPart query={pages.query}>
      {() => (
        <>
          {pages.entries.length === 0 ? <NoRows noun={noun} filter={filter} /> : children}
          {pages.hasMore && (
            <div className="flex justify-center p-3">
              <Button variant="outline" size="sm" onClick={pages.loadMore} disabled={pages.isLoadingMore}>
                {pages.isLoadingMore ? 'loading…' : 'load more'}
              </Button>
            </div>
          )}
        </>
      )}
    </ReadPart>
  );
}
