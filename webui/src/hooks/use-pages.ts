import { useInfiniteQuery } from '@tanstack/react-query';

import type { TopicKey } from '@/lib/feed-concerns';
import type { QueryParams } from '@/lib/http';
import { LIVE_LIST_REFRESH_MS, whileLive } from '@/lib/refresh-timers';
import type { Page } from '@/types/api';

/** A cursor-paged list as the views read it. */
export interface PagesRead<T> {
  entries: T[];
  isLoading: boolean;
  error: Error | null;
  hasMore: boolean;
  loadMore: () => void;
  isLoadingMore: boolean;
  refetch: () => void;
}

/**
 * A cursor-paged list: the first page, and `fetchNextPage` for the page after
 * the cursor of the last one. `filters` are the query values of the route;
 * `after` is the only value the hook sets. `isLive` says whether an entry shows
 * a run that has not ended: only a list with such an entry has a timer. A list
 * that is not `enabled` asks nothing.
 */
export function usePages<T>(
  key: TopicKey,
  filters: QueryParams,
  read: (params: QueryParams) => Promise<Page<T>>,
  isLive: (entry: T) => boolean,
  { enabled = true }: { enabled?: boolean } = {}
): PagesRead<T> {
  const query = useInfiniteQuery({
    queryKey: [...key, filters],
    queryFn: ({ pageParam }) => read({ ...filters, after: pageParam }),
    enabled,
    initialPageParam: null as string | null,
    getNextPageParam: last => (last.has_more ? last.next_cursor : undefined),
    refetchInterval: ({ state }) =>
      whileLive(
        state.data?.pages.some(page => page.entries.some(isLive)) ?? false,
        LIVE_LIST_REFRESH_MS
      ),
  });
  const entries = query.data?.pages.flatMap(page => page.entries) ?? [];
  return {
    entries,
    isLoading: query.isLoading,
    error: query.error,
    hasMore: query.hasNextPage,
    loadMore: () => {
      void query.fetchNextPage();
    },
    isLoadingMore: query.isFetchingNextPage,
    refetch: () => {
      void query.refetch();
    },
  };
}
