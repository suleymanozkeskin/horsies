import { useInfiniteQuery } from '@tanstack/react-query';

import type { TopicKey } from '@/lib/feed-concerns';
import type { QueryParams } from '@/lib/http';
import type { Page } from '@/types/api';

/** How often a list asks again while it is open. */
export const LIST_REFRESH_MS = 10_000;

/**
 * A cursor-paged list: the first page, and `fetchNextPage` for the page after
 * the cursor of the last one. `filters` are the query values of the route;
 * `after` is the only value the hook sets.
 */
export function usePages<T>(
  key: TopicKey,
  filters: QueryParams,
  read: (params: QueryParams) => Promise<Page<T>>
) {
  const query = useInfiniteQuery({
    queryKey: [...key, filters],
    queryFn: ({ pageParam }) => read({ ...filters, after: pageParam }),
    initialPageParam: null as string | null,
    getNextPageParam: last => (last.has_more ? last.next_cursor : undefined),
    refetchInterval: LIST_REFRESH_MS,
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
