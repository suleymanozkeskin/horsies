import { useQuery } from '@tanstack/react-query';

import { ApiError } from '@/lib/http';
import { getMeta } from '@/services/api';
import type { Meta } from '@/types/api';

/** The statuses of a verdict that the same request gets again. */
const VERDICTS: ReadonlySet<number> = new Set([403, 421]);

/** Deployment capabilities, fetched once on boot. A 403 (the access) and a 421
 * (the host) are verdicts, not transient failures, so they are never retried. */
export function useMeta(): {
  meta: Meta | undefined;
  isLoading: boolean;
  error: unknown;
  refetch: () => void;
} {
  const { data, isLoading, error, refetch } = useQuery({
    queryKey: ['meta'],
    queryFn: getMeta,
    staleTime: Infinity,
    retry: (failureCount, queryError) =>
      !(queryError instanceof ApiError && VERDICTS.has(queryError.status)) &&
      failureCount < 2,
  });
  return {
    meta: data,
    isLoading,
    error,
    refetch: () => {
      void refetch();
    },
  };
}
