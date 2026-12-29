import { useQuery } from '@tanstack/react-query';

import { ApiError } from '@/lib/http';
import { getMeta } from '@/services/api';
import type { Meta } from '@/types/api';

/** Deployment capabilities, fetched once on boot. A 403 is the authorization
 * verdict, not a transient failure, so it is never retried. */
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
      !(queryError instanceof ApiError && queryError.status === 403) &&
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
