import { useQuery } from '@tanstack/react-query';

import { SNAPSHOT_REFRESH_MS } from '@/lib/refresh-timers';
import { getFleet } from '@/services/api';

/** The reading of the whole cluster. The tab of the workers and the panel of
 * the queues share one answer. */
export const useFleet = () => useQuery({ queryKey: ['fleet'], queryFn: getFleet, refetchInterval: SNAPSHOT_REFRESH_MS });
