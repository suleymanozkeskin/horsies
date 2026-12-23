import { usePages, type PagesRead } from '@/hooks/use-pages';
import { listQuarantines } from '@/services/api';
import type { Quarantine } from '@/types/api';

/** The quarantined runs of one page, which the number on the tab counts. */
export const QUARANTINE_ROWS = 100;

/** The quarantined runs of the workflow `name`; `null`: of every workflow. The
 * tab and the list share one answer. */
export const useQuarantines = (name: string | null, enabled = true): PagesRead<Quarantine> =>
  usePages<Quarantine>(
    ['quarantines'],
    { workflow_name: name, size: QUARANTINE_ROWS },
    listQuarantines,
    // A run enters and leaves a quarantine with an event, so there is no timer.
    () => false,
    { enabled }
  );
