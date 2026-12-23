// The address of a run: `<mount>/runs/<run id>`. The prefix of the id says
// what kind of run it names, so one form of address serves every run, and a
// program that has the id text can write the link itself.

import { uiConfig } from '@/lib/config';
import type { RunKind } from '@/types/api';

/** A page whose list opens runs. A run that is open in it has the address
 * `<page>/<run id>`. */
export type RunPage = '/tasks' | '/workflows' | '/run-limits' | '/schedules';

/** The page that shows a run of each kind. */
export const PAGE_OF_KIND = {
  TASK_RUN: '/tasks',
  WORKFLOW_RUN: '/workflows',
} as const satisfies Record<RunKind, RunPage>;

/** The kind of the run that `runId` names. `null`: the text is no run id. */
export function runKindOf(runId: string): RunKind | null {
  if (runId.startsWith('tr_')) {
    return 'TASK_RUN';
  }
  return runId.startsWith('wr_') ? 'WORKFLOW_RUN' : null;
}

/** The address of the run `runId`, which leads to the page of its kind, under the mount path `basePath`. */
export function runHref(runId: string, basePath: string = uiConfig.basePath): string {
  const mount = basePath === '/' ? '' : basePath;
  return `${mount}/runs/${encodeURIComponent(runId)}`;
}
