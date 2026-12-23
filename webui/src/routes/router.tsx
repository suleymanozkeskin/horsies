// Code-based route tree. The base path comes from the injected deployment
// config, so the same bundle works mounted anywhere. Each page is one view of
// the v9 reads.

import type { ReactNode } from 'react';

import {
  createRootRoute,
  createRoute,
  createRouter,
  redirect,
  type RouteComponent,
  type RouterHistory,
} from '@tanstack/react-router';

import { AppShell } from '@/components/app-shell';
import { HealthView } from '@/components/views/health-view';
import { RunLimitsView } from '@/components/views/run-limits-view';
import { SchedulesView } from '@/components/views/schedules-view';
import { TasksView } from '@/components/views/tasks-view';
import { WorkerView } from '@/components/views/worker-view';
import { WorkersView } from '@/components/views/workers-view';
import { WorkflowsView } from '@/components/views/workflows-view';
import { uiConfig } from '@/lib/config';
import { PAGE_OF_KIND, runKindOf, type RunPage } from '@/lib/run-address';

/** The router of the page. `shell` draws what stands around each page. With
 * no `history` the router follows the address of the browser. */
export function createPageRouter({ shell, history }: { shell: RouteComponent; history?: RouterHistory }) {
  const rootRoute = createRootRoute({ component: shell });

  const page = <Path extends string>(path: Path, component: () => ReactNode) =>
    createRoute({ getParentRoute: () => rootRoute, path, component });

  // A page whose list opens runs has one more address: `<path>/<run id>`. It
  // draws no component: the page reads the id and draws the run itself, so
  // its list stays mounted.
  const runPage = <Path extends RunPage>(path: Path, component: () => ReactNode) => {
    const list = page(path, component);
    return list.addChildren([createRoute({ getParentRoute: () => list, path: '$runId' })]);
  };

  const start = createRoute({
    getParentRoute: () => rootRoute,
    path: '/',
    beforeLoad: () => {
      throw redirect({ to: '/tasks', replace: true });
    },
  });

  // The address of a run outside its page (`runHref`): it leads to the page of
  // the kind of the run. A text that is no run id leads to the task runs, which
  // say so.
  const anyRun = createRoute({
    getParentRoute: () => rootRoute,
    path: '/runs/$runId',
    beforeLoad: ({ params: { runId } }) => {
      const page = PAGE_OF_KIND[runKindOf(runId) ?? 'TASK_RUN'];
      throw redirect({ to: `${page}/$runId`, params: { runId }, replace: true });
    },
  });

  return createRouter({
    routeTree: rootRoute.addChildren([
      start,
      runPage('/tasks', TasksView),
      runPage('/workflows', WorkflowsView),
      runPage('/run-limits', RunLimitsView),
      runPage('/schedules', SchedulesView),
      anyRun,
      page('/workers', WorkersView),
      page('/workers/$workerId', WorkerView),
      page('/health', HealthView),
    ]),
    basepath: uiConfig.basePath,
    defaultPreload: false,
    ...(history === undefined ? {} : { history }),
  });
}

export const router = createPageRouter({ shell: AppShell });

declare module '@tanstack/react-router' {
  interface Register {
    router: typeof router;
  }
}
