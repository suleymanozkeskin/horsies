// Code-based route tree. The base path comes from the injected deployment
// config, so the same bundle works mounted anywhere. Each page is one view of
// the v9 reads.

import type { ReactNode } from 'react';

import { createRootRoute, createRoute, createRouter } from '@tanstack/react-router';

import { AppShell } from '@/components/app-shell';
import { DurableFunctionsView } from '@/components/views/durable-functions-view';
import { HealthView } from '@/components/views/health-view';
import { QuarantinesView } from '@/components/views/quarantines-view';
import { RunLimitsView } from '@/components/views/run-limits-view';
import { RunsView } from '@/components/views/runs-view';
import { SchedulesView } from '@/components/views/schedules-view';
import { TasksView } from '@/components/views/tasks-view';
import { WorkersView } from '@/components/views/workers-view';
import { uiConfig } from '@/lib/config';

const rootRoute = createRootRoute({ component: AppShell });

const route = <Path extends string>(path: Path, component: () => ReactNode) =>
  createRoute({ getParentRoute: () => rootRoute, path, component });

const routeTree = rootRoute.addChildren([
  route('/', TasksView),
  route('/workflows', DurableFunctionsView),
  route('/quarantines', QuarantinesView),
  route('/run-limits', RunLimitsView),
  route('/schedules', SchedulesView),
  route('/runs', RunsView),
  route('/workers', WorkersView),
  route('/health', HealthView),
]);

export const router = createRouter({
  routeTree,
  basepath: uiConfig.basePath,
  defaultPreload: false,
});

declare module '@tanstack/react-router' {
  interface Register {
    router: typeof router;
  }
}
