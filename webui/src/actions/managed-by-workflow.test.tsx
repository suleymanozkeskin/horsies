import {
  createMemoryHistory,
  createRootRoute,
  createRoute,
  createRouter,
  Outlet,
  RouterProvider,
} from '@tanstack/react-router';
import { render, screen, waitFor } from '@testing-library/react';
import { describe, expect, it } from 'vitest';

import { TaskActionBar } from '@/actions/action-bar';
import { CapabilityProvider } from '@/actions/capability';
import type { EntityActionControls } from '@/actions/use-entity-action';
import type { TaskActionsView } from '@/actions/use-task-actions';
import { validateWorkflowSearch } from '@/routes/search';
import type { MonitoringMeta } from '@/types/meta';
import type { TaskDetail } from '@/types/tasks';

const META: MonitoringMeta = {
  horsies_version: '0.3.1',
  base_path: '/',
  actions: 'ENABLED',
  can_act: true,
  schema_version: 14,
  expected_schema_version: 14,
  schema_compatible: true,
  schema_state: 'MATCH',
  actions_disabled_reason: null,
  trace_link_template: null,
};

const IDLE_CONTROLS: EntityActionControls = {
  state: { phase: 'idle' },
  busy: false,
  pending: null,
  boostInterval: false,
  begin: () => {},
  dismiss: () => {},
  confirm: () => {},
};

function workflowBoundTask(
  overrides: Partial<Pick<TaskDetail, 'workflow_id' | 'workflow_node_index'>>
): TaskDetail {
  return {
    task_row: {
      task_id: 't1',
      status: 'FAILED',
      error_code: null,
      failed_reason: null,
      retry_count: 0,
      max_retries: 3,
      enqueued_at: null,
      started_at: null,
      completed_at: null,
      failed_at: null,
      queue_seconds: null,
      execution_seconds: null,
      worker_hostname: null,
      good_until: null,
      trace_id: null,
    },
    task_name: 'demo',
    queue: 'default',
    priority: 0,
    task_origin: 'GRAPH_NODE',
    error_category: null,
    attempts: [],
    workflow_id: null,
    workflow_node_index: null,
    ...overrides,
  };
}

/** `Link` needs router context, so the bar is mounted as a route component. */
async function renderBar(
  detail: TaskDetail,
  cancel: TaskActionsView['cancel'] = { shown: false }
): Promise<void> {
  const view: TaskActionsView = {
    detail,
    isLoading: false,
    isError: false,
    controls: IDLE_CONTROLS,
    cancel,
  };
  const rootRoute = createRootRoute({ component: () => <Outlet /> });
  const indexRoute = createRoute({
    getParentRoute: () => rootRoute,
    path: '/',
    component: () => (
      <CapabilityProvider meta={META}>
        <TaskActionBar view={view} />
      </CapabilityProvider>
    ),
  });
  const workflowsRoute = createRoute({
    getParentRoute: () => rootRoute,
    path: '/workflows',
    validateSearch: validateWorkflowSearch,
    component: () => null,
  });
  const router = createRouter({
    routeTree: rootRoute.addChildren([indexRoute, workflowsRoute]),
    history: createMemoryHistory({ initialEntries: ['/'] }),
  });
  render(<RouterProvider router={router} />);
  if (detail.task_origin !== 'PLAIN') {
    await screen.findByText(/Managed by workflow/);
    return;
  }
  await waitFor(() => {
    expect(document.querySelector('.flex-wrap')).not.toBeNull();
  });
}

describe('workflow-bound task note', () => {
  it('deep-links to the owning run and the node', async () => {
    await renderBar(
      workflowBoundTask({ workflow_id: 'abcdef1234', workflow_node_index: 4 })
    );

    const link = screen.getByRole('link');
    expect(link.getAttribute('href')).toBe('/workflows?run=abcdef1234&node=4');
    expect(link.textContent).toBe('abcdef1234'.slice(0, 8));
  });

  it('links to node 0 — node_index is zero-based, not falsy-absent', async () => {
    await renderBar(
      workflowBoundTask({ workflow_id: 'abcdef1234', workflow_node_index: 0 })
    );

    expect(screen.getByRole('link').getAttribute('href')).toBe(
      '/workflows?run=abcdef1234&node=0'
    );
  });

  it('links to the run alone when the node index is absent', async () => {
    await renderBar(
      workflowBoundTask({ workflow_id: 'abcdef1234', workflow_node_index: null })
    );

    expect(screen.getByRole('link').getAttribute('href')).toBe(
      '/workflows?run=abcdef1234'
    );
  });

  it('degrades to a plain note when the server supplies no reference', async () => {
    await renderBar(workflowBoundTask({ workflow_id: null }));

    expect(screen.queryByRole('link')).toBeNull();
    expect(screen.getByText('Managed by workflow.')).toBeTruthy();
  });

  it('never renders task actions on a workflow-bound row', async () => {
    await renderBar(
      workflowBoundTask({ workflow_id: 'abcdef1234', workflow_node_index: 1 })
    );

    expect(screen.queryByRole('button', { name: /cancel/i })).toBeNull();
    expect(screen.queryByRole('button', { name: /retry/i })).toBeNull();
  });
});

describe('task actions on a standalone row', () => {
  it('offers Cancel and no Retry for a pending task', async () => {
    const detail = workflowBoundTask({});
    await renderBar(
      {
        ...detail,
        task_origin: 'PLAIN',
        task_row: { ...detail.task_row, status: 'PENDING' },
      },
      { shown: true, enabled: true }
    );

    expect(screen.getByRole('button', { name: /cancel/i })).toBeTruthy();
    expect(screen.queryByRole('button', { name: /retry/i })).toBeNull();
  });

  it('offers no button for a failed task', async () => {
    const detail = workflowBoundTask({});
    await renderBar({ ...detail, task_origin: 'PLAIN' });

    expect(screen.queryByRole('button')).toBeNull();
  });
});
