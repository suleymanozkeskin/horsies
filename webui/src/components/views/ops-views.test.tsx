import { fireEvent, screen, waitFor } from '@testing-library/react';
import { afterEach, describe, expect, it, vi } from 'vitest';

import { DurableFunctionsView } from '@/components/views/durable-functions-view';
import { HealthView } from '@/components/views/health-view';
import { QuarantinesView } from '@/components/views/quarantines-view';
import { LimitRunsPanel, RunLimitsView } from '@/components/views/run-limits-view';
import { relationFilters, RunDetailView } from '@/components/views/run-detail-view';
import type { RunToOpen } from '@/components/views/run-trail';
import { runFilters, RunsView } from '@/components/views/runs-view';
import { TasksView } from '@/components/views/tasks-view';
import { WorkersView } from '@/components/views/workers-view';
import {
  healthChecks,
  limitedRuns,
  meta,
  quarantines,
  runLimits,
  runSummary,
  taskEntry,
  workers,
  workflowEntry,
} from '@/test/fixtures';
import { calledUrls, renderWithQueries, stubServer } from '@/test/render';
import { completedTask, limitRunsPage, quarantinedDurableRun } from '@/test/server-views';

const page = <T,>(entries: T[]) => ({
  entries,
  next_cursor: null,
  has_more: false,
  position: 'fp_x',
  scan_limit_reached: false,
});

afterEach(() => {
  vi.unstubAllGlobals();
});

describe('the health view', () => {
  it('draws one tile for each check and shows a failing check in words at once', async () => {
    stubServer({ '/health': { checks: healthChecks } });
    renderWithQueries(<HealthView />);

    expect(await screen.findByLabelText('Feed readers: failing')).toBeTruthy();
    expect(screen.getAllByRole('listitem')).toHaveLength(healthChecks.length + 2);
    expect(screen.getByText('reader audit is 900 positions behind')).toBeTruthy();
    expect(screen.getByText('1 failing')).toBeTruthy();
    expect(screen.getAllByRole('img', { name: 'passing' })).toHaveLength(6);
  });

  it('shows the failure of a read, never an all-pass page', async () => {
    vi.stubGlobal(
      'fetch',
      vi.fn(async () => new Response(JSON.stringify({ code: 'READ_FAILED', detail: 'broken' }), { status: 500 }))
    );
    renderWithQueries(<HealthView />);

    expect(await screen.findByRole('alert')).toBeTruthy();
    expect(screen.queryByText('all checks pass')).toBeNull();
  });
});

describe('the runs view', () => {
  it('sends only the filters that the chosen list takes', () => {
    expect(runFilters('LIVE_TASK_RUNS', 'job', 'FAILED')).toEqual({
      list: 'LIVE_TASK_RUNS',
      size: 100,
      task_name: 'job',
      end: null,
    });
    expect(runFilters('NOT_COMPLETED_WORKFLOW_RUNS', 'flow', 'FAILED')).toEqual({
      list: 'NOT_COMPLETED_WORKFLOW_RUNS',
      size: 100,
      workflow_name: 'flow',
      end: 'FAILED',
    });
    expect(runFilters('QUARANTINED', '', 'FAILED').end).toBeNull();
  });

  it('lists the runs of a list and asks the next list when its button is pressed', async () => {
    const server = stubServer({ '/runs': page([runSummary]) });
    renderWithQueries(<RunsView />);

    expect(await screen.findByText('send_invoice')).toBeTruthy();
    fireEvent.click(screen.getByText('Quarantined'));

    await waitFor(() =>
      expect(calledUrls(server).some(url => url.includes('list=QUARANTINED'))).toBe(true)
    );
    expect(calledUrls(server)[0]).toContain('list=TASK_RUNS');
  });
});

describe('the run detail', () => {
  const workflowRun: RunToOpen = { kind: 'WORKFLOW_RUN', runId: quarantinedDurableRun.run.workflow_run_id, label: 'claim_flow' };
  const taskRun: RunToOpen = { kind: 'TASK_RUN', runId: completedTask.run.task_run_id, label: 'send_invoice' };
  const routes = {
    '/runs': page([]),
    [`/workflows/${workflowRun.runId}`]: quarantinedDurableRun,
    [`/tasks/${taskRun.runId}`]: completedTask,
  };

  it('names the run as `of` and a rerun list also names its kind', () => {
    const relations = {
      list: 'RERUNS_OF' as const,
      label: 'Reruns',
      emptyText: '',
    };
    expect(relationFilters(relations, workflowRun)).toEqual({
      list: 'RERUNS_OF',
      of: workflowRun.runId,
      of_kind: 'WORKFLOW_RUN',
      size: 100,
    });
    expect(relationFilters({ ...relations, list: 'STEPS_OF' }, workflowRun).of_kind).toBeNull();
  });

  it('shows the facts of a workflow run, and asks its steps, its child runs and its reruns', async () => {
    const server = stubServer(routes);
    renderWithQueries(<RunDetailView run={workflowRun} trail={[workflowRun]} onTrail={() => undefined} />);

    expect(await screen.findByLabelText('Workflow run detail')).toBeTruthy();
    expect(await screen.findByText('This run has no task or child run step.')).toBeTruthy();
    const urls = calledUrls(server);
    for (const list of ['STEPS_OF', 'CHILDREN_OF', 'RERUNS_OF']) {
      expect(urls.some(url => url.includes(`list=${list}`) && url.includes(`of=${workflowRun.runId}`))).toBe(true);
    }
    expect(urls.some(url => url.includes('list=RERUNS_OF') && url.includes('of_kind=WORKFLOW_RUN'))).toBe(true);
  });

  it('shows the facts of a task run, asks only its reruns, and opens a related run', async () => {
    const child = { ...runSummary, run_id: 'tr_rerun-job', name: 'rerun_job' };
    const server = stubServer({ ...routes, '/runs': page([child]) });
    const trails: RunToOpen[][] = [];
    renderWithQueries(<RunDetailView run={taskRun} trail={[taskRun]} onTrail={trail => trails.push(trail)} />);

    expect(await screen.findByLabelText('Task run detail')).toBeTruthy();
    fireEvent.click(await screen.findByText('Open rerun_job'));

    expect(trails).toEqual([[taskRun, { kind: 'TASK_RUN', runId: child.run_id, label: child.name }]]);
    const lists = calledUrls(server).filter(url => url.includes('list='));
    expect(lists.every(url => url.includes('list=RERUNS_OF') && url.includes('of_kind=TASK_RUN'))).toBe(true);
  });

  it.each([
    ['the task runs', TasksView, { '/tasks': page([taskEntry]) }, 'send_invoice'],
    ['the workflow runs', DurableFunctionsView, { '/workflows': page([workflowEntry]) }, 'onboarding'],
    ['the run lists', RunsView, { '/runs': page([runSummary]) }, 'send_invoice'],
    ['the quarantines', QuarantinesView, { '/quarantines': page(quarantines.slice(0, 1)) }, 'onboarding'],
  ])('opens a run of %s in its place, and leads back to the list with its state', async (_, View, answers, name) => {
    stubServer({ '/runs': page([]), '/workflows/': quarantinedDurableRun, '/tasks/': completedTask, ...answers });
    renderWithQueries(<View />);

    fireEvent.click(await screen.findByRole('button', { name }));
    expect(screen.getByRole('button', { name: 'Back to the list' })).toBeTruthy();
    expect(screen.queryByRole('button', { name })).toBeNull();

    fireEvent.click(screen.getByRole('button', { name: 'Back to the list' }));
    expect(screen.getByRole('button', { name })).toBeTruthy();
    expect(screen.queryByRole('button', { name: 'Back to the list' })).toBeNull();
  });
});

describe('the run limit holders', () => {
  it('lists the holders and the waiters of a limit with their standing', async () => {
    stubServer({ '/run-limits/per_customer/runs': page(limitedRuns) });
    renderWithQueries(<LimitRunsPanel name="per_customer" />);

    expect(await screen.findByText('place 1')).toBeTruthy();
    expect(screen.getByText('arrival 9')).toBeTruthy();
    expect(screen.getByLabelText('Key')).toBeTruthy();
    expect(screen.queryByRole('note')).toBeNull();
  });

  // guarantee: E05p
  it('warns next to a place that a quarantined run holds', async () => {
    stubServer({ '/run-limits/per_customer/runs': limitRunsPage });
    renderWithQueries(<LimitRunsPanel name="per_customer" />);

    expect((await screen.findByRole('note')).textContent).toBe('limit place held by a quarantined run');
  });

  it('opens the panel of the limit that its name selects', async () => {
    const server = stubServer({
      '/run-limits': page(runLimits),
      '/run-limits/per_customer/runs': page(limitedRuns),
    });
    renderWithQueries(<RunLimitsView />);

    fireEvent.click(await screen.findByText('per_customer'));

    expect(await screen.findByLabelText('Runs of per_customer')).toBeTruthy();
    expect(calledUrls(server).some(url => url.includes('/run-limits/per_customer/runs'))).toBe(true);
  });
});

describe('the drain button of the workers view', () => {
  it('shows for a live worker only, and sends the drain of that worker', async () => {
    const calls: string[] = [];
    vi.stubGlobal(
      'fetch',
      vi.fn(async (url: string, init?: RequestInit) => {
        calls.push(`${init?.method ?? 'GET'} ${url}`);
        const path = url.split('?')[0] ?? url;
        const answer = path.endsWith('/drain')
          ? { command_id: 'c', outcome: 'APPLIED', at: null, state: null }
          : path.endsWith('/workers')
            ? { workers, database_time: '2026-12-12T10:00:00.000000Z' }
            : path.endsWith('/queues')
              ? []
              : meta;
        return new Response(JSON.stringify(answer), { status: 200 });
      })
    );
    renderWithQueries(<WorkersView />);

    await screen.findByLabelText('Worker 6');
    expect(await screen.findAllByText('Drain worker')).toHaveLength(1);
    fireEvent.click(await screen.findByText('Drain worker'));
    fireEvent.change(screen.getByLabelText('Reason for Drain worker'), { target: { value: 'restart' } });
    fireEvent.click(screen.getByText('Confirm Drain worker'));

    await waitFor(() => expect(calls.some(call => call.startsWith('POST') && call.endsWith('/workers/6/drain'))).toBe(true));
  });
});
