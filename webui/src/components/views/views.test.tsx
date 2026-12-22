import { fireEvent, screen, waitFor, within } from '@testing-library/react';
import { afterEach, describe, expect, it, vi } from 'vitest';

import { DurableFunctionsView } from '@/components/views/durable-functions-view';
import { QuarantinesView, reasonCounts } from '@/components/views/quarantines-view';
import { RunLimitsView } from '@/components/views/run-limits-view';
import { SchedulesView } from '@/components/views/schedules-view';
import { valueText } from '@/components/views/task-detail';
import { TasksView } from '@/components/views/tasks-view';
import { livenessChip, WorkersView } from '@/components/views/workers-view';
import {
  quarantines,
  runLimits,
  RUN_ID,
  schedules,
  taskDetail,
  taskEntry,
  workers,
  workflowDetail,
  workflowEntry,
} from '@/test/fixtures';
import { calledUrls, renderWithQueries, stubServer } from '@/test/render';
import { workerFacts } from '@/test/server-views';

const page = <T,>(entries: T[]) => ({ entries, next_cursor: null, has_more: false });

afterEach(() => {
  vi.unstubAllGlobals();
});

describe('the task runs view', () => {
  it('lists the runs and opens the detail of the run that a row selects', async () => {
    stubServer({ '/tasks': page([taskEntry]), [`/tasks/${RUN_ID}`]: taskDetail });
    renderWithQueries(<TasksView />);

    fireEvent.click(await screen.findByText('send_invoice'));

    expect(await screen.findByLabelText('Task run detail')).toBeTruthy();
    expect(screen.getByText('42 bytes stored')).toBeTruthy();
    expect(within(screen.getByRole('list', { name: 'Attempts' })).getAllByRole('listitem')).toHaveLength(2);
    expect(screen.getByRole('list', { name: 'Published values' }).textContent).toContain('"pct": 80');
  });

  it('asks only for the live runs when the box is checked', async () => {
    const server = stubServer({ '/tasks': page([taskEntry]) });
    renderWithQueries(<TasksView />);
    await screen.findByText('send_invoice');

    fireEvent.click(screen.getByLabelText('queued and running only'));

    await waitFor(() => expect(calledUrls(server).some(url => url.includes('live_only=true'))).toBe(true));
  });

  it('shows the failure of a read, never an empty list', async () => {
    vi.stubGlobal(
      'fetch',
      vi.fn(async () => new Response(JSON.stringify({ code: 'DATABASE_UNAVAILABLE', detail: 'down' }), { status: 503 }))
    );
    renderWithQueries(<TasksView />);

    expect(await screen.findByRole('alert')).toBeTruthy();
    expect(screen.getByText('DATABASE_UNAVAILABLE: down')).toBeTruthy();
    expect(screen.queryByText('No task run matches.')).toBeNull();
  });

  it('says a value by its size or its erasure, never by the value', () => {
    expect(valueText({ kind: 'stored', bytes: 7 })).toBe('7 bytes stored');
    expect(valueText(null)).toBe('none');
  });
});

describe('the durable functions view', () => {
  it('shows the quarantine of a run in words, with its steps and its key', async () => {
    stubServer({ '/workflows': page([workflowEntry]), [`/workflows/${RUN_ID}`]: workflowDetail });
    renderWithQueries(<DurableFunctionsView />);

    fireEvent.click(await screen.findByRole('button', { name: 'onboarding' }));

    expect(await screen.findByLabelText('Workflow run detail')).toBeTruthy();
    expect(screen.getByText(/Quarantined: journal mismatch/)).toBeTruthy();
    expect(screen.getByRole('list', { name: '2 steps' })).toBeTruthy();
    expect(screen.getByLabelText('Key')).toBeTruthy();
    expect(screen.getByText('No turn ended yet.')).toBeTruthy();
  });

  it('opens a child run and a task run of a run in its place, and the trail leads back', async () => {
    const childId = 'wr_child-run';
    const step = workflowDetail.steps[1]!;
    const parent = {
      ...workflowDetail,
      steps: [
        { ...step, step_seq: 1, kind: 'CHILD_WORKFLOW', child_workflow_run_id: childId },
        { ...step, step_seq: 2, kind: 'QUEUED_TASK', task_run_id: 'tr_task-run' },
      ],
    };
    const child = { ...workflowDetail, run: { ...workflowDetail.run, workflow_run_id: childId, workflow_name: 'ship_order' } };
    stubServer({
      '/workflows': page([workflowEntry]),
      [`/workflows/${RUN_ID}`]: parent,
      [`/workflows/${childId}`]: child,
      '/tasks/tr_task-run': taskDetail,
    });
    renderWithQueries(<DurableFunctionsView />);
    fireEvent.click(await screen.findByRole('button', { name: 'onboarding' }));

    fireEvent.click(await screen.findByText(/Open child run/));
    expect(await screen.findByRole('heading', { name: 'ship_order' })).toBeTruthy();
    fireEvent.click(screen.getByRole('button', { name: 'onboarding' }));
    expect(await screen.findByRole('heading', { name: 'onboarding' })).toBeTruthy();

    fireEvent.click(await screen.findByText(/Open task run/));
    expect(await screen.findByLabelText('Task run detail')).toBeTruthy();
  });

  it('filters by form through the query of the route', async () => {
    const server = stubServer({ '/workflows': page([workflowEntry]) });
    renderWithQueries(<DurableFunctionsView />);
    await screen.findByRole('button', { name: 'onboarding' });

    fireEvent.change(screen.getByLabelText('form'), { target: { value: 'GRAPH' } });

    await waitFor(() => expect(calledUrls(server).some(url => url.includes('form=GRAPH'))).toBe(true));
  });
});

describe('the quarantines view', () => {
  it('counts the loaded runs by reason, most first', () => {
    expect(reasonCounts(quarantines)).toEqual([
      { reason: 'JOURNAL_MISMATCH', count: 2 },
      { reason: 'SEGMENT_FULL', count: 1 },
    ]);
  });

  it('draws one bar per reason and one row per run', async () => {
    stubServer({ '/quarantines': page(quarantines) });
    renderWithQueries(<QuarantinesView />);

    expect(await screen.findByLabelText('Quarantines by reason')).toBeTruthy();
    expect(screen.getAllByRole('row')).toHaveLength(1 + quarantines.length);
    expect(screen.getByText('the segment holds 500 steps')).toBeTruthy();
  });

  it('says that nothing is quarantined', async () => {
    stubServer({ '/quarantines': page([]) });
    renderWithQueries(<QuarantinesView />);

    expect(await screen.findByText('No run is quarantined.')).toBeTruthy();
  });
});

describe('the run limits view', () => {
  it('draws the places of each limit and the wait line of a full one', async () => {
    stubServer({ '/run-limits': page(runLimits) });
    renderWithQueries(<RunLimitsView />);

    expect(await screen.findByText('per_customer')).toBeTruthy();
    expect(screen.getByText('4/4')).toBeTruthy();
    expect(screen.getByText('6 waiting')).toBeTruthy();
    expect(screen.getByText('2/10')).toBeTruthy();
    expect(screen.getByText('1m 0.0s after the take')).toBeTruthy();
    expect(screen.getByText('at the end of the holder')).toBeTruthy();
  });
});

describe('the schedules view', () => {
  it('asks for the data schedules first and shows a paused one as paused', async () => {
    const server = stubServer({ '/schedules': page(schedules) });
    renderWithQueries(<SchedulesView />);

    expect(await screen.findByText('nightly_report')).toBeTruthy();
    expect(screen.getByText('paused')).toBeTruthy();
    expect(calledUrls(server).some(url => url.includes('owner=DATA'))).toBe(true);
  });
});

describe('the workers view', () => {
  it('shows each worker with its liveness, its seats and its child processes', async () => {
    stubServer({
      '/workers': { workers, database_time: '2026-12-12T10:00:00.000000Z' },
      '/queues': [{ queue_name: 'bulk', paused_at: '2026-12-12T10:00:00.000000Z' }],
    });
    renderWithQueries(<WorkersView />);

    expect(await screen.findByLabelText('Worker 7')).toBeTruthy();
    expect(screen.getByRole('img', { name: 'Seats by mode' })).toBeTruthy();
    expect(screen.getByText('9001')).toBeTruthy();
    expect(screen.getByText('This worker wrote no snapshot yet.')).toBeTruthy();
    expect(screen.getByText(/Paused queues: bulk/)).toBeTruthy();
    expect(screen.getByText(/1 serving, 0 closing, 1 draining, 0 killed/)).toBeTruthy();
  });

  it('gives each liveness its chip and its words', () => {
    expect(livenessChip({ kind: 'draining', requested_at: '2026-12-12T10:00:00Z' }).hint).toContain('drain');
    expect(livenessChip({ kind: 'dead', dead_at: '2026-12-12T10:00:00Z' }).hint).toContain('declared the worker dead');
    expect(livenessChip({ kind: 'stopped', stopped_at: '2026-12-12T10:00:00Z' }).hint).toContain('finished its drain');
  });

  it('asks for the stopped and dead workers only when the box is checked', async () => {
    const server = stubServer({ '/workers': workerFacts, '/queues': [] });
    renderWithQueries(<WorkersView />);
    await screen.findByLabelText('Worker 7');
    expect(calledUrls(server).some(url => url.includes('dead=false'))).toBe(true);

    fireEvent.click(screen.getByLabelText('stopped and dead workers too'));

    await waitFor(() => expect(calledUrls(server).some(url => url.includes('dead=true'))).toBe(true));
  });

  it('draws a worker in each liveness and a child process in each state, with its drain clock', async () => {
    stubServer({ '/workers': workerFacts, '/queues': [] });
    renderWithQueries(<WorkersView />);

    for (const worker of workerFacts.workers) {
      const card = await screen.findByLabelText(`Worker ${worker.worker_id}`);
      expect(within(card).getByText(worker.liveness.kind)).toBeTruthy();
    }
    expect(screen.getByText(/1 serving, 1 closing, 1 draining, 1 killed/)).toBeTruthy();
    expect(screen.getByText(/, deadline (in )?\d+/)).toBeTruthy();
  });
});
