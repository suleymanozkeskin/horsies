import { fireEvent, screen, waitFor } from '@testing-library/react';
import { afterEach, describe, expect, it, vi } from 'vitest';

import { DurableFunctionsView, stallLine } from '@/components/views/durable-functions-view';
import { QuarantinesView, reasonCounts } from '@/components/views/quarantines-view';
import { RunLimitsView } from '@/components/views/run-limits-view';
import { SchedulesView } from '@/components/views/schedules-view';
import { TasksView, valueText } from '@/components/views/tasks-view';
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
    expect(screen.getByRole('img', { name: '2 attempts' })).toBeTruthy();
    expect(screen.getByText('erased: the key of its run tree was destroyed')).toBeTruthy();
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

    fireEvent.click(await screen.findByText('onboarding v3'));

    expect(await screen.findByLabelText('Workflow run detail')).toBeTruthy();
    expect(screen.getByText(/Quarantined: journal mismatch/)).toBeTruthy();
    expect(screen.getByRole('img', { name: '2 steps' })).toBeTruthy();
    expect(screen.getByLabelText('Key')).toBeTruthy();
    expect(screen.getByText('No wake-up is queued.')).toBeTruthy();
  });

  it('filters by form through the query of the route', async () => {
    const server = stubServer({ '/workflows': page([workflowEntry]) });
    renderWithQueries(<DurableFunctionsView />);
    await screen.findByText('onboarding v3');

    fireEvent.change(screen.getByLabelText('form'), { target: { value: 'GRAPH' } });

    await waitFor(() => expect(calledUrls(server).some(url => url.includes('form=GRAPH'))).toBe(true));
  });

  it('names the reason that a run does not move, or nothing when it moves', () => {
    const run = workflowDetail.run;
    expect(stallLine(run)).toContain('journal mismatch');
    expect(stallLine({ ...run, quarantine_reason: null, pause_reason: 'OPERATOR' })).toContain('Paused by operator');
    expect(stallLine({ ...run, quarantine_reason: null, limit_place: 'WAITS_FOR_PLACE' })).toContain('run limit');
    expect(stallLine({ ...run, quarantine_reason: null })).toBeNull();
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
    expect(screen.getByText(/1 serving, 1 draining, 0 killed/)).toBeTruthy();
  });

  it('gives each liveness its chip and its words', () => {
    expect(livenessChip({ kind: 'live' }).state).toBe('ACTIVE');
    expect(livenessChip({ kind: 'draining', requested_at: '2026-12-12T10:00:00Z' }).hint).toContain('drain');
    expect(livenessChip({ kind: 'dead', dead_at: '2026-12-12T10:00:00Z' }).state).toBe('FAILED');
    expect(livenessChip({ kind: 'reaped', reaped_at: '2026-12-12T10:00:00Z' }).state).toBe('ENDED');
  });
});
