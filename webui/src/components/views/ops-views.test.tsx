import { fireEvent, screen, waitFor } from '@testing-library/react';
import { afterEach, describe, expect, it, vi } from 'vitest';

import { HealthView } from '@/components/views/health-view';
import { LimitRunsPanel, RunLimitsView } from '@/components/views/run-limits-view';
import { runFilters, RunsView } from '@/components/views/runs-view';
import { WorkersView } from '@/components/views/workers-view';
import { healthChecks, limitedRuns, meta, runLimits, runSummary, workers } from '@/test/fixtures';
import { calledUrls, renderWithQueries, stubServer } from '@/test/render';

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

describe('the run limit holders', () => {
  it('lists the holders and the waiters of a limit with their standing', async () => {
    stubServer({ '/run-limits/per_customer/runs': page(limitedRuns) });
    renderWithQueries(<LimitRunsPanel name="per_customer" />);

    expect(await screen.findByText('place 1')).toBeTruthy();
    expect(screen.getByText('arrival 9')).toBeTruthy();
    expect(screen.getByLabelText('Key')).toBeTruthy();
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
