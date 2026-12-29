// The load of a worker over time, drawn from the JSON example that the core
// writes (`test/server-views.ts`).

import { fireEvent, render, screen, within } from '@testing-library/react';
import { afterEach, describe, expect, it, vi } from 'vitest';

import { WorkerLoadCharts, WorkerLoadPanel } from '@/components/views/worker-load';
import { calledUrls, renderWithQueries, stubServer } from '@/test/render';
import { workerLoad } from '@/test/server-views';

afterEach(() => {
  vi.unstubAllGlobals();
});

const chart = (title: string): HTMLElement => screen.getByRole('img', { name: new RegExp(`^${title}, latest:`) });

describe('the charts of a worker', () => {
  it('say the latest values in words', () => {
    render(<WorkerLoadCharts load={workerLoad} />);
    expect(chart('seats').getAttribute('aria-label')).toBe(
      'seats, latest: busy, mean 0, busy, most 0, claimed 1, all seats 7'
    );
    expect(chart('memory').getAttribute('aria-label')).toBe(
      'memory, latest: child processes not measured, worker process 2 MiB'
    );
    expect(chart('CPU').getAttribute('aria-label')).toBe('CPU, latest: child processes 150%, worker process 25%');
  });

  it('draw a line for each run of snapshots, and none for a value that nobody measured', () => {
    render(<WorkerLoadCharts load={workerLoad} />);
    expect(chart('seats').querySelectorAll('[data-series="busy, most"]')).toHaveLength(2);
    expect(chart('memory').querySelectorAll('[data-series="child processes"]')).toHaveLength(0);
  });

  it('have a key entry for each line', () => {
    render(<WorkerLoadCharts load={workerLoad} />);
    const keys = screen.getAllByRole('list', { name: 'Key' });
    const labels = keys.map(key => within(key).getAllByRole('listitem').map(item => item.textContent));
    expect(labels).toEqual([
      ['busy, mean', 'busy, most', 'claimed', 'all seats'],
      ['child processes', 'worker process'],
      ['child processes', 'worker process'],
    ]);
  });

  it('show the values under the pointer, and no longer when it leaves', () => {
    render(<WorkerLoadCharts load={workerLoad} />);
    const seats = chart('seats');
    vi.spyOn(seats, 'getBoundingClientRect').mockReturnValue({ left: 0, width: 1_000 } as DOMRect);

    fireEvent.pointerMove(seats, { clientX: 410 });
    expect(screen.getByRole('status').textContent).toContain('busy, most 7');
    fireEvent.pointerLeave(seats);
    expect(screen.queryByRole('status')).toBeNull();
  });

  it('say so when the window has no snapshot', () => {
    render(<WorkerLoadCharts load={{ ...workerLoad, window: 'DAY', points: [] }} />);
    expect(screen.getByText('No snapshot in this day.')).toBeTruthy();
    expect(screen.queryByRole('img')).toBeNull();
  });
});

describe('the window of the load', () => {
  it('is an hour at first, and the choice asks for another one', async () => {
    const server = stubServer({ '/workers/7/history': workerLoad });
    renderWithQueries(<WorkerLoadPanel startedAt={null} workerId={7} />);
    expect(await screen.findByRole('img', { name: /^seats/ })).toBeTruthy();
    fireEvent.click(screen.getByRole('radio', { name: 'week' }));
    expect(await screen.findByRole('radio', { name: 'week', checked: true })).toBeTruthy();
    const asked = calledUrls(server).filter(url => url.includes('/workers/7/history'));
    expect(asked.some(url => url.includes('window=HOUR'))).toBe(true);
    expect(asked.some(url => url.includes('window=WEEK'))).toBe(true);
  });
});
