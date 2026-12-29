import { fireEvent, screen, within } from '@testing-library/react';
import { afterEach, describe, expect, it, vi } from 'vitest';

import { WorkflowDetailBody } from '@/components/views/workflow-detail';
import { renderWithQueries, stubServer } from '@/test/render';
import { quarantinedDurableRun, stepTiming, waitingGraphRun } from '@/test/server-views';
import type { HistoryEvent, WorkflowDetail } from '@/types/api';

afterEach(() => {
  vi.unstubAllGlobals();
});

const run = 'r';

async function showHistory(detail: WorkflowDetail, entries: HistoryEvent[]): Promise<HTMLElement> {
  stubServer({ '/timing': stepTiming, '/history': { entries, next_cursor: null, has_more: false } });
  renderWithQueries(<WorkflowDetailBody detail={detail} onOpen={() => undefined} />);
  fireEvent.click(await screen.findByRole('radio', { name: 'history' }));
  return screen.findByRole('region', { name: 'History' });
}

const eventsOf = ({ run: { started_at } }: WorkflowDetail): HistoryEvent[] => {
  const after = (ms: number): string => new Date(Date.parse(started_at) + ms).toISOString();
  return [
    { at: started_at, event: { type: 'Started', run, workflow_name: 'w', workflow_version: 2, origin: { type: 'SentByCaller' } } },
    { at: after(1_500), event: { type: 'SignalAccepted', run, signal: 'approval', delivery: 'DELIVERED' } },
    { at: after(2_000), event: { type: 'SignalConsumed', run, signal: 'approval', signal_seq: 1, step: 99 } },
  ];
};

describe('the history of a run', () => {
  it.each([
    ['a durable function', quarantinedDurableRun],
    ['a graph', waitingGraphRun],
  ])('shows each event of %s with its distance from the start, in the lane of its kind', async (_form, detail) => {
    const part = await showHistory(detail, eventsOf(detail));
    const rows = within(await within(part).findByRole('list', { name: 'Events' })).getAllByRole('listitem');
    expect(rows.map(row => row.textContent?.replace(/^.*?\d\d:\d\d:\d\d/, ''))).toEqual([
      '0runstarted, version 2',
      '+1.50ssignalsapproval arrived',
      '+2.00ssignalsapproval taken by step 99',
    ]);
    expect([...part.querySelectorAll('[data-lane]')].map(lane => lane.getAttribute('data-lane'))).toEqual(['run', 'signals']);
  });

  it('shows one kind of events, and all of them again', async () => {
    const part = await showHistory(waitingGraphRun, eventsOf(waitingGraphRun));
    const chip = await within(part).findByRole('button', { name: /signals/ });
    const count = () => within(within(part).getByRole('list', { name: 'Events' })).getAllByRole('listitem').length;
    fireEvent.click(chip);
    expect(count()).toBe(2);
    fireEvent.click(chip);
    expect(count()).toBe(3);
  });

  it('says that a run has no event', async () => {
    const part = await showHistory(waitingGraphRun, []);
    expect(await within(part).findByText('no event')).toBeTruthy();
  });
});
