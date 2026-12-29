import { fireEvent, screen, waitFor, within } from '@testing-library/react';
import { afterEach, describe, expect, it, vi } from 'vitest';

import { EndsChart, partWords } from '@/components/views/ends-chart';
import { RUN_ID, taskDetail, taskEntry } from '@/test/fixtures';
import { calledUrls, renderWithQueries, stubServer } from '@/test/render';
import { renderPage } from '@/test/render-page';
import { noRecentTasks, recentTasks, workerFacts } from '@/test/server-views';
import type { RecentTasks } from '@/types/api';

const SUMMARY = '/tasks/recent-summary';
const answer: RecentTasks = { ...recentTasks, entries: [taskEntry], matching: 1 };

afterEach(() => {
  vi.unstubAllGlobals();
});

const asked = (server: ReturnType<typeof stubServer>, part: string): boolean =>
  calledUrls(server).some(url => url.includes(SUMMARY) && url.includes(part));

describe('the newest task runs', () => {
  it('names its window and shows the count of each state', async () => {
    stubServer({ [SUMMARY]: answer });
    renderPage('/tasks');

    const ended = await screen.findByRole('group', { name: 'ended' });

    expect(screen.getByText('5,000')).toBeTruthy();
    expect(within(ended).getByRole('button', { name: /8 completed/ })).toBeTruthy();
    expect(within(ended).getByRole('button', { name: /0 failed/ })).toBeTruthy();
    expect(screen.getByText('declared')).toBeTruthy();
  });

  it('asks for the runs of a state at a click, and for all of them at the second one', async () => {
    const server = stubServer({ [SUMMARY]: answer });
    renderPage('/tasks');
    const failed = () => screen.findByRole('button', { name: /failed/ });

    fireEvent.click(await failed());

    await waitFor(() => expect(asked(server, 'status=FAILED')).toBe(true));
    expect((await failed()).getAttribute('aria-pressed')).toBe('true');
    fireEvent.click(await failed());
    await waitFor(async () => expect((await failed()).getAttribute('aria-pressed')).toBe('false'));
  });

  it('sorts at a click on the head of a column', async () => {
    const server = stubServer({ [SUMMARY]: answer });
    renderPage('/tasks');

    fireEvent.click(await screen.findByRole('button', { name: 'attempts' }));

    await waitFor(() => expect(asked(server, 'sort=ATTEMPT')).toBe(true));
    const head = await screen.findByRole('columnheader', { name: /attempts/ });
    expect(head.getAttribute('aria-sort')).toBe('descending');
  });

  it('shows the selected run beside the list', async () => {
    stubServer({ [SUMMARY]: answer, [`/tasks/${RUN_ID}`]: taskDetail });
    renderPage('/tasks');

    fireEvent.click(await screen.findByText('1 of 1'));
    expect(screen.queryByLabelText('Task run detail')).toBeNull();
    fireEvent.click(screen.getByText('default'));

    expect(await screen.findByLabelText('Task run detail')).toBeTruthy();
    expect(screen.getByRole('group', { name: 'ended' })).toBeTruthy();
  });

  it('keeps a minimum width in a container that scrolls, with and without a selected run', async () => {
    stubServer({ [SUMMARY]: answer, [`/tasks/${RUN_ID}`]: taskDetail });
    renderPage('/tasks');
    const table = () => screen.getByRole('columnheader', { name: 'task' }).closest('table')!;

    await screen.findByText('1 of 1');
    expect(table().className).toContain('min-w-270');
    expect(table().parentElement!.className).toContain('overflow-auto');

    fireEvent.click(screen.getByText('default'));
    await screen.findByLabelText('Task run detail');
    expect(table().className).toContain('min-w-232');
    expect(table().parentElement!.className).toContain('overflow-auto');
  });

  it('names the command of a worker while the database has no run and no worker', async () => {
    stubServer({ [SUMMARY]: noRecentTasks, '/workers': { ...workerFacts, workers: [] } });
    renderPage('/tasks');

    expect(await screen.findByText('perennial worker <app>')).toBeTruthy();
  });

  it('says that no run was sent while a worker is up', async () => {
    stubServer({ [SUMMARY]: noRecentTasks, '/workers': workerFacts });
    renderPage('/tasks');

    expect(await screen.findByText('no run was sent')).toBeTruthy();
  });

  it('says which filter takes no run, and clears it', async () => {
    const server = stubServer({ [SUMMARY]: { ...answer, entries: [], matching: 0 } });
    renderPage('/tasks');

    expect(await screen.findByText('no run')).toBeTruthy();
    fireEvent.click(screen.getByRole('button', { name: /0 failed/ }));
    expect(await screen.findByText('no failed run')).toBeTruthy();
    fireEvent.click(screen.getByRole('button', { name: 'clear' }));
    expect(await screen.findByText('no run')).toBeTruthy();
    expect(calledUrls(server).some(url => url.includes('status=FAILED'))).toBe(true);
  });
});

describe('the newest task runs in groups', () => {
  const groups = [
    { name: 'send_invoice', counts: [{ status: 'COMPLETED', count: 3 }] },
    { name: 'charge_card', counts: [{ status: 'RUNNING', count: 2 }, { status: 'COMPLETED', count: 3 }, { status: 'FAILED', count: 1 }] },
  ];

  it('shows the states and the failed share of each task, the highest share first', async () => {
    stubServer({ [SUMMARY]: { ...answer, tasks: groups } });
    renderPage('/tasks');
    fireEvent.click(await screen.findByRole('radio', { name: 'by task' }));

    const rows = within(await screen.findByRole('list', { name: 'Runs by task' })).getAllByRole('listitem');
    expect(rows.map(row => row.textContent)).toEqual(['charge_card62125.0%', 'send_invoice3––0.0%']);
    expect(rows[0]?.querySelectorAll('[data-state-of]')).toHaveLength(3);
  });

  it.each([
    ['by task', 'charge_card', 'tasks', 'task=charge_card'],
    ['by queue', 'charge_card', 'queues', 'queue=charge_card'],
    ['by worker', 'worker 7', 'workers', 'worker=7'],
  ])('goes to the runs of a group: %s', async (label, name, member, filter) => {
    const counts = [{ status: 'COMPLETED', count: 1 }];
    const server = stubServer({ [SUMMARY]: { ...answer, [member]: [{ name: name.replace('worker ', ''), counts }] } });
    renderPage('/tasks');
    fireEvent.click(await screen.findByRole('radio', { name: label }));
    fireEvent.click(await screen.findByRole('button', { name }));

    await waitFor(() => expect(asked(server, filter)).toBe(true));
    expect(screen.getByRole('radio', { name: 'runs' }).getAttribute('aria-checked')).toBe('true');
  });
});

describe('the chart of the ends', () => {
  it('gives the counts of each part in words, and says when no run ended', () => {
    const part = { from: '2026-12-12T10:00:00.000000Z', completed: 3, failed: 1, cancelled: 0, deadline_passed: 0 };
    const quiet = { ...part, completed: 0, failed: 0 };

    expect(partWords(part, Date.parse(part.from))).toMatch(/3 completed, 1 failed$/);
    expect(partWords(quiet, Date.parse(part.from))).toMatch(/no run ended$/);
    renderWithQueries(<EndsChart ends={[part, quiet]} />);
    expect(screen.getByRole('group', { name: 'Ended runs over time' }).children).toHaveLength(2);
  });
});
