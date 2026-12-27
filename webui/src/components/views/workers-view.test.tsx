import { cleanup, fireEvent, screen, waitFor, within } from '@testing-library/react';
import { afterEach, describe, expect, it, vi } from 'vitest';

import { livenessLook } from '@/components/views/worker-liveness';
import { calledUrls, stubServer, type Answers } from '@/test/render';
import { renderPage } from '@/test/render-page';
import { actingMeta, childExits, commandAnswer, fleetNow, noRecentTasks, recentTasks, workerConfiguration, workerFacts, workerLoad } from '@/test/server-views';

const up = workerFacts.workers.filter(({ liveness }) => liveness.kind === 'live' || liveness.kind === 'draining');
const live = workerFacts.workers.find(worker => worker.liveness.kind === 'live')!;

function show(path: string, changes: Answers = {}) {
  const server = stubServer({
    '/meta': actingMeta,
    '/fleet': fleetNow,
    '/workers/incidents': childExits,
    '/workers': workerFacts,
    '/history': workerLoad,
    '/configuration': workerConfiguration,
    '/tasks/recent-summary': recentTasks,
    '/pause': commandAnswer,
    '/resume': commandAnswer,
    '/drain': commandAnswer,
    ...changes,
  });
  renderPage(path);
  return server;
}

/** The path of the command that a click on `label` sends. */
async function send(server: ReturnType<typeof stubServer>, scope: HTMLElement, label: string, confirm: string): Promise<string> {
  fireEvent.click(await within(scope).findByRole('button', { name: label }));
  fireEvent.change(screen.getByLabelText('reason'), { target: { value: 'deploy' } });
  fireEvent.click(screen.getByRole('button', { name: confirm }));
  const posted = () => server.mock.calls.find(([, init]) => (init as RequestInit | undefined)?.method === 'POST');
  await waitFor(() => expect(posted()).toBeDefined());
  return String(posted()![0]);
}

/** A storage for one test: the test environment has none. */
function storage(): Map<string, string> {
  const kept = new Map<string, string>();
  vi.stubGlobal('localStorage', { getItem: (key: string) => kept.get(key) ?? null, setItem: (key: string, value: string) => void kept.set(key, value) });
  return kept;
}

afterEach(() => {
  vi.unstubAllGlobals();
});

describe('the workers page', () => {
  it('shows each worker that is up as a card, and each ended one in a list', async () => {
    show('/workers');
    for (const worker of workerFacts.workers) {
      const name = `worker ${worker.worker_id}`;
      const links = await screen.findAllByRole('link', { name });
      expect(new Set(links.map(link => link.getAttribute('href')))).toEqual(new Set([`/workers/${worker.worker_id}`]));
    }
    const ended = within(screen.getByRole('region', { name: 'Ended workers' }));
    expect(ended.getAllByRole('link')).toHaveLength(workerFacts.workers.filter(({ liveness }) => liveness.kind === 'stopped' || liveness.kind === 'dead').length);
  });

  it('names each child process that does not simply serve', async () => {
    show('/workers');
    const troubled = up.flatMap(({ snapshot }) => snapshot?.children ?? []).filter(child => child.state !== 'SERVING' || child.stuck > 0);
    expect(troubled.length).toBeGreaterThan(0);
    for (const child of troubled) {
      expect((await screen.findAllByText(new RegExp(`^(isolated|async|thread) ${child.pid}: `))).length).toBeGreaterThan(0);
    }
  });

  it('has a line for each mode with its busy seats, and their sum for the profile', async () => {
    show('/workers');
    const [modes] = await screen.findAllByRole('list', { name: 'Seats by mode' });
    await waitFor(() => expect(modes?.textContent).toMatch(/\d+ \/ \d+/));
    const [profile] = screen.getAllByRole('heading', { name: /seats busy/ });
    expect(profile?.textContent).toMatch(/\d+ workers?, \d+ of \d+ seats busy$/);
  });

  it('has the line of the due work, and what one worker started with', async () => {
    show('/workers');
    expect(await screen.findByRole('img', { name: 'Due work of the last 15m, latest: 1 wait for a seat, 100001 wait for the cap' })).toBeTruthy();
    expect((await screen.findAllByText(/^beat 30s · 5m at a stop/)).length).toBe(up.length);
  });

  it('has the workers with trouble first', async () => {
    const well = { ...live, worker_id: 101, last_beat_at: new Date().toISOString(), liveness: { kind: 'live' as const }, snapshot: { ...live.snapshot!, children: [], app_databases_without_listen: [], seats: { ...live.snapshot!.seats, down: 0 } } };
    const drains = { ...well, worker_id: 102, liveness: { kind: 'draining' as const, requested_at: '2026-12-23T10:00:00Z' } };
    show('/workers', { '/workers': { ...workerFacts, workers: [well, drains] } });
    const cards = await screen.findAllByRole('listitem', { name: /^Worker \d+$/ });
    expect(cards.map(card => card.getAttribute('aria-label'))).toEqual(['Worker 102', 'Worker 101']);
  });

  it('has the due work against the free seats of each mode', async () => {
    show('/workers');
    const rows = within(await screen.findByRole('list', { name: 'Due work and free seats by mode' })).getAllByRole('listitem');
    expect(rows.map(row => row.textContent)).toEqual([
      expect.stringMatching(/^0isolated\d+of \d+$/),
      expect.stringMatching(/^≥200,000async\d+of \d+$/),
      expect.stringMatching(/^0thread\d+of \d+$/),
    ]);
  });

  it('lights the modes that serve the selected queue, and shows all again, with no request', async () => {
    const server = show('/workers');
    const lights = () => [...document.querySelectorAll('[data-light]')].map(mode => mode.getAttribute('data-light'));
    const queue = await screen.findByRole('button', { name: 'Light the workers of the queue default' });
    await screen.findAllByRole('list', { name: 'Seats by mode' });
    expect(new Set(lights())).toEqual(new Set(['NOTHING_SELECTED']));
    await waitFor(() => expect(calledUrls(server).filter(url => url.includes('/history'))).toHaveLength(up.filter(({ snapshot }) => snapshot !== null).length));
    const sent = server.mock.calls.length;
    fireEvent.click(queue);
    expect(queue.getAttribute('aria-pressed')).toBe('true');
    expect(new Set(lights())).toEqual(new Set(['LIT', 'DIM']));
    fireEvent.click(screen.getByRole('button', { name: 'Show all workers, not only those of default' }));
    expect(new Set(lights())).toEqual(new Set(['NOTHING_SELECTED']));
    expect(server.mock.calls).toHaveLength(sent);
  });

  it('shows one line for each worker in the compact form, reads no load, and keeps the choice', async () => {
    const kept = storage();
    show('/workers');
    await screen.findAllByRole('list', { name: 'Seats by mode' });
    fireEvent.click(screen.getByRole('radio', { name: 'compact' }));
    expect(screen.queryByRole('list', { name: 'Seats by mode' })).toBeNull();
    expect(screen.getAllByRole('listitem', { name: /^Worker \d+$/ })).toHaveLength(up.length);
    expect(kept.get('perennial-workers-form')).toBe('"compact"');
    cleanup();
    const again = show('/workers');
    expect(await screen.findAllByRole('listitem', { name: /^Worker \d+$/ })).toHaveLength(up.length);
    expect(calledUrls(again).some(url => url.includes('/history'))).toBe(false);
  });

  it('shows the cap of a queue, and what its work waits for', async () => {
    show('/workers');
    const rows = within(await screen.findByRole('list', { name: 'Queues' })).getAllByRole('listitem');
    expect(rows[2]?.textContent).toContain('11 of 12 held1 wait for a seat≥199,999 wait for the cap6 wait for a limit place8 not claimable yet');
  });

  it('alerts for a queue that no worker serves', async () => {
    show('/workers');
    const queues = within(await screen.findByRole('list', { name: 'Queues' }));
    expect(queues.getAllByRole('listitem')[1]?.textContent).toContain('no worker: shared async');
    expect(queues.getAllByRole('listitem')[0]?.textContent).toContain('no seat: shared async');
  });

  it('shows the child processes that died by worker and exit, a square for each death', async () => {
    show('/workers');
    const rows = within(await screen.findByRole('list', { name: 'Child processes that died' })).getAllByRole('listitem');
    expect(rows.map(row => row.textContent)).toEqual([expect.stringMatching(/^worker 7signal 9killed3/), expect.stringMatching(/^worker 7exit not seen3/)]);
    expect(rows[0]?.querySelectorAll('i')).toHaveLength(3);
  });

  it('has no part for deaths while no child process died', async () => {
    show('/workers', { '/workers/incidents': { groups: [] } });
    await screen.findByRole('list', { name: 'Queues' });
    await waitFor(() => expect(screen.queryByText('Child processes that died')).toBeNull());
  });

  it('pauses a queue, and resumes a paused one', async () => {
    const server = show('/workers');
    const rows = within(await screen.findByRole('list', { name: 'Queues' })).getAllByRole('listitem');
    expect(await send(server, rows[2]!, 'Pause', 'pause the queue')).toMatch(/\/queues\/default\/pause$/);
    expect(await within(rows[1]!).findByRole('button', { name: 'Resume' })).toBeTruthy();
  });

  it('has a short word for no worker', async () => {
    show('/workers', { '/workers': { ...workerFacts, workers: [] } });
    expect(await screen.findByText('no live worker')).toBeTruthy();
  });
});

describe('the page of one worker', () => {
  it('shows its processes, its runs and its load, and drains it', async () => {
    const server = show(`/workers/${live.worker_id}`);
    expect(await screen.findByRole('heading', { name: `worker ${live.worker_id}` })).toBeTruthy();
    const runs = within(await screen.findByRole('region', { name: 'Runs on it now' }));
    expect((await runs.findAllByRole('link')).length).toBe(recentTasks.entries.length);
    expect(calledUrls(server).some(url => url.includes(`worker=${live.worker_id}`) && url.includes('status=RUNNING'))).toBe(true);
    expect(await screen.findByRole('group', { name: `Load of worker ${live.worker_id}` })).toBeTruthy();
    expect(await send(server, document.body, 'Drain worker', 'drain the worker')).toMatch(new RegExp(`/workers/${live.worker_id}/drain$`));
  });

  it('has the seats of each child process, and how old they are', async () => {
    show(`/workers/${live.worker_id}`);
    const children = within(await screen.findByRole('list', { name: 'Child processes' }));
    expect(children.getAllByRole('listitem')).toHaveLength(live.snapshot!.children.length);
    expect(screen.getByText(/^, \d+s ago$/)).toBeTruthy();
  });

  it('reads once what the worker started with', async () => {
    const server = show(`/workers/${live.worker_id}`);
    const started = within(await screen.findByRole('region', { name: 'Started with' }));
    expect(await started.findByText('40 (2 × 20)')).toBeTruthy();
    expect(calledUrls(server).filter(url => url.includes('/configuration'))).toHaveLength(1);
  });

  it('says when no run is on it', async () => {
    show(`/workers/${live.worker_id}`, { '/tasks/recent-summary': noRecentTasks });
    const runs = within(await screen.findByRole('region', { name: 'Runs on it now' }));
    expect(await runs.findByText('none')).toBeTruthy();
  });

  it('keeps the load of a worker that is not listed any more', async () => {
    show('/workers/999');
    expect(await screen.findByText('worker 999 is not listed')).toBeTruthy();
    expect(screen.getByRole('group', { name: 'Load of worker 999' })).toBeTruthy();
  });

  it('asks nothing for a text that is no worker', async () => {
    const server = show('/workers/abc');
    expect(await screen.findByText('worker abc is not listed')).toBeTruthy();
    expect(calledUrls(server).some(url => url.includes('/history'))).toBe(false);
  });
});

describe('the marks of the page', () => {
  /** The words of the tooltip of each element that `selector` finds. */
  const hints = (selector: string) => [...document.querySelectorAll(selector)].map(mark => mark.closest('[aria-description]')?.getAttribute('aria-description') ?? null);

  it('have a tooltip on each part of a bar, each row of seats and each row of deaths', async () => {
    show('/workers');
    await screen.findAllByRole('list', { name: 'Seats by mode' });
    await screen.findByRole('list', { name: 'Child processes that died' });
    const rows = within(screen.getByRole('list', { name: 'Queues' })).getAllByRole('listitem');
    const words = [...rows[2]!.querySelectorAll('[aria-description]')].map(mark => mark.getAttribute('aria-description'));
    expect(words).toEqual(expect.arrayContaining([expect.stringMatching(/^11 of 12 held\. /), expect.stringMatching(/^1 wait for a seat\. /), expect.stringMatching(/^≥199,999 wait for the cap\. /)]));
    for (const selector of ['ul[aria-label="Seats by mode"] .size-3', 'ul[aria-label="Child processes that died"] i']) {
      expect(hints(selector).length).toBeGreaterThan(0);
      expect(hints(selector)).not.toContain(null);
    }
  });

  it('have a key for the dots of the workers and for the line of all due work', async () => {
    show('/workers');
    await screen.findByRole('region', { name: 'Ended workers' });
    const labels = screen.getAllByRole('list', { name: 'Key' }).flatMap(key => within(key).getAllByRole('listitem').map(item => item.textContent));
    expect(labels).toEqual(expect.arrayContaining(['live', 'draining', 'late', 'stopped', 'dead', 'paused', 'all due work']));
  });

  it('say how old the counts are', async () => {
    show('/workers', { '/fleet': { ...fleetNow, age_ms: 12_000 } });
    expect(await screen.findByText(/^counted 1[2-4]s ago$/)).toBeTruthy();
  });
});

describe('a liveness', () => {
  it('has a colour and words of its own', () => {
    const at = '2026-12-23T10:00:00Z';
    const looks = [
      livenessLook({ kind: 'live' }),
      livenessLook({ kind: 'draining', requested_at: at }),
      livenessLook({ kind: 'stopped', stopped_at: at }),
      livenessLook({ kind: 'dead', dead_at: at }),
    ];
    expect(new Set(looks.map(look => look.color)).size).toBe(4);
    expect(new Set(looks.map(look => look.hint)).size).toBe(4);
  });
});
