// The address of a run, through the routes of the page: an address opens its
// run, and a run that a reader opens gets its address.

import { act, fireEvent, screen, waitFor, within } from '@testing-library/react';
import { afterEach, describe, expect, it, vi } from 'vitest';

import { taskDetail, taskEntry, workflowDetail, workflowEntry } from '@/test/fixtures';
import { recentTasks } from '@/test/server-views';
import { calledUrls, stubServer } from '@/test/render';
import { renderPage } from '@/test/render-page';

const page = <T,>(entries: T[]) => ({
  entries,
  next_cursor: null,
  has_more: false,
  position: 'fp_x',
  scan_limit_reached: false,
});

const PARENT = 'wr_parent';
const CHILD = 'wr_child';
const step = workflowDetail.steps[1]!;
const named = (workflow_run_id: string, workflow_name: string) => ({
  ...workflowDetail,
  run: { ...workflowDetail.run, workflow_run_id, workflow_name },
});
const answers = {
  '/runs': page([]),
  '/tasks': page([taskEntry]),
  '/tasks/recent-summary': { ...recentTasks, entries: [taskEntry], matching: 1 },
  '/workflows': page([{ ...workflowEntry, workflow_run_id: PARENT, workflow_name: 'onboarding' }]),
  [`/workflows/${PARENT}`]: {
    ...named(PARENT, 'onboarding'),
    steps: [{ ...step, step_seq: 1, kind: 'CHILD_WORKFLOW', child_workflow_run_id: CHILD }],
  },
  [`/workflows/${CHILD}`]: named(CHILD, 'ship_order'),
  '/tasks/tr_job': taskDetail,
};

afterEach(() => {
  vi.unstubAllGlobals();
});

describe('the address of a run', () => {
  it('opens a workflow run and a task run by the same form of address', async () => {
    stubServer(answers);
    const { unmount } = renderPage(`/runs/${PARENT}`);
    expect(await screen.findByRole('heading', { name: 'onboarding' })).toBeTruthy();
    unmount();

    renderPage('/runs/tr_job');
    expect(await screen.findByLabelText('Task run detail')).toBeTruthy();
  });

  it('leads to the page of the kind of the run, and from there back to its list', async () => {
    stubServer(answers);
    const { address } = renderPage(`/runs/${PARENT}`);

    fireEvent.click(await screen.findByRole('button', { name: 'Back to the list' }));

    expect(await screen.findByRole('link', { name: /onboarding/ })).toBeTruthy();
    expect(address()).toBe('/workflows');
  });

  it('says why a text is no run id, and asks the server nothing for it', async () => {
    const server = stubServer(answers);
    renderPage('/runs/onboarding-42');

    expect(await screen.findByText(/"onboarding-42" is no run id/)).toBeTruthy();
    expect(calledUrls(server).some(url => url.includes('onboarding-42'))).toBe(false);
  });

  it('shows the answer of the server for a run that it does not have', async () => {
    stubServer(answers);
    renderPage('/runs/wr_gone');

    expect(await screen.findByText(/ROUTE_NOT_FOUND/)).toBeTruthy();
  });

  it('leads the first page to the task runs', async () => {
    stubServer(answers);
    const { address } = renderPage('/');

    expect(await screen.findByRole('link', { name: taskEntry.task_name })).toBeTruthy();
    expect(address()).toBe('/tasks');
  });
});

describe('a run that the reader opens from a list', () => {
  const listed = async (): Promise<HTMLElement> =>
    within(await screen.findByRole('list', { name: 'Workflow runs' })).findByRole('link', { name: /onboarding/ });

  it('has its address, and the way back in the browser finds the list with its filter', async () => {
    stubServer(answers);
    const { address, history } = renderPage('/workflows');
    fireEvent.click(await screen.findByRole('button', { name: /^form/ }));
    fireEvent.click(await screen.findByRole('option', { name: 'graph' }));
    fireEvent.click(await listed());

    expect(await screen.findByRole('heading', { name: 'onboarding' })).toBeTruthy();
    expect(address()).toBe(`/workflows/${PARENT}`);

    act(() => history.back());
    await waitFor(() => expect(address()).toBe('/workflows'));
    expect(await listed()).toBeTruthy();
    expect(screen.getByRole('button', { name: /^form/ }).textContent).toBe('graph');
  });

  it('keeps the trail of the opened runs through the way back and forward', async () => {
    stubServer(answers);
    const { address, history } = renderPage('/workflows');
    fireEvent.click(await listed());
    fireEvent.click(await screen.findByRole('link', { name: /^Open child run/ }));
    const trail = () => screen.getByRole('navigation', { name: 'Opened runs' }).textContent;

    expect(await screen.findByRole('heading', { name: 'ship_order' })).toBeTruthy();
    expect(address()).toBe(`/workflows/${CHILD}`);
    const whole = trail();
    expect(whole).toMatch(/^onboarding›/);

    act(() => history.back());
    expect(await screen.findByRole('heading', { name: 'onboarding' })).toBeTruthy();
    expect(trail()).toBe('onboarding');

    act(() => history.forward());
    expect(await screen.findByRole('heading', { name: 'ship_order' })).toBeTruthy();
    expect(trail()).toBe(whole);
  });

  it('leaves a click with a held key to the browser, which follows the address of the run', async () => {
    stubServer(answers);
    const { address } = renderPage('/workflows');
    const link = await listed();

    expect(link.getAttribute('href')).toBe(`/runs/${PARENT}`);
    for (const held of [{ ctrlKey: true }, { metaKey: true }, { shiftKey: true }, { button: 1 }]) {
      // `false`: the page prevented the default action of the click.
      expect(fireEvent.click(link, held)).toBe(true);
    }
    expect(address()).toBe('/workflows');
  });
});
