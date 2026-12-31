// The detail of a workflow run, drawn from the JSON examples that the core
// writes (`test/server-views.ts`): each field that the server sends for a run
// has a test that fails when the page does not show it.

import { act, fireEvent, screen, waitFor, within } from '@testing-library/react';
import { afterEach, describe, expect, it, vi } from 'vitest';

import { stepsAround } from '@/components/views/quarantine-panel';
import type { RunToOpen } from '@/components/views/run-trail';
import { dueText, nodeNames, waitsForText } from '@/components/views/step-table';
import {
  codeStage,
  holdLines,
  segmentSegments,
  WorkflowDetailBody,
  WorkflowDetailPanel,
} from '@/components/views/workflow-detail';
import { formatTime } from '@/lib/format-duration';
import { LIVE_DETAIL_REFRESH_MS } from '@/lib/refresh-timers';
import { instantMs } from '@/lib/time-text';
import { renderWithQueries, stubServer } from '@/test/render';
import { actingMeta, commandAnswer, failedRun, quarantinedDurableRun, stepTiming, waitingGraphRun } from '@/test/server-views';
import type { WakeUp, WorkflowDetail, WorkflowRun } from '@/types/api';

function renderDetail(detail: WorkflowDetail): RunToOpen[] {
  stubServer({ '/meta': actingMeta, '/timing': stepTiming });
  const opened: RunToOpen[] = [];
  renderWithQueries(<WorkflowDetailBody detail={detail} onOpen={run => opened.push(run)} />);
  return opened;
}

/** The value that stands next to the fact `name`. */
function factText(name: string): string | null {
  const term = screen.getByText(name, { selector: 'dt' });
  return term.nextElementSibling?.textContent ?? null;
}

const withRun = (detail: WorkflowDetail, changes: Partial<WorkflowRun>): WorkflowDetail => ({
  ...detail,
  run: { ...detail.run, ...changes },
});

afterEach(() => {
  vi.unstubAllGlobals();
});

describe('the key and the deadline of a run', () => {
  // guarantee: E02p
  it('shows the text of the run key', () => {
    renderDetail(quarantinedDurableRun);
    expect(factText('run key')).toBe('claim-R7');
  });

  it('shows an erased key as erased, and a run with no key as none', () => {
    renderDetail(failedRun);
    expect(factText('run key')).toBe('erased');
    expect(factText('deadline')).toBe('none');
  });

  it('shows none for a run that was started with no key', () => {
    renderDetail(waitingGraphRun);
    expect(factText('run key')).toBe('none');
  });

  it('shows the deadline of the run', () => {
    renderDetail(quarantinedDurableRun);
    expect(factText('deadline')).toBe(formatTime(quarantinedDurableRun.run.deadline));
  });
});

describe('what holds a run', () => {
  // guarantee: E04p
  it('shows the recorded call, and under it the call of the code now', () => {
    const steps = quarantinedDurableRun.steps.map(step => (step.step_seq === 2 ? { ...step, name: 'assess_claim' } : step));
    renderDetail({ ...quarantinedDurableRun, steps });
    expect(screen.getByRole('list', { name: 'The record' }).querySelector('[aria-current]')?.textContent).toBe('2stepassess_claim');
    expect(screen.getByRole('group', { name: 'The code now' }).textContent).toBe('2stepreview_claimstopped here');
    expect(screen.getByText('stopped here').getAttribute('aria-description')).toBe(quarantinedDurableRun.run.quarantine_detail);
    expect(screen.queryByLabelText('Quarantine detail')).toBeNull();
  });

  it('names what changed in the input of a step, beside the two calls', () => {
    const detail = 'step 2: the field "price" of the input changed';
    renderDetail(withRun(quarantinedDurableRun, { quarantine_reason: 'STEP_INPUT_CHANGED', quarantine_detail: detail }));
    expect(screen.getByRole('group', { name: 'The code now' }).textContent).toBe('2step, another inputreview_claimstopped here');
    expect(screen.getByLabelText('Quarantine detail').textContent).toBe(detail);
  });

  it('shows the facts of the server for a reason that is no difference', () => {
    renderDetail(withRun(quarantinedDurableRun, { quarantine_reason: 'WORKFLOW_CODE_RAISED', quarantine_code_now: null, quarantine_detail: 'KeyError: price' }));
    expect(screen.getByLabelText('Quarantine detail').textContent).toBe('KeyError: price');
    expect(screen.queryByRole('group', { name: 'The code now' })).toBeNull();
  });

  it('marks the step that the quarantine names, between the steps around it', () => {
    renderDetail(quarantinedDurableRun);
    const panel = within(screen.getByRole('region', { name: 'Quarantine' }));
    expect(panel.getByRole('heading').textContent).toBe('the code differs from the record at step 2');
    const steps = within(panel.getByRole('list', { name: 'The record' })).getAllByRole('listitem');
    expect(steps.map(step => step.textContent?.[0])).toEqual(['1', '2', '3']);
    expect(steps.map(step => step.getAttribute('aria-current'))).toEqual([null, 'step', null]);
  });

  it('shows no step for a reason that is about none, and for a step that the record does not hold', () => {
    expect(stepsAround(quarantinedDurableRun.steps, null)).toEqual([]);
    expect(stepsAround(quarantinedDurableRun.steps, 99)).toEqual([]);
    expect(stepsAround(quarantinedDurableRun.steps, 1).map(step => step.step_seq)).toEqual([1, 2]);
    expect(stepsAround(quarantinedDurableRun.steps, 6).map(step => step.step_seq)).toEqual([5, 6]);
  });

  it('has no quarantine for a run that moves', () => {
    renderDetail(waitingGraphRun);
    expect(screen.queryByRole('region', { name: 'Quarantine' })).toBeNull();
  });

  // guarantee: E05p
  it('says that a quarantined run holds a limit place', () => {
    renderDetail(quarantinedDurableRun);
    expect(screen.getByText('limit place held by a quarantined run')).toBeTruthy();
  });

  // guarantee: E05p
  it('says that a run waits on a quarantined child run', () => {
    renderDetail(waitingGraphRun);
    expect(screen.getByText(/^waiting on a quarantined child run wr_/)).toBeTruthy();
  });

  it('names each hold of a run, and nothing for a run that moves', () => {
    const free = withRun(waitingGraphRun, { wait_summary: null }).run;
    expect(holdLines(free)).toEqual([]);
    expect(holdLines({ ...free, pause_reason: 'OPERATOR' })).toEqual([
      'Paused by operator: nothing new starts; running work finishes.',
    ]);
    expect(holdLines({ ...free, limit_place: 'WAITS_FOR_PLACE' })).toEqual(['Waits for a place of its run limit.']);
    expect(holdLines(quarantinedDurableRun.run)).toEqual(['limit place held by a quarantined run']);
    // The pause of a run that ended holds nothing any more.
    expect(holdLines(failedRun.run)).toEqual([]);
  });
});

describe('the parts of a run', () => {
  // guarantee: E02p, E07p
  it('shows what the run published, waits for and received, and its end hooks', () => {
    renderDetail(quarantinedDurableRun);
    expect(screen.getByRole('list', { name: 'Published values' }).textContent).toContain('9007199254740993');
    expect(screen.getByRole('list', { name: 'Open waits' }).textContent).toContain('the signal approval');
    expect(screen.getByRole('list', { name: 'Signals by name' }).textContent).toContain('note');
    expect(screen.getByRole('list', { name: 'End hooks' }).textContent).toContain('notify_owner');
  });

  it('says that a signal was never taken once the run ended with no wait for it', () => {
    renderDetail(failedRun);
    expect(screen.getByRole('img', { name: /^note, .*: never taken$/ })).toBeTruthy();
  });

  it('has no part for what the run does not have', () => {
    renderDetail(waitingGraphRun);
    for (const name of ['Published values', 'Signals by name', 'End hooks']) {
      expect(screen.queryByRole('list', { name })).toBeNull();
    }
  });
});

describe('the operator actions of a run', () => {
  /** The path and the body of the one command that the page sent. */
  async function send(command: string, detail: WorkflowDetail): Promise<[string, unknown]> {
    const id = detail.run.workflow_run_id;
    const server = stubServer({ '/meta': actingMeta, '/timing': stepTiming, [`/commands/${command.toLowerCase()}`]: commandAnswer });
    renderWithQueries(<WorkflowDetailBody detail={detail} onOpen={() => undefined} />);
    fireEvent.click(await screen.findByRole('button', { name: command }));
    fireEvent.change(screen.getByLabelText('reason'), { target: { value: 'fixed' } });
    fireEvent.click(screen.getByRole('button', { name: `${command.toLowerCase()} the run` }));
    const commandCall = () => server.mock.calls.find(([url]) => String(url).includes(`/workflows/${id}/commands/`));
    await waitFor(() => expect(commandCall()).toBeDefined());
    const [url, request] = commandCall() as [string, RequestInit];
    return [url.slice(url.indexOf('/commands/')), JSON.parse(String(request.body))];
  }

  // guarantee: E02p
  it('unblocks the quarantine that the page shows', async () => {
    expect(await send('Unblock', quarantinedDurableRun)).toEqual([
      '/commands/unblock',
      { reason: 'fixed', command_id: expect.any(String), quarantine_id: quarantinedDurableRun.run.quarantine_id },
    ]);
  });

  // guarantee: E02p
  it('fails a run, and lets its running steps finish', async () => {
    expect(await send('Fail', quarantinedDurableRun)).toEqual([
      '/commands/fail',
      { reason: 'fixed', command_id: expect.any(String), running_steps: 'LET_RUNNING_STEPS_FINISH' },
    ]);
  });

  it('moves a run to the version that the operator writes, and to no other text', async () => {
    const run = withRun(quarantinedDurableRun, { allowed_commands: ['MOVE_TO_VERSION'] });
    const server = stubServer({ '/meta': actingMeta, '/timing': stepTiming, '/commands/move_to_version': commandAnswer });
    renderWithQueries(<WorkflowDetailBody detail={run} onOpen={() => undefined} />);
    fireEvent.click(await screen.findByRole('button', { name: 'Move to version' }));
    fireEvent.change(screen.getByLabelText('reason'), { target: { value: 'fixed' } });
    const confirm = screen.getByRole('button', { name: 'move the run' });
    for (const text of ['', '0', '-1', '1.5', 'v4']) {
      fireEvent.change(screen.getByLabelText('version'), { target: { value: text } });
      expect(confirm.hasAttribute('disabled')).toBe(true);
    }
    fireEvent.change(screen.getByLabelText('version'), { target: { value: '4' } });
    fireEvent.click(confirm);
    const sent = () => server.mock.calls.find(([url]) => String(url).endsWith('/commands/move_to_version'));
    await waitFor(() => expect(sent()).toBeDefined());
    expect(JSON.parse(String((sent()?.[1] as RequestInit).body))).toEqual({ reason: 'fixed', command_id: expect.any(String), version: 4 });
    expect((await screen.findByRole('status')).textContent).toContain('moved to version 4');
  });

  /** Fills the dialog of the move for the version 4, with the choice `move`. */
  async function fillMove(move: string): Promise<void> {
    renderWithQueries(<WorkflowDetailBody detail={withRun(quarantinedDurableRun, { allowed_commands: ['UNBLOCK', 'MOVE_TO_VERSION'] })} onOpen={() => undefined} />);
    fireEvent.click(await screen.findByRole('button', { name: 'Move to version' }));
    fireEvent.click(screen.getByRole('radio', { name: move }));
    fireEvent.change(screen.getByLabelText('version'), { target: { value: '4' } });
    fireEvent.change(screen.getByLabelText('reason'), { target: { value: 'fixed' } });
  }
  const effects = (): string | null => screen.getByRole('list', { name: 'What it does' }).textContent;
  const answers = { '/meta': actingMeta, '/timing': stepTiming, '/commands/move_to_version': commandAnswer };
  const commandsOf = (server: ReturnType<typeof stubServer>) =>
    server.mock.calls
      .filter(([url]) => String(url).includes('/commands/'))
      .map(([url, init]) => [String(url).split('/commands/')[1], JSON.parse(String((init as RequestInit).body)) as { command_id: string }] as const);

  it('moves a quarantined run, then unblocks it, with an id for each command', async () => {
    const server = stubServer({ ...answers, '/commands/unblock': commandAnswer });
    await fillMove('move and unblock');
    expect(effects()).toContain('the quarantine is lifted');
    fireEvent.click(screen.getByRole('button', { name: 'move and unblock the run' }));

    expect((await screen.findByRole('status')).textContent).toContain('moved to version 4 and unblocked');
    const [move, unblock] = commandsOf(server);
    expect([move?.[0], unblock?.[0]]).toEqual(['move_to_version', 'unblock']);
    expect(unblock?.[1]).toMatchObject({ reason: 'fixed', quarantine_id: quarantinedDurableRun.run.quarantine_id });
    expect(unblock?.[1].command_id).not.toBe(move?.[1].command_id);
  });

  it('only moves a quarantined run, and says that it has no turn until it is unblocked', async () => {
    const server = stubServer(answers);
    await fillMove('move only');
    expect(effects()).toContain('the run has no turn until you unblock it');
    fireEvent.click(screen.getByRole('button', { name: 'move the run only' }));

    expect((await screen.findByRole('status')).textContent).toMatch(/^moved to version 4(?!,| and)/);
    expect(commandsOf(server).map(([name]) => name)).toEqual(['move_to_version']);
  });

  it('says that the run is moved when only the unblock is refused', async () => {
    // The stub has no answer for the unblock: it refuses it with a 404.
    stubServer(answers);
    await fillMove('move and unblock');
    fireEvent.click(screen.getByRole('button', { name: 'move and unblock the run' }));
    expect((await screen.findByRole('status')).textContent).toContain('moved to version 4, not unblocked');
  });

  // guarantee: E02p
  it('offers only the commands that the state of the run allows', async () => {
    renderDetail(quarantinedDurableRun);
    await screen.findByRole('button', { name: 'Unblock' });
    expect(screen.queryByRole('button', { name: 'Pause' })).toBeNull();
    expect(screen.queryByRole('button', { name: 'Resume' })).toBeNull();
  });
});

describe('the fill of a segment', () => {
  // guarantee: D52p
  it('draws the used and the free steps of a segment that is near its limit', () => {
    renderDetail(quarantinedDurableRun);
    expect(screen.getByRole('img', { name: 'segment 1: 5 of 6 steps' })).toBeTruthy();
    expect(screen.getByText('segment 1: 5 of 6 steps')).toBeTruthy();
  });

  it('draws nothing while the server sends no warning', () => {
    renderDetail(waitingGraphRun);
    expect(screen.queryByRole('img', { name: /^segment/ })).toBeNull();
  });

  it('takes each share from the step limit, and is full at the limit', () => {
    const shares = (steps_used: number) =>
      segmentSegments({ segment: 1, steps_used, step_limit: 4 }).map(segment => segment.share);
    expect(shares(3)).toEqual([0.75, 0.25]);
    expect(shares(4)).toEqual([1, 0]);
  });
});

describe('where the code of a run stands', () => {
  const wakeUp = waitingGraphRun.run.wake_up;
  const dueMs = instantMs(wakeUp.due_at);
  const stageOf = (wake_up: WakeUp | null, nowMs: number) =>
    codeStage(withRun(waitingGraphRun, { wake_up }).run, nowMs);

  // guarantee: E05p
  it('says waiting, queued or running', () => {
    expect(stageOf(null, dueMs)).toBe('waiting');
    expect(stageOf({ ...wakeUp, queue_state: 'WAITING' }, dueMs)).toBe('queued');
    expect(stageOf({ ...wakeUp, queue_state: 'WAITS_FOR_LIMIT_PLACE' }, dueMs)).toBe('queued');
    expect(stageOf(wakeUp, dueMs)).toBe('running');
  });

  it('says waiting while the next turn is due later: a sleep, or a delayed start', () => {
    expect(stageOf({ ...wakeUp, queue_state: 'WAITING' }, dueMs - 1)).toBe('waiting');
    expect(stageOf({ ...wakeUp, queue_state: 'ARRIVES_WHEN_DUE' }, dueMs - 1)).toBe('waiting');
  });

  it('says nothing while a quarantine holds the run, although its deadline is a timer', () => {
    const held = withRun(quarantinedDurableRun, { wake_up: { ...wakeUp, queue_state: 'ARRIVES_WHEN_DUE' } }).run;
    expect(codeStage(held, dueMs - 1)).toBeNull();
    expect(codeStage({ ...held, wake_up: wakeUp }, dueMs)).toBe('running');
  });

  it('marks the stage in the line, with the worker of a running turn', () => {
    renderDetail(waitingGraphRun);
    const line = screen.getByLabelText('engine: running');
    expect(within(line).getByText('running').closest('li')?.getAttribute('aria-current')).toBe('step');
    expect(screen.getByText('on worker 7')).toBeTruthy();
  });

  it('speaks of the code for a durable function', () => {
    renderDetail(withRun(quarantinedDurableRun, { quarantine_reason: null }));
    expect(screen.getByLabelText('code: waiting')).toBeTruthy();
  });

  it('has no line for an ended run, or for a run that a quarantine holds', () => {
    renderDetail(failedRun);
    renderDetail(quarantinedDurableRun);
    expect(screen.queryByLabelText(/^(code|engine):/)).toBeNull();
    expect(factText('crashes')).toBe('1');
  });
});

describe('the steps of a durable function with ended segments', () => {
  const heading = (name: RegExp) => screen.queryByRole('heading', { name });

  it('names the current segment and counts its steps', () => {
    renderDetail(failedRun);
    expect(heading(/^Segment 3 /)?.textContent).toBe(`Segment 3 ${failedRun.steps.length} ${failedRun.steps.length === 1 ? 'step' : 'steps'}`);
    expect(screen.getByRole('table', { name: 'Open and failed steps, child runs' })).toBeTruthy();
  });

  it('does so too while the current segment has no step yet', () => {
    renderDetail(withRun({ ...failedRun, steps: [] }, { segment: 2 }));
    expect(heading(/^Segment 2 /)?.textContent).toBe('Segment 2 0 steps');
    expect(screen.queryByRole('table')).toBeNull();
  });

  it('draws the segments whose borders are known', () => {
    const wake_ups = quarantinedDurableRun.wake_ups.slice(0, 1).map(turn => ({ ...turn, ended_how: 'NEW_SEGMENT' as const }));
    renderDetail(withRun({ ...quarantinedDurableRun, wake_ups }, { segment: 2 }));
    const items = within(screen.getByRole('list', { name: 'Segments' })).getAllByRole('listitem');
    expect(items.map(item => item.textContent)).toEqual([expect.stringMatching(/^segment 1: 30\.0s/), expect.stringMatching(/^segment 2: .* so far/)]);
    expect(items[1]?.getAttribute('aria-current')).toBe('true');
  });

  it('has no segment for a run whose steps are all there', () => {
    renderDetail(quarantinedDurableRun);
    renderDetail(waitingGraphRun);
    expect(heading(/^Segment/)).toBeNull();
  });
});

describe('the timeline of a durable function', () => {
  it('has a row for the code and for each step, with the attempts and the error', async () => {
    renderDetail(quarantinedDurableRun);
    const rows = within(await screen.findByRole('list', { name: 'Timeline' })).getAllByRole('listitem');
    expect(rows).toHaveLength(6);
    expect(rows[0]?.textContent).toMatch(/^code4 turns/);
    expect(rows[1]?.textContent).toContain('· 2 attempts');
    expect(rows[2]?.textContent).toContain('CLAIM_REJECTED');
    expect(rows[5]?.textContent).toContain('approval or end request or steps 2, 4');
  });

  it('puts a signal that no wait took on the row of the code', async () => {
    renderDetail(quarantinedDurableRun);
    const [code] = within(await screen.findByRole('list', { name: 'Timeline' })).getAllByRole('listitem');
    expect(code?.textContent).toMatch(/note, arrived .*: in the buffer/);
    expect(screen.getByText('signal in the buffer')).toBeTruthy();
  });

  it('names the value that a step published', async () => {
    renderDetail(quarantinedDurableRun);
    const [code] = within(await screen.findByRole('list', { name: 'Timeline' })).getAllByRole('listitem');
    expect(code?.textContent).toMatch(/step 6 published stage at /);
  });

  it('opens the child run of a step', async () => {
    const opened = renderDetail(quarantinedDurableRun);
    const timeline = await screen.findByRole('list', { name: 'Timeline' });
    fireEvent.click(within(timeline).getByRole('link', { name: 'ship_order' }));
    expect(opened.map(run => run.runId)).toEqual([quarantinedDurableRun.steps[3]?.child_workflow_run_id]);
  });

  it('says how long the code held a seat', () => {
    renderDetail(quarantinedDurableRun);
    expect(screen.getByText(/^seat held/).textContent).toMatch(/^seat held4\.88sfree/);
  });

  it('gives no seat time while older turns are left out', () => {
    renderDetail(failedRun);
    expect(screen.queryByText(/^seat held/)).toBeNull();
  });

  it('shows the error of a read that failed', async () => {
    stubServer({ '/meta': actingMeta });
    renderWithQueries(<WorkflowDetailBody detail={withRun(quarantinedDurableRun, { allowed_commands: ['UNBLOCK', 'MOVE_TO_VERSION'] })} onOpen={() => undefined} />);
    expect(await screen.findByRole('button', { name: 'retry' })).toBeTruthy();
    expect(screen.queryByRole('list', { name: 'Timeline' })).toBeNull();
  });
});

describe('the drawing of a graph', () => {
  const childId = waitingGraphRun.steps[3]?.child_workflow_run_id ?? '';
  const answers = { '/meta': actingMeta, '/timing': stepTiming, [`/workflows/${childId}`]: quarantinedDurableRun };

  function renderGraph(detail: WorkflowDetail = waitingGraphRun): RunToOpen[] {
    stubServer(answers);
    const opened: RunToOpen[] = [];
    renderWithQueries(<WorkflowDetailBody detail={detail} onOpen={run => opened.push(run)} />);
    return opened;
  }

  it('counts the nodes of each state and shows what the longest chain spent its time on', async () => {
    renderGraph();
    const counts = within(await screen.findByRole('list', { name: 'Nodes by state' })).getAllByRole('listitem');
    expect(counts.map(item => item.textContent)).toEqual(['2pending', '2started', '1succeeded']);
    expect(screen.getByRole('group', { name: 'Longest chain' }).textContent).toMatch(/waits for a signal|child run/);
  });

  it('shows the selected node, and opens its run', async () => {
    const opened = renderGraph();
    fireEvent.click(await screen.findByRole('button', { name: /^ship: / }));
    const panel = within(screen.getByRole('region', { name: 'Selected node' }));
    expect(panel.getByRole('heading', { name: 'ship' })).toBeTruthy();
    fireEvent.click(panel.getByRole('link', { name: 'Open its run' }));
    expect(opened.map(run => run.runId)).toEqual([childId]);
  });

  it('selects the first failed node by itself, and none when no node failed', async () => {
    const steps = waitingGraphRun.steps.map(step => (step.step_seq === 3 ? { ...step, state: 'FAILED' as const } : step));
    const { unmount } = (stubServer(answers), renderWithQueries(<WorkflowDetailBody detail={{ ...waitingGraphRun, steps }} onOpen={() => undefined} />));
    expect((await screen.findByRole('region', { name: 'Selected node' })).textContent).toContain('charge');
    unmount();
    renderGraph();
    await screen.findByRole('button', { name: /^ship: / });
    expect(screen.queryByRole('region', { name: 'Selected node' })).toBeNull();
  });

  it('has a timeline with the steps of a child run, and closes them', async () => {
    renderGraph();
    fireEvent.click(await screen.findByRole('radio', { name: 'timeline' }));
    const rows = () => within(screen.getByRole('list', { name: 'Timeline' })).getAllByRole('listitem');
    await waitFor(() => expect(rows()).toHaveLength(10));
    fireEvent.click(screen.getByRole('button', { name: 'Steps of ship', expanded: true }));
    expect(rows()).toHaveLength(5);
  });
});

describe('the failure of a run', () => {
  it('stands at the top with its code', () => {
    renderDetail(failedRun);
    expect(screen.getByLabelText('Failure').textContent).toContain(failedRun.run.failure.code);
  });
});

describe('the nodes and the steps of a run', () => {
  // guarantee: E03p
  it('shows the wake time of a sleep node and the time limit of a wait node', () => {
    renderDetail(waitingGraphRun);
    const rows = within(screen.getByRole('table', { name: 'Nodes' })).getAllByRole('row');
    const row = (node: string) => rows.find(each => each.firstElementChild?.textContent === node);
    expect(row('approval')?.textContent).toContain('gives up');
    expect(row('nap')?.textContent).toContain('wake time');
  });

  // guarantee: E03p
  it('opens the child run of a node', () => {
    const opened = renderDetail(waitingGraphRun);
    fireEvent.click(screen.getByRole('link', { name: /Open child run/ }));
    expect(opened).toEqual([
      { kind: 'WORKFLOW_RUN', runId: waitingGraphRun.steps[3]?.child_workflow_run_id, label: 'ship' },
    ]);
  });

  it('opens the parent run of a child run', () => {
    const opened = renderDetail(waitingGraphRun);
    fireEvent.click(screen.getByRole('link', { name: /Open parent run/ }));
    expect(opened.map(run => run.runId)).toEqual([waitingGraphRun.run.parent_workflow_run_id]);
  });

  it('lists the open steps, the failed steps and the child runs of a durable function', () => {
    renderDetail(quarantinedDurableRun);
    const table = screen.getByRole('table', { name: 'Open and failed steps, child runs' });
    const rows = within(table).getAllByRole('row').slice(1);
    expect(rows.map(row => row.firstElementChild?.textContent)).toEqual(['2', '4', '5']);
    expect(rows[0]?.textContent).toContain('CLAIM_REJECTED');
  });

  it('says when a step wakes or gives up, and nothing for a step with no time', () => {
    const [approval, nap, charge] = waitingGraphRun.steps;
    expect(dueText(approval!)).toMatch(/^gives up /);
    expect(dueText({ ...nap!, state: 'STARTED' })).toMatch(/^wakes /);
    expect(dueText(nap!)).toMatch(/^wake time /);
    expect(dueText({ ...approval!, state: 'SUCCEEDED' })).toMatch(/^deadline /);
    expect(dueText(charge!)).toBeNull();
  });

  it('names the nodes that a node waits for', () => {
    const names = nodeNames(waitingGraphRun.graph);
    expect(waitingGraphRun.graph.map(node => waitsForText(node, names))).toEqual([
      'nothing',
      'nothing',
      'approval',
      'nap',
      'charge (or its failure), ship',
    ]);
  });

  it('counts the nodes of a wide join that have no room in the row', () => {
    const names = new Map(Array.from({ length: 1_000 }, (_, seq) => [seq, `n${seq}`]));
    const depends_on = [...names.keys()].map(from_step_seq => ({ from_step_seq, allow_failure: false }));
    const join = { step_seq: 1_000, node_id: 'all', kind: 'JOIN' as const, depends_on };
    expect(waitsForText(join, names)).toBe('n0, n1, n2, n3 and 996 more');
  });
});

describe('the timer of a run', () => {
  /** How often the page reads `detail` in ten times of the timer, the first read included. */
  async function readsOf(detail: WorkflowDetail): Promise<number> {
    vi.useFakeTimers();
    try {
      const server = stubServer({ '/meta': actingMeta, '/timing': stepTiming, [`/workflows/${detail.run.workflow_run_id}`]: detail });
      const { unmount } = renderWithQueries(<WorkflowDetailPanel runId={detail.run.workflow_run_id} onOpen={() => undefined} />);
      await act(() => vi.advanceTimersByTimeAsync(10 * LIVE_DETAIL_REFRESH_MS + 500));
      unmount();
      return server.mock.calls.filter(([url]) => String(url).endsWith(`/workflows/${detail.run.workflow_run_id}`)).length;
    } finally {
      vi.useRealTimers();
    }
  }
  const step = quarantinedDurableRun.steps[0]!;
  const ended: WorkflowDetail['steps'] = quarantinedDurableRun.steps.map(each => ({ ...each, task_run_id: null }));
  const inState = (state: WorkflowRun['state'], steps = ended): WorkflowDetail => ({ ...withRun(quarantinedDurableRun, { state, ended_at: null }), steps });

  it.each(['QUARANTINED', 'PAUSED', 'QUARANTINED_WHILE_PAUSED', 'QUARANTINED_WHILE_ENDING'] as const)('reads a run that is %s once: it waits for an operator', async state => {
    expect(await readsOf(inState(state))).toBe(1);
  });

  it('reads a run that goes on at each time', async () => {
    expect(await readsOf(inState('ACTIVE'))).toBe(11);
  });

  it('reads a quarantined run at each time while a task run of it is open', async () => {
    const open = { ...step, task_run_id: 'tr_1', ended_at: null };
    expect(await readsOf(inState('QUARANTINED', [open]))).toBe(11);
  });
});
