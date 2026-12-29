// The parts of a run detail that the server reads beside the run: published
// values, signals, open waits and end hooks. The data are the JSON examples
// that the core writes (`test/server-views.ts`).

import { fireEvent, render, screen, within } from '@testing-library/react';
import { describe, expect, it } from 'vitest';

import { EndHooks } from '@/components/views/end-hooks';
import { listedWaits, OpenWaits, openWaitText } from '@/components/views/open-waits';
import { PublishedValues } from '@/components/views/published-values';
import type { RunToOpen } from '@/components/views/run-trail';
import { signalMark, signalRows, Signals, signalWords } from '@/components/views/signals';
import { nodeNames } from '@/components/views/step-table';
import { completedTask, failedRun, quarantinedDurableRun, waitingGraphRun } from '@/test/server-views';
import type { OpenWait, Signal } from '@/types/api';

/** The words of the key under a drawing. */
const keyLabels = (): (string | null)[] =>
  within(screen.getByRole('list', { name: 'Key' }))
    .getAllByRole('listitem')
    .map(item => item.textContent);

describe('the published values of a run', () => {
  const valueOf = (name: string): HTMLElement =>
    screen.getByText(name, { selector: 'span' }).closest<HTMLElement>('[data-value]')!;

  // guarantee: E07p
  it('shows the value of each name, with every digit', () => {
    render(<PublishedValues values={quarantinedDurableRun.published_values} />);
    expect(valueOf('stage').textContent).toContain('"stage": "review"');
    expect(valueOf('stage').textContent).toContain('9007199254740993');
  });

  // guarantee: E07p
  it('says why a value is not shown, in words that differ for each cause', () => {
    render(<PublishedValues values={completedTask.published_values} />);
    expect(valueOf('customer').textContent).toContain('erased');
    expect(valueOf('report').textContent).toContain(`${(91_250).toLocaleString()} bytes, too large to show`);
    expect(valueOf('sealed_note').textContent).toContain('not readable');
  });
});

describe('the signals of a run', () => {
  const [taken, waiting] = failedRun.signals;

  // guarantee: E02p
  it('tells a taken signal from one that an open wait has, one in the buffer, and one that no wait took', () => {
    expect(signalMark(taken!, false)).toBe('taken');
    expect(signalMark({ ...waiting!, delivery: 'DELIVERED' }, false)).toBe('delivered');
    expect(signalMark({ ...waiting!, delivery: 'BUFFERED' }, false)).toBe('buffered');
    expect(signalMark(waiting!, true)).toBe('not taken');
  });

  // guarantee: E02p
  it('draws one mark for each signal in the row of its name, with a key', () => {
    render(<Signals signals={[...failedRun.signals, waiting!]} truncated={false} runEnded={false} />);
    const row = document.querySelector<HTMLElement>('[data-signal="note"]')!;
    expect(within(row).getAllByRole('img')).toHaveLength(2);
    expect(keyLabels()).toEqual(['taken', 'in the buffer']);
    expect(screen.queryByText(/^the newest/)).toBeNull();
  });

  it('says which step took a signal, and that it came from the buffer', () => {
    expect(signalWords(taken!, false)).toMatch(/^receipt, arrived .*: taken by step 41$/);
    const late: Signal = { ...waiting!, consumed_by_step_seq: 7 };
    expect(signalWords(late, false)).toMatch(/: taken from the buffer by step 7$/);
    expect(signalWords(waiting!, true)).toMatch(/: never taken$/);
  });

  it('names the stored end request in words, and says when older signals are left out', () => {
    const request: Signal = { ...waiting!, name: 'perennial.end_request' };
    render(<Signals signals={[request]} truncated runEnded={false} />);
    expect(screen.getByText('end request')).toBeTruthy();
    expect(screen.getByText('the newest 1 signals')).toBeTruthy();
  });

  it('keeps the names in the order of their first signal', () => {
    const named = (name: string): Signal => ({ ...waiting!, name });
    const rows = signalRows(['b', 'a', 'b'].map(named));
    expect(rows.map(row => [row.name, row.signals.length])).toEqual([
      ['b', 2],
      ['a', 1],
    ]);
  });
});

describe('what a run waits for', () => {
  const [approval] = waitingGraphRun.open_waits;
  const wait = (changes: Partial<OpenWait>): OpenWait => ({ ...approval!, due_at: null, ...changes });

  // guarantee: E02p
  it('says it in words, one for each kind of wait', () => {
    const words = [
      wait({ kind: 'SIGNAL_WAIT' }),
      wait({ kind: 'WAIT_FOR_FIRST', signal_names: ['approval', 'perennial.end_request'] }),
      wait({ kind: 'WAIT_FOR_ALL', signal_names: [] }),
      wait({ kind: 'STOP_STEPS', signal_names: [] }),
    ].map(openWaitText);
    expect(words).toEqual([
      'waits for the signal approval',
      'waits for the first of its members (the signal approval, an end request)',
      'waits for all of its members',
      'waits until the steps that it stopped have ended',
    ]);
  });

  // guarantee: E03p
  it('says when a sleep wakes and when a wait gives up', () => {
    const due_at = approval!.due_at;
    expect(openWaitText(wait({ kind: 'SLEEP', signal_names: [], due_at }))).toMatch(/^sleeps, wakes /);
    expect(openWaitText(wait({ due_at }))).toMatch(/^waits for the signal approval, gives up /);
  });

  it('names the node of a graph and the step of a durable function', () => {
    render(<OpenWaits waits={waitingGraphRun.open_waits} names={nodeNames(waitingGraphRun.graph)} />);
    expect(screen.getByRole('listitem').textContent).toMatch(/^approvalwaits for the signal approval/);
    render(<OpenWaits waits={quarantinedDurableRun.open_waits} names={new Map()} />);
    expect(screen.getByText('step 5')).toBeTruthy();
  });

  it('lists the waits that end first and counts the others', () => {
    const at = (step_seq: number, due_at: string | null): OpenWait => wait({ step_seq, due_at });
    const waits = [at(1, null), at(2, '2026-12-12T10:00:02Z'), at(3, '2026-12-12T10:00:01Z'), at(4, null), at(5, null)];
    expect(listedWaits(waits).map(each => each.step_seq)).toEqual([3, 2, 1, 4]);
    render(<OpenWaits waits={waits} names={new Map()} />);
    expect(screen.getByText('and 1 more open waits')).toBeTruthy();
  });
});

describe('the end hooks of a run', () => {
  const noRun = (): void => undefined;

  // guarantee: E02p
  it('says what each hook did, and why one started no run', () => {
    render(<EndHooks hooks={failedRun.end_hooks} onOpen={noRun} />);
    const lines = within(screen.getByRole('list', { name: 'End hooks' })).getAllByRole('listitem');
    expect(lines.map(line => line.textContent)).toEqual([
      expect.stringMatching(/^notify_ownerOpen its run tr_…/),
      'archive_claim v4not started: every place of its run limit was held',
      'notify_ownerno record',
    ]);
    expect(keyLabels()).toEqual(['started', 'not started', 'no record']);
  });

  it('says that a hook of an open run starts at the end', () => {
    render(<EndHooks hooks={quarantinedDurableRun.end_hooks} onOpen={noRun} />);
    expect(screen.getByRole('list', { name: 'End hooks' }).textContent).toBe('notify_ownerstarts at the end');
  });

  it('opens the run that a hook started', () => {
    const opened: RunToOpen[] = [];
    render(<EndHooks hooks={failedRun.end_hooks} onOpen={run => opened.push(run)} />);
    fireEvent.click(screen.getByRole('link', { name: /^Open its run/ }));
    const [started] = failedRun.end_hooks;
    expect(opened).toEqual([{ kind: 'TASK_RUN', runId: started!.outcome.run_id, label: 'notify_owner' }]);
  });
});
