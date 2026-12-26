import { render, screen, within } from '@testing-library/react';
import { describe, expect, it } from 'vitest';

import { turnEndText, turnKey, turnOutcome, WakeUpTurns } from '@/components/views/wake-up-turns';
import { failedRun, quarantinedDurableRun } from '@/test/server-views';
import { BLAMED_WAKE_UP_ENDS, WAKE_UP_ENDS } from '@/types/server-codes';

const turns = quarantinedDurableRun.wake_ups;

describe('the turns of a run', () => {
  // guarantee: E04p
  it('shows each turn with its worker, its duration, its steps and how it ended', () => {
    render(<WakeUpTurns turns={turns} truncated={false} />);
    const rows = within(screen.getByRole('list', { name: 'Turns' })).getAllByRole('listitem');

    expect(rows.map(row => row.textContent)).toEqual([
      '1worker 712.4ms4 stepssuspended',
      '2worker 70.812ms1 stepsuspended',
      '3worker 74.82s0 stepscrashed alone in fresh child process · signal 9',
      '4worker 848.2ms0 stepsquarantined workflow run',
    ]);
  });

  it('gives a longer turn a longer bar, and a turn below a millisecond a bar too', () => {
    const { container } = render(<WakeUpTurns turns={turns} truncated={false} />);
    const widths = [...container.querySelectorAll('[data-turn]')].map(row => {
      const bar = row.querySelector<HTMLElement>('[style*="width"]');
      return Number.parseFloat(bar?.style.width ?? '0');
    });

    expect(widths[1]).toBeGreaterThan(0);
    expect([...widths].sort((a, b) => a - b)).toEqual([widths[1], widths[0], widths[3], widths[2]]);
  });

  it('says that the list holds the newest turns when the run had older ones', () => {
    render(<WakeUpTurns turns={failedRun.wake_ups} truncated />);
    expect(screen.getByText(/^the newest 1 turn · /)).toBeTruthy();
  });

  it('says that no turn ended yet', () => {
    render(<WakeUpTurns turns={[]} truncated={false} />);
    expect(screen.getByText('No turn ended yet.')).toBeTruthy();
  });

  it('has a key entry for each outcome that the turns have, and for no other', () => {
    expect(turnKey(turns).map(item => item.label)).toEqual(['run goes on', 'quarantined', 'crash']);
    expect(turnKey(failedRun.wake_ups).map(item => item.label)).toEqual(['run ended']);
  });

  it('calls a crash exactly what the engine blames on the code of the run', () => {
    expect(WAKE_UP_ENDS.filter(end => turnOutcome(end) === 'blamed')).toEqual([...BLAMED_WAKE_UP_ENDS]);
  });

  it('gives a refused statement and an unreadable record a mark of their own', () => {
    expect(WAKE_UP_ENDS.filter(end => turnOutcome(end) === 'cannot_go_on')).toEqual([
      'DATABASE_STATEMENT_REFUSED',
      'RECORD_UNREADABLE',
      'RESULT_REFUSED_BY_VALUE_CODEC',
    ]);
  });

  it('names the exit of the child process when one was seen', () => {
    const [, , crashed] = turns;
    const exits = (['OS_SIGNAL', 'CORE_STOPPED', 'EXIT_CODE'] as const).map(exit_kind =>
      turnEndText({ ...crashed!, exit_kind, exit_value: 80 })
    );
    expect(exits.map(text => text.split(' · ')[1])).toEqual(['signal 80', 'core stopped, exit code 80', 'exit code 80']);
    expect(turnEndText({ ...crashed!, exit_kind: 'NOT_SEEN', exit_value: null })).toBe(
      'crashed alone in fresh child process · exit not seen'
    );
  });
});
