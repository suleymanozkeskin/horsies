// The signals that a run received: one row for each signal name, one mark for
// each signal, in the order of their arrival.

import type { ReactNode } from 'react';

import { Hint } from '@/components/ui/hint';
import { Drawing } from '@/components/views/marks';
import { markStyle, type KeyItem } from '@/components/views/shared';
import { formatRelative, formatTime } from '@/lib/format-duration';
import { signalLabel } from '@/lib/signal-label';
import type { Signal } from '@/types/api';

const SIGNAL_MARK_NAMES = ['taken', 'delivered', 'buffered', 'not taken'] as const;
type SignalMarkName = (typeof SIGNAL_MARK_NAMES)[number];

export const SIGNAL_MARKS: Record<SignalMarkName, KeyItem> = {
  taken: { label: 'taken', color: 'var(--success)', hint: 'A wait of the run took the signal.' },
  delivered: {
    label: 'given to a wait',
    color: 'var(--success)',
    style: 'outline',
    hint: 'An open wait of the run has the signal. The next turn of the run takes it.',
  },
  buffered: {
    label: 'in the buffer',
    color: 'var(--warning)',
    style: 'outline',
    hint: 'No wait took the signal yet. The next wait for its name can take it.',
  },
  'not taken': {
    label: 'never taken',
    color: 'var(--muted-foreground)',
    style: 'hatched',
    hint: 'The run ended before a wait took the signal.',
  },
};

export function signalMark(signal: Signal, runEnded: boolean): SignalMarkName {
  if (signal.consumed_by_step_seq !== null) {
    return 'taken';
  }
  if (runEnded) {
    return 'not taken';
  }
  return signal.delivery === 'DELIVERED' ? 'delivered' : 'buffered';
}

/** The key of the marks that `signals` have. */
export function signalKey(signals: Signal[], runEnded: boolean): KeyItem[] {
  const present = new Set(signals.map(signal => signalMark(signal, runEnded)));
  return SIGNAL_MARK_NAMES.filter(name => present.has(name)).map(name => SIGNAL_MARKS[name]);
}

/** The signals of each name, the name that arrived first at the top. */
export function signalRows(signals: Signal[]): { name: string; signals: Signal[] }[] {
  const byName = new Map<string, Signal[]>();
  for (const signal of signals) {
    const row = byName.get(signal.name);
    if (row === undefined) {
      byName.set(signal.name, [signal]);
    } else {
      row.push(signal);
    }
  }
  return [...byName].map(([name, row]) => ({ name, signals: row }));
}

/** What happened to one signal, in words. */
export function signalWords(signal: Signal, runEnded: boolean): string {
  const arrived = `${signalLabel(signal.name)}, arrived ${formatTime(signal.arrived_at)} (${formatRelative(signal.arrived_at)})`;
  if (signal.consumed_by_step_seq === null) {
    return `${arrived}: ${SIGNAL_MARKS[signalMark(signal, runEnded)].label}`;
  }
  const from = signal.delivery === 'BUFFERED' ? ' from the buffer' : '';
  return `${arrived}: taken${from} by step ${signal.consumed_by_step_seq}`;
}

export function Signals({
  signals,
  truncated,
  runEnded,
}: {
  signals: Signal[];
  truncated: boolean;
  runEnded: boolean;
}): ReactNode {
  return (
    <Drawing legend={signalKey(signals, runEnded)}>
      {truncated && (
        <p className="text-xs text-muted-foreground">the newest {signals.length.toLocaleString()} signals</p>
      )}
      <ul className="flex flex-col gap-1.5" aria-label="Signals by name">
        {signalRows(signals).map(row => (
          <li key={row.name} className="grid grid-cols-[10rem_1fr] items-start gap-3" data-signal={row.name}>
            <span className="truncate font-mono text-xs" title={row.name}>
              {signalLabel(row.name)}
            </span>
            <ol className="flex flex-wrap gap-1">
              {row.signals.map((signal, position) => (
                <li key={position} className="flex">
                  <Hint text={signalWords(signal, runEnded)}>
                    <span
                      role="img"
                      aria-label={signalWords(signal, runEnded)}
                      className="block size-4 rounded-full"
                      style={markStyle(SIGNAL_MARKS[signalMark(signal, runEnded)])}
                    />
                  </Hint>
                </li>
              ))}
            </ol>
          </li>
        ))}
      </ul>
    </Drawing>
  );
}
