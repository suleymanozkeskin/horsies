// What a run waits for now, in words: one line for each open wait.

import type { ReactNode } from 'react';

import { Hint } from '@/components/ui/hint';
import { signalLabel } from '@/components/views/signals';
import { formatRelative, formatTime } from '@/lib/format-duration';
import { instantMs } from '@/lib/time-text';
import type { OpenWait } from '@/types/api';

/** Layout tuning: how many open waits have a line. A graph can have many; the
 * nodes below show all of them. */
const LISTED_WAITS = 4;

function signalsText(wait: OpenWait): string {
  return wait.signal_names.map(name => (signalLabel(name) === name ? `the signal ${name}` : 'an end request')).join(', ');
}

/** What the wait waits for, with no time: `waits for the signal approval`. */
function waitSubject(wait: OpenWait): string {
  const members = wait.signal_names.length === 0 ? '' : ` (${signalsText(wait)})`;
  switch (wait.kind) {
    case 'SLEEP':
      return 'sleeps';
    case 'SIGNAL_WAIT':
      return `waits for ${signalsText(wait)}`;
    case 'WAIT_FOR_FIRST':
      return `waits for the first of its members${members}`;
    case 'WAIT_FOR_ALL':
      return `waits for all of its members${members}`;
    case 'STOP_STEPS':
      return 'waits until the steps that it stopped have ended';
  }
}

/** One open wait in words: `waits for the signal approval, gives up in 10m`. */
export function openWaitText(wait: OpenWait): string {
  if (wait.due_at === null) {
    return waitSubject(wait);
  }
  const verb = wait.kind === 'SLEEP' ? 'wakes' : 'gives up';
  return `${waitSubject(wait)}, ${verb} ${formatRelative(wait.due_at)}`;
}

/** The waits that have a line, the one that ends first at the top; a wait
 * with no time is last. */
export function listedWaits(waits: OpenWait[]): OpenWait[] {
  const endMs = (wait: OpenWait): number => (wait.due_at === null ? Number.POSITIVE_INFINITY : instantMs(wait.due_at));
  const compare = (a: OpenWait, b: OpenWait): number =>
    endMs(a) === endMs(b) ? a.step_seq - b.step_seq : endMs(a) < endMs(b) ? -1 : 1;
  return [...waits].sort(compare).slice(0, LISTED_WAITS);
}

/** `names`: the name of each node of a graph, by its step number. */
export function OpenWaits({ waits, names }: { waits: OpenWait[]; names: Map<number, string> }): ReactNode {
  const listed = listedWaits(waits);
  const more = waits.length - listed.length;
  return (
    <ul className="flex flex-col gap-1 text-sm" aria-label="Open waits">
      {listed.map(wait => (
        <li key={wait.step_seq} data-wait={wait.step_seq}>
          <span className="mr-2 font-mono text-xs text-muted-foreground">
            {names.get(wait.step_seq) ?? `step ${wait.step_seq}`}
          </span>
          {wait.due_at === null ? (
            openWaitText(wait)
          ) : (
            <Hint text={formatTime(wait.due_at)}>{openWaitText(wait)}</Hint>
          )}
        </li>
      ))}
      {more > 0 && <li className="text-xs text-muted-foreground">and {more.toLocaleString()} more open waits</li>}
    </ul>
  );
}
