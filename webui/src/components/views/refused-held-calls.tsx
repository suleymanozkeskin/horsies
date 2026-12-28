// The held calls that the relay refused in the window of the health read: one
// bar for each code. It is information, not a check: a refusal such as a full
// run limit is normal work. A code that points to a wrong call or a wrong deploy
// has the colour of an error.

import type { ReactNode } from 'react';

import { CircleCheck, Info } from 'lucide-react';

import { Hint } from '@/components/ui/hint';
import { settingTime } from '@/lib/started-with';
import type { RefusedCallCode, RefusedCallKind, RefusedHeldCalls } from '@/types/api';

/** What a refusal of each kind asks of the operator, and its colour. */
const KINDS: Record<RefusedCallKind, { color: string; next: string }> = {
  REASON: { color: 'var(--info)', next: 'This can be normal work.' },
  DEPLOY: { color: 'var(--error-dark)', next: 'The definitions or the settings of the deploy do not fit the call.' },
  INVALID_CALL: { color: 'var(--error-dark)', next: 'The call itself is wrong: correct the code that makes it.' },
};

/** The tile shows this many codes; the others are counted in one line. */
const SHOWN_CODES = 6;

const times = (count: number, word: string): string => `${count.toLocaleString('en-US')} ${count === 1 ? word : `${word}s`}`;
const totalOf = (codes: readonly RefusedCallCode[]): number => codes.reduce((sum, { calls }) => sum + calls, 0);

export function codeWords({ kind, calls }: RefusedCallCode): string {
  return `${times(calls, 'call')} had this code. The transaction committed, and Perennial did not carry out the call. ${KINDS[kind].next}`;
}

function CodeRow({ entry, most }: { entry: RefusedCallCode; most: number }): ReactNode {
  return (
    <li>
      <Hint text={codeWords(entry)} className="grid grid-cols-[minmax(0,14rem)_minmax(3rem,1fr)_auto] items-center gap-2 text-xs">
        <span className="truncate font-mono">{entry.code}</span>
        <span className="block h-1.5 rounded-sm bg-surface-muted">
          <span className="block h-full rounded-sm" style={{ width: `${(entry.calls / most) * 100}%`, background: KINDS[entry.kind].color }} data-kind={entry.kind} />
        </span>
        <span className="font-mono tabular-nums">{entry.calls.toLocaleString('en-US')}</span>
      </Hint>
    </li>
  );
}

export function RefusedHeldCallsTile({ refused }: { refused: RefusedHeldCalls }): ReactNode {
  const codes = refused.by_code;
  const others = codes.slice(SHOWN_CODES);
  // A window that the read made shorter ends in a part of a second.
  const window = `in the last ${settingTime(Math.round(refused.window_seconds) * 1_000)}`;
  const Icon = codes.length === 0 ? CircleCheck : Info;
  return (
    <section className="content-surface flex min-w-0 flex-col gap-2 rounded-xl border border-hairline p-3.5 sm:max-w-2xl" aria-label="Held calls refused">
      <h2 className="flex items-center gap-2 text-sm font-semibold">
        <Icon className="size-4 shrink-0" style={{ color: codes.length === 0 ? 'var(--success)' : 'var(--info)' }} aria-hidden />
        <Hint text="A held call is made in a transaction and carried out after its commit. These calls were refused at that time.">Held calls refused</Hint>
        <span className="ml-auto text-xs font-normal text-muted-foreground tabular-nums">
          {codes.length === 0 ? `none ${window}` : `${totalOf(codes).toLocaleString('en-US')} ${window}`}
        </span>
      </h2>
      {codes.length > 0 && (
        <ul className="flex flex-col gap-1.5" aria-label="Refused held calls by code">
          {codes.slice(0, SHOWN_CODES).map(entry => (
            <CodeRow key={`${entry.kind} ${entry.code}`} entry={entry} most={codes[0]!.calls} />
          ))}
        </ul>
      )}
      {others.length > 0 && (
        <Hint text={others.map(({ code, calls }) => `${code} ${calls.toLocaleString('en-US')}`).join(', ')} className="text-xs text-muted-foreground">
          {times(others.length, 'more code')}, {times(totalOf(others), 'call')}
        </Hint>
      )}
    </section>
  );
}
