// The reasons of the loaded quarantines: one bar for each, the most frequent
// first.

import type { ReactNode } from 'react';

import { Hint } from '@/components/ui/hint';
import { QUARANTINE_WORDS } from '@/lib/quarantine-words';
import type { Quarantine, QuarantineReason } from '@/types/api';

/** How many of the loaded quarantines each reason holds, most first. */
export function reasonCounts(entries: Quarantine[]): { reason: QuarantineReason; count: number }[] {
  const counts = new Map<QuarantineReason, number>();
  for (const entry of entries) {
    counts.set(entry.reason, (counts.get(entry.reason) ?? 0) + 1);
  }
  return [...counts.entries()]
    .map(([reason, count]) => ({ reason, count }))
    .sort((a, b) => b.count - a.count || a.reason.localeCompare(b.reason));
}

export function QuarantineReasons({ entries }: { entries: Quarantine[] }): ReactNode {
  const total = entries.length;
  return (
    <ul className="flex flex-col gap-1.5 px-2.5 py-1" aria-label="Quarantines by reason">
      {reasonCounts(entries).map(({ reason, count }) => (
        <li key={reason}>
          <Hint text={`${count} of ${total} loaded quarantines have this reason.`} className="flex flex-col gap-0.5 text-xs">
            <span className="flex justify-between gap-2">
              <span className="truncate">{QUARANTINE_WORDS[reason]}</span>
              <span className="font-mono tabular-nums">{count}</span>
            </span>
            <span className="block h-1.5 rounded-sm bg-surface-muted">
              <span className="block h-full rounded-sm" style={{ width: `${(count / total) * 100}%`, background: 'var(--error-dark)' }} data-reason={reason} />
            </span>
          </Hint>
        </li>
      ))}
    </ul>
  );
}
