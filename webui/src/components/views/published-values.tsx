// The published values of a run: what the code of the run says about itself,
// the latest value of each name.

import type { ReactNode } from 'react';

import { Hint } from '@/components/ui/hint';
import { formatRelative, formatTime } from '@/lib/format-duration';
import { indentedJson } from '@/lib/json-text';
import type { PublishedValue, ShownValue } from '@/types/api';

/** The words for a value that the page cannot show, and why. */
function hiddenValue(value: Exclude<ShownValue, { kind: 'shown' }>): { words: string; why: string } {
  switch (value.kind) {
    case 'too_large_to_show':
      return {
        words: `${value.bytes.toLocaleString()} bytes, too large to show`,
        why: 'The value is larger than the page shows. The app reads it with its published call.',
      };
    case 'erased':
      return {
        words: 'erased',
        why: 'The encryption key of the run tree was destroyed, so nobody can read the value.',
      };
    case 'removed':
      return {
        words: 'removed',
        why: 'The value was the result of a task run, and the record of that task run is gone.',
      };
    case 'unreadable':
      return {
        words: 'not readable',
        why: 'The value codec of this app does not read the stored bytes: its key is missing, or another codec wrote them.',
      };
  }
}

function ValueText({ value }: { value: ShownValue }): ReactNode {
  if (value.kind === 'shown') {
    return (
      <pre className="max-h-64 overflow-auto font-mono text-sm whitespace-pre-wrap break-words">
        {indentedJson(value.json)}
      </pre>
    );
  }
  const { words, why } = hiddenValue(value);
  return (
    <Hint text={why}>
      <span className="text-sm text-muted-foreground">{words}</span>
    </Hint>
  );
}

const timesText = (count: number): string => (count === 1 ? 'once' : `${count} times`);

export function PublishedValues({ values }: { values: PublishedValue[] }): ReactNode {
  return (
    <ul className="grid gap-2 sm:grid-cols-2 xl:grid-cols-3" aria-label="Published values">
      {values.map(({ name, value, publish_count, published_at }) => (
        <li key={name} className="flex flex-col gap-1 rounded-md bg-glass-inset px-3 py-2" data-value={name}>
          <div className="flex items-baseline justify-between gap-3 text-xs text-muted-foreground">
            <span className="font-mono break-all">{name}</span>
            <Hint text={`Published ${timesText(publish_count)}, last at ${formatTime(published_at)}.`}>
              <span className="whitespace-nowrap">{formatRelative(published_at)}</span>
            </Hint>
          </div>
          <ValueText value={value} />
        </li>
      ))}
    </ul>
  );
}
