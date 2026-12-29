import { formatRelative } from '@/lib/format-duration';
import type { KeyItem } from '@/components/views/shared';
import type { WorkerLiveness } from '@/types/api';

/** The colour of a liveness, and the words that explain it. */
export function livenessLook(liveness: WorkerLiveness): { color: string; hint: string } {
  switch (liveness.kind) {
    case 'live':
      return { color: 'var(--success)', hint: 'The worker beats and claims work.' };
    case 'draining':
      return {
        color: 'var(--warning)',
        hint: `A drain was requested ${formatRelative(liveness.requested_at)}: the worker stops its claims and ends its running attempts.`,
      };
    case 'stopped':
      return {
        color: 'var(--muted-foreground)',
        hint: `The worker finished its drain and stopped ${formatRelative(liveness.stopped_at)}. It holds nothing.`,
      };
    case 'dead':
      return {
        color: 'var(--error)',
        hint: `The reaper declared the worker dead ${formatRelative(liveness.dead_at)}; entries of it may wait for the reaper.`,
      };
  }
}

/** The dots of the workers that are up. */
export const UP_KEY: KeyItem[] = [
  { label: 'live', color: 'var(--success)', shape: 'dot', hint: 'The worker beats and claims work.' },
  { label: 'draining', color: 'var(--warning)', shape: 'dot', hint: 'The worker claims nothing new, and it ends after its running work.' },
  { label: 'late', color: 'var(--error)', shape: 'dot', hint: 'The last beat of the worker is late.' },
];

/** The dots of the ended workers. */
export const ENDED_KEY: KeyItem[] = [
  { label: 'stopped', color: 'var(--muted-foreground)', shape: 'dot', hint: 'The worker finished its drain and ended by itself.' },
  { label: 'dead', color: 'var(--error)', shape: 'dot', hint: 'Its beats stood still, and another worker declared it dead.' },
];
