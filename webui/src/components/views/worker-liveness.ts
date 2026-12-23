import { formatRelative } from '@/lib/format-duration';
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
