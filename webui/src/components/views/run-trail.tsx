// The runs that the reader opened from one another, and the way back.

import type { ReactNode } from 'react';

import { Button } from '@/components/ui/button';
import type { RunKind } from '@/types/api';

/** A run to open: its kind, its id, and the name that the trail shows. */
export interface RunToOpen {
  kind: RunKind;
  runId: string;
  label: string;
}

/** The name of a listed run; a click opens the run. */
export function RunName({ run, onOpen }: { run: RunToOpen; onOpen: (run: RunToOpen) => void }): ReactNode {
  return (
    <button
      type="button"
      className="cursor-pointer rounded-sm text-left font-mono underline-offset-2 hover:underline focus-visible:outline-2 focus-visible:outline-ring"
      onClick={() => onOpen(run)}
    >
      {run.label}
    </button>
  );
}

/** `trail` with `run` opened from its last run. A run that is in the trail
 * already leads back to its place, so the trail never holds a run twice. */
export function trailTo(trail: RunToOpen[], run: RunToOpen): RunToOpen[] {
  const place = trail.findIndex(each => each.runId === run.runId);
  return place === -1 ? [...trail, run] : trail.slice(0, place + 1);
}

/** The runs of `trail` in order; each one before the last is a way back. */
export function Trail({ trail, onTrail }: { trail: RunToOpen[]; onTrail: (trail: RunToOpen[]) => void }): ReactNode {
  return (
    <nav className="flex flex-wrap items-center gap-1 text-sm" aria-label="Opened runs">
      {trail.map((run, place) => (
        <span key={run.runId} className="inline-flex items-center gap-1">
          {place > 0 && <span aria-hidden>›</span>}
          {place === trail.length - 1 ? (
            <span className="px-2 font-semibold" aria-current="page">
              {run.label}
            </span>
          ) : (
            <Button variant="ghost" size="sm" className="h-7 px-2" onClick={() => onTrail(trail.slice(0, place + 1))}>
              {run.label}
            </Button>
          )}
        </span>
      ))}
    </nav>
  );
}
