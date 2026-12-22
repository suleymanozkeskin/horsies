// The runs that the reader opened from one another, and the way back. Each run
// that the page names is a link to the address of the run.

import type { ComponentProps, MouseEvent, ReactNode } from 'react';

import { Button } from '@/components/ui/button';
import { shortIdText } from '@/components/views/shared';
import { runHref, runKindOf } from '@/lib/run-address';
import { cn } from '@/lib/utils';
import type { RunKind } from '@/types/api';

/** A run to open: its kind, its id, and the name that the trail shows. */
export interface RunToOpen {
  kind: RunKind;
  runId: string;
  label: string;
}

/** Whether a click asks this page to follow the link. With another button or
 * a held key the browser follows it: a new tab, a new window, a download. */
const isPlainClick = (event: MouseEvent): boolean =>
  event.button === 0 && !event.metaKey && !event.ctrlKey && !event.shiftKey && !event.altKey;

/** A link to `run`. A plain click opens the run in the page that shows the
 * link; its address serves a new tab, a copy and a bookmark. */
export function RunLink({
  run,
  onOpen,
  ...anchor
}: { run: RunToOpen; onOpen: (run: RunToOpen) => void } & Omit<ComponentProps<'a'>, 'href' | 'onClick'>): ReactNode {
  return (
    <a
      {...anchor}
      href={runHref(run.runId)}
      onClick={event => {
        if (isPlainClick(event)) {
          event.preventDefault();
          onOpen(run);
        }
      }}
    />
  );
}

/** The name of a listed run, as a link to the run. */
export function RunName({ run, onOpen }: { run: RunToOpen; onOpen: (run: RunToOpen) => void }): ReactNode {
  return (
    <RunLink
      run={run}
      onOpen={onOpen}
      className="rounded-sm font-mono underline-offset-2 hover:underline focus-visible:outline-2 focus-visible:outline-ring"
    >
      {run.label}
    </RunLink>
  );
}

/** A link to `run` with the look of a small button. */
export function RunButton({
  run,
  onOpen,
  className,
  children,
}: {
  run: RunToOpen;
  onOpen: (run: RunToOpen) => void;
  className?: string;
  children: ReactNode;
}): ReactNode {
  return (
    <Button asChild variant="outline" size="sm" className={cn('h-6 px-2 text-xs', className)}>
      <RunLink run={run} onOpen={onOpen}>
        {children}
      </RunLink>
    </Button>
  );
}

/** `trail` with `run` opened from its last run. A run that is in the trail
 * already leads back to its place, so the trail never holds a run twice. */
export function trailTo(trail: RunToOpen[], run: RunToOpen): RunToOpen[] {
  const place = trail.findIndex(each => each.runId === run.runId);
  return place === -1 ? [...trail, run] : trail.slice(0, place + 1);
}

/** The part of the runs `opened` that leads to the run `runId`. A run that
 * the reader did not open here (somebody followed its address) is a trail of
 * its own. `null`: `runId` is no run id. */
export function trailAt(opened: RunToOpen[], runId: string): RunToOpen[] | null {
  const place = opened.findIndex(each => each.runId === runId);
  if (place !== -1) {
    return opened.slice(0, place + 1);
  }
  const kind = runKindOf(runId);
  return kind === null ? null : [{ kind, runId, label: `run ${shortIdText(runId)}` }];
}

/** Whether `opened` begins with the runs of `trail`. */
export const leadsAlong = (opened: RunToOpen[], trail: RunToOpen[]): boolean =>
  trail.every((run, place) => opened[place]?.runId === run.runId);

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
            <Button asChild variant="ghost" size="sm" className="h-7 px-2">
              <RunLink run={run} onOpen={() => onTrail(trail.slice(0, place + 1))}>
                {run.label}
              </RunLink>
            </Button>
          )}
        </span>
      ))}
    </nav>
  );
}
