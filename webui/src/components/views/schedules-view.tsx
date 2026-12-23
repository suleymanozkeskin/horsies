// The schedules: what each one fired and what became of it, and when it fires
// next, on one axis of the distance from now.

import { type ReactNode } from 'react';

import { keepPreviousData, useQuery } from '@tanstack/react-query';
import { Ban, CircleAlert, CircleCheck, CircleDot, CircleX, OctagonX, TimerOff, type LucideIcon } from 'lucide-react';

import { Hint } from '@/components/ui/hint';
import { CommandButton, Effect } from '@/components/views/command-button';
import { RunOpener } from '@/components/views/run-detail-view';
import { RunLink, type RunToOpen } from '@/components/views/run-trail';
import { errorText, ListStates, StateChip } from '@/components/views/shared';
import { useInView } from '@/hooks/use-in-view';
import { useMeta } from '@/hooks/use-meta';
import { useNow } from '@/hooks/use-now';
import { usePages } from '@/hooks/use-pages';
import { formatMilliseconds, formatTime } from '@/lib/format-duration';
import { nowAxis, nowPct, nowTicks, type NowAxis } from '@/lib/now-axis';
import { LIVE_LIST_REFRESH_MS, whileLive } from '@/lib/refresh-timers';
import { runKindOf } from '@/lib/run-address';
import { comingFires, FIRE_RESULTS, fireResult, type FireResult } from '@/lib/schedule-fires';
import { patternTextWords } from '@/lib/schedule-words';
import { statusLabel } from '@/lib/status-utils';
import { instantMs } from '@/lib/time-text';
import { cn } from '@/lib/utils';
import { commandSchedule, listScheduleFires, listSchedules } from '@/services/api';
import type { DataSchedule, ScheduleFire } from '@/types/api';

const HOUR_MS = 3_600_000;
const DAY_MS = 24 * HOUR_MS;
/** How many coming fires a row asks for: the most that the server gives. */
const NEXT_FIRES = 50;
/** How many of its newest fires a row shows. */
const SHOWN_FIRES = 50;
const TICK_MS = 1_000;

const RESULT_MARKS: Record<FireResult, { icon: LucideIcon; color: string; label: string }> = {
  completed: { icon: CircleCheck, color: 'var(--success)', label: 'fired, run completed' },
  open: { icon: CircleDot, color: 'var(--info)', label: 'fired, run open' },
  quarantined: { icon: CircleAlert, color: 'var(--error-dark)', label: 'fired, run quarantined' },
  failed: { icon: CircleX, color: 'var(--error)', label: 'fired, run failed' },
  cancelled: { icon: Ban, color: 'var(--cancelled)', label: 'fired, run cancelled' },
  'deadline passed': { icon: TimerOff, color: 'var(--warning-dark)', label: 'fired, deadline passed' },
  refused: { icon: OctagonX, color: 'var(--warning-dark)', label: 'refused, no run' },
};

const COLUMNS = 'grid grid-cols-[minmax(11rem,16rem)_minmax(0,1fr)_6rem_4rem_minmax(5.5rem,auto)] items-center gap-x-5';

// ---- the axis ----

function AxisLines({ axis }: { axis: NowAxis }): ReactNode {
  return (
    <>
      {nowTicks(axis).map(({ pct, text }) => (
        <span key={text} className="absolute inset-y-0 w-px bg-hairline" style={{ left: `${pct}%` }} aria-hidden />
      ))}
      <span className="absolute inset-y-0 w-0.5 -translate-x-1/2 bg-primary" style={{ left: '50%' }} aria-hidden />
    </>
  );
}

function AxisLabels({ axis }: { axis: NowAxis }): ReactNode {
  return (
    <span className="relative h-full font-mono text-10" aria-hidden>
      {nowTicks(axis).map(({ pct, text }) => (
        <span key={text} className="absolute bottom-1 -translate-x-1/2 whitespace-nowrap" style={{ left: `${pct}%` }}>
          {text}
        </span>
      ))}
      <span className="absolute bottom-1 -translate-x-1/2 font-semibold text-foreground" style={{ left: '50%' }}>
        now
      </span>
    </span>
  );
}

// ---- the marks of a row ----

/** Every fact of a fire in one line. */
export function fireWords(fire: ScheduleFire): string {
  const skipped = fire.skipped_before === 0 ? '' : `, ${fire.skipped_before} fire times skipped before it`;
  const time = formatTime(fire.fire_time);
  if (fire.kind === 'REFUSED') {
    return `${time}: refused, ${statusLabel(fire.cause)}${skipped}`;
  }
  const by = fire.fired_by === 'COMMAND' ? ' by a command' : '';
  return `${time}: fired${by}, ${fire.target_name} ${fireResult(fire)}${skipped}`;
}

function FireMark({ fire, pct, onOpen }: { fire: ScheduleFire; pct: number; onOpen: (run: RunToOpen) => void }): ReactNode {
  const { icon: Icon, color } = RESULT_MARKS[fireResult(fire)];
  const words = fireWords(fire);
  const icon = <Icon className="size-4 rounded-full bg-background" style={{ color }} aria-hidden />;
  const kind = fire.kind === 'FIRED' ? runKindOf(fire.run_id) : null;
  return (
    <Hint text={words} className="absolute top-1/2 z-10 -translate-1/2 hover:z-20" style={{ left: `${pct}%` }}>
      {fire.kind === 'FIRED' && kind !== null ? (
        <RunLink run={{ kind, runId: fire.run_id, label: fire.target_name }} onOpen={onOpen} aria-label={`${words}, open its run`} className="block rounded-full focus-visible:outline-2 focus-visible:outline-ring">
          {icon}
        </RunLink>
      ) : (
        <span role="img" aria-label={words}>
          {icon}
        </span>
      )}
    </Hint>
  );
}

function ComingMarks({ schedule, axis, nowMs }: { schedule: DataSchedule; axis: NowAxis; nowMs: number }): ReactNode {
  const { drawn, restFromPct } = comingFires(schedule.next_fires, axis, nowMs);
  return (
    <>
      {drawn.map(({ at, pct }, place) => (
        <Hint key={at} text={`${place === 0 ? 'fires next' : 'fires'} at ${formatTime(at)}`} className="absolute top-1/2 z-10 -translate-1/2" style={{ left: `${pct}%` }}>
          <span className={cn('block size-3 rounded-full bg-background', place === 0 ? 'border-2 border-foreground' : 'border border-muted-foreground')} role="img" aria-label={`fires at ${formatTime(at)}`} />
        </Hint>
      ))}
      {restFromPct !== null && <span className="absolute top-1/2 right-0 h-px bg-muted-foreground" style={{ left: `calc(${restFromPct}% + 9px)` }} aria-hidden />}
    </>
  );
}

/** The fires of the last day. Its key names the newest fired run, so a new fire
 * and the end of that run read it again, and other events do not. */
function useFires(schedule: DataSchedule, enabled: boolean, nowMs: number) {
  const sinceMs = Math.floor((nowMs - DAY_MS) / HOUR_MS) * HOUR_MS;
  return useQuery({
    queryKey: ['schedule-fires', schedule.last_fire_subject_id, schedule.name, sinceMs],
    queryFn: () => listScheduleFires(schedule.name, { since: new Date(sinceMs).toISOString(), size: SHOWN_FIRES }),
    enabled,
    placeholderData: keepPreviousData,
    refetchInterval: ({ state }) => whileLive(state.data?.entries.some(fire => fireResult(fire) === 'open') ?? false, LIVE_LIST_REFRESH_MS),
  });
}

function ScheduleTrack({ schedule, axis, nowMs, onOpen }: { schedule: DataSchedule; axis: NowAxis; nowMs: number; onOpen: (run: RunToOpen) => void }): ReactNode {
  const { ref, wasSeen } = useInView<HTMLSpanElement>();
  const fires = useFires(schedule, wasSeen, nowMs);
  const entries = fires.data?.entries ?? [];
  const marks = entries.map(fire => ({ fire, pct: nowPct(axis, Math.min(instantMs(fire.fire_time) - nowMs, -1)) }));
  const oldest = marks.at(-1);
  return (
    <span ref={ref} className="relative block h-9">
      <AxisLines axis={axis} />
      {/* The newest fire is drawn last, so it lies on top. */}
      {[...marks].reverse().map(({ fire, pct }) => (
        <FireMark key={`${fire.fire_time} ${fire.kind}`} fire={fire} pct={pct} onOpen={onOpen} />
      ))}
      {fires.data?.has_more === true && oldest !== undefined && (
        <span className="absolute top-1/2 left-0 h-px bg-muted-foreground" style={{ width: `calc(${oldest.pct}% - 9px)` }} aria-hidden />
      )}
      {fires.error !== null && <span className="absolute inset-y-0 left-0 z-20 flex items-center bg-background pr-2 text-xs text-error">{errorText(fires.error)}</span>}
      <ComingMarks schedule={schedule} axis={axis} nowMs={nowMs} />
    </span>
  );
}

// ---- the rows ----

const OWNER_HINT: Record<DataSchedule['owner'], string> = {
  CODE: 'The program declares this schedule.',
  DATA: 'The app set this schedule at run time.',
};

function ScheduleRow({ schedule, axis, nowMs, canAct, onOpen }: { schedule: DataSchedule; axis: NowAxis; nowMs: number; canAct: boolean; onOpen: (run: RunToOpen) => void }): ReactNode {
  const isPaused = schedule.firing_state === 'PAUSED';
  return (
    <li className={cn(COLUMNS, 'min-h-11 border-t border-hairline py-1 text-xs')}>
      <span className="flex min-w-0 flex-col">
        <Hint text={OWNER_HINT[schedule.owner]} className="truncate font-mono text-sm font-semibold">
          {schedule.name}
        </Hint>
        <span className="truncate text-muted-foreground" title={schedule.pattern}>
          {patternTextWords(schedule.pattern)} · {schedule.timezone}
        </span>
      </span>
      <ScheduleTrack schedule={schedule} axis={axis} nowMs={nowMs} onOpen={onOpen} />
      <span className="text-right font-mono tabular-nums">
        {isPaused ? (
          <StateChip state="PAUSED" hint={`Paused since ${formatTime(schedule.paused_at)}. No run fires until an operator resumes it.`} />
        ) : (
          <Hint text={formatTime(schedule.next_fire_at)}>in {formatMilliseconds(Math.max(instantMs(schedule.next_fire_at) - nowMs, 0))}</Hint>
        )}
      </span>
      <span className="flex flex-col text-right font-mono tabular-nums">
        {schedule.fire_count.toLocaleString('en-US')}
        {schedule.skipped_since_fire > 0 && (
          <Hint text="Fire times that passed with no fire since the last one." className="text-10 text-warning-dark">
            {schedule.skipped_since_fire} skipped
          </Hint>
        )}
      </span>
      <span className="text-right">
        <CommandButton
          label={isPaused ? 'Resume' : 'Pause'}
          hint="Pause or resume the firing of this schedule."
          enabled={canAct}
          isMain={isPaused}
          subject={`schedule ${schedule.name}`}
          title={`${isPaused ? 'Resume' : 'Pause'} the schedule ${schedule.name}`}
          effects={
            isPaused ? (
              <Effect is="goes_on">
                it fires again; of the fire times that passed, at most the newest {schedule.catch_up} {schedule.catch_up === 1 ? 'fires' : 'fire'}
              </Effect>
            ) : (
              <Effect is="waits">it starts no run until you resume it</Effect>
            )
          }
          confirm={isPaused ? 'resume the schedule' : 'pause the schedule'}
          done={isPaused ? 'resumed' : 'paused'}
          send={request => commandSchedule(schedule.name, isPaused ? 'resume' : 'pause', request)}
          refreshKeys={['schedules']}
        />
      </span>
    </li>
  );
}

function FireKey(): ReactNode {
  return (
    <ul className="flex flex-wrap items-center gap-x-4 gap-y-1 text-xs" aria-label="Key">
      {FIRE_RESULTS.map(result => {
        const { icon: Icon, color, label } = RESULT_MARKS[result];
        return (
          <li key={result} className="inline-flex items-center gap-1.5">
            <Icon className="size-3.5" style={{ color }} aria-hidden />
            {label}
          </li>
        );
      })}
      <li className="inline-flex items-center gap-1.5">
        <span className="block size-3 rounded-full border-2 border-foreground" aria-hidden />
        next
      </li>
      <li className="inline-flex items-center gap-1.5">
        <span className="block size-3 rounded-full border border-muted-foreground" aria-hidden />
        later
      </li>
      <li className="inline-flex items-center gap-1.5">
        <span className="block h-px w-4 bg-muted-foreground" aria-hidden />
        and so on
      </li>
    </ul>
  );
}

function Schedules({ onOpen }: { onOpen: (run: RunToOpen) => void }): ReactNode {
  const nowMs = useNow(TICK_MS);
  const { meta } = useMeta();
  const canAct = meta?.actions === 'ENABLED' && meta.can_act;
  // A fire comes by an event, and a schedule is no run.
  const pages = usePages<DataSchedule>(['schedules'], { size: 100, next_fires: NEXT_FIRES }, listSchedules, () => false);
  const schedules = [...pages.entries].sort((a, b) => instantMs(a.next_fire_at) - instantMs(b.next_fire_at));
  const axis = nowAxis(Math.max(0, ...schedules.filter(each => each.firing_state === 'FIRING').map(each => instantMs(each.next_fire_at) - nowMs)));
  return (
    <div className="flex flex-col gap-4">
      <div className="flex flex-wrap items-center justify-between gap-x-6 gap-y-2">
        <h1 className="text-lg font-semibold">Schedules</h1>
        <FireKey />
      </div>
      <ListStates
        isLoading={pages.isLoading}
        error={pages.error}
        count={schedules.length}
        emptyText="no schedule"
        hasMore={pages.hasMore}
        isLoadingMore={pages.isLoadingMore}
        onLoadMore={pages.loadMore}
        onRetry={pages.refetch}
      >
        <div className="overflow-x-auto">
          <div className="min-w-[56rem]">
            <div className={cn(COLUMNS, 'h-6 text-xs text-muted-foreground')}>
              <span>distance from now, log scale</span>
              <AxisLabels axis={axis} />
              <span className="text-right">next</span>
              <span className="text-right">fired</span>
              <span />
            </div>
            <ul aria-label="Schedules">
              {schedules.map(schedule => (
                <ScheduleRow key={schedule.name} schedule={schedule} axis={axis} nowMs={nowMs} canAct={canAct} onOpen={onOpen} />
              ))}
            </ul>
          </div>
        </div>
      </ListStates>
    </div>
  );
}

/** The schedules, or the run that the reader opened from a fire. */
export function SchedulesView(): ReactNode {
  return <RunOpener page="/schedules" list={open => <Schedules onOpen={open} />} />;
}
