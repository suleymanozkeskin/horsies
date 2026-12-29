// The state of a run or of a step as one small icon in the colour of the state.

import type { ReactNode } from 'react';

import {
  Ban,
  Circle,
  CircleAlert,
  CircleArrowRight,
  CircleCheck,
  CircleDashed,
  CircleDot,
  CircleMinus,
  CirclePause,
  CircleX,
  TimerOff,
  type LucideIcon,
} from 'lucide-react';

import { Hint } from '@/components/ui/hint';
import { STEP_MARKS } from '@/components/views/marks';
import { statusColorVar, statusLabel } from '@/lib/status-utils';
import type { StepState, WorkflowRunState } from '@/types/api';

const ICONS: Record<WorkflowRunState, LucideIcon> = {
  ACTIVE: CircleDot,
  PAUSED: CirclePause,
  QUARANTINED: CircleAlert,
  QUARANTINED_WHILE_PAUSED: CircleAlert,
  QUARANTINED_WHILE_ENDING: CircleAlert,
  ENDING: CircleMinus,
  COMPLETED: CircleCheck,
  FAILED: CircleX,
  CANCELLED: Ban,
  EXPIRED: TimerOff,
};

export function StateMark({ state }: { state: WorkflowRunState }): ReactNode {
  const Icon = ICONS[state];
  return <Icon className="size-3.5 shrink-0" style={{ color: statusColorVar(state) }} aria-label={statusLabel(state)} />;
}

const STEP_ICONS: Record<StepState, LucideIcon> = {
  PENDING: CircleDashed,
  READY: Circle,
  STARTED: CircleDot,
  SUCCEEDED: CircleCheck,
  FAILED: CircleX,
  SKIPPED: CircleMinus,
  CANCELLED: Ban,
  KEPT_RUNNING: CircleArrowRight,
};

export function StepMark({ state }: { state: StepState }): ReactNode {
  const Icon = STEP_ICONS[state];
  const { label, color, hint } = STEP_MARKS[state];
  return (
    <Hint text={`${label}: ${hint}`} className="shrink-0">
      <Icon className="size-3.5" style={{ color }} role="img" aria-label={label} />
    </Hint>
  );
}
