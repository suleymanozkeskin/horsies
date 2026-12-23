// The state of a run as one small icon in the colour of the state.

import type { ReactNode } from 'react';

import { Ban, CircleAlert, CircleCheck, CircleDot, CircleMinus, CirclePause, CircleX, TimerOff, type LucideIcon } from 'lucide-react';

import { statusColorVar, statusLabel } from '@/lib/status-utils';
import type { WorkflowRunState } from '@/types/api';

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
