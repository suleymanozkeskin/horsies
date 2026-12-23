// Why a run is quarantined: the reason, the step of the record that it names
// with the steps around it, and the facts that the server wrote down.

import type { ReactNode } from 'react';

import { Hint } from '@/components/ui/hint';
import { StepMark } from '@/components/views/state-mark';
import { QUARANTINE_WORDS } from '@/lib/quarantine-words';
import { kindWords, stepSubject, takenSignals } from '@/lib/run-timeline';
import { cn } from '@/lib/utils';
import type { QuarantineReason, Step, WorkflowDetail } from '@/types/api';

/** The step that the quarantine names, with the recorded one before it and the
 * one after it. Empty: the reason is about no one step, or the record does not
 * hold the step yet. */
export function stepsAround(steps: Step[], stepSeq: number | null): Step[] {
  const place = steps.findIndex(step => step.step_seq === stepSeq);
  return place === -1 ? [] : steps.slice(Math.max(place - 1, 0), place + 2);
}

function RecordedStep({ step, subject, isNamed }: { step: Step; subject: string; isNamed: boolean }): ReactNode {
  return (
    <li
      className={cn('flex w-52 flex-col gap-1 rounded-xl border bg-card px-3 py-2', isNamed ? 'border-2 border-error' : 'border-hairline')}
      aria-current={isNamed ? 'step' : undefined}
    >
      <span className="flex items-center gap-1.5 text-xs text-muted-foreground">
        <span className="font-mono tabular-nums">{step.step_seq}</span>
        {kindWords(step.kind)}
        <span className="ml-auto">
          <StepMark state={step.state} />
        </span>
      </span>
      <span className="truncate font-mono text-sm font-semibold" title={subject}>
        {subject}
      </span>
    </li>
  );
}

export function QuarantinePanel({ detail, reason }: { detail: WorkflowDetail; reason: QuarantineReason }): ReactNode {
  const { run, steps, signals, open_waits } = detail;
  const taken = takenSignals(signals);
  const waitsFor = new Map(open_waits.map(wait => [wait.step_seq, wait.signal_names]));
  const around = stepsAround(steps, run.quarantine_step_seq);
  return (
    <section className="flex flex-col gap-3 rounded-xl bg-glass-inset p-4" aria-label="Quarantine">
      <h3 className="text-sm font-semibold">
        <Hint text={`${reason}. An operator unblocks the run after the cause is fixed.`}>
          {QUARANTINE_WORDS[reason]}
          {run.quarantine_step_seq !== null && ` at step ${run.quarantine_step_seq}`}
        </Hint>
      </h3>
      {around.length > 0 && (
        <div className="flex flex-wrap items-center gap-x-6 gap-y-2">
          <span className="w-20 text-xs text-muted-foreground">the record</span>
          <ol className="flex flex-wrap gap-3" aria-label="The record">
            {around.map(step => (
              <RecordedStep key={step.step_seq} step={step} subject={step.node_id ?? stepSubject(step, taken, waitsFor)} isNamed={step.step_seq === run.quarantine_step_seq} />
            ))}
          </ol>
        </div>
      )}
      {run.quarantine_detail !== null && (
        <div className="flex flex-wrap items-baseline gap-x-6 gap-y-2">
          <span className="w-20 text-xs text-muted-foreground">the cause</span>
          <pre className="min-w-0 flex-1 font-mono text-xs break-words whitespace-pre-wrap" aria-label="Quarantine detail">
            {run.quarantine_detail}
          </pre>
        </div>
      )}
    </section>
  );
}
