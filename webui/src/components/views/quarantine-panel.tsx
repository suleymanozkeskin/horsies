// Why a run is quarantined: the reason, the step of the record that it names
// with the steps around it, what the code does there now, and else the facts
// that the server wrote down.

import type { ReactNode } from 'react';

import { CircleAlert } from 'lucide-react';

import { Hint } from '@/components/ui/hint';
import { StepMark } from '@/components/views/state-mark';
import { codeWords, QUARANTINE_WORDS, type CodeWords } from '@/lib/quarantine-words';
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

/** One call of the code: the number of its step, what it is and its subject. */
function CallCard({ stepSeq, kind, subject, mark, isNamed }: { stepSeq: number | null; kind: string; subject: string; mark?: ReactNode; isNamed: boolean }): ReactNode {
  return (
    <div className={cn('flex w-52 shrink-0 flex-col gap-1 rounded-xl border bg-card px-3 py-2', isNamed ? 'border-2 border-error' : 'border-hairline')}>
      <span className="flex items-center gap-1.5 text-xs text-muted-foreground">
        {stepSeq !== null && <span className="font-mono tabular-nums">{stepSeq}</span>}
        {kind}
        {mark !== undefined && <span className="ml-auto">{mark}</span>}
      </span>
      <span className="min-h-5 truncate font-mono text-sm font-semibold" title={subject}>
        {subject}
      </span>
    </div>
  );
}

const Join = (): ReactNode => <span className="h-px w-6 shrink-0 bg-muted-foreground" aria-hidden />;

const ROW = 'flex items-center gap-x-6';
const ROW_NAME = 'w-20 shrink-0 text-xs text-muted-foreground';

function RecordRow({ around, named, subjectOf }: { around: Step[]; named: number | null; subjectOf: (step: Step) => string }): ReactNode {
  return (
    <div className={ROW}>
      <span className={ROW_NAME}>the record</span>
      <ol className="flex items-center" aria-label="The record">
        {around.map((step, place) => (
          <li key={step.step_seq} className="flex items-center" aria-current={step.step_seq === named ? 'step' : undefined}>
            {place > 0 && <Join />}
            <CallCard stepSeq={step.step_seq} kind={kindWords(step.kind)} subject={subjectOf(step)} mark={<StepMark state={step.state} />} isNamed={step.step_seq === named} />
          </li>
        ))}
      </ol>
    </div>
  );
}

/** What the code does now, under the recorded step that it differs from. */
function CodeRow({ code, stepSeq, hasStepBefore, detail }: { code: CodeWords; stepSeq: number | null; hasStepBefore: boolean; detail: string }): ReactNode {
  return (
    <div className={ROW}>
      <span className={ROW_NAME}>the code now</span>
      <div className="flex items-center" role="group" aria-label="The code now">
        {/* The place of the step before, so the card stands under its counterpart. */}
        {hasStepBefore && <span className="w-58 shrink-0" aria-hidden />}
        <CallCard stepSeq={stepSeq} kind={code.kind} subject={code.subject} isNamed />
        <Join />
        <Hint text={detail} className="inline-flex shrink-0 items-center gap-1.5 rounded-full border border-hairline-strong px-2.5 py-1 text-xs">
          <CircleAlert className="size-3.5" style={{ color: 'var(--quarantine)' }} aria-hidden />
          stopped here
        </Hint>
      </div>
    </div>
  );
}

export function QuarantinePanel({ detail, reason }: { detail: WorkflowDetail; reason: QuarantineReason }): ReactNode {
  const { run, steps, signals, open_waits } = detail;
  const taken = takenSignals(signals);
  const waitsFor = new Map(open_waits.map(wait => [wait.step_seq, wait.signal_names]));
  const named = run.quarantine_step_seq;
  const around = stepsAround(steps, named);
  return (
    <section className="flex flex-col gap-3 rounded-xl bg-glass-inset p-4" aria-label="Quarantine">
      <h3 className="text-sm font-semibold">
        <Hint text={`${reason}. An operator unblocks the run after the cause is fixed.`}>
          {QUARANTINE_WORDS[reason]}
          {named !== null && ` at step ${named}`}
        </Hint>
      </h3>
      <div className="flex flex-col gap-3 overflow-x-auto">
        {around.length > 0 && <RecordRow around={around} named={named} subjectOf={step => step.node_id ?? stepSubject(step, taken, waitsFor)} />}
        {run.quarantine_code_now !== null && (
          <CodeRow
            code={codeWords(run.quarantine_code_now, reason)}
            stepSeq={named}
            hasStepBefore={around.length > 0 && around[0]?.step_seq !== named}
            detail={run.quarantine_detail ?? QUARANTINE_WORDS[reason]}
          />
        )}
      </div>
      {/* The cards say the whole difference of two calls. For the same call with
          another input, the text names the fields that changed. */}
      {run.quarantine_detail !== null && (run.quarantine_code_now === null || reason === 'STEP_INPUT_CHANGED') && (
        <div className="flex flex-wrap items-baseline gap-x-6 gap-y-2">
          <span className={ROW_NAME}>{reason === 'STEP_INPUT_CHANGED' ? 'the change' : 'the cause'}</span>
          <pre className="min-w-0 flex-1 font-mono text-xs break-words whitespace-pre-wrap" aria-label="Quarantine detail">
            {run.quarantine_detail}
          </pre>
        </div>
      )}
    </section>
  );
}
