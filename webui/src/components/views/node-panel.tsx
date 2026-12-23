// The selected node of a graph: the attempts of its task run, the steps of its
// child run, or what it waits for.

import type { ReactNode } from 'react';

import { runOfStep, STEP_MARKS } from '@/components/views/marks';
import { RunLink, type RunToOpen } from '@/components/views/run-trail';
import { StateChip } from '@/components/views/shared';
import { StepMark } from '@/components/views/state-mark';
import { dueText, waitsForText } from '@/components/views/step-table';
import { TaskDetailPanel } from '@/components/views/task-detail';
import { statusLabel } from '@/lib/status-utils';
import type { ChildRun, GraphNode, Step } from '@/types/api';

function ChildCounts({ child }: { child: ChildRun }): ReactNode {
  return (
    <p className="flex flex-wrap items-center gap-3 text-sm">
      <StateChip state={child.state} hint="The state of the child run." />
      <span className="tabular-nums">
        {child.ended_steps} ended, {child.open_steps} open, {child.failed_steps} failed steps
      </span>
    </p>
  );
}

function NodeFacts({ node, step, names }: { node: GraphNode; step: Step | null; names: Map<number, string> }): ReactNode {
  const due = step === null ? null : dueText(step);
  return (
    <p className="text-sm text-muted-foreground">
      {statusLabel(node.kind)}, waits for {waitsForText(node, names)}
      {due !== null && `, ${due}`}
    </p>
  );
}

/** `names`: the name of each node, by its step number. */
export function NodePanel({ node, step, names, onOpen }: { node: GraphNode; step: Step | null; names: Map<number, string>; onOpen: (run: RunToOpen) => void }): ReactNode {
  const run = step === null ? null : runOfStep(step);
  return (
    <section className="flex flex-col gap-3 border-t border-hairline pt-4" aria-label="Selected node">
      <header className="flex flex-wrap items-center gap-2">
        {step !== null && <StepMark state={step.state} />}
        <h3 className="font-mono text-base font-semibold">{node.node_id}</h3>
        <span className="text-sm text-muted-foreground">{step === null ? 'no step yet' : STEP_MARKS[step.state].label}</span>
        {run !== null && (
          <RunLink run={run} onOpen={onOpen} className="text-sm underline underline-offset-2">
            Open its run
          </RunLink>
        )}
      </header>
      <NodeFacts node={node} step={step} names={names} />
      {step !== null && step.child !== null && <ChildCounts child={step.child} />}
      {run?.kind === 'TASK_RUN' && <TaskDetailPanel key={run.runId} taskRunId={run.runId} layout="below" onOpen={onOpen} />}
    </section>
  );
}
