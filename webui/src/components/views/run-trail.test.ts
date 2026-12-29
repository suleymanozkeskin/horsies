import { describe, expect, it } from 'vitest';

import { trailTo, type RunToOpen } from '@/components/views/run-trail';
import { shortIdText } from '@/components/views/shared';
import { completedTask, quarantinedDurableRun, waitingGraphRun } from '@/test/server-views';

const run = (runId: string): RunToOpen => ({ kind: 'WORKFLOW_RUN', runId, label: runId });

describe('the trail of opened runs', () => {
  it('adds a new run at its end', () => {
    expect(trailTo([run('a')], run('b'))).toEqual([run('a'), run('b')]);
  });

  it('goes back to a run that is in it, so a child that opens its parent makes no loop', () => {
    expect(trailTo([run('a'), run('b'), run('c')], run('a'))).toEqual([run('a')]);
  });
});

describe('the short text of a run id', () => {
  it('keeps the kind and tells runs of the same time apart', () => {
    const ids = [
      completedTask.run.task_run_id,
      quarantinedDurableRun.run.workflow_run_id,
      waitingGraphRun.run.workflow_run_id,
    ];
    const short = ids.map(shortIdText);
    expect(new Set(short).size).toBe(ids.length);
    expect(short.map(text => text.slice(0, 4))).toEqual(['tr_…', 'wr_…', 'wr_…']);
    expect(ids.every((id, index) => id.endsWith(short[index]!.slice(4)))).toBe(true);
  });
});
