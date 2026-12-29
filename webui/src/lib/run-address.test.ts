import { describe, expect, it } from 'vitest';

import { runHref, runKindOf } from '@/lib/run-address';

describe('the address of a run', () => {
  it('is the runs page of the mount and the id text', () => {
    expect(runHref('wr_AQIBop3', '/')).toBe('/runs/wr_AQIBop3');
    expect(runHref('tr_AQEBop3', '/monitoring')).toBe('/monitoring/runs/tr_AQEBop3');
  });

  it('tells the kind of the run from the prefix of the id', () => {
    expect(runKindOf('tr_AQEBop3')).toBe('TASK_RUN');
    expect(runKindOf('wr_AQIBop3')).toBe('WORKFLOW_RUN');
    for (const other of ['wk_AQQAAAAB', '0190a3c0-0000-7000-8000-000000000001', '', 'WR_AQIBop3']) {
      expect(runKindOf(other)).toBeNull();
    }
  });
});
