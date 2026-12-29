import { describe, expect, it } from 'vitest';

import { groupRows, shareAxisEnd } from '@/lib/run-groups';
import type { RunGroup } from '@/types/api';

const quiet: RunGroup = { name: 'quiet', counts: [{ status: 'COMPLETED', count: 4 }] };
const failing: RunGroup = {
  name: 'failing',
  counts: [
    { status: 'FAILED', count: 1 },
    { status: 'COMPLETED', count: 2 },
    { status: 'CANCELLED', count: 1 },
    { status: 'RUNNING', count: 6 },
    { status: 'WAITING', count: 0 },
  ],
};
const started: RunGroup = { name: 'started', counts: [{ status: 'RUNNING', count: 2 }] };

describe('the rows of the groups', () => {
  it('puts the highest share of failed runs first', () => {
    expect(groupRows([quiet, started, failing]).map(row => row.name)).toEqual(['failing', 'quiet', 'started']);
  });

  it('takes the share from the ended runs only', () => {
    const [row] = groupRows([failing]);
    expect(row).toMatchObject({ runs: 10, live: 6, failed: 1, failedShare: { kind: 'OF_ENDED', share: 0.25 } });
    expect(row?.counts.map(count => count.status)).toEqual(['RUNNING', 'COMPLETED', 'FAILED', 'CANCELLED']);
  });

  it('has no share while no run ended', () => {
    expect(groupRows([started])[0]?.failedShare).toEqual({ kind: 'NONE_ENDED' });
  });

  it('has an axis to a half until a share passes it', () => {
    const half: RunGroup = { name: 'half', counts: [{ status: 'FAILED', count: 1 }, { status: 'COMPLETED', count: 1 }] };
    const most: RunGroup = { name: 'most', counts: [{ status: 'FAILED', count: 2 }, { status: 'COMPLETED', count: 1 }] };
    expect(shareAxisEnd(groupRows([half]))).toBe(0.5);
    expect(shareAxisEnd(groupRows([half, most]))).toBe(1);
  });
});
