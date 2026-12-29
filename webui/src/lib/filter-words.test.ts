import { describe, expect, it } from 'vitest';

import { recentFilterWords, workflowFilterWords } from '@/lib/filter-words';
import { NO_FILTERS } from '@/lib/recent-runs';

describe('the words of a filter', () => {
  it('has none while no filter is set', () => {
    expect(recentFilterWords(NO_FILTERS)).toBeNull();
    expect(workflowFilterWords({ name: null, form: null, state: null })).toBeNull();
  });

  it('names each filter of the task runs', () => {
    expect(recentFilterWords({ ...NO_FILTERS, status: 'FAILED', task: 'print_label' })).toBe('no failed run of print_label');
    expect(recentFilterWords({ ...NO_FILTERS, queue: 'payments', worker: '3', errorCode: 'CardDeclined', retriedOnly: true })).toBe(
      'no run in payments on worker 3 with CardDeclined with a retry'
    );
  });

  it('names each filter of the workflow runs', () => {
    expect(workflowFilterWords({ state: 'PAUSED', form: 'GRAPH', name: 'order' })).toBe('no paused graph run of order');
    expect(workflowFilterWords({ state: 'QUARANTINED', form: 'GRAPH', name: null })).toBe('no quarantined run');
  });
});
