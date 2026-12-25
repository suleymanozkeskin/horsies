import { describe, expect, it } from 'vitest';

import { concerns, type QueryTopic, type TopicKey } from '@/lib/feed-concerns';
import type { FeedEvent, FeedEventKind } from '@/types/api';

const RUN = 'tr_1';
const OWNER = 'wr_1';

function event(kind: FeedEventKind, facts: Partial<FeedEvent> = {}): FeedEvent {
  return {
    kind,
    subject: null,
    other: null,
    code: 1,
    detail: 0,
    number: 0,
    at: '2026-12-12T10:00:00.000000Z',
    ...facts,
  };
}

function topicsOf(kind: FeedEventKind): QueryTopic[] {
  const topics: QueryTopic[] = [
    'health',
    'limit-runs',
    'meta',
    'fleet',
    'quarantines',
    'recent-tasks',
    'run-limits',
    'runs',
    'schedules',
    'tasks',
    'worker-configuration',
    'worker-history',
    'workers',
    'workflows',
  ];
  return topics.filter(topic => concerns([topic, {}], event(kind)));
}

describe('the answers that an event concerns', () => {
  it('names each list that the event can change', () => {
    expect(topicsOf('TASK_RUN_SENT')).toEqual([
      'limit-runs',
      'recent-tasks',
      'run-limits',
      'runs',
      'schedules',
      'tasks',
    ]);
    expect(topicsOf('TASK_RUN_ENDED')).toEqual(['limit-runs', 'recent-tasks', 'run-limits', 'runs', 'tasks']);
    expect(topicsOf('ATTEMPT_SUPERSEDED')).toEqual(['recent-tasks', 'tasks']);
    expect(topicsOf('WORKFLOW_RUN_STARTED')).toEqual([
      'limit-runs',
      'quarantines',
      'run-limits',
      'runs',
      'schedules',
      'workflows',
    ]);
    expect(topicsOf('WORKFLOW_RUN_EVENT')).toEqual([
      'limit-runs',
      'quarantines',
      'run-limits',
      'runs',
      'workflows',
    ]);
    expect(topicsOf('WAKE_UP_ENDED')).toEqual([]);
    expect(topicsOf('SIGNAL_RECEIVED')).toEqual([]);
    expect(topicsOf('CHILD_PROCESS_INCIDENT')).toEqual(['health', 'worker-history', 'workers']);
    expect(topicsOf('SCHEDULE_FIRE_REFUSED')).toEqual(['schedules']);
    expect(topicsOf('HELD_CALL_REFUSED')).toEqual([]);
  });

  it('reads the detail of a run again only for an event of that run or of its work', () => {
    const task: TopicKey = ['task', RUN];
    const owner: TopicKey = ['workflow', OWNER];
    const ended = event('TASK_RUN_ENDED', { subject: RUN, other: OWNER });

    expect(concerns(task, ended)).toBe(true);
    expect(concerns(owner, ended)).toBe(true);
    expect(concerns(['workflow', 'wr_2'], ended)).toBe(false);
    expect(concerns(owner, event('WAKE_UP_ENDED', { subject: OWNER }))).toBe(true);
  });

  it('reads the fires of a schedule again for its newest run, and for a refused fire', () => {
    const key = (newest: string | null): TopicKey => ['schedule-fires', newest, 'nightly', 0];
    expect(concerns(key(RUN), event('TASK_RUN_ENDED', { subject: RUN }))).toBe(true);
    expect(concerns(key(RUN), event('TASK_RUN_ENDED', { subject: 'tr_2' }))).toBe(false);
    expect(concerns(key(null), event('TASK_RUN_SENT'))).toBe(false);
    expect(concerns(key(null), event('SCHEDULE_FIRE_REFUSED'))).toBe(true);
  });
});
