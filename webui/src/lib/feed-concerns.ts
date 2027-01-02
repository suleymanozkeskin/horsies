// Which events of the feed concern which answer that the page keeps. An event
// makes the page read again only the answers that it can change.

import type { FeedEvent } from '@/types/api';

/** What a kept answer is about: the first part of its query key. */
export type QueryTopic =
  | 'feed-events'
  | 'fleet'
  | 'health'
  | 'limit-runs'
  | 'meta'
  | 'names'
  | 'quarantines'
  | 'recent-tasks'
  | 'run-limits'
  | 'run-related'
  | 'runs'
  | 'schedule-fires'
  | 'schedules'
  | 'task'
  | 'tasks'
  | 'worker-configuration'
  | 'worker-history'
  | 'workers'
  | 'workflow'
  | 'workflow-history'
  | 'workflow-timing'
  | 'workflows';

/** The key of a kept answer: its topic, then its run id or its filters. */
export type TopicKey = readonly [QueryTopic, ...unknown[]];

// Every query of the page has a topic key, so a new query does not compile
// before this file says which events concern it.
declare module '@tanstack/react-query' {
  interface Register {
    queryKey: TopicKey;
  }
}

/** Whether `event` is about the run `runId`: its subject, or the run that
 *  owns, sent, started or was the source of it. */
function names(event: FeedEvent, runId: unknown): boolean {
  return event.subject === runId || event.other === runId;
}

/** Whether `event` can change the answer with the key `key`. */
export function concerns([topic, detail]: TopicKey, event: FeedEvent): boolean {
  switch (topic) {
    case 'task':
    case 'workflow':
    case 'workflow-history':
    case 'workflow-timing':
    case 'run-related':
      return names(event, detail);
    case 'tasks':
    case 'recent-tasks':
      return (
        event.kind === 'TASK_RUN_SENT' ||
        event.kind === 'TASK_RUN_ENDED' ||
        event.kind === 'ATTEMPT_SUPERSEDED'
      );
    case 'workflows':
    case 'quarantines':
      return event.kind === 'WORKFLOW_RUN_STARTED' || event.kind === 'WORKFLOW_RUN_EVENT';
    case 'run-limits':
    case 'limit-runs':
    case 'runs':
      return (
        event.kind === 'TASK_RUN_SENT' ||
        event.kind === 'TASK_RUN_ENDED' ||
        event.kind === 'WORKFLOW_RUN_STARTED' ||
        event.kind === 'WORKFLOW_RUN_EVENT'
      );
    // The key names the newest fired run, or null before the first fire; a new
    // fire changes the key.
    case 'schedule-fires':
      return (detail !== null && names(event, detail)) || event.kind === 'SCHEDULE_FIRE_REFUSED';
    // A fire sends a task run or starts a workflow run, or it is refused.
    case 'schedules':
      return (
        event.kind === 'TASK_RUN_SENT' ||
        event.kind === 'WORKFLOW_RUN_STARTED' ||
        event.kind === 'SCHEDULE_FIRE_REFUSED'
      );
    case 'health':
    case 'workers':
    case 'worker-history':
      return event.kind === 'CHILD_PROCESS_INCIDENT';
    // One reading for all viewers, which the server keeps for some seconds: each
    // event would read the same answer again.
    case 'fleet':
    // A worker writes it once, at its start.
    case 'worker-configuration':
    // The stream itself writes the events that it received.
    case 'feed-events':
    // A name is registered when a worker starts with it, which is no event.
    case 'names':
    case 'meta':
      return false;
  }
}

/** Whether the events of the feed keep the answer with the key `key` current. While the feed is
 * away, or after events that the page did not get, such an answer can be old. */
export function followsTheFeed([topic]: TopicKey): boolean {
  switch (topic) {
    case 'task':
    case 'workflow':
    case 'workflow-history':
    case 'workflow-timing':
    case 'run-related':
    case 'tasks':
    case 'recent-tasks':
    case 'workflows':
    case 'quarantines':
    case 'run-limits':
    case 'limit-runs':
    case 'runs':
    case 'schedule-fires':
    case 'schedules':
    case 'health':
    case 'workers':
    case 'worker-history':
      return true;
    case 'fleet':
    case 'worker-configuration':
    case 'feed-events':
    case 'names':
    case 'meta':
      return false;
  }
}
