// The refusal of a web route, from the body of its answer, and its words.

import type { ErrorBody } from '@/types/api';
import { API_CODES, type ApiCode } from '@/types/server-codes';

const isApiCode = (code: unknown): code is ApiCode => API_CODES.some(known => known === code);
const isTextList = (value: unknown): value is string[] => Array.isArray(value) && value.every(item => typeof item === 'string');

/** The refusal that `body` holds. `null`: the answer is not of this server, for example of a proxy before it. */
export function refusalOf(body: unknown): ErrorBody | null {
  if (body === null || typeof body !== 'object') {
    return null;
  }
  const { code, detail, parameter, value, accepted } = body as Record<string, unknown>;
  if (!isApiCode(code) || typeof detail !== 'string') {
    return null;
  }
  if (code !== 'QUERY_VALUE_NOT_ACCEPTED') {
    return { code, detail };
  }
  return typeof parameter === 'string' && typeof value === 'string' && isTextList(accepted) ? { code, detail, parameter, value, accepted } : null;
}

/** What the page says of a refusal. A new code has no arm here, so it does not pass the type check. */
export function refusalText(refusal: ErrorBody): string {
  switch (refusal.code) {
    case 'QUERY_VALUE_NOT_ACCEPTED':
      return `${refusal.parameter} does not take "${refusal.value}". It takes ${refusal.accepted.join(', ')}.`;
    case 'HOST_NOT_SERVED':
      return 'This web UI does not serve the host name in the address of this page (HOST_NOT_SERVED). Open it under a host that it serves, or add this one to the hosts of open_to_every_caller where the app makes the web UI.';
    case 'ACCESS_RULE_FAILED':
      return 'Your access could not be checked: the access rule of the app failed (ACCESS_RULE_FAILED). Try again. The log of the server has the cause.';
    case 'OUTCOME_UNKNOWABLE':
      return 'The first command can have been done: retention deleted its record (OUTCOME_UNKNOWABLE). Read the run to see its state.';
    case 'NOT_AUTHORIZED':
    case 'INTENT_HEADER_MISSING':
    case 'INVALID_INPUT':
    case 'ROUTE_NOT_FOUND':
    case 'RUN_NOT_FOUND':
    case 'RUN_DROPPED_BY_RETENTION':
    case 'RUN_DROPPED_OUTSIDE_RETENTION':
    case 'RUN_NOT_FOUND_MAY_STILL_COMMIT':
    case 'RUN_LIMIT_HAS_NO_KEY_FIELD':
    case 'RUN_LIMIT_NOT_KEYED_BY_CREATING_RUN':
    case 'WORKER_NOT_FOUND':
    case 'QUEUE_NOT_REGISTERED':
    case 'SCHEDULE_NOT_REGISTERED':
    case 'RUN_LIMIT_NOT_REGISTERED':
    case 'SCHEDULE_WAS_REMOVED':
    case 'ID_RANGE_NOT_OPEN':
    case 'NOT_QUARANTINED':
    case 'QUARANTINE_NOT_CURRENT':
    case 'COMMAND_ON_OWN_RUN':
    case 'VERSION_MOVE_OF_GRAPH_RUN':
    case 'WORKFLOW_VERSION_NOT_REGISTERED':
    case 'WAKE_UP_ROUTE_NOT_REGISTERED':
    case 'VERSION_MOVE_CHANGES_RUN_LIMIT':
    case 'VERSION_MOVE_DROPS_BUFFERED_SIGNAL':
    case 'RUN_ALREADY_ENDED':
    case 'COMMAND_NOT_ALLOWED_IN_STATE':
    case 'CANCEL_REFUSED_TASK_RUNNING':
    case 'COMMAND_ID_REUSED':
    case 'TASK_RUN_IS_STEP_OF_WORKFLOW_RUN':
    case 'DATABASE_SCHEMA_OBJECT_MISSING':
    case 'DATABASE_PARTITION_MISSING':
    case 'DATABASE_SCHEMA_NOT_OWN_CHAIN':
    case 'DATABASE_SCHEMA_HAS_NO_UPGRADE_PATH':
    case 'DATABASE_SCHEMA_NEWER_THAN_CLIENT':
    case 'DATABASE_SCHEMA_OLDER_THAN_CLIENT':
    case 'DATABASE_OF_OTHER_CLIENT_FAMILY':
    case 'DATABASE_SCHEMA_ROW_UNREADABLE':
    case 'DATABASE_UNAVAILABLE':
    case 'LOST_REPLY':
    case 'READ_FAILED':
    case 'STORED_ROW_REFUSED':
    case 'ASSETS_MISSING':
    case 'REQUEST_BODY_TOO_LARGE':
    case 'WORKER_ALREADY_DECLARED_DEAD':
    case 'FEED_POSITION_AHEAD_OF_READER':
    case 'FEED_GAP':
    case 'STREAM_LIMIT_REACHED':
    case 'UNEXPECTED_REFUSAL':
    case 'SCHEMA_MIGRATION_BLOCKED_BY_OLDER_WORKERS':
    case 'DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT':
      return `${refusal.code}: ${refusal.detail}`;
  }
}
