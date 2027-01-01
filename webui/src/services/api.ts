// One function per read route of the web handler.

import { apiGet, apiGetWith, type QueryParams } from '@/lib/http';
import type {
  ChildExits,
  BusiestKeys,
  DataSchedule,
  Fleet,
  Health,
  HistoryEvent,
  LimitLoadAnswer,
  LimitRunsPage,
  LoadWindow,
  RunPage,
  Meta,
  Page,
  Quarantine,
  RunLimit,
  TaskDetail,
  NameList,
  RecentTasks,
  ScheduleFire,
  StepTiming,
  TaskEntry,
  WorkerFactsRead,
  WorkerConfiguration,
  WorkerLoad,
  WorkflowDetail,
  WorkflowEntry,
} from '@/types/api';

export const getMeta = (): Promise<Meta> => apiGet<Meta>('/meta');

export const listTasks = (params: QueryParams): Promise<Page<TaskEntry>> =>
  apiGet<Page<TaskEntry>>('/tasks', params);

/** The newest task runs, counted, filtered and sorted. */
export const getRecentTasks = (params: QueryParams): Promise<RecentTasks> =>
  apiGet<RecentTasks>('/tasks/recent-summary', params);

/** The registered names of one kind, for a filter. */
export const getNames = (kind: 'TASK' | 'WORKFLOW'): Promise<NameList> => apiGet<NameList>('/names', { kind });

export const getTask = (id: string): Promise<TaskDetail> =>
  apiGet<TaskDetail>(`/tasks/${encodeURIComponent(id)}`);

export const listWorkflows = (params: QueryParams): Promise<Page<WorkflowEntry>> =>
  apiGet<Page<WorkflowEntry>>('/workflows', params);

export const getWorkflow = (id: string): Promise<WorkflowDetail> =>
  apiGet<WorkflowDetail>(`/workflows/${encodeURIComponent(id)}`);

/** The events of a workflow run, the oldest first. */
export const listHistory = (id: string, params: QueryParams): Promise<Page<HistoryEvent>> =>
  apiGet<Page<HistoryEvent>>(`/workflows/${encodeURIComponent(id)}/history`, params);

/** The times of the attempts of the steps of a workflow run. */
export const getStepTiming = (id: string): Promise<StepTiming> =>
  apiGet<StepTiming>(`/workflows/${encodeURIComponent(id)}/timing`);

export const listQuarantines = (params: QueryParams): Promise<Page<Quarantine>> =>
  apiGet<Page<Quarantine>>('/quarantines', params);

export const listRunLimits = (params: QueryParams): Promise<Page<RunLimit>> =>
  apiGet<Page<RunLimit>>('/run-limits', params);

export const listSchedules = (params: QueryParams): Promise<Page<DataSchedule>> =>
  apiGet<Page<DataSchedule>>('/schedules', params);

/** The deaths of child processes, by worker and exit kind. */
export const getChildExits = (): Promise<ChildExits> => apiGet<ChildExits>('/workers/incidents');

/** What the whole cluster does now: one reading for all viewers. */
export const getFleet = (): Promise<Fleet> => apiGet<Fleet>('/fleet');

export const listWorkers = (params: QueryParams): Promise<WorkerFactsRead> =>
  apiGet<WorkerFactsRead>('/workers', params);

export const getWorkerHistory = (workerId: number, window: LoadWindow): Promise<WorkerLoad> =>
  apiGet<WorkerLoad>(`/workers/${workerId}/history`, { window });

/** What a worker started with: one read for a page, because it never changes. */
export const getWorkerConfiguration = (workerId: number): Promise<WorkerConfiguration> =>
  apiGet<WorkerConfiguration>(`/workers/${workerId}/configuration`);

/** The health read. It has the status 503 when a check fails, and its checks are in the body then too. A 503 with no checks
 * is a failure of the read, for example a database that does not answer. */
export const getHealth = (): Promise<Health> =>
  apiGetWith<Health>('/health', (status, body) => status === 503 && body !== null && typeof body === 'object' && 'checks' in body);

export const listRuns = (params: QueryParams): Promise<RunPage> =>
  apiGet<RunPage>('/runs', params);

/** The busiest keys of a run limit, the longest wait first. */
export const getBusiestKeys = (name: string, params: QueryParams): Promise<BusiestKeys> =>
  apiGet<BusiestKeys>(`/run-limits/${encodeURIComponent(name)}/keys`, params);

/** The load of every run limit over the newest task runs. */
export const getLimitLoad = (): Promise<LimitLoadAnswer> => apiGet<LimitLoadAnswer>('/run-limits/load');

export const listLimitRuns = (name: string, params: QueryParams): Promise<LimitRunsPage> =>
  apiGet<LimitRunsPage>(`/run-limits/${encodeURIComponent(name)}/runs`, params);

// ---- operator commands ----

import { apiPost } from '@/lib/http';
import type { CommandAnswer } from '@/types/api';

/** What each command sends. A repeat after a lost answer has the same `command_id`. */
export interface CommandRequest {
  reason: string;
  /** A UUIDv7. */
  command_id: string;
}

export const cancelTask = (id: string, request: CommandRequest): Promise<CommandAnswer> =>
  apiPost<CommandAnswer>(`/tasks/${encodeURIComponent(id)}/cancel`, {
    ...request,
    scope: 'STOP_IF_RUNNING',
  });

/** One operator command on a workflow run, with the fields that it needs. */
export type WorkflowCommandRequest =
  | { name: 'pause' | 'resume' }
  /** Running steps finish; steps that wait are stopped. */
  | { name: 'cancel' | 'fail'; running_steps: 'LET_RUNNING_STEPS_FINISH' }
  | { name: 'unblock'; quarantine_id: number }
  | { name: 'move_to_version'; version: number };

export const commandWorkflow = (
  id: string,
  { name, ...fields }: WorkflowCommandRequest,
  request: CommandRequest
): Promise<CommandAnswer> => apiPost<CommandAnswer>(`/workflows/${encodeURIComponent(id)}/commands/${name}`, { ...request, ...fields });

/** The fires of a schedule since a time, the newest first. */
export const listScheduleFires = (name: string, params: QueryParams): Promise<Page<ScheduleFire>> =>
  apiGet<Page<ScheduleFire>>(`/schedules/${encodeURIComponent(name)}/fires`, params);

export const commandSchedule = (
  name: string,
  command: 'pause' | 'resume',
  request: CommandRequest
): Promise<CommandAnswer> => apiPost<CommandAnswer>(`/schedules/${encodeURIComponent(name)}/${command}`, request);

export const commandQueue = (name: string, command: 'pause' | 'resume', request: CommandRequest): Promise<CommandAnswer> =>
  apiPost<CommandAnswer>(`/queues/${encodeURIComponent(name)}/${command}`, request);

export const drainWorker = (workerId: number, request: CommandRequest): Promise<CommandAnswer> =>
  apiPost<CommandAnswer>(`/workers/${workerId}/drain`, request);
