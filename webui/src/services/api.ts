// One function per read route of the web handler.

import { apiGet, type QueryParams } from '@/lib/http';
import type {
  DataSchedule,
  Meta,
  Page,
  PausedQueue,
  Quarantine,
  RunLimit,
  TaskDetail,
  TaskEntry,
  WorkerFactsRead,
  WorkflowDetail,
  WorkflowEntry,
} from '@/types/api';

export const getMeta = (): Promise<Meta> => apiGet<Meta>('/meta');

export const listTasks = (params: QueryParams): Promise<Page<TaskEntry>> =>
  apiGet<Page<TaskEntry>>('/tasks', params);

export const getTask = (id: string): Promise<TaskDetail> =>
  apiGet<TaskDetail>(`/tasks/${encodeURIComponent(id)}`);

export const listWorkflows = (params: QueryParams): Promise<Page<WorkflowEntry>> =>
  apiGet<Page<WorkflowEntry>>('/workflows', params);

export const getWorkflow = (id: string): Promise<WorkflowDetail> =>
  apiGet<WorkflowDetail>(`/workflows/${encodeURIComponent(id)}`);

export const listQuarantines = (params: QueryParams): Promise<Page<Quarantine>> =>
  apiGet<Page<Quarantine>>('/quarantines', params);

export const listRunLimits = (params: QueryParams): Promise<Page<RunLimit>> =>
  apiGet<Page<RunLimit>>('/run-limits', params);

export const listSchedules = (params: QueryParams): Promise<Page<DataSchedule>> =>
  apiGet<Page<DataSchedule>>('/schedules', params);

export const listPausedQueues = (): Promise<PausedQueue[]> =>
  apiGet<PausedQueue[]>('/queues');

export const listWorkers = (params: QueryParams): Promise<WorkerFactsRead> =>
  apiGet<WorkerFactsRead>('/workers', params);
