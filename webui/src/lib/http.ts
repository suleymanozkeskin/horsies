// Typed fetch wrapper for the web API.
//
// Two deliberate properties:
//   1. HTTP status is preserved on the thrown error. 404 (retention removed the
//      row), 409 (lost a CAS race) and 503 (broker unreachable) drive different
//      UX, so collapsing them into a boolean would erase the distinction.
//   2. Transport failures are a *different* error type from HTTP responses. A
//      POST that never got a response is not proof the action had no effect, so
//      the action layer must be able to tell the two apart.

import { uiConfig } from '@/lib/config';
import { refusalOf } from '@/lib/refusal';
import type { ErrorBody } from '@/types/api';

/** A query value. Arrays serialize as repeated keys; null/undefined are dropped. */
export type QueryValue = string | number | boolean | string[] | null | undefined;

export type QueryParams = Record<string, QueryValue>;

/** The server answered with a non-2xx status. */
export class ApiError extends Error {
  readonly status: number;
  /** The closed code of the refusal body, else null. */
  readonly code: string | null;
  /** Human-readable `detail` from the body, else null. */
  readonly detail: string | null;
  /** The whole refusal, when the answer is of this server, else null. */
  readonly refusal: ErrorBody | null;

  constructor(args: {
    status: number;
    code: string | null;
    detail: string | null;
    refusal?: ErrorBody | null;
  }) {
    super(args.detail ?? args.code ?? `HTTP ${args.status}`);
    this.name = 'ApiError';
    this.status = args.status;
    this.code = args.code;
    this.detail = args.detail;
    this.refusal = args.refusal ?? null;
  }
}

/** The request never produced a response (offline, DNS, abort, timeout). */
export class NetworkError extends Error {
  override readonly cause: unknown;

  constructor(cause: unknown) {
    super('The request could not be sent.');
    this.name = 'NetworkError';
    this.cause = cause;
  }
}

/**
 * Repeated-key serialization: `?status=A&status=B`. Empty arrays, null and undefined are omitted so
 * an unset dimension never reaches the server as an empty filter.
 */
export function serializeParams(params: QueryParams): string {
  const search = new URLSearchParams();
  for (const [key, value] of Object.entries(params)) {
    if (value === null || value === undefined) {
      continue;
    }
    if (Array.isArray(value)) {
      for (const item of value) {
        search.append(key, item);
      }
      continue;
    }
    search.append(key, String(value));
  }
  const query = search.toString();
  return query === '' ? '' : `?${query}`;
}

/** The code, the detail and the refusal of an error body of any shape. */
function parseErrorBody(body: unknown): {
  code: string | null;
  detail: string | null;
  refusal: ErrorBody | null;
} {
  if (body === null || typeof body !== 'object') {
    return { code: null, detail: null, refusal: null };
  }
  const record = body as Record<string, unknown>;
  const detail = record.detail;
  const code = record.code;
  return {
    code: typeof code === 'string' ? code : null,
    detail: typeof detail === 'string' ? detail : null,
    refusal: refusalOf(body),
  };
}

async function readJson(response: Response): Promise<unknown> {
  const text = await response.text();
  if (text === '') {
    return null;
  }
  try {
    return JSON.parse(text) as unknown;
  } catch {
    // A proxy or gateway can answer with HTML; keep it as the detail string.
    return { detail: text };
  }
}

/** Whether an answer that is not 2xx is still the answer of the route, and no failure. */
type IsAnswer = (status: number, body: unknown) => boolean;

const onlySuccess: IsAnswer = () => false;

async function request<T>(
  path: string,
  init: RequestInit,
  params?: QueryParams,
  isAnswer: IsAnswer = onlySuccess
): Promise<T> {
  const url = `${uiConfig.apiBase}${path}${params ? serializeParams(params) : ''}`;
  let response: Response;
  try {
    response = await fetch(url, init);
  } catch (cause) {
    throw new NetworkError(cause);
  }

  const body = await readJson(response);
  if (!response.ok && !isAnswer(response.status, body)) {
    const parsed = parseErrorBody(body);
    throw new ApiError({ status: response.status, ...parsed });
  }
  return body as T;
}

export function apiGet<T>(path: string, params?: QueryParams): Promise<T> {
  return request<T>(path, { method: 'GET', headers: { Accept: 'application/json' } }, params);
}

/** As `apiGet`, for a route that also answers with a status that is not 2xx: `isAnswer` names those answers. */
export function apiGetWith<T>(path: string, isAnswer: IsAnswer): Promise<T> {
  return request<T>(path, { method: 'GET', headers: { Accept: 'application/json' } }, undefined, isAnswer);
}

/**
 * Every mutating call carries `X-Perennial-Intent: action`. The server rejects a
 * POST without it with 403, which stops a cross-site form post from reaching an
 * action endpoint.
 */
export function apiPost<T>(path: string, body: unknown = {}): Promise<T> {
  return request<T>(path, {
    method: 'POST',
    headers: {
      Accept: 'application/json',
      'Content-Type': 'application/json',
      'X-Perennial-Intent': 'action',
    },
    body: JSON.stringify(body),
  });
}

/**
 * A GET whose answer is text (the event stream window). `signal` ends a
 * request that the page no longer needs.
 */
export async function apiGetText(
  path: string,
  params: QueryParams,
  signal: AbortSignal
): Promise<string> {
  const url = `${uiConfig.apiBase}${path}${serializeParams(params)}`;
  let response: Response;
  try {
    response = await fetch(url, { method: 'GET', headers: { Accept: 'text/event-stream' }, signal });
  } catch (cause) {
    throw new NetworkError(cause);
  }
  const text = await response.text();
  if (!response.ok) {
    let body: unknown = null;
    try {
      body = JSON.parse(text) as unknown;
    } catch {
      body = { detail: text };
    }
    throw new ApiError({ status: response.status, ...parseErrorBody(body) });
  }
  return text;
}
