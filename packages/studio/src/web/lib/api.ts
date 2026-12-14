/**
 * The one place a studio API response turns into data or an `Error`. Every caller used to
 * hand-roll this, and three of them ignored the server's `{ error: { message } }` envelope, so
 * the same failure surfaced with a different sentence depending on which screen you were on.
 */

import type { ApiVersionsResponse, LogDirListResponse } from '../../shared/contracts/cluster';
import { rejectSession, withAuthHeaders } from './auth';
import { apiUrl } from './base-path';

interface ErrorEnvelope {
  readonly error?: { readonly message?: string };
}

export async function assertOk(res: Response, what: string): Promise<void> {
  if (res.ok) return;
  if (res.status === 401) rejectSession();
  const body = (await res.json().catch(() => null)) as ErrorEnvelope | null;
  throw new Error(body?.error?.message ?? `${what} failed with ${String(res.status)}`);
}

export async function apiGet<T>(path: string, signal?: AbortSignal): Promise<T> {
  const res = await fetch(apiUrl(path), { headers: withAuthHeaders(), signal });
  await assertOk(res, `GET ${path}`);
  return (await res.json()) as T;
}

export async function apiSend<T>(
  method: 'POST' | 'PATCH' | 'DELETE',
  path: string,
  body?: unknown,
  signal?: AbortSignal,
): Promise<T> {
  const headers = withAuthHeaders(body === undefined ? undefined : { 'content-type': 'application/json' });
  const res = await fetch(apiUrl(path), {
    method,
    headers,
    signal,
    ...(body === undefined ? {} : { body: JSON.stringify(body) }),
  });
  await assertOk(res, `${method} ${path}`);
  return (await res.json()) as T;
}

/**
 * `GET /api/health` also returns the studio's own `version`; it is deliberately not modelled here
 * because the UI never shows a version number.
 */
export interface HealthResponse {
  readonly status: string;
  readonly readOnly: boolean;
  readonly uptimeSeconds: number;
}

export type ClusterStatus =
  | { readonly connected: true; readonly brokerCount: number; readonly clusterId: string | null }
  | { readonly connected: false };

export const healthQueryKey = ['health'] as const;
export const clusterQueryKey = ['cluster'] as const;

export const fetchHealth = (): Promise<HealthResponse> => apiGet<HealthResponse>('/api/health');
export const fetchClusterStatus = (): Promise<ClusterStatus> => apiGet<ClusterStatus>('/api/cluster');

export const logDirsQueryKey = ['cluster', 'log-dirs'] as const;
export const fetchLogDirs = (): Promise<LogDirListResponse> => apiGet<LogDirListResponse>('/api/cluster/log-dirs');

export const apiVersionsQueryKey = ['cluster', 'api-versions'] as const;
export const fetchApiVersions = (): Promise<ApiVersionsResponse> =>
  apiGet<ApiVersionsResponse>('/api/cluster/api-versions');
