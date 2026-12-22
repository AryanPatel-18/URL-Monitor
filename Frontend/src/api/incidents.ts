import { apiFetch } from '../lib/apiClient';
import type { PagedResponse } from '../types/common';
import type { IncidentResponse } from '../types/incident';
import type { MonitorResponse } from '../types/monitor';

export const MAX_INCIDENT_PAGE_SIZE = 100;
export const MAX_INCIDENTS_CONCURRENCY = 4;

export interface ListMonitorIncidentsParams {
  requestId?: string;
  resolved?: boolean;
  page?: number;
  size?: number;
}

export interface FleetRequestMeta {
  monitorId: string;
  monitorName: string;
  monitorUrl: string;
  requestId: string;
  requestName: string;
  path: string;
  requestMethod: string;
}

export interface FleetIncidentItem extends IncidentResponse {
  monitorId: string;
  monitorName: string;
  monitorUrl: string;
  requestName: string;
  requestPath: string;
  requestMethod: string;
}

export interface FleetIncidentsResult {
  items: FleetIncidentItem[];
  failedMonitors: MonitorResponse[];
  truncatedMonitors: Array<{ id: string; name: string }>;
  totalSucceededMonitors: number;
  requestIndex: Record<string, FleetRequestMeta>;
}

export const incidentKeys = {
  monitor: (
    monitorId: string,
    params: { requestId?: string; resolved?: boolean; page?: number; size?: number },
  ) => ['monitors', monitorId, 'incidents', params] as const,
  detail: (incidentId: string) => ['incidents', incidentId] as const,
  fleet: (params: { monitorId?: string; resolved?: boolean }) =>
    ['incidents', 'fleet', params] as const,
};

export function buildRequestIndexFromMonitors(
  monitors: MonitorResponse[],
): Record<string, FleetRequestMeta> {
  const index: Record<string, FleetRequestMeta> = {};
  for (const monitor of monitors) {
    for (const endpoint of monitor.endpoints ?? []) {
      index[endpoint.id] = {
        monitorId: monitor.id,
        monitorName: monitor.name,
        monitorUrl: monitor.url,
        requestId: endpoint.id,
        requestName: endpoint.name,
        path: endpoint.path,
        requestMethod: String(endpoint.requestMethod),
      };
    }
  }
  return index;
}

export function sortIncidentsDesc<T extends Pick<IncidentResponse, 'startedAt' | 'id'>>(
  items: T[],
): T[] {
  return [...items].sort((a, b) => {
    const aMs = Date.parse(a.startedAt);
    const bMs = Date.parse(b.startedAt);
    const safeA = Number.isFinite(aMs) ? aMs : 0;
    const safeB = Number.isFinite(bMs) ? bMs : 0;
    if (safeB !== safeA) {
      return safeB - safeA;
    }
    return b.id.localeCompare(a.id);
  });
}

export function listMonitorIncidents(
  monitorId: string,
  params: ListMonitorIncidentsParams = {},
): Promise<PagedResponse<IncidentResponse>> {
  const page = Math.max(0, Math.trunc(params.page ?? 0));
  const rawSize = params.size ?? 20;
  const clampedSize = Math.min(Math.max(Math.trunc(rawSize), 1), MAX_INCIDENT_PAGE_SIZE);

  const query = new URLSearchParams();
  query.set('page', String(page));
  query.set('size', String(clampedSize));

  if (params.requestId && params.requestId.trim().length > 0) {
    query.set('requestId', params.requestId.trim());
  }
  if (params.resolved !== undefined) {
    query.set('resolved', params.resolved ? 'true' : 'false');
  }

  return apiFetch<PagedResponse<IncidentResponse>>(
    `/api/v1/monitors/${encodeURIComponent(monitorId)}/incidents?${query.toString()}`,
  );
}

export function getIncident(incidentId: string): Promise<IncidentResponse> {
  return apiFetch<IncidentResponse>(`/api/v1/incidents/${encodeURIComponent(incidentId)}`);
}

export async function runBoundedPool<T, R>(
  items: readonly T[],
  maxConcurrent: number,
  worker: (item: T, index: number) => Promise<R>,
): Promise<R[]> {
  if (items.length === 0) {
    return [];
  }
  const boundedConcurrency = Math.min(
    Math.max(1, Math.trunc(maxConcurrent)),
    MAX_INCIDENTS_CONCURRENCY,
    items.length,
  );
  const results: R[] = new Array<R>(items.length);
  let nextIndex = 0;

  async function consume(): Promise<void> {
    while (nextIndex < items.length) {
      const currentIndex = nextIndex;
      nextIndex += 1;
      results[currentIndex] = await worker(items[currentIndex], currentIndex);
    }
  }

  await Promise.all(Array.from({ length: boundedConcurrency }, () => consume()));
  return results;
}

export interface ListFleetIncidentsOptions {
  resolved?: boolean;
  size?: number;
  onProgress?: (completed: number, total: number) => void;
}

export async function listFleetIncidents(
  monitors: MonitorResponse[],
  options: ListFleetIncidentsOptions = {},
): Promise<FleetIncidentsResult> {
  const requestIndex = buildRequestIndexFromMonitors(monitors);
  if (monitors.length === 0) {
    return {
      items: [],
      failedMonitors: [],
      truncatedMonitors: [],
      totalSucceededMonitors: 0,
      requestIndex,
    };
  }

  let completed = 0;
  const total = monitors.length;
  const size = Math.min(Math.max(Math.trunc(options.size ?? MAX_INCIDENT_PAGE_SIZE), 1), MAX_INCIDENT_PAGE_SIZE);

  type MonitorOutcome =
    | { ok: true; monitor: MonitorResponse; response: PagedResponse<IncidentResponse> }
    | { ok: false; monitor: MonitorResponse };

  const outcomes = await runBoundedPool<MonitorResponse, MonitorOutcome>(
    monitors,
    MAX_INCIDENTS_CONCURRENCY,
    async (monitor) => {
      try {
        const response = await listMonitorIncidents(monitor.id, {
          resolved: options.resolved,
          page: 0,
          size,
        });
        completed += 1;
        options.onProgress?.(completed, total);
        return { ok: true, monitor, response };
      } catch {
        completed += 1;
        options.onProgress?.(completed, total);
        return { ok: false, monitor };
      }
    },
  );

  const merged: FleetIncidentItem[] = [];
  const failedMonitors: MonitorResponse[] = [];
  const truncatedMonitors: Array<{ id: string; name: string }> = [];
  let totalSucceededMonitors = 0;

  for (const outcome of outcomes) {
    if (!outcome.ok) {
      failedMonitors.push(outcome.monitor);
      continue;
    }
    totalSucceededMonitors += 1;
    if (outcome.response.hasNext) {
      truncatedMonitors.push({ id: outcome.monitor.id, name: outcome.monitor.name });
    }
    for (const incident of outcome.response.items) {
      const meta = requestIndex[incident.monitorRequestId];
      merged.push({
        ...incident,
        monitorId: meta?.monitorId ?? outcome.monitor.id,
        monitorName: meta?.monitorName ?? outcome.monitor.name,
        monitorUrl: meta?.monitorUrl ?? outcome.monitor.url,
        requestName: meta?.requestName ?? incident.monitorRequestId,
        requestPath: meta?.path ?? '',
        requestMethod: meta?.requestMethod ?? '',
      });
    }
  }

  return {
    items: sortIncidentsDesc(merged),
    failedMonitors,
    truncatedMonitors,
    totalSucceededMonitors,
    requestIndex,
  };
}
