import { apiFetch } from '../lib/apiClient';
import type {
  CreateMonitorRequest,
  MonitorResponse,
  MonitorTestAllResponse,
  UpdateMonitorRequest,
} from '../types/monitor';

export const monitorKeys = {
  all: ['monitors'] as const,
  detail: (monitorId: string) => ['monitors', monitorId] as const,
};

export function listMonitors(): Promise<MonitorResponse[]> {
  return apiFetch<MonitorResponse[]>('/api/v1/monitors');
}

export function getMonitor(monitorId: string): Promise<MonitorResponse> {
  return apiFetch<MonitorResponse>(`/api/v1/monitors/${encodeURIComponent(monitorId)}`);
}

export function createMonitor(dto: CreateMonitorRequest): Promise<MonitorResponse> {
  return apiFetch<MonitorResponse>('/api/v1/monitors', {
    method: 'POST',
    body: dto,
  });
}

export function updateMonitor(
  monitorId: string,
  dto: UpdateMonitorRequest,
): Promise<MonitorResponse> {
  return apiFetch<MonitorResponse>(`/api/v1/monitors/${encodeURIComponent(monitorId)}`, {
    method: 'PUT',
    body: dto,
  });
}

export function deleteMonitor(monitorId: string): Promise<void> {
  return apiFetch<void>(`/api/v1/monitors/${encodeURIComponent(monitorId)}`, {
    method: 'DELETE',
  });
}

export function testAllMonitorEndpoints(
  monitorId: string,
  includeInactive = false,
): Promise<MonitorTestAllResponse> {
  const query = includeInactive ? 'true' : 'false';
  // Never attach a short AbortSignal so 65s synchronous backend execution completes inside 90s proxy window (M-1).
  return apiFetch<MonitorTestAllResponse>(
    `/api/v1/monitors/${encodeURIComponent(monitorId)}/test-all?includeInactive=${query}`,
    {
      method: 'POST',
    },
  );
}
