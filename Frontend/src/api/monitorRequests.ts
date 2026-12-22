import { apiFetch } from '../lib/apiClient';
import type {
  BatchCreateMonitorRequestsDto,
  CreateMonitorRequestDto,
  MonitorRequestResponse,
  UpdateMonitorRequestDto,
} from '../types/monitor';

export const monitorRequestKeys = {
  list: (monitorId: string) => ['monitors', monitorId, 'requests'] as const,
  detail: (monitorId: string, requestId: string) =>
    ['monitors', monitorId, 'requests', requestId] as const,
};

export function listMonitorRequests(monitorId: string): Promise<MonitorRequestResponse[]> {
  return apiFetch<MonitorRequestResponse[]>(
    `/api/v1/monitors/${encodeURIComponent(monitorId)}/requests`,
  );
}

export function getMonitorRequest(
  monitorId: string,
  requestId: string,
): Promise<MonitorRequestResponse> {
  return apiFetch<MonitorRequestResponse>(
    `/api/v1/monitors/${encodeURIComponent(monitorId)}/requests/${encodeURIComponent(requestId)}`,
  );
}

export function createMonitorRequest(
  monitorId: string,
  dto: CreateMonitorRequestDto,
): Promise<MonitorRequestResponse> {
  return apiFetch<MonitorRequestResponse>(
    `/api/v1/monitors/${encodeURIComponent(monitorId)}/requests`,
    {
      method: 'POST',
      body: dto,
    },
  );
}

export function createMonitorRequestsBatch(
  monitorId: string,
  dto: BatchCreateMonitorRequestsDto,
): Promise<MonitorRequestResponse[]> {
  return apiFetch<MonitorRequestResponse[]>(
    `/api/v1/monitors/${encodeURIComponent(monitorId)}/requests/batch`,
    {
      method: 'POST',
      body: dto,
    },
  );
}

export function updateMonitorRequest(
  monitorId: string,
  requestId: string,
  dto: UpdateMonitorRequestDto,
): Promise<MonitorRequestResponse> {
  return apiFetch<MonitorRequestResponse>(
    `/api/v1/monitors/${encodeURIComponent(monitorId)}/requests/${encodeURIComponent(requestId)}`,
    {
      method: 'PUT',
      body: dto,
    },
  );
}

export function deleteMonitorRequest(monitorId: string, requestId: string): Promise<void> {
  return apiFetch<void>(
    `/api/v1/monitors/${encodeURIComponent(monitorId)}/requests/${encodeURIComponent(requestId)}`,
    {
      method: 'DELETE',
    },
  );
}
