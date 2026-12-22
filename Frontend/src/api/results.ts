import { apiFetch } from '../lib/apiClient';
import type { PagedResponse } from '../types/common';
import type { CheckResultResponse } from '../types/incident';

export const MAX_RESULT_PAGE_SIZE = 200;

export interface ListRequestResultsParams {
  from?: string;
  to?: string;
  page?: number;
  size?: number;
}

export const resultKeys = {
  list: (
    monitorId: string,
    requestId: string,
    params: { from?: string; to?: string; page: number; size: number },
  ) => ['monitors', monitorId, 'requests', requestId, 'results', params] as const,
};

export function normalizeUtcInstantParam(
  raw: string | undefined,
  fieldLabel = 'timestamp',
): string | undefined {
  if (raw === undefined) {
    return undefined;
  }
  const trimmed = raw.trim();
  if (!trimmed) {
    return undefined;
  }
  const parsedMs = Date.parse(trimmed);
  if (!Number.isFinite(parsedMs)) {
    throw new Error(`Invalid ${fieldLabel} UTC timestamp`);
  }
  return new Date(parsedMs).toISOString();
}

export function listRequestResults(
  monitorId: string,
  requestId: string,
  params: ListRequestResultsParams = {},
): Promise<PagedResponse<CheckResultResponse>> {
  const normalizedFrom = normalizeUtcInstantParam(params.from, 'from');
  const normalizedTo = normalizeUtcInstantParam(params.to, 'to');

  if (normalizedFrom && normalizedTo && Date.parse(normalizedFrom) > Date.parse(normalizedTo)) {
    throw new Error('from must not be after to');
  }

  const page = Math.max(0, Math.trunc(params.page ?? 0));
  const rawSize = params.size ?? 50;
  const clampedSize = Math.min(Math.max(Math.trunc(rawSize), 1), MAX_RESULT_PAGE_SIZE);

  const query = new URLSearchParams();
  query.set('page', String(page));
  query.set('size', String(clampedSize));
  if (normalizedFrom) {
    query.set('from', normalizedFrom);
  }
  if (normalizedTo) {
    query.set('to', normalizedTo);
  }

  return apiFetch<PagedResponse<CheckResultResponse>>(
    `/api/v1/monitors/${encodeURIComponent(monitorId)}/requests/${encodeURIComponent(requestId)}/results?${query.toString()}`,
  );
}
