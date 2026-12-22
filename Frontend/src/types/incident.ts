/**
 * Exact TypeScript mirrors of UrlMonitor IncidentResponse, CheckResultResponse (R-6),
 * and worker/dry-run errorType constants.
 */

export const PERSISTED_CHECK_ERROR_TYPES = [
  'TIMEOUT',
  'RESPONSE_TOO_LARGE',
  'SSRF_BLOCKED',
  'DNS_ERROR',
  'TLS_ERROR',
  'CONNECT_ERROR',
  'HTTP_ERROR',
  'RESPONSE_TIME_EXCEEDED',
  'STATUS_MISMATCH',
  'ASSERTION_FAILED',
] as const;

export const DRY_RUN_ERROR_TYPE = 'CONFIG_DECRYPT_ERROR' as const;

export const ALL_CHECK_ERROR_TYPES = [
  ...PERSISTED_CHECK_ERROR_TYPES,
  DRY_RUN_ERROR_TYPE,
] as const;

export type CheckErrorType = (typeof ALL_CHECK_ERROR_TYPES)[number];

export interface IncidentResponse {
  id: string;
  monitorRequestId: string;
  startedAt: string;
  resolvedAt: string | null;
  isResolved: boolean;
  failureCount: number;
  createdAt: string;
}

export interface CheckResultResponse {
  id: string;
  executionId: string;
  monitorRequestId: string;
  isSuccess: boolean;
  httpStatusCode: number | null;
  responseTimeMs: number | null;
  errorType: CheckErrorType | string | null;
  errorMessage: string | null;
  checkedAt: string;
  completedAt: string;
}
