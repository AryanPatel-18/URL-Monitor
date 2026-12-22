/**
 * Exact TypeScript mirrors of UrlMonitor Phase 2 + Phase 5.1 monitor, request,
 * test-all, and RequestConfig View/Input DTO contracts.
 */

export const REDACTED_VALUE = '********';

export const AUTO_SECRET_HEADERS = ['authorization', 'cookie', 'x-api-key'] as const;

export const HTTP_METHODS = [
  'GET',
  'HEAD',
  'POST',
  'PUT',
  'DELETE',
  'PATCH',
  'OPTIONS',
] as const;

export const NON_IDEMPOTENT_METHODS = ['POST', 'PUT', 'DELETE', 'PATCH'] as const;

export const METHODS_WITH_BODY = ['POST', 'PUT', 'PATCH', 'DELETE'] as const;

export const MAX_REQUEST_TIMEOUT_WORKER_MS = 30_000;
export const MAX_BODY_UTF8_BYTES = 65_536;
export const DEFAULT_MAX_REQUESTS_PER_MONITOR = 20;

export type HttpMethod = (typeof HTTP_METHODS)[number];
export type AuthType = 'NONE' | 'BEARER' | 'BASIC' | 'API_KEY';
export type ApiKeyLocation = 'HEADER' | 'QUERY';
export type JsonPathOperator =
  | 'EQUALS'
  | 'NOT_EQUALS'
  | 'CONTAINS'
  | 'EXISTS'
  | 'NOT_EXISTS'
  | 'GT'
  | 'GTE'
  | 'LT'
  | 'LTE'
  | 'IN';

export interface JsonPathAssertion {
  path: string;
  op: JsonPathOperator;
  expected?: unknown;
}

export interface AssertionsConfig {
  acceptedStatusCodes?: number[];
  bodyContains?: string[];
  headerEquals?: Record<string, string>;
  jsonPath?: JsonPathAssertion[];
}

export interface HeaderView {
  name: string;
  value?: string;
  isSecret: boolean;
}

export interface BodyView {
  contentType?: string;
  content?: string;
  isSecret: boolean;
}

export interface AuthView {
  type: AuthType;
  hasCredentials: boolean;
  apiKeyName?: string;
  apiKeyIn?: ApiKeyLocation;
  maskedCredential?: string;
}

export interface RequestConfigView {
  schemaVersion: number;
  headers?: HeaderView[];
  body?: BodyView | null;
  auth?: AuthView | null;
  assertions?: AssertionsConfig | null;
}

export interface HeaderInput {
  name: string;
  value: string;
  isSecret?: boolean;
}

export interface BodyInput {
  contentType?: string | null;
  content?: string | null;
  isSecret?: boolean;
}

export interface AuthInput {
  type: AuthType;
  token?: string | null;
  username?: string | null;
  password?: string | null;
  apiKeyName?: string | null;
  apiKeyIn?: ApiKeyLocation | null;
  apiKeyValue?: string | null;
}

export interface RequestConfigInput {
  schemaVersion?: number;
  headers?: HeaderInput[];
  body?: BodyInput | null;
  auth?: AuthInput | null;
  assertions?: AssertionsConfig | null;
}

export interface MonitorRequestResponse {
  id: string;
  monitorId: string;
  name: string;
  path: string;
  requestMethod: HttpMethod | string;
  intervalSeconds: number;
  timeoutMs: number;
  expectedStatusCode: number;
  expectedResponseTimeMs: number | null;
  failureThreshold: number;
  recoveryThreshold: number;
  requestConfig: RequestConfigView | null;
  version: number;
  scheduleAnchorAt: string;
  isActive: boolean;
  effectiveActive: boolean;
  warnings: string[];
  createdAt: string;
  updatedAt: string;
  inheritsMonitorDefaults: boolean;
  inheritsDefaultInterval: boolean;
  inheritsDefaultTimeout: boolean;
}

export interface MonitorResponse {
  id: string;
  userId: string;
  name: string;
  url: string;
  isActive: boolean;
  defaultIntervalSeconds?: number | null;
  defaultTimeoutMs?: number | null;
  defaultRequestConfig?: RequestConfigView | null;
  syncScheduleAnchor: boolean;
  sharedAnchorAt?: string | null;
  endpoints?: MonitorRequestResponse[];
  createdAt: string;
  updatedAt: string;
}

export interface CreateMonitorRequestDto {
  name: string;
  path?: string;
  requestMethod?: HttpMethod | string;
  intervalSeconds?: number | null;
  timeoutMs?: number | null;
  expectedStatusCode?: number;
  expectedResponseTimeMs?: number | null;
  failureThreshold?: number;
  recoveryThreshold?: number;
  requestConfig?: RequestConfigInput | null;
  isActive?: boolean;
  inheritsMonitorDefaults?: boolean;
}

export interface UpdateMonitorRequestDto {
  name?: string;
  path?: string;
  requestMethod?: HttpMethod | string;
  intervalSeconds?: number | null;
  timeoutMs?: number | null;
  expectedStatusCode?: number;
  expectedResponseTimeMs?: number | null;
  failureThreshold?: number;
  recoveryThreshold?: number;
  requestConfig?: RequestConfigInput | null;
  isActive?: boolean;
  inheritsMonitorDefaults?: boolean;
}

export interface BatchCreateMonitorRequestsDto {
  endpoints: CreateMonitorRequestDto[];
}

export interface UpsertMonitorEndpointDto {
  id?: string | null;
  name?: string;
  path?: string;
  requestMethod?: HttpMethod | string;
  intervalSeconds?: number | null;
  timeoutMs?: number | null;
  expectedStatusCode?: number;
  expectedResponseTimeMs?: number | null;
  failureThreshold?: number;
  recoveryThreshold?: number;
  requestConfig?: RequestConfigInput | null;
  isActive?: boolean;
  inheritsMonitorDefaults?: boolean;
}

export interface CreateMonitorRequest {
  name: string;
  url: string;
  isActive?: boolean;
  defaultIntervalSeconds?: number | null;
  defaultTimeoutMs?: number | null;
  defaultRequestConfig?: RequestConfigInput | null;
  syncScheduleAnchor?: boolean;
  endpoints?: CreateMonitorRequestDto[];
}

export interface UpdateMonitorRequest {
  name?: string;
  url?: string;
  isActive?: boolean;
  defaultIntervalSeconds?: number | null;
  defaultTimeoutMs?: number | null;
  defaultRequestConfig?: RequestConfigInput | null;
  syncScheduleAnchor?: boolean;
  clearDefaultIntervalSeconds?: boolean;
  clearDefaultTimeoutMs?: boolean;
  endpoints?: UpsertMonitorEndpointDto[];
}

export interface EndpointTestResult {
  monitorRequestId: string;
  name: string;
  path: string;
  requestMethod: HttpMethod | string;
  isSuccess: boolean;
  httpStatusCode: number | null;
  responseTimeMs: number | null;
  errorType: string | null;
  errorMessage: string | null;
  warnings: string[];
}

export interface MonitorTestAllResponse {
  monitorId: string;
  testedAt: string;
  totalEndpoints: number;
  passedCount: number;
  failedCount: number;
  results: EndpointTestResult[];
}
