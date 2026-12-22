import type { ApiErrorResponse, FieldValidationError } from '../types/common';

export const AUTH_SESSION_STORAGE_KEY = 'monitor_urls_auth_session';
const SAFE_REQUEST_ID_REGEX = /^[A-Za-z0-9._-]{1,64}$/;

export interface ApiErrorOptions {
  status: number;
  error: string;
  message: string;
  path: string;
  fieldErrors?: FieldValidationError[];
  requestId?: string | null;
}

export class ApiError extends Error {
  readonly status: number;
  readonly error: string;
  readonly path: string;
  readonly fieldErrors: FieldValidationError[];
  readonly requestId: string | null;

  constructor(options: ApiErrorOptions) {
    super(options.message);
    this.name = 'ApiError';
    this.status = options.status;
    this.error = options.error;
    this.path = options.path;
    this.fieldErrors = options.fieldErrors ?? [];
    this.requestId = options.requestId ?? null;
  }
}

export interface ApiFetchOptions extends Omit<RequestInit, 'body'> {
  body?: unknown;
  token?: string;
  skipAuth?: boolean;
  ignoreUnauthorized?: boolean;
}

type UnauthorizedHandler = (() => void) | null;

let unauthorizedHandler: UnauthorizedHandler = null;
let isExpiringSession = false;

export function configureUnauthorizedHandler(handler: UnauthorizedHandler): void {
  unauthorizedHandler = handler;
  isExpiringSession = false;
}

export function resetUnauthorizedGuard(): void {
  isExpiringSession = false;
}

function triggerUnauthorized(): void {
  if (isExpiringSession || !unauthorizedHandler) {
    return;
  }
  isExpiringSession = true;
  unauthorizedHandler();
}

export function createRequestId(): string {
  let candidate: string;
  if (typeof globalThis.crypto !== 'undefined' && typeof globalThis.crypto.randomUUID === 'function') {
    candidate = globalThis.crypto.randomUUID();
  } else {
    candidate = `req-${Date.now().toString(36)}-${Math.random().toString(36).slice(2, 10)}`;
  }
  const normalized = candidate.replace(/[^A-Za-z0-9._-]/g, '').slice(0, 64);
  return SAFE_REQUEST_ID_REGEX.test(normalized) ? normalized : `req-${Date.now()}`;
}

function getStoredSessionToken(): string | null {
  try {
    if (typeof sessionStorage === 'undefined') {
      return null;
    }
    const raw = sessionStorage.getItem(AUTH_SESSION_STORAGE_KEY);
    if (!raw) {
      return null;
    }
    const parsed = JSON.parse(raw) as { accessToken?: unknown };
    return typeof parsed.accessToken === 'string' && parsed.accessToken.length > 0
      ? parsed.accessToken
      : null;
  } catch {
    return null;
  }
}

function isApiErrorPayload(value: unknown): value is Partial<ApiErrorResponse> {
  return typeof value === 'object' && value !== null;
}

export async function apiFetch<T>(path: string, options: ApiFetchOptions = {}): Promise<T> {
  const {
    body,
    token,
    skipAuth = false,
    ignoreUnauthorized = false,
    headers: rawHeaders,
    ...restInit
  } = options;

  const baseUrl = import.meta.env.VITE_API_BASE_URL ?? '';
  const url = `${baseUrl}${path}`;

  const headers = new Headers(rawHeaders);
  if (!headers.has('Accept')) {
    headers.set('Accept', 'application/json');
  }

  let requestId = headers.get('X-Request-Id');
  if (!requestId || !SAFE_REQUEST_ID_REGEX.test(requestId)) {
    requestId = createRequestId();
    headers.set('X-Request-Id', requestId);
  }

  let serializedBody: BodyInit | undefined;
  if (body !== undefined) {
    if (
      typeof body === 'string' ||
      body instanceof FormData ||
      body instanceof URLSearchParams ||
      body instanceof Blob ||
      body instanceof ArrayBuffer
    ) {
      serializedBody = body;
    } else {
      serializedBody = JSON.stringify(body);
      if (!headers.has('Content-Type')) {
        headers.set('Content-Type', 'application/json');
      }
    }
  }

  if (!skipAuth && !headers.has('Authorization')) {
    const activeToken = token ?? getStoredSessionToken();
    if (activeToken) {
      headers.set('Authorization', `Bearer ${activeToken}`);
    }
  }

  // Note: Never attach a client AbortController timeout < 90_000ms so 65s synchronous POST /test-all completes cleanly (M-1).
  const response = await fetch(url, {
    ...restInit,
    headers,
    body: serializedBody,
  });

  const responseRequestId = response.headers.get('X-Request-Id') ?? requestId;

  if (response.status === 401 && !skipAuth && !ignoreUnauthorized) {
    triggerUnauthorized();
  }

  if (!response.ok) {
    const rawText = await response.text().catch(() => '');
    let parsed: unknown = null;
    if (rawText) {
      try {
        parsed = JSON.parse(rawText);
      } catch {
        parsed = null;
      }
    }

    if (isApiErrorPayload(parsed)) {
      throw new ApiError({
        status: typeof parsed.status === 'number' ? parsed.status : response.status,
        error: typeof parsed.error === 'string' ? parsed.error : response.statusText || 'Error',
        message:
          typeof parsed.message === 'string' && parsed.message.length > 0
            ? parsed.message
            : `Request failed with status ${response.status}`,
        path: typeof parsed.path === 'string' ? parsed.path : path,
        fieldErrors: Array.isArray(parsed.fieldErrors)
          ? parsed.fieldErrors.filter(
              (item): item is FieldValidationError =>
                typeof item === 'object' &&
                item !== null &&
                typeof (item as FieldValidationError).field === 'string' &&
                typeof (item as FieldValidationError).message === 'string',
            )
          : [],
        requestId: responseRequestId,
      });
    }

    throw new ApiError({
      status: response.status,
      error: response.statusText || 'Error',
      message: rawText.trim() || `Request failed with status ${response.status}`,
      path,
      fieldErrors: [],
      requestId: responseRequestId,
    });
  }

  if (response.status === 204) {
    return undefined as T;
  }

  const text = await response.text();
  if (!text.trim()) {
    return undefined as T;
  }

  return JSON.parse(text) as T;
}
