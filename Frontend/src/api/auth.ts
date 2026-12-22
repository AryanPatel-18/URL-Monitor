import { apiFetch } from '../lib/apiClient';
import type {
  AuthProvidersResponse,
  GoogleLoginRequest,
  LoginRequest,
  LoginResponse,
  MessageResponse,
  RegisterRequest,
  RegisterResponse,
  ResendVerificationRequest,
  VerifyEmailResponse,
} from '../types/auth';

/**
 * Module-level single-flight deduplication map for GET /api/v1/auth/verify-email?token=...
 * Prevents React 19 <StrictMode> double-mounts or concurrent observers from cancelling or
 * double-consuming single-use Redis verification tokens (AuthProperties.ttlSeconds = 3600).
 */
const inFlightVerifications = new Map<string, Promise<VerifyEmailResponse>>();

/**
 * Module-level single-flight deduplication map for POST /api/v1/auth/google.
 * Prevents React 19 <StrictMode> double-mounts or concurrent observers from cancelling or
 * double-exchanging single-use Google OAuth authorization codes.
 */
const inFlightGoogleLogins = new Map<string, Promise<LoginResponse>>();

export function registerUser(payload: RegisterRequest): Promise<RegisterResponse> {
  return apiFetch<RegisterResponse>('/api/v1/auth/register', {
    method: 'POST',
    body: payload,
    skipAuth: true,
  });
}

export function verifyEmailByQuery(token: string): Promise<VerifyEmailResponse> {
  const trimmed = token.trim();
  if (!trimmed) {
    return apiFetch<VerifyEmailResponse>('/api/v1/auth/verify-email', {
      method: 'GET',
      skipAuth: true,
    });
  }

  const existing = inFlightVerifications.get(trimmed);
  if (existing) {
    return existing;
  }

  // Intentionally omit AbortSignal so StrictMode unmount cleanup never aborts the request mid-flight.
  const requestPromise = apiFetch<VerifyEmailResponse>(
    `/api/v1/auth/verify-email?token=${encodeURIComponent(trimmed)}`,
    {
      method: 'GET',
      skipAuth: true,
    },
  );

  const trackedPromise = requestPromise.finally(() => {
    if (inFlightVerifications.get(trimmed) === trackedPromise) {
      inFlightVerifications.delete(trimmed);
    }
  });

  inFlightVerifications.set(trimmed, trackedPromise);
  return trackedPromise;
}

export function verifyEmailByToken(token: string): Promise<VerifyEmailResponse> {
  return apiFetch<VerifyEmailResponse>('/api/v1/auth/verify-email', {
    method: 'POST',
    body: { token: token.trim() },
    skipAuth: true,
  });
}

export function resendVerification(payload: ResendVerificationRequest): Promise<MessageResponse> {
  return apiFetch<MessageResponse>('/api/v1/auth/resend-verification', {
    method: 'POST',
    body: payload,
    skipAuth: true,
  });
}

export function loginUser(payload: LoginRequest): Promise<LoginResponse> {
  return apiFetch<LoginResponse>('/api/v1/auth/login', {
    method: 'POST',
    body: payload,
    skipAuth: true,
  });
}

export function getAuthProviders(): Promise<AuthProvidersResponse> {
  return apiFetch<AuthProvidersResponse>('/api/v1/auth/providers', {
    method: 'GET',
    skipAuth: true,
  });
}

export function loginWithGoogle(payload: GoogleLoginRequest): Promise<LoginResponse> {
  const code = payload.code.trim();
  const normalizedPayload: GoogleLoginRequest = {
    code,
    redirectUri: payload.redirectUri,
    codeVerifier: payload.codeVerifier,
  };

  if (!code) {
    return apiFetch<LoginResponse>('/api/v1/auth/google', {
      method: 'POST',
      body: normalizedPayload,
      skipAuth: true,
    });
  }

  const existing = inFlightGoogleLogins.get(code);
  if (existing) {
    return existing;
  }

  // Intentionally omit AbortSignal so StrictMode unmount cleanup never aborts the single-use code exchange.
  const requestPromise = apiFetch<LoginResponse>('/api/v1/auth/google', {
    method: 'POST',
    body: normalizedPayload,
    skipAuth: true,
  });

  const trackedPromise = requestPromise.finally(() => {
    if (inFlightGoogleLogins.get(code) === trackedPromise) {
      inFlightGoogleLogins.delete(code);
    }
  });

  inFlightGoogleLogins.set(code, trackedPromise);
  return trackedPromise;
}
