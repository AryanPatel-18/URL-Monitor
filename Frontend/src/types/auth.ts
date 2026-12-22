/**
 * Exact TypeScript mirrors of UrlMonitor auth DTOs:
 * - UrlMonitor/src/main/java/com/example/UrlMonitor/auth/*
 */

export interface RegisterRequest {
  email: string;
  password: string;
}

export interface RegisterResponse {
  userId: string;
  email: string;
  emailVerified: boolean;
  message: string;
}

export interface VerifyEmailRequest {
  token: string;
}

export interface VerifyEmailResponse {
  userId: string;
  email: string;
  emailVerified: boolean;
  message: string;
}

export interface ResendVerificationRequest {
  email: string;
}

export interface MessageResponse {
  message: string;
}

export interface LoginRequest {
  email: string;
  password: string;
}

export interface LoginResponse {
  accessToken: string;
  tokenType: string;
  expiresInSeconds: number;
  userId: string;
  email: string;
}

export interface AuthSession {
  accessToken: string;
  userId: string;
  email: string;
  expiresAtMs: number;
}

export interface GoogleLoginRequest {
  code: string;
  redirectUri: string;
  codeVerifier: string;
}

export interface GoogleProviderInfo {
  enabled: boolean;
  clientId: string | null;
}

export interface AuthProvidersResponse {
  emailPasswordEnabled: boolean;
  google: GoogleProviderInfo;
}
