import { http, HttpResponse } from 'msw';
import { setupServer } from 'msw/node';
import type {
  AuthProvidersResponse,
  LoginResponse,
  MessageResponse,
  RegisterResponse,
  VerifyEmailResponse,
} from '../types/auth';

function toBase64Url(input: string): string {
  const bytes = new TextEncoder().encode(input);
  let binary = '';
  for (const byte of bytes) {
    binary += String.fromCharCode(byte);
  }
  return btoa(binary).replace(/\+/g, '-').replace(/\//g, '_').replace(/=+$/, '');
}

export function makeTestJwt(expSecondsFromNow = 1800, userId = '11111111-1111-4111-8111-111111111111'): string {
  const nowSec = Math.floor(Date.now() / 1000);
  const header = toBase64Url(JSON.stringify({ alg: 'HS256', typ: 'JWT' }));
  const payload = toBase64Url(
    JSON.stringify({
      sub: userId,
      iss: 'monitor-urls',
      iat: nowSec,
      exp: nowSec + expSecondsFromNow,
    }),
  );
  return `${header}.${payload}.unsigned-test-signature`;
}

export const DEFAULT_USER_ID = '11111111-1111-4111-8111-111111111111';
export const DEFAULT_USER_EMAIL = 'operator@example.com';

export const handlers = [
  http.post('/api/v1/auth/login', async ({ request }) => {
    const body = (await request.json().catch(() => ({}))) as { email?: string };
    const response: LoginResponse = {
      accessToken: makeTestJwt(1800, DEFAULT_USER_ID),
      tokenType: 'Bearer',
      expiresInSeconds: 1800,
      userId: DEFAULT_USER_ID,
      email: body.email ?? DEFAULT_USER_EMAIL,
    };
    return HttpResponse.json(response, { status: 200 });
  }),

  http.post('/api/v1/auth/register', async ({ request }) => {
    const body = (await request.json().catch(() => ({}))) as { email?: string };
    const response: RegisterResponse = {
      userId: DEFAULT_USER_ID,
      email: body.email ?? DEFAULT_USER_EMAIL,
      emailVerified: false,
      message: 'Registration successful. Please verify your email address.',
    };
    return HttpResponse.json(response, { status: 201 });
  }),

  http.get('/api/v1/auth/verify-email', () => {
    const response: VerifyEmailResponse = {
      userId: DEFAULT_USER_ID,
      email: DEFAULT_USER_EMAIL,
      emailVerified: true,
      message: 'Email verified successfully.',
    };
    return HttpResponse.json(response, { status: 200 });
  }),

  http.post('/api/v1/auth/verify-email', () => {
    const response: VerifyEmailResponse = {
      userId: DEFAULT_USER_ID,
      email: DEFAULT_USER_EMAIL,
      emailVerified: true,
      message: 'Email verified successfully.',
    };
    return HttpResponse.json(response, { status: 200 });
  }),

  http.post('/api/v1/auth/resend-verification', () => {
    const response: MessageResponse = {
      message:
        'If an unverified account exists for this email, a verification email has been sent.',
    };
    return HttpResponse.json(response, { status: 200 });
  }),

  http.get('/api/v1/auth/providers', () => {
    const response: AuthProvidersResponse = {
      emailPasswordEnabled: true,
      google: {
        enabled: true,
        clientId: 'test-google-client-id.apps.googleusercontent.com',
      },
    };
    return HttpResponse.json(response, { status: 200 });
  }),

  http.post('/api/v1/auth/google', () => {
    const response: LoginResponse = {
      accessToken: makeTestJwt(1800, DEFAULT_USER_ID),
      tokenType: 'Bearer',
      expiresInSeconds: 1800,
      userId: DEFAULT_USER_ID,
      email: DEFAULT_USER_EMAIL,
    };
    return HttpResponse.json(response, { status: 200 });
  }),

  http.get('/api/v1/monitors', () => {
    return HttpResponse.json([], { status: 200 });
  }),
];

export const server = setupServer(...handlers);
