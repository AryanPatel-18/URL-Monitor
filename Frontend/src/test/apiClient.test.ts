import { createElement, type ReactNode } from 'react';
import { readFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { describe, expect, it, vi } from 'vitest';
import { act, renderHook, screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { QueryClientProvider } from '@tanstack/react-query';
import { MemoryRouter } from 'react-router';
import { http, HttpResponse } from 'msw';
import App from '../App';
import {
  apiFetch,
  ApiError,
  AUTH_SESSION_STORAGE_KEY,
  configureUnauthorizedHandler,
} from '../lib/apiClient';
import { AuthProvider, useAuth } from '../context/AuthContext';
import { PollingProvider } from '../context/PollingContext';
import type { ApiErrorResponse } from '../types/common';
import {
  DEFAULT_USER_EMAIL,
  DEFAULT_USER_ID,
  makeTestJwt,
  server,
} from './handlers';
import { createTestQueryClient, renderWithProviders } from './testUtils';

describe('apiClient & AuthContext contracts', () => {
  it('attaches Bearer token, valid X-Request-Id, uses relative /api/v1 URLs, and handles 204 No Content', async () => {
    let capturedAuth: string | null = null;
    let capturedRequestId: string | null = null;
    let capturedPathname: string | null = null;

    server.use(
      http.delete('/api/v1/monitors/:id', ({ request }) => {
        capturedAuth = request.headers.get('Authorization');
        capturedRequestId = request.headers.get('X-Request-Id');
        capturedPathname = new URL(request.url).pathname;
        return new HttpResponse(null, { status: 204 });
      }),
    );

    const token = makeTestJwt(1800);
    sessionStorage.setItem(
      AUTH_SESSION_STORAGE_KEY,
      JSON.stringify({
        accessToken: token,
        userId: DEFAULT_USER_ID,
        email: DEFAULT_USER_EMAIL,
        expiresAtMs: Date.now() + 1_800_000,
      }),
    );

    const result = await apiFetch<void>('/api/v1/monitors/abc-123', {
      method: 'DELETE',
    });

    expect(result).toBeUndefined();
    expect(capturedPathname).toBe('/api/v1/monitors/abc-123');
    expect(capturedAuth).toBe(`Bearer ${token}`);
    expect(capturedRequestId).toMatch(/^[A-Za-z0-9._-]{1,64}$/);
  });

  it('parses ApiErrorResponse including fieldErrors into typed ApiError', async () => {
    const errorPayload: ApiErrorResponse = {
      timestamp: '2026-12-09T10:00:00Z',
      status: 422,
      error: 'Unprocessable Content',
      message: 'Validation failed',
      path: '/api/v1/monitors',
      fieldErrors: [
        { field: 'url', message: 'Target URL must not contain fragments' },
        { field: 'defaultIntervalSeconds', message: 'Interval must be at least 60 seconds' },
      ],
    };

    server.use(
      http.post('/api/v1/monitors', () =>
        HttpResponse.json(errorPayload, {
          status: 422,
          headers: { 'X-Request-Id': 'req-trace-422' },
        }),
      ),
    );

    let caught: unknown;
    try {
      await apiFetch('/api/v1/monitors', {
        method: 'POST',
        body: { name: 'Bad', url: 'https://example.com/#frag' },
        token: makeTestJwt(1800),
      });
    } catch (err) {
      caught = err;
    }

    expect(caught).toBeInstanceOf(ApiError);
    const apiErr = caught as ApiError;
    expect(apiErr.status).toBe(422);
    expect(apiErr.error).toBe('Unprocessable Content');
    expect(apiErr.message).toBe('Validation failed');
    expect(apiErr.path).toBe('/api/v1/monitors');
    expect(apiErr.requestId).toBe('req-trace-422');
    expect(apiErr.fieldErrors).toEqual(errorPayload.fieldErrors);
  });

  it('deduplicates concurrent 401 expirations to a single onUnauthorized call and skips 401 when skipAuth=true', async () => {
    server.use(
      http.get('/api/v1/monitors', () =>
        HttpResponse.json(
          {
            timestamp: '2026-12-09T10:00:00Z',
            status: 401,
            error: 'Unauthorized',
            message: 'Authentication required',
            path: '/api/v1/monitors',
            fieldErrors: [],
          },
          { status: 401 },
        ),
      ),
      http.post('/api/v1/auth/login', () =>
        HttpResponse.json(
          {
            timestamp: '2026-12-09T10:00:00Z',
            status: 401,
            error: 'Unauthorized',
            message: 'Invalid email or password',
            path: '/api/v1/auth/login',
            fieldErrors: [],
          },
          { status: 401 },
        ),
      ),
    );

    const queryClient = createTestQueryClient();
    queryClient.setQueryData(['monitors'], [{ id: 'm1' }]);
    const clearSpy = vi.spyOn(queryClient, 'clear');

    const onUnauthorized = vi.fn(() => {
      queryClient.clear();
    });
    configureUnauthorizedHandler(onUnauthorized);

    // skipAuth login 401 must NOT trigger onUnauthorized
    await expect(
      apiFetch('/api/v1/auth/login', {
        method: 'POST',
        body: { email: DEFAULT_USER_EMAIL, password: 'wrong-password' },
        skipAuth: true,
      }),
    ).rejects.toBeInstanceOf(ApiError);

    expect(onUnauthorized).not.toHaveBeenCalled();
    expect(clearSpy).not.toHaveBeenCalled();

    // Concurrent protected 401s must invoke handler & queryClient.clear() at most once
    const results = await Promise.allSettled([
      apiFetch('/api/v1/monitors', { token: makeTestJwt(1800) }),
      apiFetch('/api/v1/monitors', { token: makeTestJwt(1800) }),
      apiFetch('/api/v1/monitors', { token: makeTestJwt(1800) }),
    ]);

    expect(results.every((r) => r.status === 'rejected')).toBe(true);
    expect(onUnauthorized).toHaveBeenCalledTimes(1);
    expect(clearSpy).toHaveBeenCalledTimes(1);
    expect(queryClient.getQueryData(['monitors'])).toBeUndefined();

    configureUnauthorizedHandler(null);
  });

  it('AuthContext stores sessions only in sessionStorage (never localStorage) and clears queryClient synchronously on login/logout/expireSession', () => {
    const queryClient = createTestQueryClient();
    const clearSpy = vi.spyOn(queryClient, 'clear');

    function wrapper({ children }: { children: ReactNode }) {
      return createElement(
        MemoryRouter,
        { initialEntries: ['/dashboard'] },
        createElement(
          QueryClientProvider,
          { client: queryClient },
          createElement(PollingProvider, null, createElement(AuthProvider, null, children)),
        ),
      );
    }

    const { result } = renderHook(() => useAuth(), { wrapper });

    queryClient.setQueryData(['monitors'], [{ id: 'cached-before-login' }]);

    act(() => {
      result.current.login({
        accessToken: makeTestJwt(1800),
        tokenType: 'Bearer',
        expiresInSeconds: 1800,
        userId: DEFAULT_USER_ID,
        email: DEFAULT_USER_EMAIL,
      });
    });

    expect(result.current.isAuthenticated).toBe(true);
    expect(sessionStorage.getItem(AUTH_SESSION_STORAGE_KEY)).not.toBeNull();
    expect(localStorage.length).toBe(0);
    expect(clearSpy).toHaveBeenCalledTimes(1);
    expect(queryClient.getQueryData(['monitors'])).toBeUndefined();

    queryClient.setQueryData(['monitors'], [{ id: 'cached-while-logged-in' }]);
    act(() => {
      result.current.logout('/login?reason=reauthenticate');
    });

    expect(result.current.isAuthenticated).toBe(false);
    expect(sessionStorage.getItem(AUTH_SESSION_STORAGE_KEY)).toBeNull();
    expect(localStorage.length).toBe(0);
    expect(clearSpy).toHaveBeenCalledTimes(2);
    expect(queryClient.getQueryData(['monitors'])).toBeUndefined();

    act(() => {
      result.current.login({
        accessToken: makeTestJwt(1800),
        tokenType: 'Bearer',
        expiresInSeconds: 1800,
        userId: DEFAULT_USER_ID,
        email: DEFAULT_USER_EMAIL,
      });
    });
    expect(clearSpy).toHaveBeenCalledTimes(3);

    queryClient.setQueryData(['monitors'], [{ id: 'cached-before-401' }]);
    act(() => {
      result.current.expireSession();
    });

    expect(result.current.isAuthenticated).toBe(false);
    expect(sessionStorage.getItem(AUTH_SESSION_STORAGE_KEY)).toBeNull();
    expect(localStorage.length).toBe(0);
    expect(clearSpy).toHaveBeenCalledTimes(4);
    expect(queryClient.getQueryData(['monitors'])).toBeUndefined();
  });

  it('vite.config.ts proxies /api with 90_000ms timeouts and never proxies /actuator', () => {
    const viteConfigPath = resolve(process.cwd(), 'vite.config.ts');
    const source = readFileSync(viteConfigPath, 'utf-8');

    expect(source).toContain("'/api'");
    expect(source).toContain('http://localhost:8080');
    expect(source).toContain('timeout: 90_000');
    expect(source).toContain('proxyTimeout: 90_000');
    expect(source).not.toContain('/actuator');
    expect(source).not.toContain('9091');
  });

  it('tracer /login flow handles 401/403 inline and transitions to protected /dashboard', async () => {
    const user = userEvent.setup();
    server.use(
      http.post('/api/v1/auth/login', () =>
        HttpResponse.json(
          {
            timestamp: '2026-12-09T10:00:00Z',
            status: 403,
            error: 'Forbidden',
            message: 'Email address is not verified',
            path: '/api/v1/auth/login',
            fieldErrors: [],
          },
          { status: 403 },
        ),
      ),
    );

    renderWithProviders(createElement(App), { route: '/login' });

    await user.type(screen.getByLabelText('Email Address'), DEFAULT_USER_EMAIL);
    await user.type(screen.getByLabelText('Password'), 'super-secret-password');
    await user.click(screen.getByRole('button', { name: 'Sign In' }));

    expect(await screen.findByRole('alert')).toHaveTextContent(
      /Email address is not verified/i,
    );
    expect(screen.getByRole('link', { name: 'Enter Verification Token' })).toBeInTheDocument();
    expect(screen.getByRole('link', { name: 'Resend Verification Email' })).toBeInTheDocument();

    server.resetHandlers();
    await user.click(screen.getByRole('button', { name: 'Sign In' }));

    expect(await screen.findByRole('heading', { name: 'Telemetry Console' })).toBeInTheDocument();
    expect(screen.getAllByText(DEFAULT_USER_EMAIL).length).toBeGreaterThan(0);
    expect(sessionStorage.getItem(AUTH_SESSION_STORAGE_KEY)).not.toBeNull();
    expect(localStorage.length).toBe(0);
  });
});
