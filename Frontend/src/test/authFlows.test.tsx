import { StrictMode, type ReactNode } from 'react';
import { afterEach, beforeAll, describe, expect, it, vi } from 'vitest';
import { act, cleanup, render, screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { MemoryRouter, Route, Routes, useLocation } from 'react-router';
import { Tooltip } from 'radix-ui';
import { http, HttpResponse } from 'msw';
import { PollingProvider, usePolling } from '../context/PollingContext';
import { AuthProvider } from '../context/AuthContext';
import { AUTH_SESSION_STORAGE_KEY } from '../lib/apiClient';
import * as googleOAuth from '../lib/googleOAuth';
import { RegisterPage } from '../pages/RegisterPage';
import { VerifyEmailPage } from '../pages/VerifyEmailPage';
import { ResendVerificationPage } from '../pages/ResendVerificationPage';
import { LoginPage } from '../pages/LoginPage';
import { GoogleCallbackPage } from '../pages/GoogleCallbackPage';
import { ProtectedRoute } from '../components/layout/ProtectedRoute';
import { AppShell } from '../components/layout/AppShell';
import type { AuthSession, VerifyEmailResponse } from '../types/auth';
import {
  DEFAULT_USER_EMAIL,
  DEFAULT_USER_ID,
  makeTestJwt,
  server,
} from './handlers';
import { createTestQueryClient, renderWithProviders } from './testUtils';

function LocationProbe() {
  const location = useLocation();
  return (
    <div data-testid="location-probe">
      {location.pathname}
      {location.search}
    </div>
  );
}

function PollingProbe() {
  const { pollingLabel } = usePolling();
  return <div data-testid="polling-probe">{pollingLabel}</div>;
}

function renderRoutes(
  initialEntries: string[],
  options: {
    strictMode?: boolean;
    initialSession?: AuthSession | null;
    queryClient?: QueryClient;
  } = {},
) {
  const {
    strictMode = false,
    initialSession = null,
    queryClient = createTestQueryClient(),
  } = options;

  if (initialSession) {
    sessionStorage.setItem(AUTH_SESSION_STORAGE_KEY, JSON.stringify(initialSession));
  } else {
    sessionStorage.removeItem(AUTH_SESSION_STORAGE_KEY);
  }

  function AppTree({ children }: { children: ReactNode }) {
    const content = (
      <MemoryRouter initialEntries={initialEntries}>
        <QueryClientProvider client={queryClient}>
          <Tooltip.Provider delayDuration={0}>
            <PollingProvider>
              <AuthProvider>
                {children}
                <LocationProbe />
              </AuthProvider>
            </PollingProvider>
          </Tooltip.Provider>
        </QueryClientProvider>
      </MemoryRouter>
    );
    return strictMode ? <StrictMode>{content}</StrictMode> : content;
  }

  const result = render(
    <Routes>
      <Route path="/register" element={<RegisterPage />} />
      <Route path="/verify-email" element={<VerifyEmailPage />} />
      <Route path="/resend-verification" element={<ResendVerificationPage />} />
      <Route path="/auth/google/callback" element={<GoogleCallbackPage />} />
      <Route path="/login" element={<LoginPage />} />
      <Route element={<ProtectedRoute />}>
        <Route element={<AppShell />}>
          <Route
            path="/dashboard"
            element={
              <div>
                <h1>Dashboard Overview</h1>
                <PollingProbe />
              </div>
            }
          />
          <Route path="/monitors" element={<h1>Monitors Catalog</h1>} />
          <Route path="/incidents" element={<h1>Incidents Explorer</h1>} />
        </Route>
      </Route>
    </Routes>,
    { wrapper: AppTree },
  );

  return { ...result, queryClient };
}

describe('FE-02 Auth Flows, StrictMode Verification & AppShell', () => {
  beforeAll(() => {
    if (typeof Element !== 'undefined') {
      if (!Element.prototype.hasPointerCapture) {
        Element.prototype.hasPointerCapture = () => false;
      }
      if (!Element.prototype.setPointerCapture) {
        Element.prototype.setPointerCapture = () => {};
      }
      if (!Element.prototype.releasePointerCapture) {
        Element.prototype.releasePointerCapture = () => {};
      }
      if (!Element.prototype.scrollIntoView) {
        Element.prototype.scrollIntoView = () => {};
      }
    }
  });

  afterEach(() => {
    vi.useRealTimers();
    vi.restoreAllMocks();
    sessionStorage.removeItem(googleOAuth.GOOGLE_OAUTH_TX_STORAGE_KEY);
  });

  it('enforces live UTF-8 72-byte password guard on /register and maps 400 fieldErrors, 409 conflict, and 502 retry', async () => {
    const user = userEvent.setup();
    let registerCalls = 0;

    server.use(
      http.post('/api/v1/auth/register', async () => {
        registerCalls += 1;
        if (registerCalls === 1) {
          return HttpResponse.json(
            {
              timestamp: '2026-12-10T10:00:00Z',
              status: 400,
              error: 'Bad Request',
              message: 'Validation failed',
              path: '/api/v1/auth/register',
              fieldErrors: [{ field: 'email', message: 'Email domain is blocked' }],
            },
            { status: 400 },
          );
        }
        if (registerCalls === 2) {
          return HttpResponse.json(
            {
              timestamp: '2026-12-10T10:00:00Z',
              status: 409,
              error: 'Conflict',
              message: 'An account with this email already exists',
              path: '/api/v1/auth/register',
              fieldErrors: [],
            },
            { status: 409 },
          );
        }
        if (registerCalls === 3) {
          return HttpResponse.json(
            {
              timestamp: '2026-12-10T10:00:00Z',
              status: 502,
              error: 'Bad Gateway',
              message: 'Upstream mail gateway unavailable',
              path: '/api/v1/auth/register',
              fieldErrors: [],
            },
            { status: 502 },
          );
        }
        return HttpResponse.json(
          {
            userId: DEFAULT_USER_ID,
            email: 'newuser@example.com',
            emailVerified: false,
            message: 'Registration successful. Please verify your email.',
          },
          { status: 201 },
        );
      }),
    );

    renderRoutes(['/register']);

    const emailInput = screen.getByLabelText(/Email Address/i);
    const passwordInput = screen.getByLabelText(/^Password/i);

    await user.type(emailInput, 'newuser@example.com');
    // 25 euro signs: .length === 25, UTF-8 byte length === 75 (> 72)
    await user.type(passwordInput, '€'.repeat(25));

    expect(screen.getByText('75 / 72 UTF-8 bytes')).toBeInTheDocument();
    await user.click(screen.getByRole('button', { name: 'Create Account' }));

    expect(await screen.findByText('Password must not exceed 72 UTF-8 bytes')).toBeInTheDocument();
    expect(registerCalls).toBe(0);

    // Toggle password visibility eye button
    const toggleBtn = screen.getByRole('button', { name: 'Show password' });
    expect(toggleBtn).toHaveAttribute('aria-pressed', 'false');
    await user.click(toggleBtn);
    expect(screen.getByRole('button', { name: 'Hide password' })).toHaveAttribute(
      'aria-pressed',
      'true',
    );
    expect(passwordInput).toHaveAttribute('type', 'text');

    // Replace with valid 72-byte-safe password
    await user.clear(passwordInput);
    await user.type(passwordInput, 'ValidPass123!');
    expect(screen.getByText('13 / 72 UTF-8 bytes')).toBeInTheDocument();

    // 1st API call: 400 fieldErrors mapped via setError
    await user.click(screen.getByRole('button', { name: 'Create Account' }));
    expect(await screen.findByText('Email domain is blocked')).toBeInTheDocument();

    // 2nd API call: 409 conflict
    await user.click(screen.getByRole('button', { name: 'Create Account' }));
    expect(
      await screen.findByText('An account with this email already exists'),
    ).toBeInTheDocument();

    // 3rd API call: 502 -> Retry Request -> 4th call 201 Created
    await user.click(screen.getByRole('button', { name: 'Create Account' }));
    const retryBtn = await screen.findByRole('button', { name: 'Retry Request' });
    await user.click(retryBtn);

    expect(
      await screen.findByText('Registration successful. Please verify your email.'),
    ).toBeInTheDocument();
    const verifyLinks = screen.getAllByRole('link', { name: 'Verify Email' });
    expect(verifyLinks.length).toBeGreaterThanOrEqual(1);
    expect(verifyLinks[0]).toHaveAttribute('href', '/verify-email');
    expect(screen.getByRole('link', { name: 'Resend Verification Email' })).toHaveAttribute(
      'href',
      '/resend-verification?email=newuser%40example.com',
    );
    expect(registerCalls).toBe(4);
    expect(localStorage.length).toBe(0);
  });

  it('executes single-flight GET verification exactly once under React StrictMode and supports manual POST + 400 recovery', async () => {
    const user = userEvent.setup();
    let getVerifyCalls = 0;

    server.use(
      http.get('/api/v1/auth/verify-email', ({ request }) => {
        getVerifyCalls += 1;
        const token = new URL(request.url).searchParams.get('token');
        const response: VerifyEmailResponse = {
          userId: DEFAULT_USER_ID,
          email: DEFAULT_USER_EMAIL,
          emailVerified: true,
          message: `Email verified for token ${token}.`,
        };
        return HttpResponse.json(response, { status: 200 });
      }),
    );

    renderRoutes(['/verify-email?token=abc-123'], { strictMode: true });

    expect(await screen.findByText('Email verified for token abc-123.')).toBeInTheDocument();
    expect(getVerifyCalls).toBe(1);
    expect(screen.getAllByRole('link', { name: 'Sign In' })[0]).toHaveAttribute('href', '/login');

    // Manual POST token failure (400) -> recovery link + successful manual verification
    server.use(
      http.post('/api/v1/auth/verify-email', async ({ request }) => {
        const body = (await request.json()) as { token?: string };
        if (body.token === 'expired-token') {
          return HttpResponse.json(
            {
              timestamp: '2026-12-10T10:00:00Z',
              status: 400,
              error: 'Bad Request',
              message: 'Invalid or expired verification token',
              path: '/api/v1/auth/verify-email',
              fieldErrors: [],
            },
            { status: 400 },
          );
        }
        return HttpResponse.json(
          {
            userId: DEFAULT_USER_ID,
            email: DEFAULT_USER_EMAIL,
            emailVerified: true,
            message: 'Email verified successfully.',
          },
          { status: 200 },
        );
      }),
    );

    const tokenInput = screen.getByLabelText(/Verification Token/i);
    await user.type(tokenInput, 'expired-token');
    await user.click(screen.getByRole('button', { name: 'Verify Email' }));

    expect(
      await screen.findByText('Invalid or expired verification token'),
    ).toBeInTheDocument();
    expect(
      screen.getAllByRole('link', { name: 'Resend Verification Email' }).length,
    ).toBeGreaterThan(0);

    await user.clear(tokenInput);
    await user.type(tokenInput, 'fresh-manual-token');
    await user.click(screen.getByRole('button', { name: 'Verify Email' }));

    expect(await screen.findByText('Email verified successfully.')).toBeInTheDocument();
  });

  it('pre-fills ?email= on /resend-verification, renders uniform 200 MessageResponse, and retries on 502', async () => {
    const user = userEvent.setup();
    let resendAttempts = 0;

    server.use(
      http.post('/api/v1/auth/resend-verification', () => {
        resendAttempts += 1;
        if (resendAttempts === 1) {
          return HttpResponse.json(
            {
              timestamp: '2026-12-10T10:00:00Z',
              status: 502,
              error: 'Bad Gateway',
              message: 'SMTP gateway unavailable',
              path: '/api/v1/auth/resend-verification',
              fieldErrors: [],
            },
            { status: 502 },
          );
        }
        return HttpResponse.json(
          {
            message:
              'If an unverified account exists for this email, a verification email has been sent.',
          },
          { status: 200 },
        );
      }),
    );

    renderRoutes(['/resend-verification?email=user%40example.com']);

    const emailInput = screen.getByLabelText(/Email Address/i) as HTMLInputElement;
    expect(emailInput.value).toBe('user@example.com');

    await user.click(screen.getByRole('button', { name: 'Resend Verification Email' }));
    const retryBtn = await screen.findByRole('button', { name: 'Retry Request' });
    await user.click(retryBtn);

    expect(
      await screen.findByText(
        'If an unverified account exists for this email, a verification email has been sent.',
      ),
    ).toBeInTheDocument();
    expect(resendAttempts).toBe(2);
  });

  it('preserves email and shows inline recovery on 403, handles 401 inline, and shows ?reason=session-expired banner', async () => {
    const user = userEvent.setup();

    server.use(
      http.post('/api/v1/auth/login', async ({ request }) => {
        const body = (await request.json()) as { password?: string };
        if (body.password === 'unverified-pass') {
          return HttpResponse.json(
            {
              timestamp: '2026-12-10T10:00:00Z',
              status: 403,
              error: 'Forbidden',
              message: 'Email address is not verified',
              path: '/api/v1/auth/login',
              fieldErrors: [],
            },
            { status: 403 },
          );
        }
        return HttpResponse.json(
          {
            timestamp: '2026-12-10T10:00:00Z',
            status: 401,
            error: 'Unauthorized',
            message: 'Invalid email or password',
            path: '/api/v1/auth/login',
            fieldErrors: [],
          },
          { status: 401 },
        );
      }),
    );

    renderRoutes(['/login']);

    const emailInput = screen.getByLabelText(/Email Address/i) as HTMLInputElement;
    const passwordInput = screen.getByLabelText(/^Password/i);

    await user.type(emailInput, 'pending@example.com');
    await user.type(passwordInput, 'unverified-pass');
    await user.click(screen.getByRole('button', { name: 'Sign In' }));

    expect(await screen.findByText(/Email address is not verified/i)).toBeInTheDocument();
    expect(screen.getByTestId('location-probe')).toHaveTextContent('/login');
    expect(emailInput.value).toBe('pending@example.com');
    expect(screen.getByRole('link', { name: 'Enter Verification Token' })).toHaveAttribute(
      'href',
      '/verify-email',
    );
    expect(screen.getByRole('link', { name: 'Resend Verification Email' })).toHaveAttribute(
      'href',
      '/resend-verification?email=pending%40example.com',
    );
    expect(sessionStorage.getItem(AUTH_SESSION_STORAGE_KEY)).toBeNull();

    // 401 Invalid credentials inline without session-expired notice
    await user.clear(passwordInput);
    await user.type(passwordInput, 'wrong-password');
    await user.click(screen.getByRole('button', { name: 'Sign In' }));

    expect(await screen.findByText('Invalid email or password')).toBeInTheDocument();
    expect(
      screen.queryByText(/Your 30-minute JWT session has expired/i),
    ).not.toBeInTheDocument();

    // Separate render at ?reason=session-expired shows alert and does not redirect away
    renderWithProviders(<LoginPage />, { route: '/login?reason=session-expired' });
    expect(
      screen.getByText(/Your 30-minute JWT session has expired/i),
    ).toBeInTheDocument();
    expect(localStorage.length).toBe(0);
  });

  it('shows TopNav <=120s warning banner + Re-authenticate Now, switches polling, and clears queryClient on 0s expiry', async () => {
    const user = userEvent.setup();
    const requestedPaths: string[] = [];

    server.use(
      http.get('/api/v1/monitors', ({ request }) => {
        requestedPaths.push(new URL(request.url).pathname);
        return HttpResponse.json([], { status: 200 });
      }),
    );

    const queryClient = createTestQueryClient();
    queryClient.setQueryData(['stale-other-user'], { secret: true });
    const clearSpy = vi.spyOn(queryClient, 'clear');

    const expiringSession: AuthSession = {
      accessToken: makeTestJwt(90),
      userId: DEFAULT_USER_ID,
      email: DEFAULT_USER_EMAIL,
      expiresAtMs: Date.now() + 90_000,
    };

    renderRoutes(['/dashboard'], {
      initialSession: expiringSession,
      queryClient,
    });

    expect(await screen.findByText('API Connected')).toBeInTheDocument();
    expect(requestedPaths.every((p) => p === '/api/v1/monitors')).toBe(true);

    const countdownStatus = screen.getByRole('status', { name: 'Session time remaining' });
    expect(countdownStatus).toHaveTextContent(/Session 01:(29|30)/);

    expect(
      screen.getByText(/Sessions do not auto-renew \(no refresh tokens\)/i),
    ).toBeInTheDocument();

    // Verify Sidebar desktop navigation + mobile menu trigger accessibility attributes
    const mobileBtn = screen.getByRole('button', { name: 'Open navigation menu' });
    expect(mobileBtn).toHaveAttribute('aria-expanded', 'false');
    expect(screen.getByRole('link', { name: 'Dashboard' })).toHaveClass('border-primary');
    expect(screen.getByRole('link', { name: 'Monitors' })).toHaveAttribute('href', '/monitors');
    expect(screen.getByRole('link', { name: 'Incidents' })).toHaveAttribute('href', '/incidents');

    // Switch PollingContext via TopNav Radix Select (30s -> 15s -> Paused)
    expect(screen.getByTestId('polling-probe')).toHaveTextContent('30s');
    const pollingTrigger = screen.getByRole('combobox', { name: 'Polling interval' });
    await user.click(pollingTrigger);
    await user.click(await screen.findByRole('option', { name: '15s' }));
    expect(screen.getByTestId('polling-probe')).toHaveTextContent('15s');

    await user.click(pollingTrigger);
    await user.click(await screen.findByRole('option', { name: 'Paused' }));
    expect(screen.getByTestId('polling-probe')).toHaveTextContent('Paused');

    // Open and close mobile Sidebar drawer via Escape
    await user.click(mobileBtn);
    expect(mobileBtn).toHaveAttribute('aria-expanded', 'true');
    expect(await screen.findByRole('dialog')).toBeInTheDocument();
    await user.keyboard('{Escape}');
    await waitFor(() => {
      expect(screen.queryByRole('dialog')).not.toBeInTheDocument();
    });

    // Click Re-authenticate Now -> clears session & queryClient and stays on /login?reason=reauthenticate
    await user.click(screen.getByRole('button', { name: 'Re-authenticate Now' }));

    await waitFor(() => {
      expect(screen.getByTestId('location-probe')).toHaveTextContent(
        '/login?reason=reauthenticate',
      );
    });
    expect(screen.getByText(/Re-authentication requested/i)).toBeInTheDocument();
    expect(sessionStorage.getItem(AUTH_SESSION_STORAGE_KEY)).toBeNull();
    expect(clearSpy).toHaveBeenCalled();
    expect(queryClient.getQueryData(['stale-other-user'])).toBeUndefined();
    expect(localStorage.length).toBe(0);

    // Second phase: automatic 0s timer expiry invokes expireSession() & queryClient.clear()
    cleanup();
    vi.useFakeTimers({ toFake: ['setInterval', 'clearInterval', 'Date'] });
    const qc2 = createTestQueryClient();
    qc2.setQueryData(['monitors-cache'], [{ id: 'm1' }]);
    const clearSpy2 = vi.spyOn(qc2, 'clear');

    const almostExpiredSession: AuthSession = {
      accessToken: makeTestJwt(2),
      userId: DEFAULT_USER_ID,
      email: DEFAULT_USER_EMAIL,
      expiresAtMs: Date.now() + 2_000,
    };

    renderRoutes(['/monitors'], {
      initialSession: almostExpiredSession,
      queryClient: qc2,
    });

    expect(screen.getByRole('heading', { name: 'Monitors Catalog' })).toBeInTheDocument();

    await act(async () => {
      vi.advanceTimersByTime(3_000);
    });

    await waitFor(() => {
      expect(screen.getByTestId('location-probe')).toHaveTextContent(
        '/login?reason=session-expired',
      );
    });
    expect(
      screen.getByText(/Your 30-minute JWT session has expired/i),
    ).toBeInTheDocument();
    expect(sessionStorage.getItem(AUTH_SESSION_STORAGE_KEY)).toBeNull();
    expect(clearSpy2).toHaveBeenCalled();
    expect(qc2.getQueryData(['monitors-cache'])).toBeUndefined();
    expect(localStorage.length).toBe(0);
  });

  it('redirects unauthenticated access on ProtectedRoute to /login and keeps authenticated ?reason=reauthenticate on /login', async () => {
    renderRoutes(['/monitors'], { initialSession: null });
    expect(screen.getByTestId('location-probe')).toHaveTextContent('/login');
    expect(screen.getByRole('heading', { name: 'Sign In to Monitor URLs' })).toBeInTheDocument();

    cleanup();
    const activeSession: AuthSession = {
      accessToken: makeTestJwt(600),
      userId: DEFAULT_USER_ID,
      email: DEFAULT_USER_EMAIL,
      expiresAtMs: Date.now() + 600_000,
    };
    renderRoutes(['/login?reason=reauthenticate'], { initialSession: activeSession });
    expect(screen.getByTestId('location-probe')).toHaveTextContent(
      '/login?reason=reauthenticate',
    );
    expect(screen.getByText(/Re-authentication requested/i)).toBeInTheDocument();

    // IN-08: Sign Out button in TopNav performs single clean navigation to /login
    cleanup();
    renderRoutes(['/dashboard'], {
      initialSession: {
        accessToken: makeTestJwt(1800),
        userId: DEFAULT_USER_ID,
        email: DEFAULT_USER_EMAIL,
        expiresAtMs: Date.now() + 1_800_000,
      },
    });
    const user = userEvent.setup();
    await user.click(screen.getByRole('button', { name: 'Sign Out' }));
    await waitFor(() => {
      expect(screen.getByTestId('location-probe')).toHaveTextContent(/^\/login$/);
    });
  });
});

describe('Phase 10 Google OAuth PKCE & Callback Flows', () => {
  afterEach(() => {
    vi.restoreAllMocks();
    sessionStorage.removeItem(googleOAuth.GOOGLE_OAUTH_TX_STORAGE_KEY);
    sessionStorage.removeItem(AUTH_SESSION_STORAGE_KEY);
  });

  it('renders GoogleSignInButton inside <form> on LoginPage and RegisterPage with type="button" and initiates S256 PKCE flow', async () => {
    const user = userEvent.setup();
    const realStart = googleOAuth.startGoogleOAuthFlow;
    const redirectedUrls: string[] = [];

    vi.spyOn(googleOAuth, 'startGoogleOAuthFlow').mockImplementation(
      (clientId, returnTo) => realStart(clientId, returnTo, (url) => redirectedUrls.push(url)),
    );

    renderRoutes(['/login']);

    const googleButton = await screen.findByRole('button', { name: 'Continue with Google' });
    const loginForm = screen.getByRole('button', { name: 'Sign In' }).closest('form');
    expect(loginForm).not.toBeNull();
    expect(loginForm?.contains(googleButton)).toBe(true);
    expect(googleButton).toHaveAttribute('type', 'button');
    expect(googleButton.className).toContain('min-h-[44px]');

    await user.click(googleButton);

    await waitFor(() => {
      expect(redirectedUrls).toHaveLength(1);
    });

    // Clicking GoogleSignInButton inside <form> must NOT trigger email/password Zod validation.
    expect(screen.queryAllByRole('alert')).toHaveLength(0);

    // WR-05: bfcache pageshow restore re-enables both Sign In and Continue with Google buttons.
    expect(screen.getByRole('button', { name: 'Sign In' })).toBeDisabled();
    act(() => {
      const event = Object.assign(new Event('pageshow'), { persisted: true });
      window.dispatchEvent(event);
    });
    expect(screen.getByRole('button', { name: 'Sign In' })).toBeEnabled();
    expect(screen.getByRole('button', { name: 'Continue with Google' })).toBeEnabled();

    const txRaw = sessionStorage.getItem(googleOAuth.GOOGLE_OAUTH_TX_STORAGE_KEY);
    expect(txRaw).not.toBeNull();
    const tx = JSON.parse(txRaw!) as googleOAuth.GoogleOAuthTransaction;
    expect(tx.state.length).toBeGreaterThanOrEqual(32);
    expect(tx.codeVerifier.length).toBeGreaterThanOrEqual(32);
    expect(tx.returnTo).toBe('/dashboard');

    const authUrl = new URL(redirectedUrls[0]);
    expect(authUrl.origin + authUrl.pathname).toBe('https://accounts.google.com/o/oauth2/v2/auth');
    expect(authUrl.searchParams.get('client_id')).toBe(
      'test-google-client-id.apps.googleusercontent.com',
    );
    expect(authUrl.searchParams.get('response_type')).toBe('code');
    expect(authUrl.searchParams.get('code_challenge_method')).toBe('S256');
    expect(authUrl.searchParams.get('state')).toBe(tx.state);
    expect(authUrl.searchParams.get('redirect_uri')).toBe(tx.redirectUri);
    expect(authUrl.searchParams.get('code_challenge')).toMatch(/^[A-Za-z0-9_-]{43}$/);
    expect(localStorage.length).toBe(0);

    // RegisterPage also renders GoogleSignInButton inside <form> directly below Create Account.
    cleanup();
    sessionStorage.removeItem(googleOAuth.GOOGLE_OAUTH_TX_STORAGE_KEY);
    renderRoutes(['/register']);

    const registerGoogleBtn = await screen.findByRole('button', { name: 'Continue with Google' });
    const registerForm = screen.getByRole('button', { name: 'Create Account' }).closest('form');
    expect(registerForm).not.toBeNull();
    expect(registerForm?.contains(registerGoogleBtn)).toBe(true);
    expect(registerGoogleBtn).toHaveAttribute('type', 'button');
    await user.click(registerGoogleBtn);
    await waitFor(() => {
      expect(redirectedUrls).toHaveLength(2);
    });
    expect(screen.queryAllByRole('alert')).toHaveLength(0);

    // WR-05: bfcache pageshow restore re-enables both Create Account and Continue with Google buttons.
    expect(screen.getByRole('button', { name: 'Create Account' })).toBeDisabled();
    act(() => {
      const event = Object.assign(new Event('pageshow'), { persisted: true });
      window.dispatchEvent(event);
    });
    expect(screen.getByRole('button', { name: 'Create Account' })).toBeEnabled();
    expect(screen.getByRole('button', { name: 'Continue with Google' })).toBeEnabled();
  });

  it('hides GoogleSignInButton cleanly when google.enabled=false or providers endpoint fails while keeping password login working', async () => {
    const user = userEvent.setup();

    server.use(
      http.get('/api/v1/auth/providers', () => {
        return HttpResponse.json(
          {
            emailPasswordEnabled: true,
            google: { enabled: false, clientId: null },
          },
          { status: 200 },
        );
      }),
    );

    renderRoutes(['/login']);
    await screen.findByRole('heading', { name: 'Sign In to Monitor URLs' });
    await waitFor(() => {
      expect(
        screen.queryByRole('button', { name: 'Continue with Google' }),
      ).not.toBeInTheDocument();
    });

    await user.type(screen.getByLabelText(/Email Address/i), 'operator@example.com');
    await user.type(screen.getByLabelText(/^Password/i), 'ValidPass123!');
    await user.click(screen.getByRole('button', { name: 'Sign In' }));
    await waitFor(() => {
      expect(screen.getByTestId('location-probe')).toHaveTextContent('/dashboard');
    });

    cleanup();
    server.use(
      http.get('/api/v1/auth/providers', () => {
        return HttpResponse.json({ message: 'Unavailable' }, { status: 500 });
      }),
    );
    renderRoutes(['/login']);
    await screen.findByRole('heading', { name: 'Sign In to Monitor URLs' });
    expect(screen.queryByRole('button', { name: 'Continue with Google' })).not.toBeInTheDocument();

    // IN-01: whitespace-only clientId is treated as disabled
    cleanup();
    server.use(
      http.get('/api/v1/auth/providers', () => {
        return HttpResponse.json(
          {
            emailPasswordEnabled: true,
            google: { enabled: true, clientId: '   ' },
          },
          { status: 200 },
        );
      }),
    );
    renderRoutes(['/login']);
    await screen.findByRole('heading', { name: 'Sign In to Monitor URLs' });
    expect(screen.queryByRole('button', { name: 'Continue with Google' })).not.toBeInTheDocument();
  });

  it('exchanges authorization code once under React StrictMode, clears queryClient & sessionStorage tx, and blocks open redirects', async () => {
    let exchangeCalls = 0;
    let receivedBody: Record<string, unknown> | null = null;

    server.use(
      http.post('/api/v1/auth/google', async ({ request }) => {
        exchangeCalls += 1;
        receivedBody = (await request.json()) as Record<string, unknown>;
        return HttpResponse.json(
          {
            accessToken: makeTestJwt(1800, DEFAULT_USER_ID),
            tokenType: 'Bearer',
            expiresInSeconds: 1800,
            userId: DEFAULT_USER_ID,
            email: DEFAULT_USER_EMAIL,
          },
          { status: 200 },
        );
      }),
    );

    const queryClient = createTestQueryClient();
    queryClient.setQueryData(['other-user-cache'], { secret: true });
    const clearSpy = vi.spyOn(queryClient, 'clear');

    const tx: googleOAuth.GoogleOAuthTransaction = {
      state: 'expected-state-token',
      codeVerifier: 'pkce-verifier-value',
      redirectUri: 'http://localhost:3000/auth/google/callback',
      returnTo: '//evil.com/phish',
    };
    sessionStorage.setItem(googleOAuth.GOOGLE_OAUTH_TX_STORAGE_KEY, JSON.stringify(tx));

    renderRoutes(['/auth/google/callback?code=single-use-code&state=expected-state-token'], {
      strictMode: true,
      queryClient,
    });

    await waitFor(() => {
      expect(screen.getByTestId('location-probe')).toHaveTextContent(/^\/dashboard$/);
    });
    expect(exchangeCalls).toBe(1);
    expect(receivedBody).toEqual({
      code: 'single-use-code',
      redirectUri: 'http://localhost:3000/auth/google/callback',
      codeVerifier: 'pkce-verifier-value',
    });
    expect(clearSpy).toHaveBeenCalled();
    expect(queryClient.getQueryData(['other-user-cache'])).toBeUndefined();
    expect(sessionStorage.getItem(googleOAuth.GOOGLE_OAUTH_TX_STORAGE_KEY)).toBeNull();
    expect(sessionStorage.getItem(AUTH_SESSION_STORAGE_KEY)).not.toBeNull();
    expect(localStorage.length).toBe(0);
  });

  it('displays error banner with Back to Sign In link on access_denied, state mismatch, 401, 502, and 503', async () => {
    // 1. access_denied
    sessionStorage.setItem(
      googleOAuth.GOOGLE_OAUTH_TX_STORAGE_KEY,
      JSON.stringify({
        state: 's1',
        codeVerifier: 'v1',
        redirectUri: 'http://localhost:3000/auth/google/callback',
        returnTo: '/dashboard',
      }),
    );
    renderRoutes(['/auth/google/callback?error=access_denied']);
    expect(await screen.findByText(/Google sign-in was cancelled/i)).toBeInTheDocument();
    expect(screen.getByRole('link', { name: 'Back to Sign In' })).toHaveAttribute('href', '/login');
    expect(sessionStorage.getItem(googleOAuth.GOOGLE_OAUTH_TX_STORAGE_KEY)).toBeNull();

    // 1b. WR-06: unknown ?error= value falls back to generic message without reflecting arbitrary query text
    cleanup();
    renderRoutes(['/auth/google/callback?error=Account+locked.+Call+1-800-555-0199']);
    const spoofAlert = await screen.findByRole('alert');
    expect(spoofAlert).toHaveTextContent(
      'Google sign-in failed. Please try again from the login page.',
    );
    expect(spoofAlert).not.toHaveTextContent(/Account locked/i);
    expect(spoofAlert).not.toHaveTextContent(/1-800-555-0199/);

    // 1c. known allowlisted OAuth error code maps to fixed safe message
    cleanup();
    renderRoutes(['/auth/google/callback?error=temporarily_unavailable']);
    expect(
      await screen.findByText('Google sign-in is temporarily unavailable. Please try again shortly.'),
    ).toBeInTheDocument();

    // 2. mismatched state
    cleanup();
    sessionStorage.setItem(
      googleOAuth.GOOGLE_OAUTH_TX_STORAGE_KEY,
      JSON.stringify({
        state: 'expected-state',
        codeVerifier: 'v2',
        redirectUri: 'http://localhost:3000/auth/google/callback',
        returnTo: '/dashboard',
      }),
    );
    renderRoutes(['/auth/google/callback?code=c2&state=wrong-state']);
    expect(
      await screen.findByText(/state validation failed/i),
    ).toBeInTheDocument();
    expect(screen.getByRole('link', { name: 'Back to Sign In' })).toHaveAttribute('href', '/login');
    expect(sessionStorage.getItem(googleOAuth.GOOGLE_OAUTH_TX_STORAGE_KEY)).toBeNull();

    // 3. 401, 502, 503 API errors
    for (const { status, expectedPattern } of [
      { status: 401, expectedPattern: /Invalid Google authorization code/i },
      { status: 502, expectedPattern: /502/i },
      { status: 503, expectedPattern: /503/i },
    ]) {
      cleanup();
      server.use(
        http.post('/api/v1/auth/google', () => {
          return HttpResponse.json(
            {
              timestamp: '2026-12-21T09:00:00Z',
              status,
              error: 'Error',
              message:
                status === 401
                  ? 'Invalid Google authorization code'
                  : 'Upstream Google error',
              path: '/api/v1/auth/google',
              fieldErrors: [],
            },
            { status },
          );
        }),
      );
      sessionStorage.setItem(
        googleOAuth.GOOGLE_OAUTH_TX_STORAGE_KEY,
        JSON.stringify({
          state: `state-${status}`,
          codeVerifier: `verifier-${status}`,
          redirectUri: 'http://localhost:3000/auth/google/callback',
          returnTo: '/dashboard',
        }),
      );
      renderRoutes([`/auth/google/callback?code=code-${status}&state=state-${status}`]);
      expect(await screen.findByText(expectedPattern)).toBeInTheDocument();
      expect(screen.getByRole('link', { name: 'Back to Sign In' })).toHaveAttribute(
        'href',
        '/login',
      );
      expect(sessionStorage.getItem(googleOAuth.GOOGLE_OAUTH_TX_STORAGE_KEY)).toBeNull();
    }
  });

  it('sanitizes returnTo paths, computes RFC 7636 S256 PKCE challenges, and consumes stored transactions once', async () => {
    expect(googleOAuth.sanitizeReturnTo('/monitors/abc?tab=requests')).toBe(
      '/monitors/abc?tab=requests',
    );
    expect(googleOAuth.sanitizeReturnTo('/dashboard')).toBe('/dashboard');
    expect(googleOAuth.sanitizeReturnTo('//evil.com')).toBe('/dashboard');
    expect(googleOAuth.sanitizeReturnTo('/\\evil.com')).toBe('/dashboard');
    expect(googleOAuth.sanitizeReturnTo('https://evil.com')).toBe('/dashboard');
    expect(googleOAuth.sanitizeReturnTo('javascript:alert(1)')).toBe('/dashboard');
    expect(googleOAuth.sanitizeReturnTo('/ok\nheader')).toBe('/dashboard');
    expect(googleOAuth.sanitizeReturnTo(null)).toBe('/dashboard');

    // RFC 7636 Appendix B test vector
    const rfcChallenge = await googleOAuth.computeS256CodeChallenge(
      'dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXk',
    );
    expect(rfcChallenge).toBe('E9Melhoa2OwvFrEMTJguCHaoeK1t8URWbuGJSstw-cM');
    expect(rfcChallenge).toMatch(/^[A-Za-z0-9_-]{43}$/);

    const randomState = googleOAuth.generateRandomBase64Url(32);
    expect(randomState).toMatch(/^[A-Za-z0-9_-]{43}$/);

    // Single-use consumption + fail-closed on malformed JSON
    sessionStorage.setItem(
      googleOAuth.GOOGLE_OAUTH_TX_STORAGE_KEY,
      JSON.stringify({
        state: 'one-time-state',
        codeVerifier: 'one-time-verifier',
        redirectUri: 'http://localhost:3000/auth/google/callback',
        returnTo: '//evil.com',
      }),
    );
    const consumed = googleOAuth.consumeGoogleOAuthTransaction();
    expect(consumed).toEqual({
      state: 'one-time-state',
      codeVerifier: 'one-time-verifier',
      redirectUri: 'http://localhost:3000/auth/google/callback',
      returnTo: '/dashboard',
    });
    expect(googleOAuth.consumeGoogleOAuthTransaction()).toBeNull();

    sessionStorage.setItem(googleOAuth.GOOGLE_OAUTH_TX_STORAGE_KEY, '{not-json');
    expect(googleOAuth.consumeGoogleOAuthTransaction()).toBeNull();
    expect(sessionStorage.getItem(googleOAuth.GOOGLE_OAUTH_TX_STORAGE_KEY)).toBeNull();
  });
});
