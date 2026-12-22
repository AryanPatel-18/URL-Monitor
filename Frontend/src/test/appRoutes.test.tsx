import { readFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { beforeAll, describe, expect, it } from 'vitest';
import { cleanup, screen, waitFor, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { http, HttpResponse } from 'msw';
import App from '../App';
import type { PagedResponse } from '../types/common';
import type { IncidentResponse } from '../types/incident';
import type {
  MonitorRequestResponse,
  MonitorResponse,
  MonitorTestAllResponse,
} from '../types/monitor';
import type { AuthSession } from '../types/auth';
import { DEFAULT_USER_EMAIL, DEFAULT_USER_ID, makeTestJwt, server } from './handlers';
import { renderWithProviders } from './testUtils';

function makeAuthSession(): AuthSession {
  return {
    accessToken: makeTestJwt(1800, DEFAULT_USER_ID),
    userId: DEFAULT_USER_ID,
    email: DEFAULT_USER_EMAIL,
    expiresAtMs: Date.now() + 1_800_000,
  };
}

function makeEndpoint(overrides: Partial<MonitorRequestResponse> = {}): MonitorRequestResponse {
  return {
    id: 'req-1',
    monitorId: 'mon-1',
    name: 'Health Check',
    path: '/health',
    requestMethod: 'GET',
    intervalSeconds: 60,
    timeoutMs: 5000,
    expectedStatusCode: 200,
    expectedResponseTimeMs: 400,
    failureThreshold: 3,
    recoveryThreshold: 2,
    requestConfig: null,
    version: 2,
    scheduleAnchorAt: '2026-12-10T10:00:00Z',
    isActive: true,
    effectiveActive: true,
    warnings: [],
    createdAt: '2026-12-10T09:00:00Z',
    updatedAt: '2026-12-10T10:00:00Z',
    inheritsMonitorDefaults: true,
    inheritsDefaultInterval: true,
    inheritsDefaultTimeout: true,
    ...overrides,
  };
}

function makeMonitor(overrides: Partial<MonitorResponse> = {}): MonitorResponse {
  return {
    id: 'mon-1',
    userId: DEFAULT_USER_ID,
    name: 'Core Billing API',
    url: 'https://billing.example.com',
    isActive: true,
    defaultIntervalSeconds: 120,
    defaultTimeoutMs: 4500,
    defaultRequestConfig: {
      schemaVersion: 1,
      headers: [{ name: 'Authorization', value: '********', isSecret: true }],
      auth: { type: 'BEARER', hasCredentials: true, maskedCredential: '********' },
    },
    syncScheduleAnchor: true,
    sharedAnchorAt: '2026-12-10T10:00:00Z',
    endpoints: [makeEndpoint()],
    createdAt: '2026-12-10T09:00:00Z',
    updatedAt: '2026-12-10T10:00:00Z',
    ...overrides,
  };
}

function makeIncident(overrides: Partial<IncidentResponse> = {}): IncidentResponse {
  return {
    id: 'inc-1',
    monitorRequestId: 'req-1',
    startedAt: '2026-12-10T11:00:00Z',
    resolvedAt: null,
    isResolved: false,
    failureCount: 4,
    createdAt: '2026-12-10T11:00:00Z',
    ...overrides,
  };
}

describe('Phase 9 App Routes, Dashboard, MonitorDetail & Container Config', () => {
  beforeAll(() => {
    if (typeof globalThis.ResizeObserver === 'undefined') {
      globalThis.ResizeObserver = class ResizeObserver {
        observe() {}
        unobserve() {}
        disconnect() {}
      };
    }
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

  it('redirects unauthenticated navigation on /dashboard, /monitors, and /incidents to /login', async () => {
    for (const protectedPath of ['/dashboard', '/monitors', '/incidents']) {
      cleanup();
      renderWithProviders(<App />, { route: protectedPath, initialSession: null });
      expect(
        await screen.findByRole('heading', { name: 'Sign In to Monitor URLs' }),
      ).toBeInTheDocument();
    }
  });

  it('renders DashboardPage 4-card KPI strip without calling /actuator/health, plus quick monitor cards and open incidents feed', async () => {
    const requestedPaths: string[] = [];
    const monitor1 = makeMonitor({
      id: 'mon-1',
      name: 'Core Billing API',
      endpoints: [
        makeEndpoint({ id: 'req-1', effectiveActive: true }),
        makeEndpoint({
          id: 'req-2',
          name: 'Paused Webhook',
          path: '/webhook',
          isActive: false,
          effectiveActive: false,
        }),
      ],
    });
    const openIncident = makeIncident({ id: 'inc-1', monitorRequestId: 'req-1' });

    server.use(
      http.get('/api/v1/monitors', ({ request }) => {
        requestedPaths.push(new URL(request.url).pathname);
        return HttpResponse.json([monitor1], { status: 200 });
      }),
      http.get('/api/v1/monitors/:monitorId/incidents', ({ request }) => {
        requestedPaths.push(new URL(request.url).pathname);
        const page: PagedResponse<IncidentResponse> = {
          items: [openIncident],
          page: 0,
          size: 100,
          totalElements: 1,
          totalPages: 1,
          hasNext: false,
        };
        return HttpResponse.json(page, { status: 200 });
      }),
    );

    renderWithProviders(<App />, {
      route: '/dashboard',
      initialSession: makeAuthSession(),
    });

    expect(await screen.findByRole('heading', { name: 'Telemetry Console' })).toBeInTheDocument();

    const kpiSection = screen.getByRole('region', { name: 'Fleet KPI summary' });
    expect(within(kpiSection).getByText('Monitors')).toBeInTheDocument();
    expect(within(kpiSection).getByText('Active Checks')).toBeInTheDocument();
    expect(within(kpiSection).getByText('Open Incidents')).toBeInTheDocument();
    expect(within(kpiSection).getByText('API Connectivity')).toBeInTheDocument();
    expect((await within(kpiSection).findAllByText('Connected')).length).toBeGreaterThanOrEqual(1);

    // Quick monitor card inspect icon link + quota
    expect(
      screen.getByRole('link', { name: 'Inspect monitor Core Billing API' }),
    ).toHaveAttribute('href', '/monitors/mon-1');
    expect(screen.getByText('2 / 20 endpoints')).toBeInTheDocument();

    // Open Incidents feed renders open row
    expect(await screen.findByText('OPEN')).toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Inspect Incident Details' })).toBeInTheDocument();

    expect(requestedPaths.some((p) => p.includes('/actuator'))).toBe(false);
    expect(requestedPaths).toContain('/api/v1/monitors');
  });

  it('renders MonitorDetailPage command header, shared defaults, TestAllResultsPanel, Endpoints/Incidents tabs, S-2 toggle, and 404 ownership recovery', async () => {
    const user = userEvent.setup();
    const monitorState: { current: MonitorResponse } = {
      current: makeMonitor(),
    };
    const updateBodyRef: { current: Record<string, unknown> | null } = { current: null };

    const testAllResponse: MonitorTestAllResponse = {
      monitorId: 'mon-1',
      testedAt: '2026-12-10T12:00:00Z',
      totalEndpoints: 1,
      passedCount: 1,
      failedCount: 0,
      results: [
        {
          monitorRequestId: 'req-1',
          name: 'Health Check',
          path: '/health',
          requestMethod: 'GET',
          isSuccess: true,
          httpStatusCode: 200,
          responseTimeMs: 42,
          errorType: null,
          errorMessage: null,
          warnings: [],
        },
      ],
    };

    const incident = makeIncident({ id: 'inc-99', monitorRequestId: 'req-1' });

    server.use(
      http.get('/api/v1/monitors', () => HttpResponse.json([monitorState.current], { status: 200 })),
      http.get('/api/v1/monitors/mon-1', () =>
        HttpResponse.json(monitorState.current, { status: 200 }),
      ),
      http.put('/api/v1/monitors/mon-1', async ({ request }) => {
        const body = (await request.json()) as Record<string, unknown>;
        updateBodyRef.current = body;
        monitorState.current = {
          ...monitorState.current,
          isActive: typeof body.isActive === 'boolean' ? body.isActive : monitorState.current.isActive,
        };
        return HttpResponse.json(monitorState.current, { status: 200 });
      }),
      http.post('/api/v1/monitors/mon-1/test-all', () =>
        HttpResponse.json(testAllResponse, { status: 200 }),
      ),
      http.get('/api/v1/monitors/mon-1/incidents', () => {
        const page: PagedResponse<IncidentResponse> = {
          items: [incident],
          page: 0,
          size: 20,
          totalElements: 1,
          totalPages: 1,
          hasNext: false,
        };
        return HttpResponse.json(page, { status: 200 });
      }),
      http.get('/api/v1/incidents/inc-99', () => HttpResponse.json(incident, { status: 200 })),
      http.get('/api/v1/monitors/unknown-id', () =>
        HttpResponse.json(
          {
            timestamp: '2026-12-10T12:00:00Z',
            status: 404,
            error: 'Not Found',
            message: 'Monitor not found',
            path: '/api/v1/monitors/unknown-id',
            fieldErrors: [],
          },
          { status: 404 },
        ),
      ),
    );

    renderWithProviders(<App />, {
      route: '/monitors/mon-1',
      initialSession: makeAuthSession(),
    });

    expect(
      await screen.findByRole('heading', { name: 'Core Billing API' }),
    ).toBeInTheDocument();
    expect(screen.getByText('https://billing.example.com')).toBeInTheDocument();

    // Shared defaults summary + quota
    expect(screen.getByText('120s')).toBeInTheDocument();
    expect(screen.getByText('4500 ms')).toBeInTheDocument();
    expect(screen.getByText('Sync Anchor: Enabled')).toBeInTheDocument();
    expect(screen.getAllByText('1 / 20 endpoints').length).toBeGreaterThanOrEqual(1);

    // Endpoints tab defaults active with Add Endpoint, Batch Add Endpoints, and MonitorRequestsTable
    expect(screen.getByRole('tab', { name: 'Endpoints (1 / 20)' })).toHaveAttribute(
      'aria-selected',
      'true',
    );
    expect(screen.getByRole('button', { name: 'Add Endpoint' })).toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Batch Add Endpoints' })).toBeInTheDocument();
    expect(screen.getByText('Health Check')).toBeInTheDocument();

    // Toggle Monitor pause switch -> emits S-2 propagation banner without defaultRequestConfig and shows PAUSED (IN-01)
    await user.click(screen.getByRole('switch', { name: 'Pause Monitor Core Billing API' }));
    expect(
      await screen.findByText(/Schedule State Updated/i),
    ).toBeInTheDocument();
    expect(updateBodyRef.current).toEqual({ isActive: false });
    expect(await screen.findByText('PAUSED')).toBeInTheDocument();
    expect(screen.queryByText('REQUEST PAUSED')).not.toBeInTheDocument();

    // Run Test All dry-run
    await user.click(screen.getByRole('button', { name: 'Test All Endpoints' }));
    expect(await screen.findByText('1 Passed')).toBeInTheDocument();
    expect(screen.getByText('42 ms')).toBeInTheDocument();

    // Switch to Monitor Incidents tab & inspect IncidentDetailDrawer
    await user.click(screen.getByRole('tab', { name: 'Monitor Incidents' }));
    const inspectBtn = await screen.findByRole('button', { name: 'Inspect Incident Details' });
    await user.click(inspectBtn);
    expect(await screen.findByText('inc-99')).toBeInTheDocument();
    expect(
      screen.getByText('Email Notifications: Background Worker Only'),
    ).toBeInTheDocument();

    // Verify 404 ownership screen
    cleanup();
    renderWithProviders(<App />, {
      route: '/monitors/unknown-id',
      initialSession: makeAuthSession(),
    });

    expect(
      await screen.findByText(
        /Resource not found or your account lacks permission to view it/i,
      ),
    ).toBeInTheDocument();
    await waitFor(() => {
      expect(screen.getByRole('link', { name: 'Return to Monitors' })).toHaveAttribute(
        'href',
        '/monitors',
      );
    });
  });

  it('enforces Nginx M-1 90s proxy timeouts, /actuator 404 isolation, security headers, .dockerignore, and non-3000 Compose overlay', () => {
    const nginxSource = readFileSync(resolve(process.cwd(), 'nginx.conf'), 'utf-8');
    const composeSource = readFileSync(
      resolve(process.cwd(), 'docker-compose.frontend.yml'),
      'utf-8',
    );
    const dockerfileSource = readFileSync(resolve(process.cwd(), 'Dockerfile'), 'utf-8');
    const dockerignoreSource = readFileSync(resolve(process.cwd(), '.dockerignore'), 'utf-8');

    expect(nginxSource).toContain('client_max_body_size 2m;');
    expect(nginxSource).toContain('add_header X-Content-Type-Options "nosniff" always;');
    expect(nginxSource).toContain('add_header X-Frame-Options "DENY" always;');
    expect(nginxSource).toContain('add_header Referrer-Policy "strict-origin-when-cross-origin" always;');
    expect(nginxSource).toContain('resolver 127.0.0.11 valid=10s ipv6=off;');
    expect(nginxSource).toContain('set $api_upstream "http://api:8080";');
    expect(nginxSource).toContain('proxy_pass $api_upstream;');
    expect(nginxSource).toMatch(/proxy_connect_timeout\s+10s;/);
    expect(nginxSource).toMatch(/proxy_send_timeout\s+90s;/);
    expect(nginxSource).toMatch(/proxy_read_timeout\s+90s;/);
    expect(nginxSource).toContain('location ^~ /actuator');
    expect(nginxSource).toContain('return 404;');
    expect(nginxSource).toContain('location = /healthz');
    expect(nginxSource).toContain('try_files $uri $uri/ /index.html;');
    expect(nginxSource).toContain('no-cache');

    const indexBlockMatch = /location = \/index\.html\s*\{([^}]+)\}/.exec(nginxSource);
    expect(indexBlockMatch).not.toBeNull();
    expect(indexBlockMatch?.[1]).toContain('Cache-Control');
    expect(indexBlockMatch?.[1]).toContain('X-Content-Type-Options');
    expect(indexBlockMatch?.[1]).toContain('X-Frame-Options');
    expect(indexBlockMatch?.[1]).toContain('Referrer-Policy');
    expect(nginxSource).not.toContain('9091');

    expect(dockerignoreSource).toContain('node_modules');
    expect(dockerignoreSource).toContain('dist');
    expect(dockerignoreSource).toContain('e2e');
    expect(dockerignoreSource).toContain('.env');
    expect(dockerignoreSource).toContain('.env.*');
    expect(dockerignoreSource).toContain('!.env.example');
    expect(dockerignoreSource).toContain('*.log');

    expect(composeSource).toContain('context: ../Frontend');
    expect(composeSource).toContain('profiles: ["app"]');
    expect(composeSource).toContain('${FRONTEND_PORT:-5173}:80');
    expect(composeSource).not.toContain(':3000');

    expect(dockerfileSource).toContain('FROM node:24-alpine AS build');
    expect(dockerfileSource).toContain('FROM nginx:stable-alpine');
    expect(dockerfileSource).toContain('/healthz');
  });
});
