import { beforeAll, describe, expect, it, vi } from 'vitest';
import { screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { http, HttpResponse } from 'msw';
import type { MonitorRequestResponse, MonitorResponse } from '../types/monitor';
import type { ApiErrorResponse } from '../types/common';
import { MonitorRequestsTable } from '../components/requests/MonitorRequestsTable';
import { RequestFormDrawer } from '../components/requests/RequestFormDrawer';
import { BatchAddEndpointsDialog } from '../components/requests/BatchAddEndpointsDialog';
import { DEFAULT_USER_ID, DEFAULT_USER_EMAIL, makeTestJwt, server } from './handlers';
import { renderWithProviders } from './testUtils';

beforeAll(() => {
  if (typeof globalThis.ResizeObserver === 'undefined') {
    globalThis.ResizeObserver = class ResizeObserver {
      observe() {}
      unobserve() {}
      disconnect() {}
    };
  }
  if (!Element.prototype.hasPointerCapture) {
    Element.prototype.hasPointerCapture = () => false;
  }
  if (!Element.prototype.scrollIntoView) {
    Element.prototype.scrollIntoView = () => {};
  }
});

const TEST_SESSION = {
  accessToken: makeTestJwt(1800, DEFAULT_USER_ID),
  userId: DEFAULT_USER_ID,
  email: DEFAULT_USER_EMAIL,
  expiresAtMs: Date.now() + 1_800_000,
};

const parentMonitor: MonitorResponse = {
  id: 'mon-100',
  userId: DEFAULT_USER_ID,
  name: 'Core Orders API',
  url: 'https://orders.example.com',
  isActive: true,
  defaultIntervalSeconds: 120,
  defaultTimeoutMs: 8000,
  defaultRequestConfig: null,
  syncScheduleAnchor: true,
  sharedAnchorAt: '2026-12-10T10:00:00Z',
  endpoints: [],
  createdAt: '2026-12-10T09:00:00Z',
  updatedAt: '2026-12-10T09:00:00Z',
};

const sampleEndpoints: MonitorRequestResponse[] = [
  {
    id: 'req-1',
    monitorId: 'mon-100',
    name: 'Health Endpoint',
    path: '/health',
    requestMethod: 'GET',
    intervalSeconds: 120,
    timeoutMs: 8000,
    expectedStatusCode: 200,
    expectedResponseTimeMs: null,
    failureThreshold: 3,
    recoveryThreshold: 2,
    requestConfig: null,
    version: 4,
    scheduleAnchorAt: '2026-12-10T10:00:00Z',
    isActive: true,
    effectiveActive: true,
    warnings: [],
    createdAt: '2026-12-10T10:00:00Z',
    updatedAt: '2026-12-10T10:00:00Z',
    inheritsMonitorDefaults: true,
    inheritsDefaultInterval: true,
    inheritsDefaultTimeout: true,
  },
  {
    id: 'req-2',
    monitorId: 'mon-100',
    name: 'Submit Order',
    path: '/v1/orders',
    requestMethod: 'POST',
    intervalSeconds: 60,
    timeoutMs: 45000,
    expectedStatusCode: 201,
    expectedResponseTimeMs: 1500,
    failureThreshold: 2,
    recoveryThreshold: 2,
    requestConfig: null,
    version: 7,
    scheduleAnchorAt: '2026-12-10T10:00:00Z',
    isActive: true,
    effectiveActive: false,
    warnings: [
      'HTTP method POST is non-idempotent; repeated monitoring executions may trigger side effects on the target service.',
    ],
    createdAt: '2026-12-10T10:01:00Z',
    updatedAt: '2026-12-10T10:01:00Z',
    inheritsMonitorDefaults: false,
    inheritsDefaultInterval: false,
    inheritsDefaultTimeout: false,
  },
  {
    id: 'req-3',
    monitorId: 'mon-100',
    name: 'Paused Webhook',
    path: '/webhooks/ping',
    requestMethod: 'PUT',
    intervalSeconds: 300,
    timeoutMs: 5000,
    expectedStatusCode: 204,
    expectedResponseTimeMs: null,
    failureThreshold: 3,
    recoveryThreshold: 1,
    requestConfig: null,
    version: 2,
    scheduleAnchorAt: '2026-12-10T10:00:00Z',
    isActive: false,
    effectiveActive: false,
    warnings: ['Non-idempotent PUT'],
    createdAt: '2026-12-10T10:02:00Z',
    updatedAt: '2026-12-10T10:02:00Z',
    inheritsMonitorDefaults: true,
    inheritsDefaultInterval: false,
    inheritsDefaultTimeout: true,
  },
];

describe('MonitorRequestsTable, RequestFormDrawer & BatchAddEndpointsDialog', () => {
  it('renders empty state when 0 endpoints exist and exposes Add/Batch Add CTAs', async () => {
    const user = userEvent.setup();
    const onAdd = vi.fn();
    const onBatch = vi.fn();

    renderWithProviders(
      <MonitorRequestsTable
        monitorId="mon-100"
        endpoints={[]}
        onAddEndpoint={onAdd}
        onBatchAddEndpoints={onBatch}
        onEditEndpoint={vi.fn()}
      />,
      { initialSession: TEST_SESSION },
    );

    expect(screen.getByText('No scheduled endpoints on this monitor')).toBeInTheDocument();
    await user.click(screen.getByRole('button', { name: 'Add Endpoint' }));
    await user.click(screen.getByRole('button', { name: 'Batch Add Endpoints' }));

    expect(onAdd).toHaveBeenCalledTimes(1);
    expect(onBatch).toHaveBeenCalledTimes(1);
  });

  it('renders singular/plural count, EffectiveActiveBadge states, inherits* pills, S-2 next run, warnings, and omits requestConfig on Switch toggle', async () => {
    const user = userEvent.setup();
    const capturedToggleBody: { current: Record<string, unknown> | null } = { current: null };

    server.use(
      http.put('/api/v1/monitors/mon-100/requests/req-1', async ({ request }) => {
        capturedToggleBody.current = (await request.json()) as Record<string, unknown>;
        return HttpResponse.json({
          ...sampleEndpoints[0],
          isActive: false,
          effectiveActive: false,
          version: 5,
        });
      }),
    );

    const { rerender } = renderWithProviders(
      <MonitorRequestsTable
        monitorId="mon-100"
        endpoints={[sampleEndpoints[0]]}
        onAddEndpoint={vi.fn()}
        onBatchAddEndpoints={vi.fn()}
        onEditEndpoint={vi.fn()}
        nowMs={Date.parse('2026-12-10T10:01:00Z')}
      />,
      { initialSession: TEST_SESSION },
    );

    expect(screen.getByText('1 endpoint')).toBeInTheDocument();

    rerender(
      <MonitorRequestsTable
        monitorId="mon-100"
        endpoints={sampleEndpoints}
        onAddEndpoint={vi.fn()}
        onBatchAddEndpoints={vi.fn()}
        onEditEndpoint={vi.fn()}
        nowMs={Date.parse('2026-12-10T10:01:00Z')}
      />,
    );

    expect(screen.getByText('3 endpoints')).toBeInTheDocument();
    expect(screen.getByText('ACTIVE')).toBeInTheDocument();
    expect(screen.getByText('PARENT PAUSED')).toBeInTheDocument();
    expect(screen.getByText('REQUEST PAUSED')).toBeInTheDocument();

    expect(screen.getAllByText('Inherits Defaults').length).toBe(2);
    expect(screen.getByText('Custom Schedule')).toBeInTheDocument();
    expect(screen.getByText('Default Interval')).toBeInTheDocument();
    expect(screen.getAllByText('Custom Interval').length).toBe(2);
    expect(screen.getAllByText('Default Timeout').length).toBe(2);
    expect(screen.getByText('Custom Timeout')).toBeInTheDocument();

    expect(screen.getByText('v4')).toBeInTheDocument();
    expect(screen.getByText('> 30s clamped')).toBeInTheDocument();
    // S-2 next run for req-1 (anchor 10:00:00, interval 120s, now 10:01:00 -> k=1 -> 10:02:00 UTC)
    expect(screen.getAllByText('Next run: 2026-12-10 10:02:00 UTC').length).toBeGreaterThanOrEqual(
      1,
    );
    expect(screen.getAllByText('1 warning').length).toBe(2);

    const toggleSwitch = screen.getByRole('switch', {
      name: 'Toggle active state for Health Endpoint',
    });
    await user.click(toggleSwitch);

    await waitFor(() => {
      expect(capturedToggleBody.current).not.toBeNull();
    });
    expect(capturedToggleBody.current).toEqual({ isActive: false });
    expect('requestConfig' in (capturedToggleBody.current ?? {})).toBe(false);
  });

  it('shows NonIdempotentBanner, >30000ms clamp hint, expectedResponseTimeMs edit guard, pending lock, and 409 cap error in RequestFormDrawer', async () => {
    const user = userEvent.setup();
    const resolveSlowPost: { current: (() => void) | null } = { current: null };
    let postCallCount = 0;

    server.use(
      http.post('/api/v1/monitors/mon-100/requests', async () => {
        postCallCount += 1;
        if (postCallCount === 1) {
          await new Promise<void>((resolve) => {
            resolveSlowPost.current = resolve;
          });
          const quotaErr: ApiErrorResponse = {
            timestamp: '2026-12-10T10:05:00Z',
            status: 409,
            error: 'Conflict',
            message: 'Monitor already has the maximum of 20 requests',
            path: '/api/v1/monitors/mon-100/requests',
            fieldErrors: [],
          };
          return HttpResponse.json(quotaErr, { status: 409 });
        }
        return HttpResponse.json(sampleEndpoints[0], { status: 201 });
      }),
    );

    const monitorWith20Endpoints: MonitorResponse = {
      ...parentMonitor,
      endpoints: Array.from({ length: 20 }, (_, i) => ({
        ...sampleEndpoints[0],
        id: `existing-${i}`,
      })),
    };

    const { rerender } = renderWithProviders(
      <RequestFormDrawer
        open
        onOpenChange={vi.fn()}
        monitor={monitorWith20Endpoints}
        initialRequest={null}
      />,
      { initialSession: TEST_SESSION },
    );

    await user.type(screen.getByLabelText(/Endpoint Name/i), 'Create Payment');
    // Leave path blank -> normalizes to "/"
    const pathInput = screen.getByLabelText(/Relative Path/i);
    await user.clear(pathInput);
    expect(screen.getByText(/Resolved target: https:\/\/orders\.example\.com\//i)).toBeInTheDocument();

    // Switch method to POST -> NonIdempotentBanner
    await user.click(screen.getByRole('combobox', { name: /HTTP Method/i }));
    await user.click(screen.getByRole('option', { name: 'POST' }));
    expect(
      screen.getByText(/HTTP POST is non-idempotent; scheduled monitoring executions may trigger side effects/i),
    ).toBeInTheDocument();

    // Enter timeout > 30000 -> clamp hint
    await user.type(screen.getByLabelText(/Timeout \(ms, 100\.\.60000\)/i), '45000');
    expect(
      screen.getByText(/Workers cap per-check HTTP timeouts at 30,000 ms/i),
    ).toBeInTheDocument();

    const submitBtn = screen.getByRole('button', { name: 'Add Endpoint' });
    await user.click(submitBtn);

    await waitFor(() => {
      expect(submitBtn).toBeDisabled();
    });

    // Duplicate click while pending is ignored
    await user.click(submitBtn);
    expect(postCallCount).toBe(1);

    resolveSlowPost.current?.();

    expect(
      await screen.findByText(/Per-monitor endpoint limit reached \(20 \/ 20 configured\)/i),
    ).toBeInTheDocument();

    // Verify Edit mode expectedResponseTimeMs retention notice when threshold exists
    rerender(
      <RequestFormDrawer
        open
        onOpenChange={vi.fn()}
        monitor={parentMonitor}
        initialRequest={sampleEndpoints[1]}
      />,
    );

    expect(
      screen.getByText(
        /Backend PUT ignores null for expectedResponseTimeMs; enter a new threshold \(ms\) to update/i,
      ),
    ).toBeInTheDocument();
  });

  it('submits ordered endpoints[] to POST /requests/batch and blocks duplicate (path, method) tuples client-side', async () => {
    const user = userEvent.setup();
    const capturedBatchBody: {
      current: { endpoints: Array<{ name: string; path: string; requestMethod: string }> } | null;
    } = { current: null };
    let batchRequestCount = 0;

    server.use(
      http.post('/api/v1/monitors/mon-100/requests/batch', async ({ request }) => {
        batchRequestCount += 1;
        capturedBatchBody.current = (await request.json()) as {
          endpoints: Array<{ name: string; path: string; requestMethod: string }>;
        };
        return HttpResponse.json(sampleEndpoints.slice(0, 2), { status: 201 });
      }),
    );

    const onOpenChange = vi.fn();
    renderWithProviders(
      <BatchAddEndpointsDialog
        open
        onOpenChange={onOpenChange}
        monitor={parentMonitor}
        existingEndpoints={[sampleEndpoints[0]]}
      />,
      { initialSession: TEST_SESSION },
    );

    // Row 1 duplicates existing GET /health -> blocked before sending HTTP
    await user.type(screen.getByLabelText(/^Name/i), 'Duplicate Health');
    await user.clear(screen.getByLabelText(/^Path/i));
    await user.type(screen.getByLabelText(/^Path/i), 'health');

    await user.click(screen.getByRole('button', { name: 'Batch Add Endpoints' }));
    expect(
      await screen.findByText(/Duplicate endpoint \(GET \/health\) already exists on this monitor/i),
    ).toBeInTheDocument();
    expect(batchRequestCount).toBe(0);

    // Fix Row 1 to /v1/first, add Row 2 POST /v1/second, submit in preserved order
    const row1Path = screen.getAllByLabelText(/^Path/i)[0];
    await user.clear(row1Path);
    await user.type(row1Path, '/v1/first');

    await user.click(screen.getByRole('button', { name: 'Add Endpoint Row' }));

    const names = screen.getAllByLabelText(/^Name/i);
    const paths = screen.getAllByLabelText(/^Path/i);
    await user.type(names[1], 'Second Endpoint');
    await user.clear(paths[1]);
    await user.type(paths[1], 'v1/second');

    await user.click(screen.getByRole('combobox', { name: 'Row 2 HTTP Method' }));
    await user.click(screen.getByRole('option', { name: 'POST' }));

    expect(
      screen.getByText(/HTTP POST is non-idempotent; scheduled monitoring executions/i),
    ).toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: 'Batch Add Endpoints' }));

    await waitFor(() => {
      expect(batchRequestCount).toBe(1);
    });

    expect(
      capturedBatchBody.current?.endpoints.map((ep) => [ep.name, ep.requestMethod, ep.path]),
    ).toEqual([
      ['Duplicate Health', 'GET', '/v1/first'],
      ['Second Endpoint', 'POST', '/v1/second'],
    ]);
  });

  it('guards RequestConfigEditor-only dirty state on footer Close Dialog (WR-01), maps bracketed 400/422 errors (WR-03), blocks Enter double-submit (WR-06), and isolates row switch toggles (IN-04)', async () => {
    const user = userEvent.setup();
    const resolveReq1Toggle: { current: (() => void) | null } = { current: null };
    const resolveReq2Toggle: { current: (() => void) | null } = { current: null };

    server.use(
      http.put('/api/v1/monitors/mon-100/requests/:requestId', async ({ params }) => {
        const id = String(params.requestId);
        if (id === 'req-1') {
          await new Promise<void>((resolve) => {
            resolveReq1Toggle.current = resolve;
          });
          return HttpResponse.json({ ...sampleEndpoints[0], isActive: false }, { status: 200 });
        }
        await new Promise<void>((resolve) => {
          resolveReq2Toggle.current = resolve;
        });
        return HttpResponse.json({ ...sampleEndpoints[1], isActive: false }, { status: 200 });
      }),
    );

    const { unmount } = renderWithProviders(
      <MonitorRequestsTable
        monitorId="mon-100"
        endpoints={sampleEndpoints.slice(0, 2)}
        onAddEndpoint={vi.fn()}
        onBatchAddEndpoints={vi.fn()}
        onEditEndpoint={vi.fn()}
      />,
      { initialSession: TEST_SESSION },
    );

    // IN-04: concurrent switch toggles remain independently disabled
    const switch1 = screen.getByRole('switch', {
      name: 'Toggle active state for Health Endpoint',
    });
    const switch2 = screen.getByRole('switch', {
      name: 'Toggle active state for Submit Order',
    });

    await user.click(switch1);
    await user.click(switch2);
    await waitFor(() => {
      expect(switch1).toBeDisabled();
      expect(switch2).toBeDisabled();
    });

    resolveReq1Toggle.current?.();
    await waitFor(() => {
      expect(switch1).not.toBeDisabled();
    });
    expect(switch2).toBeDisabled();

    resolveReq2Toggle.current?.();
    await waitFor(() => {
      expect(switch2).not.toBeDisabled();
    });

    unmount();

    // WR-01 + WR-03 + WR-06 on RequestFormDrawer
    const postCalls = { current: 0 };
    const drawerMode: { current: 'bracket400' | 'unprocessable422' | 'deferred' } = {
      current: 'bracket400',
    };
    const resolveSlowDrawerPost: { current: (() => void) | null } = { current: null };

    server.use(
      http.post('/api/v1/monitors/mon-100/requests', async () => {
        postCalls.current += 1;
        if (drawerMode.current === 'bracket400') {
          const err400: ApiErrorResponse = {
            timestamp: '2026-12-10T12:00:00Z',
            status: 400,
            error: 'Bad Request',
            message: 'Validation failed',
            path: '/api/v1/monitors/mon-100/requests',
            fieldErrors: [
              { field: 'requestConfig.headers[0].value', message: 'Backend bracket secret error' },
            ],
          };
          return HttpResponse.json(err400, { status: 400 });
        }
        if (drawerMode.current === 'unprocessable422') {
          const err422: ApiErrorResponse = {
            timestamp: '2026-12-10T12:00:00Z',
            status: 422,
            error: 'Unprocessable Content',
            message: 'Too many headers after merging monitor defaults; maximum allowed is 50',
            path: '/api/v1/monitors/mon-100/requests',
            fieldErrors: [],
          };
          return HttpResponse.json(err422, { status: 422 });
        }
        await new Promise<void>((resolve) => {
          resolveSlowDrawerPost.current = resolve;
        });
        return HttpResponse.json(sampleEndpoints[0], { status: 201 });
      }),
    );

    const onDrawerOpenChange = vi.fn();
    const { unmount: unmountDrawer } = renderWithProviders(
      <RequestFormDrawer
        open
        onOpenChange={onDrawerOpenChange}
        monitor={parentMonitor}
        initialRequest={null}
      />,
      { initialSession: TEST_SESSION },
    );

    // Edit ONLY inside RequestConfigEditor in Create mode -> footer Close Dialog must prompt
    await user.click(screen.getByRole('button', { name: 'Add Header Rule' }));
    await user.click(screen.getByLabelText(/^Header Name/i));
    await user.paste('X-Correlation-Id');
    await user.click(screen.getByLabelText(/^Header Value/i));
    await user.paste('corr-123');

    const drawerCloseButtons = screen.getAllByRole('button', { name: 'Close Dialog' });
    await user.click(drawerCloseButtons[drawerCloseButtons.length - 1]);
    expect(await screen.findByText('Unsaved Draft Changes')).toBeInTheDocument();
    await user.click(screen.getByRole('button', { name: 'Keep Editing' }));

    await user.click(screen.getByLabelText(/Endpoint Name/i));
    await user.paste('Checked Endpoint');

    // 400 bracketed fieldError maps to headers.0.value
    await user.click(screen.getByRole('button', { name: 'Add Endpoint' }));
    expect(await screen.findByText('Backend bracket secret error')).toBeInTheDocument();

    // 422 MonitorValidationException with fieldErrors: [] surfaces err.message
    drawerMode.current = 'unprocessable422';
    await user.click(screen.getByRole('button', { name: 'Add Endpoint' }));
    expect(
      await screen.findByText(
        'Too many headers after merging monitor defaults; maximum allowed is 50',
      ),
    ).toBeInTheDocument();

    // WR-06: Enter key submission while pending is ignored
    drawerMode.current = 'deferred';
    const beforeDeferred = postCalls.current;
    await user.click(screen.getByRole('button', { name: 'Add Endpoint' }));
    await waitFor(() => {
      expect(postCalls.current).toBe(beforeDeferred + 1);
    });
    await user.click(screen.getByLabelText(/Endpoint Name/i));
    await user.keyboard('{Enter}');
    expect(postCalls.current).toBe(beforeDeferred + 1);

    resolveSlowDrawerPost.current?.();
    await waitFor(() => {
      expect(onDrawerOpenChange).toHaveBeenCalledWith(false);
    });
    unmountDrawer();

    // WR-01 + WR-06 on BatchAddEndpointsDialog
    const batchPosts = { current: 0 };
    const resolveBatch: { current: (() => void) | null } = { current: null };
    server.use(
      http.post('/api/v1/monitors/mon-100/requests/batch', async () => {
        batchPosts.current += 1;
        await new Promise<void>((resolve) => {
          resolveBatch.current = resolve;
        });
        return HttpResponse.json([sampleEndpoints[0]], { status: 201 });
      }),
    );

    const onBatchOpenChange = vi.fn();
    renderWithProviders(
      <BatchAddEndpointsDialog
        open
        onOpenChange={onBatchOpenChange}
        monitor={parentMonitor}
        existingEndpoints={[]}
      />,
      { initialSession: TEST_SESSION },
    );

    await user.click(screen.getByLabelText(/^Name/i));
    await user.paste('Batch Row');
    const batchCloseBtns = screen.getAllByRole('button', { name: 'Close Dialog' });
    await user.click(batchCloseBtns[batchCloseBtns.length - 1]);
    expect(await screen.findByText('Unsaved Draft Changes')).toBeInTheDocument();
    await user.click(screen.getByRole('button', { name: 'Keep Editing' }));

    await user.click(screen.getByRole('button', { name: 'Batch Add Endpoints' }));
    await waitFor(() => {
      expect(batchPosts.current).toBe(1);
    });
    await user.click(screen.getByLabelText(/^Name/i));
    await user.keyboard('{Enter}');
    expect(batchPosts.current).toBe(1);

    resolveBatch.current?.();
    await waitFor(() => {
      expect(onBatchOpenChange).toHaveBeenCalledWith(false);
    });
  });
});
