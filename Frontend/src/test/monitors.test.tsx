import { useState } from 'react';
import { beforeAll, describe, expect, it, vi } from 'vitest';
import { screen, waitFor, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { http, HttpResponse } from 'msw';
import type { ApiErrorResponse } from '../types/common';
import type {
  CreateMonitorRequest,
  MonitorRequestResponse,
  MonitorResponse,
  MonitorTestAllResponse,
  UpdateMonitorRequest,
} from '../types/monitor';
import { MonitorsPage } from '../pages/MonitorsPage';
import { MonitorFormDialog } from '../components/monitors/MonitorFormDialog';
import { TestAllResultsPanel } from '../components/monitors/TestAllResultsPanel';
import { DEFAULT_USER_EMAIL, DEFAULT_USER_ID, makeTestJwt, server } from './handlers';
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

function makeEndpoint(
  overrides: Partial<MonitorRequestResponse> & { id: string; name: string; path: string },
): MonitorRequestResponse {
  return {
    monitorId: 'mon-1',
    requestMethod: 'GET',
    intervalSeconds: 120,
    timeoutMs: 8000,
    expectedStatusCode: 200,
    expectedResponseTimeMs: null,
    failureThreshold: 3,
    recoveryThreshold: 2,
    requestConfig: null,
    version: 1,
    scheduleAnchorAt: '2026-12-10T10:00:00Z',
    isActive: true,
    effectiveActive: true,
    warnings: [],
    createdAt: '2026-12-10T10:00:00Z',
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
    defaultTimeoutMs: 8000,
    defaultRequestConfig: {
      schemaVersion: 1,
      headers: [{ name: 'Authorization', value: '********', isSecret: true }],
      auth: { type: 'BEARER', hasCredentials: true, maskedCredential: '********' },
    },
    syncScheduleAnchor: true,
    sharedAnchorAt: '2026-12-10T10:00:00Z',
    endpoints: [
      makeEndpoint({
        id: 'req-1',
        name: 'Health',
        path: '/health',
        inheritsMonitorDefaults: true,
        inheritsDefaultInterval: true,
        inheritsDefaultTimeout: true,
      }),
    ],
    createdAt: '2026-12-10T09:00:00Z',
    updatedAt: '2026-12-10T09:00:00Z',
    ...overrides,
  };
}

describe('MonitorsPage & MonitorFormDialog & TestAllResultsPanel (FE-03 / FE-05)', () => {
  it('separates true empty from filtered empty, renders Not configured fallbacks, preserves server order, and supports N/20 and >20 quota bars', async () => {
    const user = userEvent.setup();
    const { unmount } = renderWithProviders(<MonitorsPage />, {
      route: '/monitors',
      initialSession: TEST_SESSION,
    });

    expect(await screen.findByText('No monitors configured yet')).toBeInTheDocument();
    unmount();

    const twentyTwoEndpoints = Array.from({ length: 22 }, (_, i) =>
      makeEndpoint({ id: `ep-${i + 1}`, monitorId: 'mon-b', name: `EP ${i + 1}`, path: `/v1/p${i + 1}` }),
    );

    const orderedMonitors: MonitorResponse[] = [
      makeMonitor({
        id: 'mon-a',
        name: 'Alpha Unconfigured Service',
        url: 'https://alpha.example.com',
        defaultIntervalSeconds: null,
        defaultTimeoutMs: null,
        defaultRequestConfig: null,
        syncScheduleAnchor: false,
        sharedAnchorAt: null,
        endpoints: [],
      }),
      makeMonitor({
        id: 'mon-b',
        name: 'Beta Large Fleet',
        url: 'https://beta.example.com',
        endpoints: twentyTwoEndpoints,
      }),
    ];

    server.use(
      http.get('/api/v1/monitors', () => HttpResponse.json(orderedMonitors, { status: 200 })),
    );

    renderWithProviders(<MonitorsPage />, {
      route: '/monitors',
      initialSession: TEST_SESSION,
    });

    const alphaHeading = await screen.findByRole('heading', { name: 'Alpha Unconfigured Service' });
    const betaHeading = screen.getByRole('heading', { name: 'Beta Large Fleet' });
    expect(
      alphaHeading.compareDocumentPosition(betaHeading) & Node.DOCUMENT_POSITION_FOLLOWING,
    ).toBeTruthy();

    expect(screen.getAllByText('Not configured').length).toBeGreaterThanOrEqual(4);
    expect(screen.getByRole('progressbar', { name: 'Endpoint quota 0 of 20' })).toBeInTheDocument();
    expect(screen.getByRole('progressbar', { name: 'Endpoint quota 22 of 22' })).toBeInTheDocument();

    await user.type(screen.getByLabelText('Search monitors'), 'does-not-exist');
    expect(screen.getByText('No monitors match your current filter')).toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: 'Reset Filters' }));
    expect(screen.getByRole('heading', { name: 'Alpha Unconfigured Service' })).toBeInTheDocument();
  });

  it('enforces SSRF blocking URL checks, allows public IPv6, and displays non-blocking Amber hints for non-80/443 ports and .local', async () => {
    const user = userEvent.setup();
    const capturedPosts: CreateMonitorRequest[] = [];

    server.use(
      http.post('/api/v1/monitors', async ({ request }) => {
        const body = (await request.json()) as CreateMonitorRequest;
        capturedPosts.push(body);
        return HttpResponse.json(
          makeMonitor({ id: 'mon-created', name: body.name, url: body.url, endpoints: [] }),
          { status: 201 },
        );
      }),
    );

    renderWithProviders(
      <MonitorFormDialog open={true} onOpenChange={() => {}} monitor={null} />,
      { initialSession: TEST_SESSION },
    );

    const nameInput = screen.getByLabelText(/Monitor Name/i);
    const urlInput = screen.getByLabelText(/Base Target URL/i);
    const submitBtn = screen.getByRole('button', { name: 'Create Monitor' });

    await user.type(nameInput, 'SSRF Test');

    for (const blockedUrl of [
      'http://localhost:8080',
      'https://example.com#',
      'https://user:pass@example.com',
      'https://[fe80::1%25eth0]/',
      'https://[::1]/',
    ]) {
      await user.clear(urlInput);
      await user.click(urlInput);
      await user.paste(blockedUrl);
      await user.click(submitBtn);
      expect(capturedPosts).toHaveLength(0);
      expect(await screen.findAllByRole('alert')).not.toHaveLength(0);
    }

    // Non-blocking Amber SSRF hints for non-80/443 port and .local suffix
    await user.clear(urlInput);
    await user.click(urlInput);
    await user.paste('https://service.local:8443');
    expect(
      await screen.findByText(/Port 8443 is outside worker allowed ports/i),
    ).toBeInTheDocument();
    expect(
      screen.getByText(/Hostname "service\.local" uses a worker-blocked suffix/i),
    ).toBeInTheDocument();

    // Public IPv6 passes client validation and submits cleanly
    await user.clear(urlInput);
    await user.click(urlInput);
    await user.paste('https://[2606:4700:4700::1111]/');
    await user.click(submitBtn);

    await waitFor(() => {
      expect(capturedPosts).toHaveLength(1);
    });
    expect(capturedPosts[0]?.url).toBe('https://[2606:4700:4700::1111]/');
  });

  it('enforces mutual exclusion on clearDefault*, keeps defaultRequestConfig locked to omit on PUT, and exposes Headers + Auth only', async () => {
    const user = userEvent.setup();
    const capturedPut: { current: UpdateMonitorRequest | null } = { current: null };
    const existing = makeMonitor();

    server.use(
      http.put('/api/v1/monitors/mon-1', async ({ request }) => {
        capturedPut.current = (await request.json()) as UpdateMonitorRequest;
        return HttpResponse.json(existing, { status: 200 });
      }),
    );

    renderWithProviders(
      <MonitorFormDialog open={true} onOpenChange={() => {}} monitor={existing} />,
      { initialSession: TEST_SESSION },
    );

    // W-5 edit notice is visible
    expect(screen.getByText(/Workers cache monitor base URLs for 15-30 seconds/i)).toBeInTheDocument();

    // Locked RequestConfig omits defaultRequestConfig; unlocking reveals ONLY Headers & Auth tabs
    await user.click(screen.getByTestId('unlock-request-config-btn'));
    expect(screen.getByRole('tab', { name: /Headers/i })).toBeInTheDocument();
    expect(screen.getByRole('tab', { name: /Auth/i })).toBeInTheDocument();
    expect(screen.queryByRole('tab', { name: /^Body/i })).not.toBeInTheDocument();
    expect(screen.queryByRole('tab', { name: /Assertions/i })).not.toBeInTheDocument();

    // Re-lock so PUT omits defaultRequestConfig
    await user.click(screen.getByTestId('lock-request-config-btn'));

    const intervalInput = screen.getByLabelText('Default Interval (seconds)') as HTMLInputElement;
    const timeoutInput = screen.getByLabelText('Default Timeout (ms)') as HTMLInputElement;
    expect(intervalInput.value).toBe('120');
    expect(timeoutInput.value).toBe('8000');

    await user.click(
      screen.getByLabelText('Clear default interval (resets inheriting endpoints to 60s)'),
    );
    expect(intervalInput.disabled).toBe(true);
    expect(intervalInput.value).toBe('');

    await user.click(
      screen.getByLabelText('Clear default timeout (resets inheriting endpoints to 5000ms)'),
    );
    expect(timeoutInput.disabled).toBe(true);
    expect(timeoutInput.value).toBe('');

    await user.click(screen.getByRole('button', { name: 'Update Monitor' }));

    await waitFor(() => {
      expect(capturedPut.current).not.toBeNull();
    });

    expect(capturedPut.current?.clearDefaultIntervalSeconds).toBe(true);
    expect(capturedPut.current?.defaultIntervalSeconds).toBeUndefined();
    expect(capturedPut.current?.clearDefaultTimeoutMs).toBe(true);
    expect(capturedPut.current?.defaultTimeoutMs).toBeUndefined();
    expect(capturedPut.current?.defaultRequestConfig).toBeUndefined();
    expect(capturedPut.current?.endpoints).toBeUndefined();
  });

  it('creates inline endpoints in insertion order and blocks duplicate (path, method) tuples client-side', async () => {
    const user = userEvent.setup();
    const capturedPost: { current: CreateMonitorRequest | null } = { current: null };

    server.use(
      http.post('/api/v1/monitors', async ({ request }) => {
        capturedPost.current = (await request.json()) as CreateMonitorRequest;
        return HttpResponse.json(makeMonitor({ id: 'mon-new', endpoints: [] }), { status: 201 });
      }),
    );

    renderWithProviders(
      <MonitorFormDialog open={true} onOpenChange={() => {}} monitor={null} />,
      { initialSession: TEST_SESSION },
    );

    await user.click(screen.getByLabelText(/Monitor Name/i));
    await user.paste('Inline Monitor');
    await user.click(screen.getByLabelText(/Base Target URL/i));
    await user.paste('https://api.example.com');

    await user.click(screen.getByRole('button', { name: 'Add Inline Endpoint' }));
    await user.click(screen.getByRole('button', { name: 'Add Inline Endpoint' }));

    const nameFields = screen.getAllByLabelText(/Endpoint Name/i);
    const pathFields = screen.getAllByLabelText(/Relative Path/i);

    await user.click(nameFields[0]);
    await user.paste('Health First');
    await user.clear(pathFields[0]);
    await user.click(pathFields[0]);
    await user.paste('/health');

    // Trigger duplicate (GET /health) error first
    await user.click(nameFields[1]);
    await user.paste('Ready Second');
    await user.clear(pathFields[1]);
    await user.click(pathFields[1]);
    await user.paste('/health');
    await user.click(screen.getByRole('button', { name: 'Create Monitor' }));
    expect(await screen.findByText(/Duplicate endpoint \(GET \/health\)/i)).toBeInTheDocument();
    expect(capturedPost.current).toBeNull();

    // Fix second endpoint path and verify ordered creation
    await user.clear(pathFields[1]);
    await user.click(pathFields[1]);
    await user.paste('/ready');
    await user.click(screen.getByRole('button', { name: 'Create Monitor' }));

    await waitFor(() => {
      expect(capturedPost.current).not.toBeNull();
    });
    expect(capturedPost.current?.endpoints?.map((e) => e.path)).toEqual(['/health', '/ready']);
  });

  it('performs M-2 non-destructive inline upsert without overwriting inherited interval, timeout, or encrypted requestConfig', async () => {
    const user = userEvent.setup();
    const capturedPut: { current: UpdateMonitorRequest | null } = { current: null };

    server.use(
      http.put('/api/v1/monitors/mon-1', async ({ request }) => {
        capturedPut.current = (await request.json()) as UpdateMonitorRequest;
        return HttpResponse.json(makeMonitor(), { status: 200 });
      }),
    );

    const existingMonitor = makeMonitor({
      endpoints: [
        makeEndpoint({
          id: 'req-inherit',
          name: 'Inheriting Check',
          path: '/health',
          intervalSeconds: 120,
          timeoutMs: 8000,
          inheritsMonitorDefaults: true,
          inheritsDefaultInterval: true,
          inheritsDefaultTimeout: true,
        }),
        makeEndpoint({
          id: 'req-override',
          name: 'Overridden Check',
          path: '/status',
          intervalSeconds: 120,
          timeoutMs: 8000,
          inheritsMonitorDefaults: true,
          inheritsDefaultInterval: true,
          inheritsDefaultTimeout: true,
        }),
      ],
    });

    renderWithProviders(
      <MonitorFormDialog open={true} onOpenChange={() => {}} monitor={existingMonitor} />,
      { initialSession: TEST_SESSION },
    );

    await user.click(screen.getByRole('button', { name: 'Upsert Inline Endpoints' }));
    expect(
      screen.getByText(/omitted child endpoints are never deleted by PUT \/api\/v1\/monitors\/\{id\}/i),
    ).toBeInTheDocument();

    // Inheriting rows initialize blank intervalSeconds/timeoutMs so inherited values stay untouched
    const intervalInputs = screen.getAllByLabelText('Interval (seconds)') as HTMLInputElement[];
    const timeoutInputs = screen.getAllByLabelText('Timeout (ms)') as HTMLInputElement[];
    expect(intervalInputs[0].value).toBe('');
    expect(timeoutInputs[0].value).toBe('');

    // Intentionally override intervalSeconds on second existing row
    await user.click(intervalInputs[1]);
    await user.paste('180');

    // Add a new endpoint row (id: null)
    await user.click(screen.getByRole('button', { name: 'Add Inline Endpoint' }));
    const editNames = screen.getAllByLabelText(/Endpoint Name/i);
    const editPaths = screen.getAllByLabelText(/Relative Path/i);
    await user.click(editNames[2]);
    await user.paste('New Metrics');
    await user.clear(editPaths[2]);
    await user.click(editPaths[2]);
    await user.paste('/metrics');

    await user.click(screen.getByRole('button', { name: 'Update Monitor' }));

    await waitFor(() => {
      expect(capturedPut.current).not.toBeNull();
    });

    const sentEndpoints = capturedPut.current?.endpoints ?? [];
    expect(sentEndpoints).toHaveLength(3);
    expect(sentEndpoints[0]?.id).toBe('req-inherit');
    expect(sentEndpoints[0]?.intervalSeconds).toBeUndefined();
    expect(sentEndpoints[0]?.timeoutMs).toBeUndefined();
    expect(sentEndpoints[0]?.requestConfig).toBeUndefined();
    expect(sentEndpoints[1]?.id).toBe('req-override');
    expect(sentEndpoints[1]?.intervalSeconds).toBe(180);
    expect(sentEndpoints[1]?.timeoutMs).toBeUndefined();
    expect(sentEndpoints[1]?.requestConfig).toBeUndefined();
    expect(sentEndpoints[2]?.id).toBeNull();
    expect(sentEndpoints[2]?.path).toBe('/metrics');
  });

  it('triggers quick pause S-2 banner, cascade delete confirmation, and handles TestAllResultsPanel M-1 / 0-endpoint / CONFIG_DECRYPT_ERROR states', async () => {
    const user = userEvent.setup();
    const initialMonitor = makeMonitor();
    const capturedTogglePut: { current: UpdateMonitorRequest | null } = { current: null };
    const deletedMonitorId: { current: string | null } = { current: null };

    server.use(
      http.get('/api/v1/monitors', () => HttpResponse.json([initialMonitor], { status: 200 })),
      http.put('/api/v1/monitors/mon-1', async ({ request }) => {
        capturedTogglePut.current = (await request.json()) as UpdateMonitorRequest;
        return HttpResponse.json(
          { ...initialMonitor, isActive: Boolean(capturedTogglePut.current.isActive) },
          { status: 200 },
        );
      }),
      http.delete('/api/v1/monitors/mon-1', () => {
        deletedMonitorId.current = 'mon-1';
        return new HttpResponse(null, { status: 204 });
      }),
    );

    const { unmount } = renderWithProviders(<MonitorsPage />, {
      route: '/monitors',
      initialSession: TEST_SESSION,
    });

    const pauseSwitch = await screen.findByRole('switch', {
      name: 'Pause Monitor Core Billing API',
    });
    await user.click(pauseSwitch);

    await waitFor(() => {
      expect(capturedTogglePut.current).not.toBeNull();
    });
    expect(capturedTogglePut.current).toEqual({ isActive: false });
    expect(
      await screen.findByText(/Child endpoints were updated while preserving their existing schedule anchors/i),
    ).toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: 'Delete Monitor Core Billing API' }));
    const deleteDialog = await screen.findByRole('dialog');
    expect(
      within(deleteDialog).getAllByText(/cascades removal to all 1 child monitor_requests/i).length,
    ).toBeGreaterThanOrEqual(1);
    await user.click(within(deleteDialog).getByRole('button', { name: 'Delete Monitor' }));

    await waitFor(() => {
      expect(deletedMonitorId.current).toBe('mon-1');
    });

    unmount();

    // TestAllResultsPanel dry-run checks
    const deferredResolve: { current: ((val: MonitorTestAllResponse) => void) | null } = {
      current: null,
    };
    const testAllCalls: Array<{ includeInactive: string | null }> = [];

    server.use(
      http.post('/api/v1/monitors/mon-1/test-all', async ({ request }) => {
        const url = new URL(request.url);
        testAllCalls.push({ includeInactive: url.searchParams.get('includeInactive') });

        if (testAllCalls.length === 1) {
          const payload = await new Promise<MonitorTestAllResponse>((resolve) => {
            deferredResolve.current = resolve;
          });
          return HttpResponse.json(payload, { status: 200 });
        }

        return HttpResponse.json(
          {
            monitorId: 'mon-1',
            testedAt: '2026-12-10T11:05:00Z',
            totalEndpoints: 0,
            passedCount: 0,
            failedCount: 0,
            results: [],
          } satisfies MonitorTestAllResponse,
          { status: 200 },
        );
      }),
    );

    renderWithProviders(
      <TestAllResultsPanel monitorId="mon-1" monitorName="Core Billing API" />,
      { initialSession: TEST_SESSION },
    );

    expect(screen.getByText(/Dry-Run Execution Only/i, { selector: 'p' })).toBeInTheDocument();

    await user.click(screen.getByRole('switch', { name: 'Include Inactive Endpoints' }));
    const triggerBtn = screen.getByRole('button', { name: 'Test All Endpoints' });
    await user.click(triggerBtn);

    // Concurrent clicks blocked while pending and elapsed timer rendered
    await waitFor(() => {
      expect(triggerBtn).toBeDisabled();
    });
    expect(screen.getByRole('status', { name: 'Test All elapsed time' })).toHaveTextContent('00:00');
    await user.click(triggerBtn);
    expect(testAllCalls).toHaveLength(1);
    expect(testAllCalls[0]?.includeInactive).toBe('true');

    deferredResolve.current?.({
      monitorId: 'mon-1',
      testedAt: '2026-12-10T11:00:00Z',
      totalEndpoints: 2,
      passedCount: 1,
      failedCount: 1,
      results: [
        {
          monitorRequestId: 'req-1',
          name: 'Health',
          path: '/health',
          requestMethod: 'GET',
          isSuccess: true,
          httpStatusCode: 200,
          responseTimeMs: 42,
          errorType: null,
          errorMessage: null,
          warnings: [],
        },
        {
          monitorRequestId: 'req-2',
          name: 'Secret Endpoint',
          path: '/secure',
          requestMethod: 'POST',
          isSuccess: false,
          httpStatusCode: null,
          responseTimeMs: 0,
          errorType: 'CONFIG_DECRYPT_ERROR',
          errorMessage: 'Failed to decrypt request configuration',
          warnings: ['HTTP method POST is non-idempotent'],
        },
      ],
    });

    expect(
      await screen.findByText(/Encrypted Configuration Decryption Error \(CONFIG_DECRYPT_ERROR\)/i),
    ).toBeInTheDocument();
    expect(screen.getByText('1 Passed')).toBeInTheDocument();
    expect(screen.getByText('1 Failed')).toBeInTheDocument();
    expect(screen.getByText('42 ms')).toBeInTheDocument();

    // Second run returning 0 runnable endpoints
    await user.click(triggerBtn);
    expect(
      await screen.findByText('No runnable endpoints matched this dry-run'),
    ).toBeInTheDocument();
  });

  it('guards footer Close Dialog dirty discard, resets stale confirm state on reopen (WR-01), maps bracketed 400/422 errors (WR-03), blocks Enter submit while pending (WR-06), and allows >20 inline endpoints (IN-03)', async () => {
    const user = userEvent.setup();
    const resolvePendingPost: { current: (() => void) | null } = { current: null };
    const postCalls = { current: 0 };
    const modeRef: { current: 'bracket400' | 'unprocessable422' | 'deferred201' } = {
      current: 'bracket400',
    };

    server.use(
      http.post('/api/v1/monitors', async () => {
        postCalls.current += 1;
        if (modeRef.current === 'bracket400') {
          const err400: ApiErrorResponse = {
            timestamp: '2026-12-10T12:00:00Z',
            status: 400,
            error: 'Bad Request',
            message: 'Validation failed',
            path: '/api/v1/monitors',
            fieldErrors: [
              {
                field: 'defaultRequestConfig.headers[0].value',
                message: 'Backend bracket header error',
              },
            ],
          };
          return HttpResponse.json(err400, { status: 400 });
        }
        if (modeRef.current === 'unprocessable422') {
          const err422: ApiErrorResponse = {
            timestamp: '2026-12-10T12:00:00Z',
            status: 422,
            error: 'Unprocessable Content',
            message: 'Duplicate endpoint (GET /health)',
            path: '/api/v1/monitors',
            fieldErrors: [],
          };
          return HttpResponse.json(err422, { status: 422 });
        }
        await new Promise<void>((resolve) => {
          resolvePendingPost.current = resolve;
        });
        return HttpResponse.json(makeMonitor({ id: 'mon-saved', endpoints: [] }), { status: 201 });
      }),
    );

    function DialogHarness() {
      const [open, setOpen] = useState(true);
      return (
        <div>
          <button type="button" onClick={() => setOpen(true)}>
            Reopen Monitor Dialog
          </button>
          <MonitorFormDialog open={open} onOpenChange={setOpen} monitor={null} />
        </div>
      );
    }

    const { unmount } = renderWithProviders(<DialogHarness />, { initialSession: TEST_SESSION });

    // Dirty the form and click footer Close Dialog -> must show Unsaved Draft Changes banner
    await user.click(screen.getByLabelText(/Monitor Name/i));
    await user.paste('Draft Monitor');
    await user.click(screen.getByLabelText(/Base Target URL/i));
    await user.paste('https://draft.example.com');

    const closeButtons = screen.getAllByRole('button', { name: 'Close Dialog' });
    await user.click(closeButtons[closeButtons.length - 1]);
    expect(await screen.findByText('Unsaved Draft Changes')).toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Discard Draft Changes' })).toBeInTheDocument();

    // Add a header so 400 bracketed fieldError maps visibly onto headers.0.value
    await user.click(screen.getByRole('button', { name: 'Keep Editing' }));
    expect(screen.queryByText('Unsaved Draft Changes')).not.toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: 'Add Header Rule' }));
    await user.click(screen.getByLabelText(/^Header Name/i));
    await user.paste('X-Custom');
    await user.click(screen.getByLabelText(/^Header Value/i));
    await user.paste('abc');

    // Re-trigger Unsaved Draft Changes banner before submitting to test reset on reopen
    const closeButtonsBeforeSubmit = screen.getAllByRole('button', { name: 'Close Dialog' });
    await user.click(closeButtonsBeforeSubmit[closeButtonsBeforeSubmit.length - 1]);
    expect(await screen.findByText('Unsaved Draft Changes')).toBeInTheDocument();

    // 400 bracketed defaultRequestConfig.headers[0].value -> mapped to headers.0.value
    await user.click(screen.getByRole('button', { name: 'Create Monitor' }));
    expect(await screen.findByText('Backend bracket header error')).toBeInTheDocument();

    // 422 MonitorValidationException with fieldErrors: [] -> surfaces err.message
    modeRef.current = 'unprocessable422';
    await user.click(screen.getByRole('button', { name: 'Create Monitor' }));
    expect(await screen.findByText('Duplicate endpoint (GET /health)')).toBeInTheDocument();

    // Pending Enter-key submit guard (WR-06) + close/reopen clean state (WR-01)
    modeRef.current = 'deferred201';
    const callsBeforeDeferred = postCalls.current;
    await user.click(screen.getByRole('button', { name: 'Create Monitor' }));
    await waitFor(() => {
      expect(postCalls.current).toBe(callsBeforeDeferred + 1);
    });
    await user.click(screen.getByLabelText(/Monitor Name/i));
    await user.keyboard('{Enter}');
    expect(postCalls.current).toBe(callsBeforeDeferred + 1);

    resolvePendingPost.current?.();
    await waitFor(() => {
      expect(screen.queryByRole('dialog')).not.toBeInTheDocument();
    });

    // Reopen -> stale Unsaved Draft Changes prompt must NOT reappear
    await user.click(screen.getByRole('button', { name: 'Reopen Monitor Dialog' }));
    expect(await screen.findByRole('dialog')).toBeInTheDocument();
    expect(screen.queryByText('Unsaved Draft Changes')).not.toBeInTheDocument();

    unmount();

    // IN-03: Edit monitor already at 20 endpoints allows adding a 21st non-blockingly with amber quota badge
    const monitorAtCap = makeMonitor({
      endpoints: Array.from({ length: 20 }, (_, idx) =>
        makeEndpoint({ id: `ep-${idx}`, name: `EP ${idx}`, path: `/v1/ep-${idx}` }),
      ),
    });

    renderWithProviders(
      <MonitorFormDialog open={true} onOpenChange={vi.fn()} monitor={monitorAtCap} />,
      { initialSession: TEST_SESSION },
    );

    await user.click(screen.getByRole('button', { name: 'Upsert Inline Endpoints' }));
    const addInlineBtn = screen.getByRole('button', { name: 'Add Inline Endpoint' });
    expect(addInlineBtn).not.toBeDisabled();
    await user.click(addInlineBtn);
    expect(await screen.findByText('Exceeds default 20 quota')).toBeInTheDocument();
  });

  it('shows PAUSED on paused parent monitors (IN-01), isolates concurrent row toggles (IN-04), and clears stale TestAll results on subsequent failure (IN-07)', async () => {
    const user = userEvent.setup();
    const resolveMon1: { current: (() => void) | null } = { current: null };
    const resolveMon2: { current: (() => void) | null } = { current: null };

    const monitors: MonitorResponse[] = [
      makeMonitor({ id: 'mon-1', name: 'Service One', isActive: true, endpoints: [] }),
      makeMonitor({ id: 'mon-2', name: 'Service Two', isActive: false, endpoints: [] }),
    ];

    server.use(
      http.get('/api/v1/monitors', () => HttpResponse.json(monitors, { status: 200 })),
      http.put('/api/v1/monitors/:monitorId', async ({ params }) => {
        const id = String(params.monitorId);
        if (id === 'mon-1') {
          await new Promise<void>((resolve) => {
            resolveMon1.current = resolve;
          });
          return HttpResponse.json({ ...monitors[0], isActive: false }, { status: 200 });
        }
        await new Promise<void>((resolve) => {
          resolveMon2.current = resolve;
        });
        return HttpResponse.json({ ...monitors[1], isActive: true }, { status: 200 });
      }),
    );

    const { unmount } = renderWithProviders(<MonitorsPage />, {
      route: '/monitors',
      initialSession: TEST_SESSION,
    });

    expect(await screen.findByText('Service One')).toBeInTheDocument();
    // IN-01: paused parent monitor shows PAUSED, never REQUEST PAUSED
    expect(screen.getByText('PAUSED')).toBeInTheDocument();
    expect(screen.queryByText('REQUEST PAUSED')).not.toBeInTheDocument();

    // IN-04: concurrent switch toggles stay independently disabled
    const switch1 = screen.getByRole('switch', { name: 'Pause Monitor Service One' });
    const switch2 = screen.getByRole('switch', { name: 'Resume Monitor Service Two' });

    await user.click(switch1);
    await user.click(switch2);

    await waitFor(() => {
      expect(switch1).toBeDisabled();
      expect(switch2).toBeDisabled();
    });

    resolveMon1.current?.();
    await waitFor(() => {
      expect(switch1).not.toBeDisabled();
    });
    expect(switch2).toBeDisabled();

    resolveMon2.current?.();
    await waitFor(() => {
      expect(switch2).not.toBeDisabled();
    });

    unmount();

    // IN-07: second TestAll failure clears stale prior results underneath error alert
    const testAllAttempt = { current: 0 };
    server.use(
      http.post('/api/v1/monitors/mon-1/test-all', () => {
        testAllAttempt.current += 1;
        if (testAllAttempt.current === 1) {
          return HttpResponse.json(
            {
              monitorId: 'mon-1',
              testedAt: '2026-12-10T11:00:00Z',
              totalEndpoints: 1,
              passedCount: 1,
              failedCount: 0,
              results: [
                {
                  monitorRequestId: 'req-1',
                  name: 'Health',
                  path: '/health',
                  requestMethod: 'GET',
                  isSuccess: true,
                  httpStatusCode: 200,
                  responseTimeMs: 35,
                  errorType: null,
                  errorMessage: null,
                  warnings: [],
                },
              ],
            } satisfies MonitorTestAllResponse,
            { status: 200 },
          );
        }
        return HttpResponse.json(
          {
            timestamp: '2026-12-10T11:05:00Z',
            status: 502,
            error: 'Bad Gateway',
            message: 'Upstream API proxy timeout',
            path: '/api/v1/monitors/mon-1/test-all',
            fieldErrors: [],
          },
          { status: 502 },
        );
      }),
    );

    renderWithProviders(
      <TestAllResultsPanel monitorId="mon-1" monitorName="Service One" />,
      { initialSession: TEST_SESSION },
    );

    const runBtn = screen.getByRole('button', { name: 'Test All Endpoints' });
    await user.click(runBtn);
    expect(await screen.findByText('1 Passed')).toBeInTheDocument();

    await user.click(runBtn);
    expect(await screen.findByText('Test All Dry-Run Failed')).toBeInTheDocument();
    expect(screen.queryByText('1 Passed')).not.toBeInTheDocument();
    expect(screen.queryByText('35 ms')).not.toBeInTheDocument();
  });
});
