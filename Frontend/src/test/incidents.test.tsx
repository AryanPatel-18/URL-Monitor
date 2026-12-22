import { beforeAll, describe, expect, it } from 'vitest';
import { screen, waitFor, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { http, HttpResponse } from 'msw';
import type { PagedResponse } from '../types/common';
import type { IncidentResponse } from '../types/incident';
import type { MonitorRequestResponse, MonitorResponse } from '../types/monitor';
import { IncidentsPage } from '../pages/IncidentsPage';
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

function makeEndpoint(monitorId: string, requestId: string, name: string, path: string): MonitorRequestResponse {
  return {
    id: requestId,
    monitorId,
    name,
    path,
    requestMethod: 'GET',
    intervalSeconds: 60,
    timeoutMs: 5000,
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
  };
}

function makeMonitor(index: number): MonitorResponse {
  const monitorId = `mon-${index}`;
  const requestId = `req-${index}`;
  return {
    id: monitorId,
    userId: DEFAULT_USER_ID,
    name: `Service ${index}`,
    url: `https://service-${index}.example.com`,
    isActive: true,
    defaultIntervalSeconds: 60,
    defaultTimeoutMs: 5000,
    defaultRequestConfig: null,
    syncScheduleAnchor: false,
    sharedAnchorAt: null,
    endpoints: [makeEndpoint(monitorId, requestId, `Health ${index}`, `/v1/health-${index}`)],
    createdAt: '2026-12-10T09:00:00Z',
    updatedAt: '2026-12-10T09:00:00Z',
  };
}

function makePagedIncidents(items: IncidentResponse[]): PagedResponse<IncidentResponse> {
  return {
    items,
    page: 0,
    size: 100,
    totalElements: items.length,
    totalPages: 1,
    hasNext: false,
  };
}

describe('IncidentsPage & IncidentDetailDrawer (FE-06)', () => {
  it('short-circuits /incidents fan-out cleanly when user has zero monitors', async () => {
    const incidentCalls = { current: 0 };

    server.use(
      http.get('/api/v1/monitors', () => HttpResponse.json([], { status: 200 })),
      http.get('/api/v1/monitors/:monitorId/incidents', () => {
        incidentCalls.current += 1;
        return HttpResponse.json(makePagedIncidents([]), { status: 200 });
      }),
    );

    renderWithProviders(<IncidentsPage />, {
      route: '/incidents',
      initialSession: TEST_SESSION,
    });

    expect(await screen.findByText('No incidents recorded for this scope')).toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Reset Filters' })).toBeInTheDocument();
    expect(incidentCalls.current).toBe(0);
  });

  it('bounds fleet /incidents fan-out to <= 4 concurrent requests without calling /requests or /notifications', async () => {
    const monitors = Array.from({ length: 10 }, (_, idx) => makeMonitor(idx + 1));
    const tracker = {
      inFlight: 0,
      maxConcurrent: 0,
      incidentCalls: 0,
      requestsFanoutCalls: 0,
      notificationCalls: 0,
    };

    server.use(
      http.get('/api/v1/monitors', () => HttpResponse.json(monitors, { status: 200 })),
      http.get('/api/v1/monitors/:monitorId/requests', () => {
        tracker.requestsFanoutCalls += 1;
        return HttpResponse.json([], { status: 200 });
      }),
      http.get('/api/v1/notifications', () => {
        tracker.notificationCalls += 1;
        return HttpResponse.json([], { status: 404 });
      }),
      http.get('/api/v1/monitors/:monitorId/incidents', async ({ params }) => {
        tracker.inFlight += 1;
        tracker.incidentCalls += 1;
        tracker.maxConcurrent = Math.max(tracker.maxConcurrent, tracker.inFlight);

        await new Promise((resolve) => setTimeout(resolve, 15));
        tracker.inFlight -= 1;

        const monitorId = String(params.monitorId);
        const index = Number(monitorId.replace('mon-', ''));
        if (index === 1) {
          return HttpResponse.json(
            makePagedIncidents([
              {
                id: 'inc-101',
                monitorRequestId: 'req-1',
                startedAt: '2026-12-10T10:00:00Z',
                resolvedAt: null,
                isResolved: false,
                failureCount: 4,
                createdAt: '2026-12-10T10:00:00Z',
              },
            ]),
            { status: 200 },
          );
        }
        return HttpResponse.json(makePagedIncidents([]), { status: 200 });
      }),
    );

    renderWithProviders(<IncidentsPage />, {
      route: '/incidents',
      initialSession: TEST_SESSION,
    });

    expect(await screen.findByText('Health 1')).toBeInTheDocument();
    expect(tracker.incidentCalls).toBe(10);
    expect(tracker.maxConcurrent).toBeGreaterThan(1);
    expect(tracker.maxConcurrent).toBeLessThanOrEqual(4);
    expect(tracker.requestsFanoutCalls).toBe(0);
    expect(tracker.notificationCalls).toBe(0);
  });

  it('preserves partial successes on monitor failure, sorts startedAt DESC + id DESC, and recovers via Retry Failed Monitors', async () => {
    const user = userEvent.setup();
    const monitors = [1, 2, 3, 4].map((idx) => makeMonitor(idx));
    const mon3Attempts = { current: 0 };

    server.use(
      http.get('/api/v1/monitors', () => HttpResponse.json(monitors, { status: 200 })),
      http.get('/api/v1/monitors/:monitorId/incidents', ({ params }) => {
        const monitorId = String(params.monitorId);
        if (monitorId === 'mon-1') {
          return HttpResponse.json(
            makePagedIncidents([
              {
                id: 'inc-a',
                monitorRequestId: 'req-1',
                startedAt: '2026-12-10T11:00:00Z',
                resolvedAt: '2026-12-10T11:05:00Z',
                isResolved: true,
                failureCount: 3,
                createdAt: '2026-12-10T11:00:00Z',
              },
            ]),
            { status: 200 },
          );
        }
        if (monitorId === 'mon-2') {
          return HttpResponse.json(
            makePagedIncidents([
              {
                id: 'inc-b',
                monitorRequestId: 'req-2',
                startedAt: '2026-12-10T11:00:00Z',
                resolvedAt: null,
                isResolved: false,
                failureCount: 5,
                createdAt: '2026-12-10T11:00:00Z',
              },
            ]),
            { status: 200 },
          );
        }
        if (monitorId === 'mon-3') {
          mon3Attempts.current += 1;
          if (mon3Attempts.current === 1) {
            return HttpResponse.json({ message: 'Transient upstream error' }, { status: 500 });
          }
          return HttpResponse.json(
            makePagedIncidents([
              {
                id: 'inc-c',
                monitorRequestId: 'req-3',
                startedAt: '2026-12-10T12:00:00Z',
                resolvedAt: null,
                isResolved: false,
                failureCount: 7,
                createdAt: '2026-12-10T12:00:00Z',
              },
            ]),
            { status: 200 },
          );
        }
        return HttpResponse.json(
          makePagedIncidents([
            {
              id: 'inc-d',
              monitorRequestId: 'req-4',
              startedAt: '2026-12-10T09:00:00Z',
              resolvedAt: '2026-12-10T09:02:00Z',
              isResolved: true,
              failureCount: 2,
              createdAt: '2026-12-10T09:00:00Z',
            },
          ]),
          { status: 200 },
        );
      }),
    );

    renderWithProviders(<IncidentsPage />, {
      route: '/incidents',
      initialSession: TEST_SESSION,
    });

    expect(
      await screen.findByText(/Loaded incidents for 3 of 4 monitors \(1 monitor request\(s\) failed\)/i),
    ).toBeInTheDocument();

    // Verify deterministic startedAt DESC + id DESC tie-break on initial partial load:
    // inc-b (11:00, id 'inc-b') before inc-a (11:00, id 'inc-a') before inc-d (09:00)
    const rowsBefore = screen.getAllByRole('row').slice(1);
    expect(rowsBefore).toHaveLength(3);
    expect(within(rowsBefore[0]).getByText('Health 2')).toBeInTheDocument();
    expect(within(rowsBefore[1]).getByText('Health 1')).toBeInTheDocument();
    expect(within(rowsBefore[2]).getByText('Health 4')).toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: 'Retry Failed Monitors' }));

    await waitFor(() => {
      expect(screen.getByText('Health 3')).toBeInTheDocument();
    });
    expect(
      screen.queryByText(/monitor request\(s\) failed/i),
    ).not.toBeInTheDocument();

    const rowsAfter = screen.getAllByRole('row').slice(1);
    expect(rowsAfter).toHaveLength(4);
    expect(within(rowsAfter[0]).getByText('Health 3')).toBeInTheDocument();
    expect(within(rowsAfter[1]).getByText('Health 2')).toBeInTheDocument();
    expect(within(rowsAfter[2]).getByText('Health 1')).toBeInTheDocument();
    expect(within(rowsAfter[3]).getByText('Health 4')).toBeInTheDocument();
  });

  it('omits resolved query param on ALL, sends true/false on RESOLVED/OPEN, renders Ongoing, and handles 404 + Phase 6 drawer card', async () => {
    const user = userEvent.setup();
    const monitor = makeMonitor(1);
    const resolvedQueries = { current: [] as Array<string | null> };
    const notificationCalls = { current: 0 };

    const ongoingNowIso = new Date().toISOString();

    server.use(
      http.get('/api/v1/monitors', () => HttpResponse.json([monitor], { status: 200 })),
      http.get('/api/v1/notifications', () => {
        notificationCalls.current += 1;
        return HttpResponse.json([], { status: 404 });
      }),
      http.get('/api/v1/monitors/mon-1/incidents', ({ request }) => {
        const url = new URL(request.url);
        const resolved = url.searchParams.get('resolved');
        resolvedQueries.current.push(resolved);

        const allItems: IncidentResponse[] = [
          {
            id: 'inc-open-missing',
            monitorRequestId: 'req-1',
            startedAt: ongoingNowIso,
            resolvedAt: null,
            isResolved: false,
            failureCount: 6,
            createdAt: ongoingNowIso,
          },
          {
            id: 'inc-resolved-valid',
            monitorRequestId: 'req-1',
            startedAt: '2026-12-10T08:00:00Z',
            resolvedAt: '2026-12-10T08:03:05Z',
            isResolved: true,
            failureCount: 3,
            createdAt: '2026-12-10T08:00:00Z',
          },
        ];

        const filtered =
          resolved === null
            ? allItems
            : allItems.filter((item) => item.isResolved === (resolved === 'true'));
        return HttpResponse.json(makePagedIncidents(filtered), { status: 200 });
      }),
      http.get('/api/v1/incidents/:incidentId', ({ params }) => {
        if (params.incidentId === 'inc-open-missing') {
          return HttpResponse.json({ message: 'Incident not found' }, { status: 404 });
        }
        return HttpResponse.json(
          {
            id: 'inc-resolved-valid',
            monitorRequestId: 'req-1',
            startedAt: '2026-12-10T08:00:00Z',
            resolvedAt: '2026-12-10T08:03:05Z',
            isResolved: true,
            failureCount: 3,
            createdAt: '2026-12-10T08:00:00Z',
          },
          { status: 200 },
        );
      }),
    );

    renderWithProviders(<IncidentsPage />, {
      route: '/incidents',
      initialSession: TEST_SESSION,
    });

    await waitFor(() => {
      expect(resolvedQueries.current).toContain(null);
    });

    // Ongoing renders cleanly even when startedAt === current second
    expect(screen.getAllByText('Ongoing').length).toBeGreaterThanOrEqual(2);
    expect(screen.getByText('3m 5s')).toBeInTheDocument();

    // Open 404 incident in IncidentDetailDrawer
    const inspectButtons = screen.getAllByRole('button', { name: 'Inspect Incident Details' });
    await user.click(inspectButtons[0]);

    expect(await screen.findByText('Incident not found or access denied')).toBeInTheDocument();
    expect(screen.getByRole('link', { name: 'Return to Monitors' })).toBeInTheDocument();

    await user.click(screen.getAllByRole('button', { name: 'Close Dialog' })[0]);

    // Open valid incident in IncidentDetailDrawer
    await user.click(inspectButtons[1]);
    expect(await screen.findByText('inc-resolved-valid')).toBeInTheDocument();
    const drawer = screen.getByRole('dialog');
    expect(within(drawer).getByLabelText('Failure count definition')).toBeInTheDocument();
    expect(
      within(drawer).getByText(/Email Notifications: Background Worker Only/i),
    ).toBeInTheDocument();
    expect(
      within(drawer).getByText(/Delivery history is not yet exposed in this console/i),
    ).toBeInTheDocument();

    await user.click(within(drawer).getAllByRole('button', { name: 'Close Dialog' })[0]);

    // Filter tabs OPEN -> resolved=false, RESOLVED -> resolved=true
    await user.click(screen.getByRole('tab', { name: 'OPEN' }));
    await waitFor(() => {
      expect(resolvedQueries.current).toContain('false');
    });

    await user.click(screen.getByRole('tab', { name: 'RESOLVED' }));
    await waitFor(() => {
      expect(resolvedQueries.current).toContain('true');
    });

    expect(notificationCalls.current).toBe(0);
  });

  it('surfaces truncation warning when hasNext=true and preserves pre-await cache key if status filter changes during Retry Failed Monitors (IN-05)', async () => {
    const user = userEvent.setup();
    const monitors = [makeMonitor(1), makeMonitor(2)];
    const mon2Attempt = { current: 0 };
    const resolveMon2Retry: { current: (() => void) | null } = { current: null };

    server.use(
      http.get('/api/v1/monitors', () => HttpResponse.json(monitors, { status: 200 })),
      http.get('/api/v1/monitors/:monitorId/incidents', async ({ params, request }) => {
        const monitorId = String(params.monitorId);
        const resolved = new URL(request.url).searchParams.get('resolved');

        if (monitorId === 'mon-1') {
          if (resolved === 'false') {
            return HttpResponse.json(makePagedIncidents([]), { status: 200 });
          }
          return HttpResponse.json(
            {
              items: [
                {
                  id: 'inc-all-1',
                  monitorRequestId: 'req-1',
                  startedAt: '2026-12-10T11:00:00Z',
                  resolvedAt: '2026-12-10T11:05:00Z',
                  isResolved: true,
                  failureCount: 2,
                  createdAt: '2026-12-10T11:00:00Z',
                },
              ],
              page: 0,
              size: 100,
              totalElements: 125,
              totalPages: 2,
              hasNext: true,
            } satisfies PagedResponse<IncidentResponse>,
            { status: 200 },
          );
        }

        if (resolved === 'false') {
          return HttpResponse.json(makePagedIncidents([]), { status: 200 });
        }

        mon2Attempt.current += 1;
        if (mon2Attempt.current === 1) {
          return HttpResponse.json({ message: 'Transient error' }, { status: 500 });
        }

        await new Promise<void>((resolve) => {
          resolveMon2Retry.current = resolve;
        });

        return HttpResponse.json(
          makePagedIncidents([
            {
              id: 'inc-retried-resolved',
              monitorRequestId: 'req-2',
              startedAt: '2026-12-10T12:00:00Z',
              resolvedAt: '2026-12-10T12:05:00Z',
              isResolved: true,
              failureCount: 1,
              createdAt: '2026-12-10T12:00:00Z',
            },
          ]),
          { status: 200 },
        );
      }),
    );

    renderWithProviders(<IncidentsPage />, {
      route: '/incidents',
      initialSession: TEST_SESSION,
    });

    expect(
      await screen.findByText('Fleet view truncated at 100 incidents per monitor'),
    ).toBeInTheDocument();
    expect(screen.getByText(/Showing the first 100 incidents for Service 1/i)).toBeInTheDocument();

    const retryBtn = await screen.findByRole('button', { name: 'Retry Failed Monitors' });
    await user.click(retryBtn);

    await waitFor(() => {
      expect(resolveMon2Retry.current).not.toBeNull();
    });

    // Switch filter to OPEN before the ALL retry completes
    await user.click(screen.getByRole('tab', { name: 'OPEN' }));
    expect(await screen.findByText('No incidents recorded for this scope')).toBeInTheDocument();

    resolveMon2Retry.current?.();

    // OPEN filter remains empty; resolved item from ALL retry must NOT bleed into OPEN cache
    await waitFor(() => {
      expect(screen.queryByText('Health 2')).not.toBeInTheDocument();
    });
    expect(screen.getByText('No incidents recorded for this scope')).toBeInTheDocument();
  });
});
