import { beforeAll, describe, expect, it } from 'vitest';
import { Route, Routes } from 'react-router';
import { fireEvent, screen, waitFor, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { http, HttpResponse } from 'msw';
import { listRequestResults } from '../api/results';
import { LatencyTrendChart } from '../components/results/LatencyTrendChart';
import { CheckStatusStrip } from '../components/results/CheckStatusStrip';
import { ErrorBreakdownBar } from '../components/results/ErrorBreakdownBar';
import { RequestDetailPage } from '../pages/RequestDetailPage';
import {
  ALL_CHECK_ERROR_TYPES,
  type CheckResultResponse,
} from '../types/incident';
import type { PagedResponse } from '../types/common';
import type { MonitorRequestResponse, MonitorResponse } from '../types/monitor';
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

const BASE_MONITOR: MonitorResponse = {
  id: 'mon-1',
  userId: DEFAULT_USER_ID,
  name: 'Checkout API',
  url: 'https://checkout.example.com',
  isActive: true,
  defaultIntervalSeconds: 60,
  defaultTimeoutMs: 5000,
  defaultRequestConfig: null,
  syncScheduleAnchor: true,
  sharedAnchorAt: '2026-12-10T10:00:00Z',
  endpoints: [],
  createdAt: '2026-12-10T09:00:00Z',
  updatedAt: '2026-12-10T09:00:00Z',
};

const BASE_REQUEST: MonitorRequestResponse = {
  id: 'req-1',
  monitorId: 'mon-1',
  name: 'Create Payment Intent',
  path: '/v1/payments',
  requestMethod: 'POST',
  intervalSeconds: 60,
  timeoutMs: 5000,
  expectedStatusCode: 201,
  expectedResponseTimeMs: 500,
  failureThreshold: 3,
  recoveryThreshold: 2,
  requestConfig: {
    schemaVersion: 1,
    headers: [{ name: 'Authorization', value: '********', isSecret: true }],
    auth: { type: 'BEARER', hasCredentials: true, maskedCredential: '********' },
  },
  version: 4,
  scheduleAnchorAt: '2026-12-10T10:00:00Z',
  isActive: true,
  effectiveActive: true,
  warnings: [],
  createdAt: '2026-12-10T09:00:00Z',
  updatedAt: '2026-12-10T09:00:00Z',
  inheritsMonitorDefaults: true,
  inheritsDefaultInterval: true,
  inheritsDefaultTimeout: true,
};

function makeResult(overrides: Partial<CheckResultResponse> & { id: string }): CheckResultResponse {
  return {
    executionId: `exec-${overrides.id}-12345678`,
    monitorRequestId: 'req-1',
    isSuccess: true,
    httpStatusCode: 201,
    responseTimeMs: 180,
    errorType: null,
    errorMessage: null,
    checkedAt: '2026-12-10T10:05:00Z',
    completedAt: '2026-12-10T10:05:00Z',
    ...overrides,
  };
}

function makePagedResults(items: CheckResultResponse[]): PagedResponse<CheckResultResponse> {
  return {
    items,
    page: 0,
    size: 50,
    totalElements: items.length,
    totalPages: 1,
    hasNext: false,
  };
}

function renderRequestDetail() {
  return renderWithProviders(
    <Routes>
      <Route
        path="/monitors/:monitorId/requests/:requestId"
        element={<RequestDetailPage />}
      />
    </Routes>,
    {
      route: '/monitors/mon-1/requests/req-1',
      initialSession: TEST_SESSION,
    },
  );
}

describe('RequestDetailPage, CheckResults API & SVG Telemetry Charts (FE-07)', () => {
  it('blocks from > to before HTTP fetch, allows from === to with Z-suffixed Instant params, clamps size <= 200, and opens RequestFormDrawer', async () => {
    const user = userEvent.setup();
    const capturedQueries = { current: [] as string[] };

    server.use(
      http.get('/api/v1/monitors/mon-1', () => HttpResponse.json(BASE_MONITOR, { status: 200 })),
      http.get('/api/v1/monitors/mon-1/requests/req-1', () =>
        HttpResponse.json(BASE_REQUEST, { status: 200 }),
      ),
      http.get('/api/v1/monitors/mon-1/requests/req-1/results', ({ request }) => {
        const url = new URL(request.url);
        capturedQueries.current.push(url.search);
        return HttpResponse.json(makePagedResults([]), { status: 200 });
      }),
    );

    // Direct API unit checks: size clamping <= 200 + client from > to guard
    expect(() =>
      listRequestResults('mon-1', 'req-1', {
        from: '2026-12-10T12:00:00Z',
        to: '2026-12-10T10:00:00Z',
      }),
    ).toThrow('from must not be after to');

    await listRequestResults('mon-1', 'req-1', { size: 500 });
    expect(capturedQueries.current.at(-1)).toContain('size=200');
    capturedQueries.current = [];

    renderRequestDetail();

    expect(await screen.findByText('Create Payment Intent')).toBeInTheDocument();
    await waitFor(() => {
      expect(capturedQueries.current).toHaveLength(1);
    });

    const fromInput = screen.getByLabelText('From (UTC ISO-8601)');
    const toInput = screen.getByLabelText('To (UTC ISO-8601)');

    // Invalid from > to blocked inline without dispatching HTTP fetch
    await user.click(fromInput);
    await user.paste('2026-12-10T14:00:00Z');
    await user.click(toInput);
    await user.paste('2026-12-10T12:00:00Z');
    await user.click(screen.getByRole('button', { name: 'Apply Time Filter' }));

    expect(await screen.findByText('from must not be after to')).toBeInTheDocument();
    expect(capturedQueries.current).toHaveLength(1);

    // Equal from === to allowed and serialized with Z-suffixed UTC Instant strings
    await user.clear(fromInput);
    await user.paste('2026-12-10T11:30:00+00:00');
    await user.clear(toInput);
    await user.paste('2026-12-10T11:30:00+00:00');
    await user.click(screen.getByRole('button', { name: 'Apply Time Filter' }));

    await waitFor(() => {
      expect(capturedQueries.current).toHaveLength(2);
    });
    const lastSearch = new URLSearchParams(capturedQueries.current[1]);
    expect(lastSearch.get('from')).toBe('2026-12-10T11:30:00.000Z');
    expect(lastSearch.get('to')).toBe('2026-12-10T11:30:00.000Z');

    // Opens RequestFormDrawer via Edit Endpoint CTA
    await user.click(screen.getByRole('button', { name: 'Edit Endpoint' }));
    expect(
      await screen.findByRole('heading', { name: 'Edit Endpoint: Create Payment Intent' }),
    ).toBeInTheDocument();
  });

  it('renders deterministic NaN-free SVGs for 0, 1, all-null, and threshold series without mutating cached DESC array', () => {
    // 0 points
    const { container, rerender } = renderWithProviders(
      <div>
        <LatencyTrendChart results={[]} expectedResponseTimeMs={500} />
        <CheckStatusStrip results={[]} />
        <ErrorBreakdownBar results={[]} />
      </div>,
    );
    expect(screen.getByText('No check executions in this UTC window')).toBeInTheDocument();
    expect(screen.getByText('0 / 0 passed (0%)')).toBeInTheDocument();
    expect(screen.getByText('0 failed checks in this slice.')).toBeInTheDocument();

    // 1 point -> centered circle cx=320, NaN-free
    const singlePoint = [
      makeResult({ id: 'res-single', responseTimeMs: 250, checkedAt: '2026-12-10T10:00:00Z' }),
    ];
    rerender(
      <div>
        <LatencyTrendChart results={singlePoint} expectedResponseTimeMs={500} />
        <CheckStatusStrip results={singlePoint} />
        <ErrorBreakdownBar results={singlePoint} />
      </div>,
    );
    const singleCircle = container.querySelector('circle');
    expect(singleCircle).not.toBeNull();
    expect(singleCircle?.getAttribute('cx')).toBe('320');
    expect(container.innerHTML).not.toContain('NaN');

    // All-null responseTimeMs points -> NaN-free baseline error markers
    const allNullPoints = [
      makeResult({
        id: 'res-null-2',
        isSuccess: false,
        httpStatusCode: null,
        responseTimeMs: null,
        errorType: 'TIMEOUT',
        checkedAt: '2026-12-10T10:02:00Z',
      }),
      makeResult({
        id: 'res-null-1',
        isSuccess: false,
        httpStatusCode: null,
        responseTimeMs: null,
        errorType: 'DNS_ERROR',
        checkedAt: '2026-12-10T10:01:00Z',
      }),
    ];
    rerender(
      <div>
        <LatencyTrendChart results={allNullPoints} expectedResponseTimeMs={null} />
        <CheckStatusStrip results={allNullPoints} />
        <ErrorBreakdownBar results={allNullPoints} />
      </div>,
    );
    const nullCircles = container.querySelectorAll('circle');
    expect(nullCircles).toHaveLength(2);
    expect(container.innerHTML).not.toContain('NaN');
    expect(container.innerHTML).not.toContain('Infinity');

    // Multi-point DESC input with expectedResponseTimeMs threshold -> chronological left-to-right & non-mutating
    const descResults: CheckResultResponse[] = [
      makeResult({
        id: 'res-newest',
        responseTimeMs: 320,
        checkedAt: '2026-12-10T10:03:00Z',
      }),
      makeResult({
        id: 'res-middle',
        responseTimeMs: 640,
        isSuccess: false,
        errorType: 'RESPONSE_TIME_EXCEEDED',
        checkedAt: '2026-12-10T10:02:00Z',
      }),
      makeResult({
        id: 'res-oldest',
        responseTimeMs: 110,
        checkedAt: '2026-12-10T10:01:00Z',
      }),
    ];
    const snapshotIds = descResults.map((r) => r.id);

    rerender(
      <div>
        <LatencyTrendChart results={descResults} expectedResponseTimeMs={500} />
        <CheckStatusStrip results={descResults} />
        <ErrorBreakdownBar results={descResults} />
      </div>,
    );

    // Must never mutate cached DESC array
    expect(descResults.map((r) => r.id)).toEqual(snapshotIds);

    expect(container.querySelector('polyline')).not.toBeNull();
    const thresholdLine = screen.getByTestId('latency-threshold-line');
    const thresholdY = Number(thresholdLine.getAttribute('y1'));
    expect(thresholdY).toBeGreaterThanOrEqual(20);
    expect(thresholdY).toBeLessThanOrEqual(168);

    const circles = Array.from(container.querySelectorAll('circle'));
    expect(circles).toHaveLength(3);
    // Oldest plotted on left, newest on right
    expect(circles[0].getAttribute('aria-label')).toContain('110 ms');
    expect(circles[2].getAttribute('aria-label')).toContain('320 ms');
    expect(Number(circles[0].getAttribute('cx'))).toBeLessThan(
      Number(circles[2].getAttribute('cx')),
    );

    // IN-02: circles preserve focus visibility and render an SVG focus halo when focused
    expect(circles[0].getAttribute('class')).not.toContain('focus:outline-none');
    fireEvent.focus(circles[0]);
    const focusRing = screen.getByTestId('latency-focus-ring');
    expect(focusRing).toHaveAttribute('stroke', '#2563EB');
    fireEvent.blur(circles[0]);
    expect(screen.queryByTestId('latency-focus-ring')).not.toBeInTheDocument();
  });

  it('maps all 10 persisted errorTypes + CONFIG_DECRYPT_ERROR, escapes errorMessage XSS, preserves DESC table order, and enforces R-6', async () => {
    const allErrorResults: CheckResultResponse[] = ALL_CHECK_ERROR_TYPES.map((errType, idx) =>
      makeResult({
        id: `err-${idx + 1}`,
        isSuccess: false,
        httpStatusCode: null,
        responseTimeMs: null,
        errorType: errType,
        errorMessage:
          idx === 0
            ? "<script>alert('xss')</script> blocked target"
            : `Failure for ${errType}`,
        checkedAt: `2026-12-10T10:${String(59 - idx).padStart(2, '0')}:00Z`,
      }),
    );

    server.use(
      http.get('/api/v1/monitors/mon-1', () => HttpResponse.json(BASE_MONITOR, { status: 200 })),
      http.get('/api/v1/monitors/mon-1/requests/req-1', () =>
        HttpResponse.json(BASE_REQUEST, { status: 200 }),
      ),
      http.get('/api/v1/monitors/mon-1/requests/req-1/results', () =>
        HttpResponse.json(makePagedResults(allErrorResults), { status: 200 }),
      ),
    );

    const { container } = renderRequestDetail();

    expect(await screen.findByText('Response Bodies Not Stored')).toBeInTheDocument();
    expect(
      screen.getByText(/Result workers persist status codes, latencies, errorType, and assertion summaries only/i),
    ).toBeInTheDocument();

    // Every persisted errorType + CONFIG_DECRYPT_ERROR badge appears in ErrorBreakdownBar
    expect((await screen.findAllByText(`${ALL_CHECK_ERROR_TYPES[0]}: 1`)).length).toBeGreaterThanOrEqual(1);
    for (const errType of ALL_CHECK_ERROR_TYPES) {
      expect(screen.getAllByText(`${errType}: 1`).length).toBeGreaterThanOrEqual(1);
    }

    // XSS payload renders as escaped text, never as an executable <script> DOM node
    expect(
      screen.getByText("<script>alert('xss')</script> blocked target"),
    ).toBeInTheDocument();
    expect(container.querySelectorAll('script')).toHaveLength(0);

    // Table keeps DESC newest-first order and has zero response body snippet column
    const table = screen.getByRole('table');
    const headers = within(table)
      .getAllByRole('columnheader')
      .map((th) => th.textContent?.trim() ?? '');
    expect(headers).not.toContain('Response Body');
    expect(headers).not.toContain('Body Snippet');

    const rows = within(table).getAllByRole('row').slice(1);
    expect(rows).toHaveLength(11);
    expect(within(rows[0]).getByText('2026-12-10 10:59:00 UTC')).toBeInTheDocument();
    expect(within(rows[10]).getByText('2026-12-10 10:49:00 UTC')).toBeInTheDocument();
  });
});
