import { useState } from 'react';
import { beforeAll, describe, expect, it, vi } from 'vitest';
import { screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { useQuery } from '@tanstack/react-query';
import { http, HttpResponse } from 'msw';
import {
  REDACTED_VALUE,
  type MonitorRequestResponse,
  type MonitorResponse,
  type RequestConfigView,
} from '../types/monitor';
import {
  buildRequestConfigInputFromDraft,
  createInitialRequestConfigDraft,
  RequestConfigEditor,
  validateRequestConfigDraft,
  type RequestConfigDraft,
} from '../components/requests/RequestConfigEditor';
import { RequestFormDrawer } from '../components/requests/RequestFormDrawer';
import { DEFAULT_USER_EMAIL, DEFAULT_USER_ID, makeTestJwt, server } from './handlers';
import { createTestQueryClient, renderWithProviders } from './testUtils';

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

const redactedView: RequestConfigView = {
  schemaVersion: 1,
  headers: [
    { name: 'Authorization', value: REDACTED_VALUE, isSecret: true },
    { name: 'X-Trace', value: 'trace-123', isSecret: false },
  ],
  body: {
    contentType: 'application/json',
    content: REDACTED_VALUE,
    isSecret: true,
  },
  auth: {
    type: 'BEARER',
    hasCredentials: true,
    maskedCredential: REDACTED_VALUE,
  },
  assertions: {
    acceptedStatusCodes: [200, 201],
    bodyContains: ['ok'],
    headerEquals: { 'content-type': 'application/json' },
    jsonPath: [
      { path: '$.status', op: 'IN', expected: ['UP', 'OK'] },
      { path: '$.meta', op: 'EXISTS' },
    ],
  },
};

const baseMonitor: MonitorResponse = {
  id: 'mon-1',
  userId: DEFAULT_USER_ID,
  name: 'Payments API',
  url: 'https://api.example.com',
  isActive: true,
  defaultIntervalSeconds: 60,
  defaultTimeoutMs: 5000,
  defaultRequestConfig: null,
  syncScheduleAnchor: false,
  sharedAnchorAt: null,
  endpoints: [],
  createdAt: '2026-12-10T00:00:00Z',
  updatedAt: '2026-12-10T00:00:00Z',
};

const baseRequest: MonitorRequestResponse = {
  id: 'req-1',
  monitorId: 'mon-1',
  name: 'Create Payment',
  path: '/v1/payments',
  requestMethod: 'POST',
  intervalSeconds: 60,
  timeoutMs: 5000,
  expectedStatusCode: 200,
  expectedResponseTimeMs: null,
  failureThreshold: 3,
  recoveryThreshold: 2,
  requestConfig: redactedView,
  version: 2,
  scheduleAnchorAt: '2026-12-10T00:00:00Z',
  isActive: true,
  effectiveActive: true,
  warnings: [],
  createdAt: '2026-12-10T00:00:00Z',
  updatedAt: '2026-12-10T00:00:00Z',
  inheritsMonitorDefaults: false,
  inheritsDefaultInterval: false,
  inheritsDefaultTimeout: false,
};

function ControlledEditorHarness({
  mode = 'request',
  initialView = null,
  requestMethod = 'GET',
  isEditMode = false,
  initialDirty = !isEditMode,
  errors,
}: {
  mode?: 'request' | 'monitor-defaults';
  initialView?: RequestConfigView | null;
  requestMethod?: string;
  isEditMode?: boolean;
  initialDirty?: boolean;
  errors?: Record<string, string>;
}) {
  const [isDirty, setIsDirty] = useState(initialDirty);
  const [draft, setDraft] = useState<RequestConfigDraft>(() =>
    createInitialRequestConfigDraft(initialView),
  );

  return (
    <RequestConfigEditor
      mode={mode}
      initialView={initialView}
      requestMethod={requestMethod}
      isEditMode={isEditMode}
      isDirty={isDirty}
      onDirtyChange={setIsDirty}
      value={draft}
      onChange={setDraft}
      errors={errors}
    />
  );
}

describe('RequestConfigEditor redaction safety, mode restrictions, and assertions', () => {
  it('starts locked in edit mode, never prefills REDACTED_VALUE ("********"), and omits requestConfig on clean PUT', async () => {
    const user = userEvent.setup();
    const capturedPutPayload: { current: Record<string, unknown> | null } = { current: null };

    server.use(
      http.put('/api/v1/monitors/mon-1/requests/req-1', async ({ request }) => {
        const body = (await request.json()) as Record<string, unknown>;
        capturedPutPayload.current = body;
        return HttpResponse.json({
          ...baseRequest,
          name: String(body.name ?? baseRequest.name),
          version: 3,
        });
      }),
    );

    const onOpenChange = vi.fn();
    renderWithProviders(
      <RequestFormDrawer
        open
        onOpenChange={onOpenChange}
        monitor={baseMonitor}
        initialRequest={baseRequest}
      />,
      { initialSession: TEST_SESSION },
    );

    expect(screen.getByText('Request Configuration (Locked)')).toBeInTheDocument();
    expect(screen.getAllByText('[Encrypted secret saved]').length).toBeGreaterThanOrEqual(3);

    const allInputs = [
      ...document.querySelectorAll('input'),
      ...document.querySelectorAll('textarea'),
    ];
    for (const el of allInputs) {
      expect(el.value).not.toBe(REDACTED_VALUE);
    }

    const nameInput = screen.getByLabelText(/Endpoint Name/i);
    await user.clear(nameInput);
    await user.type(nameInput, 'Create Payment v2');
    await user.click(screen.getByRole('button', { name: 'Save Endpoint Changes' }));

    await waitFor(() => {
      expect(capturedPutPayload.current).not.toBeNull();
    });
    expect('requestConfig' in (capturedPutPayload.current ?? {})).toBe(false);
    expect(capturedPutPayload.current?.name).toBe('Create Payment v2');
  });

  it('unlocks with empty secret inputs, blocks empty/literal "********" secrets, handles isSecret uncheck, and transmits explicit plaintext replacements', async () => {
    const user = userEvent.setup();
    const capturedPutPayload: { current: Record<string, unknown> | null } = { current: null };

    server.use(
      http.put('/api/v1/monitors/mon-1/requests/req-1', async ({ request }) => {
        capturedPutPayload.current = (await request.json()) as Record<string, unknown>;
        return HttpResponse.json({ ...baseRequest, version: 3 });
      }),
    );

    renderWithProviders(
      <RequestFormDrawer
        open
        onOpenChange={vi.fn()}
        monitor={baseMonitor}
        initialRequest={baseRequest}
      />,
      { initialSession: TEST_SESSION },
    );

    await user.click(screen.getByRole('button', { name: /Unlock Request Config/i }));

    // Every input initializes empty instead of "********"
    const allInputs = [
      ...document.querySelectorAll('input'),
      ...document.querySelectorAll('textarea'),
    ];
    for (const el of allInputs) {
      expect(el.value).toBe(el.value === REDACTED_VALUE ? 'NEVER' : el.value);
      expect(el.value).not.toBe(REDACTED_VALUE);
    }

    // Auto-Secret (Server Enforced) badge appears for Authorization header
    expect(screen.getByText('Auto-Secret (Server Enforced)')).toBeInTheDocument();

    // Unchecking isSecret on Authorization keeps value empty ("") and warns
    const authSwitch = screen.getByRole('switch', { name: /Mark header Authorization as secret/i });
    await user.click(authSwitch);
    expect(screen.getByText(/Server enforces secret encryption for Authorization/i)).toBeInTheDocument();

    const headerValueInputs = screen.getAllByPlaceholderText(/Enter replacement secret/i);
    expect(headerValueInputs[0]).toHaveValue('');

    // Trying to submit while kept secrets are empty is blocked
    await user.click(screen.getByRole('button', { name: 'Save Endpoint Changes' }));
    expect(
      await screen.findByText(
        /(Secret header requires a replacement value or rule removal|Enter a replacement secret or remove this header rule)/i,
      ),
    ).toBeInTheDocument();
    expect(capturedPutPayload.current).toBeNull();

    // Typing literal "********" into Authorization header is blocked
    await user.type(headerValueInputs[0], REDACTED_VALUE);
    await user.click(screen.getByRole('button', { name: 'Save Endpoint Changes' }));
    expect(
      await screen.findByText(/Literal '\*\*\*\*\*\*\*\*' placeholder is not allowed/i),
    ).toBeInTheDocument();
    expect(capturedPutPayload.current).toBeNull();

    // Replace all three redacted secrets with valid plaintext
    await user.clear(headerValueInputs[0]);
    await user.type(headerValueInputs[0], 'Bearer fresh-header-secret');

    await user.click(screen.getByRole('tab', { name: 'Body' }));
    const bodyTextarea = screen.getByLabelText('Body Payload');
    expect(bodyTextarea).toHaveValue('');
    await user.click(bodyTextarea);
    await user.paste('{"amount":100}');

    await user.click(screen.getByRole('tab', { name: /Auth/i }));
    const tokenInput = screen.getByLabelText(/Bearer Token/i);
    expect(tokenInput).toHaveValue('');
    await user.type(tokenInput, 'fresh-bearer-token');

    await user.click(screen.getByRole('button', { name: 'Save Endpoint Changes' }));

    await waitFor(() => {
      expect(capturedPutPayload.current).not.toBeNull();
    });
    const sentConfig = capturedPutPayload.current?.requestConfig as Record<string, unknown>;
    expect(sentConfig).toBeTruthy();
    expect(JSON.stringify(sentConfig)).not.toContain(REDACTED_VALUE);
    expect((sentConfig.auth as { token?: string }).token).toBe('fresh-bearer-token');
  });

  it('restricts monitor-defaults mode to Headers and Auth tabs only and omits body/assertions from buildRequestConfigInputFromDraft', () => {
    renderWithProviders(
      <ControlledEditorHarness
        mode="monitor-defaults"
        initialView={redactedView}
        isEditMode={false}
      />,
      { initialSession: TEST_SESSION },
    );

    expect(screen.getByRole('tab', { name: /Headers/i })).toBeInTheDocument();
    expect(screen.getByRole('tab', { name: /Auth/i })).toBeInTheDocument();
    expect(screen.queryByRole('tab', { name: 'Body' })).toBeNull();
    expect(screen.queryByRole('tab', { name: 'Assertions' })).toBeNull();

    const draft = createInitialRequestConfigDraft(redactedView);
    draft.auth.type = 'NONE';
    const built = buildRequestConfigInputFromDraft(draft, 'monitor-defaults');

    expect('body' in built).toBe(false);
    expect('assertions' in built).toBe(false);
    expect(built.auth).toEqual({ type: 'NONE' });
  });

  it('disables Body on GET with METHODS_WITH_BODY notice, shows acceptedStatusCodes override badge, hides expected on EXISTS, and parses IN arrays', async () => {
    const user = userEvent.setup();

    renderWithProviders(
      <ControlledEditorHarness
        mode="request"
        requestMethod="GET"
        initialView={{
          schemaVersion: 1,
          headers: [],
          assertions: {
            acceptedStatusCodes: [200, 204],
            jsonPath: [
              { path: '$.healthy', op: 'EXISTS' },
              { path: '$.code', op: 'IN', expected: [200, 'UP', true] },
            ],
          },
        }}
        isEditMode={false}
      />,
      { initialSession: TEST_SESSION },
    );

    await user.click(screen.getByRole('tab', { name: 'Body' }));
    expect(
      screen.getByText(/Workers ignore request bodies on GET, HEAD, and OPTIONS requests/i),
    ).toBeInTheDocument();
    expect(screen.getByLabelText('Body Payload')).toBeDisabled();
    expect(screen.getByText(/0 \/ 65,536 UTF-8 bytes/i)).toBeInTheDocument();

    await user.click(screen.getByRole('tab', { name: 'Assertions' }));
    expect(
      screen.getByText('Overrides single Expected Status Code when non-empty'),
    ).toBeInTheDocument();

    // EXISTS row hides expected input, IN row displays it (1 Expected Value field)
    const expectedInputs = screen.getAllByLabelText(/Expected Value/i);
    expect(expectedInputs).toHaveLength(1);

    // Verify IN parser round-trip in buildRequestConfigInputFromDraft
    const draft = createInitialRequestConfigDraft();
    draft.jsonPath = [
      { localId: '1', path: '$.status', op: 'IN', expected: '200, UP, true' },
      { localId: '2', path: '$.items[0]', op: 'IN', expected: '["A", 1]' },
      { localId: '3', path: '$.present', op: 'NOT_EXISTS', expected: 'ignored' },
    ];
    const built = buildRequestConfigInputFromDraft(draft, 'request', { requestMethod: 'POST' });
    expect(built.assertions?.jsonPath).toEqual([
      { path: '$.status', op: 'IN', expected: [200, 'UP', true] },
      { path: '$.items[0]', op: 'IN', expected: ['A', 1] },
      { path: '$.present', op: 'NOT_EXISTS' },
    ]);
  });

  it('preserves unlocked dirty secret edits across background TanStack polling refetches', async () => {
    const user = userEvent.setup();
    let fetchCount = 0;

    server.use(
      http.get('/api/v1/monitors/mon-1', () => {
        fetchCount += 1;
        return HttpResponse.json({
          ...baseMonitor,
          name: `Payments API poll #${fetchCount}`,
          endpoints: [
            {
              ...baseRequest,
              version: 2 + fetchCount,
            },
          ],
        });
      }),
    );

    function PollingDrawerHost() {
      const { data } = useQuery({
        queryKey: ['monitors', 'mon-1'],
        queryFn: async () => {
          const res = await fetch('/api/v1/monitors/mon-1');
          return (await res.json()) as MonitorResponse;
        },
      });
      const monitorData = data ?? baseMonitor;
      const endpointData = monitorData.endpoints?.[0] ?? baseRequest;

      return (
        <RequestFormDrawer
          open
          onOpenChange={vi.fn()}
          monitor={monitorData}
          initialRequest={endpointData}
        />
      );
    }

    const queryClient = createTestQueryClient();
    renderWithProviders(<PollingDrawerHost />, {
      initialSession: TEST_SESSION,
      queryClient,
    });

    await waitFor(() => {
      expect(fetchCount).toBe(1);
    });

    await user.click(screen.getByRole('button', { name: /Unlock Request Config/i }));
    const headerInputs = screen.getAllByPlaceholderText(/Enter replacement secret/i);
    await user.type(headerInputs[0], 'Bearer unsaved-operator-token');

    // Trigger background polling refetch while drawer is open and dirty
    await queryClient.invalidateQueries({ queryKey: ['monitors', 'mon-1'] });
    await waitFor(() => {
      expect(fetchCount).toBeGreaterThanOrEqual(2);
    });

    // Unlocked state and user's typed secret must remain intact
    expect(screen.getByRole('button', { name: /Keep Request Config Locked/i })).toBeInTheDocument();
    expect(screen.getAllByPlaceholderText(/Enter replacement secret/i)[0]).toHaveValue(
      'Bearer unsaved-operator-token',
    );
  });

  it('aggregates acceptedStatusCodes.<N> and headerEquals value errors inline (WR-02) and shows per-tab error indicators (IN-06)', async () => {
    const user = userEvent.setup();
    const draft = createInitialRequestConfigDraft();
    draft.acceptedStatusCodesText = '200, 999';
    draft.headerEquals = [{ localId: 'heq-1', name: 'X-Check', value: 'bad\nvalue' }];

    const validationResult = validateRequestConfigDraft(draft, 'request', {
      requestMethod: 'POST',
    });
    expect(validationResult.ok).toBe(false);
    if (!validationResult.ok) {
      expect(validationResult.errors['assertions.acceptedStatusCodes']).toBe(
        'HTTP status code must be <= 599',
      );
      expect(validationResult.errors['assertions.headerEquals.0.value']).toBe(
        'Header value must not contain CR, LF, or NUL characters',
      );
    }

    const errors = !validationResult.ok
      ? {
          ...validationResult.errors,
          'body.content': 'Body error on hidden tab',
          'auth.token': 'BEARER token is required',
        }
      : {};

    renderWithProviders(
      <ControlledEditorHarness
        mode="request"
        requestMethod="POST"
        initialView={{
          schemaVersion: 1,
          assertions: {
            acceptedStatusCodes: [200, 999],
            headerEquals: { 'X-Check': 'bad\nvalue' },
          },
        }}
        isEditMode={false}
        errors={errors}
      />,
      { initialSession: TEST_SESSION },
    );

    // Tab accessible names remain clean while error badges highlight non-active tabs
    expect(screen.getByRole('tab', { name: 'Body' })).toHaveAttribute(
      'aria-description',
      '1 validation error',
    );
    expect(screen.getByTestId('tab-error-badge-body')).toHaveTextContent('1');
    expect(screen.getByTestId('tab-error-badge-auth')).toHaveTextContent('1');
    expect(screen.getByTestId('tab-error-badge-assertions')).toHaveTextContent('2');

    await user.click(screen.getByRole('tab', { name: 'Assertions' }));
    expect(screen.getByText('HTTP status code must be <= 599')).toBeInTheDocument();
    expect(
      screen.getByText('Header value must not contain CR, LF, or NUL characters'),
    ).toBeInTheDocument();
    expect(screen.getByLabelText('Accepted Status Codes (comma-separated, max 20)')).toHaveAttribute(
      'aria-invalid',
      'true',
    );
    expect(screen.getByLabelText('Expected header value 1')).toHaveAttribute(
      'aria-invalid',
      'true',
    );
  });
});
