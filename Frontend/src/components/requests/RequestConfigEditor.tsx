import { useState } from 'react';
import { Lock, Plus, Trash2, Unlock } from 'lucide-react';
import {
  AUTO_SECRET_HEADERS,
  MAX_BODY_UTF8_BYTES,
  REDACTED_VALUE,
  type ApiKeyLocation,
  type AssertionsConfig,
  type AuthInput,
  type AuthType,
  type HttpMethod,
  type JsonPathAssertion,
  type JsonPathOperator,
  type RequestConfigInput,
  type RequestConfigView,
} from '../../types/monitor';
import {
  createRequestConfigSchema,
  noControlOrCrlf,
  parseInOperatorExpected,
  utf8Bytes,
  type KeptSecretsState,
} from '../../lib/validators';
import { cn } from '../../lib/utils';
import { Alert, Badge } from '../ui/Surface';
import {
  Button,
  FieldError,
  FieldLabel,
  Input,
  RadixSelect,
  RadixSwitch,
  RadixTabs,
  Textarea,
  type RadixTabItem,
} from '../ui/FormControls';
import { RequestConfigSummary } from './RequestConfigSummary';

export interface DraftHeaderRow {
  localId: string;
  name: string;
  value: string;
  isSecret: boolean;
  wasRedacted: boolean;
}

export interface DraftBodyState {
  enabled: boolean;
  contentType: string;
  content: string;
  isSecret: boolean;
  wasRedacted: boolean;
}

export interface DraftAuthState {
  type: AuthType;
  token: string;
  username: string;
  password: string;
  apiKeyName: string;
  apiKeyIn: ApiKeyLocation;
  apiKeyValue: string;
  wasRedacted: boolean;
  redactedType: AuthType | null;
}

export interface DraftHeaderEqualsRow {
  localId: string;
  name: string;
  value: string;
}

export interface DraftJsonPathRow {
  localId: string;
  path: string;
  op: JsonPathOperator;
  expected: string;
}

export interface RequestConfigDraft {
  headers: DraftHeaderRow[];
  body: DraftBodyState;
  auth: DraftAuthState;
  acceptedStatusCodesText: string;
  bodyContains: string[];
  headerEquals: DraftHeaderEqualsRow[];
  jsonPath: DraftJsonPathRow[];
}

export interface RequestConfigEditorProps {
  mode: 'request' | 'monitor-defaults';
  initialView?: RequestConfigView | null;
  requestMethod?: HttpMethod | string;
  isEditMode: boolean;
  isDirty: boolean;
  onDirtyChange: (dirty: boolean) => void;
  value: RequestConfigDraft;
  onChange: (next: RequestConfigDraft) => void;
  errors?: Record<string, string>;
  inheritsMonitorDefaults?: boolean;
  parentDefaults?: RequestConfigView | null;
}

const AUTH_TYPE_OPTIONS: Array<{ value: AuthType; label: string }> = [
  { value: 'NONE', label: 'NONE (No authentication)' },
  { value: 'BEARER', label: 'BEARER (Token)' },
  { value: 'BASIC', label: 'BASIC (Username & Password)' },
  { value: 'API_KEY', label: 'API_KEY (Header or Query)' },
];

const API_KEY_LOCATION_OPTIONS: Array<{ value: ApiKeyLocation; label: string }> = [
  { value: 'HEADER', label: 'HEADER' },
  { value: 'QUERY', label: 'QUERY' },
];

const JSON_PATH_OPERATOR_OPTIONS: Array<{ value: JsonPathOperator; label: string }> = [
  { value: 'EQUALS', label: 'EQUALS' },
  { value: 'NOT_EQUALS', label: 'NOT_EQUALS' },
  { value: 'CONTAINS', label: 'CONTAINS' },
  { value: 'EXISTS', label: 'EXISTS' },
  { value: 'NOT_EXISTS', label: 'NOT_EXISTS' },
  { value: 'GT', label: 'GT' },
  { value: 'GTE', label: 'GTE' },
  { value: 'LT', label: 'LT' },
  { value: 'LTE', label: 'LTE' },
  { value: 'IN', label: 'IN' },
];

let nextDraftRowId = 1;
function makeLocalId(prefix: string): string {
  nextDraftRowId += 1;
  return `${prefix}-${nextDraftRowId}`;
}

function isAutoSecretHeaderName(name: string): boolean {
  return (AUTO_SECRET_HEADERS as readonly string[]).includes(name.trim().toLowerCase());
}

function isBodyIgnoredMethod(method?: string): boolean {
  const normalized = (method ?? 'GET').trim().toUpperCase();
  return normalized === 'GET' || normalized === 'HEAD' || normalized === 'OPTIONS';
}

function formatJsonPathExpectedForDraft(op: JsonPathOperator, expected: unknown): string {
  if (op === 'EXISTS' || op === 'NOT_EXISTS' || expected === undefined || expected === null) {
    return '';
  }
  if (op === 'IN') {
    return Array.isArray(expected) ? JSON.stringify(expected) : String(expected);
  }
  if (typeof expected === 'string') {
    return expected;
  }
  return JSON.stringify(expected);
}

function parseScalarJsonPathExpected(op: JsonPathOperator, raw: string): unknown {
  if (op === 'EXISTS' || op === 'NOT_EXISTS') {
    return undefined;
  }
  if (op === 'IN') {
    return parseInOperatorExpected(raw);
  }
  const trimmed = raw.trim();
  if (!trimmed) {
    return '';
  }
  if (op === 'CONTAINS') {
    return raw;
  }
  if (op === 'GT' || op === 'GTE' || op === 'LT' || op === 'LTE') {
    return /^-?\d+(?:\.\d+)?$/.test(trimmed) ? Number(trimmed) : trimmed;
  }
  if (trimmed === 'true') {
    return true;
  }
  if (trimmed === 'false') {
    return false;
  }
  if (/^-?\d+(?:\.\d+)?$/.test(trimmed)) {
    return Number(trimmed);
  }
  return raw;
}

// eslint-disable-next-line react-refresh/only-export-components
export function createInitialRequestConfigDraft(
  view?: RequestConfigView | null,
): RequestConfigDraft {
  const headers: DraftHeaderRow[] = (view?.headers ?? []).map((header) => {
    const isRedacted = Boolean(header.isSecret || header.value === REDACTED_VALUE);
    return {
      localId: makeLocalId('hdr'),
      name: header.name ?? '',
      value: isRedacted ? '' : (header.value ?? ''),
      isSecret: Boolean(header.isSecret),
      wasRedacted: isRedacted,
    };
  });

  const bodyView = view?.body ?? null;
  const bodyRedacted = Boolean(
    bodyView && (bodyView.isSecret || bodyView.content === REDACTED_VALUE),
  );
  const body: DraftBodyState = bodyView
    ? {
        enabled: true,
        contentType: bodyView.contentType ?? 'application/json',
        content: bodyRedacted ? '' : (bodyView.content ?? ''),
        isSecret: Boolean(bodyView.isSecret),
        wasRedacted: bodyRedacted,
      }
    : {
        enabled: false,
        contentType: 'application/json',
        content: '',
        isSecret: false,
        wasRedacted: false,
      };

  const authView = view?.auth ?? null;
  const authType: AuthType =
    authView?.type && authView.type !== 'NONE' ? authView.type : 'NONE';
  const authRedacted = Boolean(
    authView &&
      authType !== 'NONE' &&
      (authView.hasCredentials || authView.maskedCredential === REDACTED_VALUE),
  );

  const auth: DraftAuthState = {
    type: authType,
    token: '',
    username: '',
    password: '',
    apiKeyName: authView?.apiKeyName ?? '',
    apiKeyIn: authView?.apiKeyIn ?? 'HEADER',
    apiKeyValue: '',
    wasRedacted: authRedacted,
    redactedType: authRedacted ? authType : null,
  };

  const assertions = view?.assertions ?? null;

  return {
    headers,
    body,
    auth,
    acceptedStatusCodesText: assertions?.acceptedStatusCodes?.join(', ') ?? '',
    bodyContains: [...(assertions?.bodyContains ?? [])],
    headerEquals: Object.entries(assertions?.headerEquals ?? {}).map(([name, val]) => ({
      localId: makeLocalId('heq'),
      name,
      value: val,
    })),
    jsonPath: (assertions?.jsonPath ?? []).map((jp) => ({
      localId: makeLocalId('jp'),
      path: jp.path,
      op: jp.op,
      expected: formatJsonPathExpectedForDraft(jp.op, jp.expected),
    })),
  };
}

function buildAuthInput(auth: DraftAuthState): AuthInput {
  switch (auth.type) {
    case 'NONE':
      return { type: 'NONE' };
    case 'BEARER':
      return { type: 'BEARER', token: auth.token };
    case 'BASIC':
      return { type: 'BASIC', username: auth.username, password: auth.password };
    case 'API_KEY':
      return {
        type: 'API_KEY',
        apiKeyName: auth.apiKeyName.trim(),
        apiKeyIn: auth.apiKeyIn,
        apiKeyValue: auth.apiKeyValue,
      };
  }
}

function parseAcceptedStatusCodes(raw: string): number[] | undefined {
  const trimmed = raw.trim();
  if (!trimmed) {
    return undefined;
  }
  const tokens = trimmed
    .split(',')
    .map((part) => part.trim())
    .filter((part) => part.length > 0);
  if (tokens.length === 0) {
    return undefined;
  }
  return tokens.map((token) => (/^-?\d+$/.test(token) ? Number(token) : Number.NaN));
}

// eslint-disable-next-line react-refresh/only-export-components
export function buildRequestConfigInputFromDraft(
  draft: RequestConfigDraft,
  mode: 'request' | 'monitor-defaults',
  options?: { requestMethod?: string },
): RequestConfigInput {
  const headers = draft.headers.map((row) => ({
    name: row.name.trim(),
    value: row.value,
    isSecret: row.isSecret || isAutoSecretHeaderName(row.name),
  }));

  const auth = buildAuthInput(draft.auth);

  if (mode === 'monitor-defaults') {
    return {
      schemaVersion: 1,
      headers,
      auth,
    };
  }

  const ignoreBody = isBodyIgnoredMethod(options?.requestMethod);
  const body =
    draft.body.enabled && !ignoreBody
      ? {
          contentType: draft.body.contentType.trim() || null,
          content: draft.body.content,
          isSecret: draft.body.isSecret,
        }
      : null;

  const acceptedStatusCodes = parseAcceptedStatusCodes(draft.acceptedStatusCodesText);
  const bodyContains =
    draft.bodyContains.length > 0 ? draft.bodyContains.map((item) => item) : undefined;

  let headerEquals: Record<string, string> | undefined;
  if (draft.headerEquals.length > 0) {
    headerEquals = {};
    for (const pair of draft.headerEquals) {
      headerEquals[pair.name.trim()] = pair.value;
    }
  }

  let jsonPath: JsonPathAssertion[] | undefined;
  if (draft.jsonPath.length > 0) {
    jsonPath = draft.jsonPath.map((row) => {
      if (row.op === 'EXISTS' || row.op === 'NOT_EXISTS') {
        return { path: row.path.trim(), op: row.op };
      }
      if (row.op === 'IN') {
        let parsed: unknown;
        try {
          parsed = parseInOperatorExpected(row.expected);
        } catch {
          parsed = undefined;
        }
        return { path: row.path.trim(), op: row.op, expected: parsed };
      }
      return {
        path: row.path.trim(),
        op: row.op,
        expected: parseScalarJsonPathExpected(row.op, row.expected),
      };
    });
  }

  const hasAssertions =
    (acceptedStatusCodes?.length ?? 0) > 0 ||
    (bodyContains?.length ?? 0) > 0 ||
    (headerEquals && Object.keys(headerEquals).length > 0) ||
    (jsonPath?.length ?? 0) > 0;

  const assertions: AssertionsConfig | null = hasAssertions
    ? {
        ...(acceptedStatusCodes ? { acceptedStatusCodes } : {}),
        ...(bodyContains ? { bodyContains } : {}),
        ...(headerEquals ? { headerEquals } : {}),
        ...(jsonPath ? { jsonPath } : {}),
      }
    : null;

  return {
    schemaVersion: 1,
    headers,
    body,
    auth,
    assertions,
  };
}

// eslint-disable-next-line react-refresh/only-export-components
export function validateRequestConfigDraft(
  draft: RequestConfigDraft,
  mode: 'request' | 'monitor-defaults',
  options?: { requestMethod?: string },
): { ok: true; input: RequestConfigInput } | { ok: false; errors: Record<string, string> } {
  const errors: Record<string, string> = {};
  const ignoreBody = mode === 'monitor-defaults' || isBodyIgnoredMethod(options?.requestMethod);

  if (mode === 'request') {
    draft.jsonPath.forEach((row, idx) => {
      if (row.op === 'IN') {
        try {
          parseInOperatorExpected(row.expected);
        } catch (err) {
          errors[`assertions.jsonPath.${idx}.expected`] =
            err instanceof Error ? err.message : 'Invalid IN operator expected array';
        }
      }
    });

    if (draft.headerEquals.length > 20) {
      errors['assertions.headerEquals'] = 'Too many headerEquals assertions (max 20)';
    }

    const headerNamesSeen = new Set<string>();
    draft.headerEquals.forEach((pair, idx) => {
      const key = pair.name.trim();
      if (!key) {
        errors[`assertions.headerEquals.${idx}.name`] = 'Header name must not be blank';
      } else if (key.length > 256) {
        errors[`assertions.headerEquals.${idx}.name`] =
          'Header name must not exceed 256 characters';
      } else if (!noControlOrCrlf(pair.name)) {
        errors[`assertions.headerEquals.${idx}.name`] =
          'Header name must not contain CR, LF, or NUL characters';
      } else if (headerNamesSeen.has(key.toLowerCase())) {
        errors[`assertions.headerEquals.${idx}.name`] = `Duplicate headerEquals key "${key}"`;
      } else {
        headerNamesSeen.add(key.toLowerCase());
      }

      if (pair.value.length > 8192) {
        errors[`assertions.headerEquals.${idx}.value`] =
          'Header value must not exceed 8192 characters';
      } else if (!noControlOrCrlf(pair.value)) {
        errors[`assertions.headerEquals.${idx}.value`] =
          'Header value must not contain CR, LF, or NUL characters';
      }
    });
  }

  const input = buildRequestConfigInputFromDraft(draft, mode, options);

  if (
    mode === 'request' &&
    input.assertions?.acceptedStatusCodes?.some((code) => Number.isNaN(code))
  ) {
    errors['assertions.acceptedStatusCodes'] =
      'Accepted status codes must be comma-separated integers between 100 and 599';
  }

  const keptSecretsState: KeptSecretsState = {
    redactedHeaderNames: draft.headers
      .filter((h) => h.wasRedacted && h.name.trim().length > 0)
      .map((h) => h.name.trim()),
    hasRedactedBody: !ignoreBody && draft.body.enabled && draft.body.wasRedacted,
    redactedAuthType: draft.auth.wasRedacted ? draft.auth.redactedType : null,
  };

  const schema = createRequestConfigSchema({ mode, keptSecretsState });
  const parsed = schema.safeParse(input);
  if (!parsed.success) {
    for (const issue of parsed.error.issues) {
      let pathKey = issue.path.join('.');
      if (
        issue.path[0] === 'assertions' &&
        issue.path[1] === 'acceptedStatusCodes' &&
        typeof issue.path[2] === 'number'
      ) {
        pathKey = 'assertions.acceptedStatusCodes';
      } else if (
        issue.path[0] === 'assertions' &&
        issue.path[1] === 'headerEquals' &&
        issue.path.length === 3 &&
        typeof issue.path[2] === 'string'
      ) {
        const keyStr = issue.path[2];
        const matchIdx = draft.headerEquals.findIndex(
          (row) => row.name.trim() === keyStr || row.name === keyStr,
        );
        if (matchIdx >= 0) {
          if (
            errors[`assertions.headerEquals.${matchIdx}.name`] ||
            errors[`assertions.headerEquals.${matchIdx}.value`]
          ) {
            continue;
          }
          pathKey = `assertions.headerEquals.${matchIdx}.value`;
        } else if (errors['assertions.headerEquals']) {
          continue;
        }
      }
      if (!errors[pathKey]) {
        errors[pathKey] = issue.message;
      }
    }
  }

  if (Object.keys(errors).length > 0) {
    return { ok: false, errors };
  }

  return { ok: true, input };
}

export function RequestConfigEditor({
  mode,
  initialView = null,
  requestMethod = 'GET',
  isEditMode,
  isDirty,
  onDirtyChange,
  value,
  onChange,
  errors = {},
  inheritsMonitorDefaults = false,
  parentDefaults = null,
}: RequestConfigEditorProps) {
  const [activeTab, setActiveTab] = useState<'headers' | 'body' | 'auth' | 'assertions'>(
    'headers',
  );

  const effectiveTab =
    mode === 'monitor-defaults' && (activeTab === 'body' || activeTab === 'assertions')
      ? 'headers'
      : activeTab;

  if (isEditMode && !isDirty) {
    return (
      <div className="space-y-md rounded-md border border-border bg-surface p-md">
        <div className="flex flex-wrap items-center justify-between gap-sm">
          <div className="flex items-center gap-sm">
            <Lock className="h-4 w-4 text-muted" aria-hidden="true" />
            <div>
              <p className="text-[14px] font-semibold text-ink">
                {mode === 'monitor-defaults'
                  ? 'Default Request Configuration (Locked)'
                  : 'Request Configuration (Locked)'}
              </p>
              <p className="text-[12px] font-normal text-muted">
                Existing AES-256-GCM secrets and inherited defaults stay untouched on update until
                unlocked.
              </p>
            </div>
          </div>
          <Button
            variant="secondary"
            onClick={() => onDirtyChange(true)}
            data-testid="unlock-request-config-btn"
          >
            <Unlock className="h-4 w-4" aria-hidden="true" />
            <span>Unlock Request Config</span>
          </Button>
        </div>

        <RequestConfigSummary
          config={initialView}
          isMonitorDefaults={mode === 'monitor-defaults'}
          inheritsMonitorDefaults={inheritsMonitorDefaults}
          parentDefaults={parentDefaults}
        />
      </div>
    );
  }

  const bodyIgnored = isBodyIgnoredMethod(requestMethod);
  const bodyBytes = utf8Bytes(value.body.content);
  const bodyOverLimit = bodyBytes > MAX_BODY_UTF8_BYTES;
  const acceptedCodesNonEmpty = value.acceptedStatusCodesText.trim().length > 0;

  const acceptedStatusCodesError =
    errors['assertions.acceptedStatusCodes'] ??
    Object.entries(errors).find(([key]) =>
      /^assertions\.acceptedStatusCodes\.\d+$/.test(key),
    )?.[1];

  const errorEntries = Object.entries(errors).filter(([, msg]) => Boolean(msg));
  const headersErrorCount = errorEntries.filter(
    ([key]) => key === 'headers' || key.startsWith('headers.'),
  ).length;
  const bodyErrorCount = errorEntries.filter(
    ([key]) => key === 'body' || key.startsWith('body.'),
  ).length;
  const authErrorCount = errorEntries.filter(
    ([key]) => key === 'auth' || key.startsWith('auth.'),
  ).length;
  const assertionsErrorCount = errorEntries.filter(
    ([key]) => key === 'assertions' || key.startsWith('assertions.'),
  ).length;

  const updateHeaders = (nextHeaders: DraftHeaderRow[]) => {
    onChange({ ...value, headers: nextHeaders });
  };

  const updateBody = (patch: Partial<DraftBodyState>) => {
    onChange({ ...value, body: { ...value.body, ...patch } });
  };

  const updateAuth = (patch: Partial<DraftAuthState>) => {
    onChange({ ...value, auth: { ...value.auth, ...patch } });
  };

  const headersTab: RadixTabItem = {
    value: 'headers',
    label: `Headers (${value.headers.length})`,
    errorCount: headersErrorCount,
    content: (
      <div className="space-y-md">
        {inheritsMonitorDefaults && mode === 'request' && (
          <Alert tone="info">
            Child headers merge with parent monitor default headers case-insensitively. Matching
            header names here override inherited monitor defaults.
          </Alert>
        )}

        <div className="flex flex-wrap items-center justify-between gap-sm">
          <p className="text-[12px] font-normal text-muted">
            Up to 50 headers. Authorization, Cookie, and X-Api-Key are always encrypted server-side.
          </p>
          <Button
            variant="secondary"
            disabled={value.headers.length >= 50}
            onClick={() =>
              updateHeaders([
                ...value.headers,
                {
                  localId: makeLocalId('hdr'),
                  name: '',
                  value: '',
                  isSecret: false,
                  wasRedacted: false,
                },
              ])
            }
          >
            <Plus className="h-4 w-4" aria-hidden="true" />
            <span>Add Header Rule</span>
          </Button>
        </div>

        <FieldError message={errors['headers']} />

        {value.headers.length === 0 ? (
          <p className="rounded border border-dashed border-border bg-canvas px-md py-md text-[14px] text-muted">
            No custom headers configured.
          </p>
        ) : (
          <div className="space-y-sm">
            {value.headers.map((row, idx) => {
              const autoSecret = isAutoSecretHeaderName(row.name);
              const nameError = errors[`headers.${idx}.name`];
              const valueError = errors[`headers.${idx}.value`];

              return (
                <div
                  key={row.localId}
                  className="space-y-sm rounded border border-border bg-canvas p-md"
                >
                  <div className="flex flex-wrap items-center justify-between gap-sm">
                    <div className="flex flex-wrap items-center gap-xs">
                      {autoSecret && (
                        <Badge variant="amber">Auto-Secret (Server Enforced)</Badge>
                      )}
                      {row.wasRedacted && (
                        <Badge variant="slate">[Encrypted secret saved]</Badge>
                      )}
                    </div>
                    <Button
                      variant="secondary"
                      onClick={() =>
                        updateHeaders(value.headers.filter((_, itemIdx) => itemIdx !== idx))
                      }
                    >
                      <Trash2 className="h-4 w-4" aria-hidden="true" />
                      <span>Remove Header Rule</span>
                    </Button>
                  </div>

                  <div className="grid grid-cols-1 gap-sm sm:grid-cols-2">
                    <div>
                      <FieldLabel htmlFor={`header-name-${row.localId}`} required>
                        Header Name
                      </FieldLabel>
                      <Input
                        id={`header-name-${row.localId}`}
                        maxLength={256}
                        value={row.name}
                        hasError={Boolean(nameError)}
                        placeholder="e.g. X-Correlation-Id"
                        onChange={(e) => {
                          const nextName = e.target.value;
                          const nextHeaders = value.headers.map((item, itemIdx) =>
                            itemIdx === idx ? { ...item, name: nextName } : item,
                          );
                          updateHeaders(nextHeaders);
                        }}
                      />
                      <FieldError message={nameError} />
                    </div>

                    <div>
                      <FieldLabel htmlFor={`header-value-${row.localId}`} required>
                        Header Value
                      </FieldLabel>
                      <Input
                        id={`header-value-${row.localId}`}
                        maxLength={8192}
                        value={row.value}
                        hasError={Boolean(valueError)}
                        placeholder={
                          row.wasRedacted
                            ? 'Enter replacement secret'
                            : 'Header value'
                        }
                        onChange={(e) => {
                          const nextVal = e.target.value;
                          const nextHeaders = value.headers.map((item, itemIdx) =>
                            itemIdx === idx ? { ...item, value: nextVal } : item,
                          );
                          updateHeaders(nextHeaders);
                        }}
                      />
                      {row.wasRedacted && !row.value.trim() && (
                        <p className="mt-xs text-[12px] font-semibold text-amber-ink">
                          Replace secret (required if keeping)
                        </p>
                      )}
                      {row.wasRedacted && !row.isSecret && autoSecret && (
                        <p className="mt-xs text-[12px] font-normal text-amber-ink">
                          Server enforces secret encryption for {row.name.trim()}.
                        </p>
                      )}
                      <FieldError message={valueError} />
                    </div>
                  </div>

                  <div className="flex items-center gap-sm">
                    <RadixSwitch
                      id={`header-secret-${row.localId}`}
                      checked={row.isSecret}
                      ariaLabel={`Mark header ${row.name || idx + 1} as secret`}
                      onCheckedChange={(checked) => {
                        const nextHeaders = value.headers.map((item, itemIdx) =>
                          itemIdx === idx
                            ? {
                                ...item,
                                isSecret: checked,
                                // Never restore REDACTED_VALUE when toggling isSecret
                                value: item.wasRedacted && !item.value ? '' : item.value,
                              }
                            : item,
                        );
                        updateHeaders(nextHeaders);
                      }}
                    />
                    <label
                      htmlFor={`header-secret-${row.localId}`}
                      className="text-[12px] font-semibold text-ink"
                    >
                      Encrypt Header Value (AES-256-GCM)
                    </label>
                  </div>
                </div>
              );
            })}
          </div>
        )}
      </div>
    ),
  };

  const bodyTab: RadixTabItem = {
    value: 'body',
    label: 'Body',
    errorCount: bodyErrorCount,
    content: (
      <div className="space-y-md">
        {bodyIgnored && (
          <Alert tone="info">
            Workers ignore request bodies on GET, HEAD, and OPTIONS requests.
          </Alert>
        )}

        <div className="flex flex-wrap items-center justify-between gap-sm">
          <div className="flex items-center gap-sm">
            <RadixSwitch
              id="request-body-enabled"
              checked={value.body.enabled}
              disabled={bodyIgnored}
              ariaLabel="Include request body"
              onCheckedChange={(checked) =>
                updateBody({
                  enabled: checked,
                  wasRedacted: checked ? value.body.wasRedacted : false,
                  content: checked ? value.body.content : '',
                })
              }
            />
            <label htmlFor="request-body-enabled" className="text-[12px] font-semibold text-ink">
              Include Request Body
            </label>
            {value.body.wasRedacted && (
              <Badge variant="slate">[Encrypted secret saved]</Badge>
            )}
          </div>

          {value.body.enabled && !bodyIgnored && (
            <Button
              variant="secondary"
              onClick={() =>
                updateBody({
                  enabled: false,
                  content: '',
                  isSecret: false,
                  wasRedacted: false,
                })
              }
            >
              <span>Clear Body</span>
            </Button>
          )}
        </div>

        <div className="space-y-sm">
          <div>
            <FieldLabel htmlFor="request-body-content-type">Content-Type</FieldLabel>
            <Input
              id="request-body-content-type"
              maxLength={255}
              disabled={bodyIgnored || !value.body.enabled}
              value={value.body.contentType}
              hasError={Boolean(errors['body.contentType'])}
              placeholder="application/json"
              onChange={(e) =>
                updateBody({ enabled: true, contentType: e.target.value })
              }
            />
            <FieldError message={errors['body.contentType']} />
          </div>

          <div>
            <div className="mb-xs flex flex-wrap items-center justify-between gap-sm">
              <FieldLabel htmlFor="request-body-content" className="mb-0">
                Body Payload
              </FieldLabel>
              <span
                className={cn(
                  'tabular-telemetry text-[12px] font-semibold',
                  bodyOverLimit ? 'text-rose-ink' : 'text-muted',
                )}
              >
                {bodyBytes.toLocaleString()} / 65,536 UTF-8 bytes
              </span>
            </div>
            <Textarea
              id="request-body-content"
              rows={5}
              disabled={bodyIgnored || !value.body.enabled}
              value={value.body.content}
              hasError={Boolean(errors['body.content']) || bodyOverLimit}
              className="tabular-telemetry"
              placeholder={
                value.body.wasRedacted
                  ? 'Enter replacement secret body content'
                  : '{"status":"ping"}'
              }
              onChange={(e) =>
                updateBody({ enabled: true, content: e.target.value })
              }
            />
            {value.body.wasRedacted && !value.body.content && value.body.enabled && (
              <p className="mt-xs text-[12px] font-semibold text-amber-ink">
                Replace secret (required if keeping) or click Clear Body
              </p>
            )}
            <FieldError message={errors['body.content']} />
          </div>

          <div className="flex items-center gap-sm">
            <RadixSwitch
              id="request-body-secret"
              checked={value.body.isSecret}
              disabled={bodyIgnored || !value.body.enabled}
              ariaLabel="Encrypt request body"
              onCheckedChange={(checked) => updateBody({ isSecret: checked })}
            />
            <label htmlFor="request-body-secret" className="text-[12px] font-semibold text-ink">
              Encrypt Body Payload (AES-256-GCM)
            </label>
          </div>
        </div>
      </div>
    ),
  };

  const authTab: RadixTabItem = {
    value: 'auth',
    label: `Auth (${value.auth.type})`,
    errorCount: authErrorCount,
    content: (
      <div className="space-y-md">
        <div className="flex flex-wrap items-center justify-between gap-sm">
          <div className="w-full max-w-sm">
            <FieldLabel htmlFor="request-auth-type">Authentication Type</FieldLabel>
            <RadixSelect
              id="request-auth-type"
              ariaLabel="Authentication Type"
              value={value.auth.type}
              options={AUTH_TYPE_OPTIONS}
              onValueChange={(nextType) =>
                updateAuth({
                  type: nextType as AuthType,
                  token: '',
                  username: '',
                  password: '',
                  apiKeyValue: '',
                })
              }
            />
          </div>

          {value.auth.wasRedacted &&
            value.auth.type !== 'NONE' &&
            value.auth.type === value.auth.redactedType && (
              <div className="flex flex-wrap items-center gap-sm">
                <Badge variant="slate">[Encrypted secret saved]</Badge>
                <span className="text-[12px] font-semibold text-amber-ink">
                  Replace secret (required if keeping)
                </span>
              </div>
            )}
        </div>

        {value.auth.type === 'BEARER' && (
          <div>
            <FieldLabel htmlFor="request-auth-token" required>
              Bearer Token
            </FieldLabel>
            <Input
              id="request-auth-token"
              maxLength={8192}
              value={value.auth.token}
              hasError={Boolean(errors['auth.token'])}
              placeholder={
                value.auth.wasRedacted ? 'Enter replacement Bearer token' : 'Enter Bearer token'
              }
              onChange={(e) => updateAuth({ token: e.target.value })}
            />
            <FieldError message={errors['auth.token']} />
          </div>
        )}

        {value.auth.type === 'BASIC' && (
          <div className="grid grid-cols-1 gap-sm sm:grid-cols-2">
            <div>
              <FieldLabel htmlFor="request-auth-username" required>
                Username
              </FieldLabel>
              <Input
                id="request-auth-username"
                maxLength={8192}
                value={value.auth.username}
                hasError={Boolean(errors['auth.username'])}
                placeholder={
                  value.auth.wasRedacted ? 'Enter replacement username' : 'Username'
                }
                onChange={(e) => updateAuth({ username: e.target.value })}
              />
              <FieldError message={errors['auth.username']} />
            </div>

            <div>
              <FieldLabel htmlFor="request-auth-password" required>
                Password
              </FieldLabel>
              <Input
                id="request-auth-password"
                maxLength={8192}
                value={value.auth.password}
                hasError={Boolean(errors['auth.password'])}
                placeholder={
                  value.auth.wasRedacted ? 'Enter replacement password' : 'Password'
                }
                onChange={(e) => updateAuth({ password: e.target.value })}
              />
              <FieldError message={errors['auth.password']} />
            </div>
          </div>
        )}

        {value.auth.type === 'API_KEY' && (
          <div className="grid grid-cols-1 gap-sm sm:grid-cols-3">
            <div>
              <FieldLabel htmlFor="request-auth-apikey-name" required>
                API Key Name
              </FieldLabel>
              <Input
                id="request-auth-apikey-name"
                maxLength={256}
                value={value.auth.apiKeyName}
                hasError={Boolean(errors['auth.apiKeyName'])}
                placeholder="X-API-Key"
                onChange={(e) => updateAuth({ apiKeyName: e.target.value })}
              />
              <FieldError message={errors['auth.apiKeyName']} />
            </div>

            <div>
              <FieldLabel htmlFor="request-auth-apikey-in">Location</FieldLabel>
              <RadixSelect
                id="request-auth-apikey-in"
                ariaLabel="API Key Location"
                value={value.auth.apiKeyIn}
                options={API_KEY_LOCATION_OPTIONS}
                onValueChange={(nextLoc) =>
                  updateAuth({ apiKeyIn: nextLoc as ApiKeyLocation })
                }
              />
            </div>

            <div>
              <FieldLabel htmlFor="request-auth-apikey-value" required>
                API Key Value
              </FieldLabel>
              <Input
                id="request-auth-apikey-value"
                maxLength={8192}
                value={value.auth.apiKeyValue}
                hasError={Boolean(errors['auth.apiKeyValue'])}
                placeholder={
                  value.auth.wasRedacted
                    ? 'Enter replacement API key value'
                    : 'Enter API key value'
                }
                onChange={(e) => updateAuth({ apiKeyValue: e.target.value })}
              />
              <FieldError message={errors['auth.apiKeyValue']} />
            </div>
          </div>
        )}
      </div>
    ),
  };

  const assertionsTab: RadixTabItem = {
    value: 'assertions',
    label: 'Assertions',
    errorCount: assertionsErrorCount,
    content: (
      <div className="space-y-lg">
        <div>
          <div className="mb-xs flex flex-wrap items-center justify-between gap-sm">
            <FieldLabel htmlFor="assertions-accepted-status-codes" className="mb-0">
              Accepted Status Codes (comma-separated, max 20)
            </FieldLabel>
            {acceptedCodesNonEmpty && (
              <Badge variant="amber">
                Overrides single Expected Status Code when non-empty
              </Badge>
            )}
          </div>
          <Input
            id="assertions-accepted-status-codes"
            value={value.acceptedStatusCodesText}
            hasError={Boolean(acceptedStatusCodesError)}
            className="tabular-telemetry"
            placeholder="e.g. 200, 201, 204"
            onChange={(e) =>
              onChange({ ...value, acceptedStatusCodesText: e.target.value })
            }
          />
          <FieldError message={acceptedStatusCodesError} />
        </div>

        <div className="space-y-sm">
          <div className="flex flex-wrap items-center justify-between gap-sm">
            <FieldLabel className="mb-0">
              Body Contains Substrings ({value.bodyContains.length} / 20)
            </FieldLabel>
            <Button
              variant="secondary"
              disabled={value.bodyContains.length >= 20}
              onClick={() =>
                onChange({ ...value, bodyContains: [...value.bodyContains, ''] })
              }
            >
              <Plus className="h-4 w-4" aria-hidden="true" />
              <span>Add Body Substring</span>
            </Button>
          </div>
          <FieldError message={errors['assertions.bodyContains']} />

          {value.bodyContains.map((fragment, idx) => (
            <div key={`bc-${idx}`} className="flex items-start gap-sm">
              <div className="flex-1">
                <Input
                  maxLength={1024}
                  value={fragment}
                  aria-label={`Body substring ${idx + 1}`}
                  hasError={Boolean(errors[`assertions.bodyContains.${idx}`])}
                  placeholder='e.g. "status":"UP"'
                  onChange={(e) => {
                    const next = [...value.bodyContains];
                    next[idx] = e.target.value;
                    onChange({ ...value, bodyContains: next });
                  }}
                />
                <FieldError message={errors[`assertions.bodyContains.${idx}`]} />
              </div>
              <Button
                variant="secondary"
                onClick={() =>
                  onChange({
                    ...value,
                    bodyContains: value.bodyContains.filter((_, itemIdx) => itemIdx !== idx),
                  })
                }
              >
                <span>Remove Substring</span>
              </Button>
            </div>
          ))}
        </div>

        <div className="space-y-sm">
          <div className="flex flex-wrap items-center justify-between gap-sm">
            <FieldLabel className="mb-0">
              Response Header Equals ({value.headerEquals.length} / 20)
            </FieldLabel>
            <Button
              variant="secondary"
              disabled={value.headerEquals.length >= 20}
              onClick={() =>
                onChange({
                  ...value,
                  headerEquals: [
                    ...value.headerEquals,
                    { localId: makeLocalId('heq'), name: '', value: '' },
                  ],
                })
              }
            >
              <Plus className="h-4 w-4" aria-hidden="true" />
              <span>Add Expected Header</span>
            </Button>
          </div>
          <FieldError message={errors['assertions.headerEquals']} />

          {value.headerEquals.map((pair, idx) => {
            const heqNameError = errors[`assertions.headerEquals.${idx}.name`];
            const heqValueError =
              errors[`assertions.headerEquals.${idx}.value`] ??
              (pair.name.trim()
                ? errors[`assertions.headerEquals.${pair.name.trim()}`]
                : undefined);

            return (
              <div
                key={pair.localId}
                className="grid grid-cols-1 items-start gap-sm rounded border border-border bg-canvas p-sm sm:grid-cols-[1fr_1fr_auto]"
              >
                <div>
                  <Input
                    maxLength={256}
                    value={pair.name}
                    aria-label={`Expected header name ${idx + 1}`}
                    hasError={Boolean(heqNameError)}
                    placeholder="Content-Type"
                    onChange={(e) => {
                      const next = value.headerEquals.map((item, itemIdx) =>
                        itemIdx === idx ? { ...item, name: e.target.value } : item,
                      );
                      onChange({ ...value, headerEquals: next });
                    }}
                  />
                  <FieldError message={heqNameError} />
                </div>
                <div>
                  <Input
                    maxLength={8192}
                    value={pair.value}
                    aria-label={`Expected header value ${idx + 1}`}
                    hasError={Boolean(heqValueError)}
                    placeholder="application/json"
                    onChange={(e) => {
                      const next = value.headerEquals.map((item, itemIdx) =>
                        itemIdx === idx ? { ...item, value: e.target.value } : item,
                      );
                      onChange({ ...value, headerEquals: next });
                    }}
                  />
                  <FieldError message={heqValueError} />
                </div>
                <Button
                  variant="secondary"
                  onClick={() =>
                    onChange({
                      ...value,
                      headerEquals: value.headerEquals.filter((_, itemIdx) => itemIdx !== idx),
                    })
                  }
                >
                  <span>Remove Expected Header</span>
                </Button>
              </div>
            );
          })}
        </div>

        <div className="space-y-sm">
          <div className="flex flex-wrap items-center justify-between gap-sm">
            <div>
              <FieldLabel className="mb-0">
                JSONPath Assertions ({value.jsonPath.length} / 20)
              </FieldLabel>
              <p className="text-[12px] font-normal text-muted">
                Bounded dot/index syntax only, e.g.{' '}
                <span className="tabular-telemetry">$.data.items[0].status</span>
              </p>
            </div>
            <Button
              variant="secondary"
              disabled={value.jsonPath.length >= 20}
              onClick={() =>
                onChange({
                  ...value,
                  jsonPath: [
                    ...value.jsonPath,
                    { localId: makeLocalId('jp'), path: '$.status', op: 'EQUALS', expected: '' },
                  ],
                })
              }
            >
              <Plus className="h-4 w-4" aria-hidden="true" />
              <span>Add Assertion Rule</span>
            </Button>
          </div>
          <FieldError message={errors['assertions.jsonPath']} />

          {value.jsonPath.map((row, idx) => {
            const hidesExpected = row.op === 'EXISTS' || row.op === 'NOT_EXISTS';
            const pathErr = errors[`assertions.jsonPath.${idx}.path`];
            const expectedErr = errors[`assertions.jsonPath.${idx}.expected`];

            return (
              <div
                key={row.localId}
                className="space-y-sm rounded border border-border bg-canvas p-md"
              >
                <div className="grid grid-cols-1 gap-sm sm:grid-cols-2">
                  <div>
                    <FieldLabel htmlFor={`jp-path-${row.localId}`} required>
                      JSONPath
                    </FieldLabel>
                    <Input
                      id={`jp-path-${row.localId}`}
                      maxLength={256}
                      value={row.path}
                      hasError={Boolean(pathErr)}
                      className="tabular-telemetry"
                      placeholder="$.data.items[0].status"
                      onChange={(e) => {
                        const next = value.jsonPath.map((item, itemIdx) =>
                          itemIdx === idx ? { ...item, path: e.target.value } : item,
                        );
                        onChange({ ...value, jsonPath: next });
                      }}
                    />
                    <FieldError message={pathErr} />
                  </div>

                  <div>
                    <FieldLabel htmlFor={`jp-op-${row.localId}`}>Operator</FieldLabel>
                    <RadixSelect
                      id={`jp-op-${row.localId}`}
                      ariaLabel={`JSONPath operator ${idx + 1}`}
                      value={row.op}
                      options={JSON_PATH_OPERATOR_OPTIONS}
                      onValueChange={(nextOp) => {
                        const op = nextOp as JsonPathOperator;
                        const next = value.jsonPath.map((item, itemIdx) =>
                          itemIdx === idx
                            ? {
                                ...item,
                                op,
                                expected:
                                  op === 'EXISTS' || op === 'NOT_EXISTS' ? '' : item.expected,
                              }
                            : item,
                        );
                        onChange({ ...value, jsonPath: next });
                      }}
                    />
                  </div>
                </div>

                {!hidesExpected && (
                  <div>
                    <FieldLabel htmlFor={`jp-expected-${row.localId}`} required>
                      Expected Value
                    </FieldLabel>
                    <Input
                      id={`jp-expected-${row.localId}`}
                      value={row.expected}
                      hasError={Boolean(expectedErr)}
                      placeholder={
                        row.op === 'IN'
                          ? 'comma-separated or JSON array e.g. ["UP","OK"]'
                          : 'Expected value'
                      }
                      onChange={(e) => {
                        const next = value.jsonPath.map((item, itemIdx) =>
                          itemIdx === idx ? { ...item, expected: e.target.value } : item,
                        );
                        onChange({ ...value, jsonPath: next });
                      }}
                    />
                    {row.op === 'IN' && (
                      <p className="mt-xs text-[12px] font-normal text-muted">
                        comma-separated or JSON array e.g. [&quot;UP&quot;,&quot;OK&quot;]
                      </p>
                    )}
                    <FieldError message={expectedErr} />
                  </div>
                )}

                <div className="flex justify-end">
                  <Button
                    variant="secondary"
                    onClick={() =>
                      onChange({
                        ...value,
                        jsonPath: value.jsonPath.filter((_, itemIdx) => itemIdx !== idx),
                      })
                    }
                  >
                    <Trash2 className="h-4 w-4" aria-hidden="true" />
                    <span>Remove Assertion Rule</span>
                  </Button>
                </div>
              </div>
            );
          })}
        </div>
      </div>
    ),
  };

  const tabItems: RadixTabItem[] =
    mode === 'monitor-defaults'
      ? [headersTab, authTab]
      : [headersTab, bodyTab, authTab, assertionsTab];

  return (
    <div className="space-y-md rounded-md border border-border bg-surface p-md">
      <div className="flex flex-wrap items-center justify-between gap-sm">
        <div>
          <p className="text-[14px] font-semibold text-ink">
            {mode === 'monitor-defaults'
              ? 'Default Request Configuration (Headers & Auth)'
              : 'Request Configuration'}
          </p>
          <p className="text-[12px] font-normal text-muted">
            {mode === 'monitor-defaults'
              ? 'Monitor defaults support Headers and Auth only.'
              : 'Configure request headers, payload body, auth credentials, and assertions.'}
          </p>
        </div>

        {isEditMode && (
          <Button
            variant="secondary"
            onClick={() => {
              onChange(createInitialRequestConfigDraft(initialView));
              onDirtyChange(false);
            }}
            data-testid="lock-request-config-btn"
          >
            <Lock className="h-4 w-4" aria-hidden="true" />
            <span>Keep Request Config Locked</span>
          </Button>
        )}
      </div>

      {isEditMode && (
        <Alert tone="warning" title="Clear Encrypted Secret">
          Submitting removes or replaces the saved AES-256-GCM secret; click Keep Request Config
          Locked if existing credentials should remain untouched.
        </Alert>
      )}

      <RadixTabs
        value={effectiveTab}
        onValueChange={(nextTab) =>
          setActiveTab(nextTab as 'headers' | 'body' | 'auth' | 'assertions')
        }
        items={tabItems}
        ariaLabel="Request configuration sections"
      />
    </div>
  );
}
