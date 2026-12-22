import { useState } from 'react';
import { useFieldArray, useForm, useWatch } from 'react-hook-form';
import { useMutation, useQueryClient } from '@tanstack/react-query';
import { Plus, Trash2 } from 'lucide-react';
import {
  MAX_REQUEST_TIMEOUT_WORKER_MS,
  type CreateMonitorRequest,
  type CreateMonitorRequestDto,
  type HttpMethod,
  type MonitorRequestResponse,
  type MonitorResponse,
  type RequestConfigInput,
  type UpdateMonitorRequest,
  type UpsertMonitorEndpointDto,
} from '../../types/monitor';
import { createMonitor, monitorKeys, updateMonitor } from '../../api/monitors';
import { ApiError } from '../../lib/apiClient';
import { computeQuota } from '../../lib/schedule';
import { formatUtcTimestamp } from '../../lib/utils';
import {
  detectClientSsrfWarnings,
  MonitorFormSchema,
  normalizeRelativePath,
} from '../../lib/validators';
import { Alert, Badge } from '../ui/Surface';
import {
  Button,
  FieldError,
  FieldLabel,
  Input,
  RadixSelect,
  RadixSwitch,
} from '../ui/FormControls';
import { ModalDialog } from '../ui/Dialog';
import { NonIdempotentBanner, QuotaBar } from '../ui/StatusBadges';
import {
  createInitialRequestConfigDraft,
  RequestConfigEditor,
  validateRequestConfigDraft,
  type RequestConfigDraft,
} from '../requests/RequestConfigEditor';

export interface MonitorFormDialogProps {
  open: boolean;
  onOpenChange: (open: boolean) => void;
  monitor?: MonitorResponse | null;
  onSuccess?: (saved: MonitorResponse) => void;
}

interface InlineEndpointRowValues {
  endpointId: string | null;
  wasInheritingInterval: boolean;
  wasInheritingTimeout: boolean;
  name: string;
  path: string;
  requestMethod: HttpMethod;
  inheritsMonitorDefaults: boolean;
  intervalSeconds: string;
  timeoutMs: string;
  expectedStatusCode: string;
  expectedResponseTimeMs: string;
  failureThreshold: string;
  recoveryThreshold: string;
  isActive: boolean;
}

interface MonitorFormValues {
  name: string;
  url: string;
  isActive: boolean;
  defaultIntervalSeconds: string;
  defaultTimeoutMs: string;
  clearDefaultIntervalSeconds: boolean;
  clearDefaultTimeoutMs: boolean;
  syncScheduleAnchor: boolean;
  endpoints: InlineEndpointRowValues[];
}

const HTTP_METHOD_OPTIONS: Array<{ value: HttpMethod; label: string }> = [
  { value: 'GET', label: 'GET' },
  { value: 'HEAD', label: 'HEAD' },
  { value: 'OPTIONS', label: 'OPTIONS' },
  { value: 'POST', label: 'POST' },
  { value: 'PUT', label: 'PUT' },
  { value: 'DELETE', label: 'DELETE' },
  { value: 'PATCH', label: 'PATCH' },
];

const MONITOR_FORM_ID = 'monitor-form-dialog-form';

function parseOptionalInt(raw: string): number | null {
  const trimmed = raw.trim();
  if (!trimmed) {
    return null;
  }
  if (!/^-?\d+$/.test(trimmed)) {
    return Number.NaN;
  }
  return Number(trimmed);
}

function createEmptyInlineEndpointRow(): InlineEndpointRowValues {
  return {
    endpointId: null,
    wasInheritingInterval: true,
    wasInheritingTimeout: true,
    name: '',
    path: '/',
    requestMethod: 'GET',
    inheritsMonitorDefaults: true,
    intervalSeconds: '',
    timeoutMs: '',
    expectedStatusCode: '200',
    expectedResponseTimeMs: '',
    failureThreshold: '3',
    recoveryThreshold: '2',
    isActive: true,
  };
}

function mapResponseToInlineRow(ep: MonitorRequestResponse): InlineEndpointRowValues {
  return {
    endpointId: ep.id,
    wasInheritingInterval: ep.inheritsDefaultInterval,
    wasInheritingTimeout: ep.inheritsDefaultTimeout,
    name: ep.name,
    path: ep.path,
    requestMethod: String(ep.requestMethod || 'GET').toUpperCase() as HttpMethod,
    inheritsMonitorDefaults: ep.inheritsMonitorDefaults,
    // Keep inheriting rows blank so unchanged fields omit intervalSeconds/timeoutMs on PUT (M-2).
    intervalSeconds: ep.inheritsDefaultInterval ? '' : String(ep.intervalSeconds),
    timeoutMs: ep.inheritsDefaultTimeout ? '' : String(ep.timeoutMs),
    expectedStatusCode: String(ep.expectedStatusCode),
    expectedResponseTimeMs:
      ep.expectedResponseTimeMs != null ? String(ep.expectedResponseTimeMs) : '',
    failureThreshold: String(ep.failureThreshold),
    recoveryThreshold: String(ep.recoveryThreshold),
    isActive: ep.isActive,
  };
}

function buildInitialMonitorFormValues(monitor?: MonitorResponse | null): MonitorFormValues {
  if (!monitor) {
    return {
      name: '',
      url: '',
      isActive: true,
      defaultIntervalSeconds: '',
      defaultTimeoutMs: '',
      clearDefaultIntervalSeconds: false,
      clearDefaultTimeoutMs: false,
      syncScheduleAnchor: false,
      endpoints: [],
    };
  }

  return {
    name: monitor.name,
    url: monitor.url,
    isActive: monitor.isActive,
    defaultIntervalSeconds:
      monitor.defaultIntervalSeconds != null ? String(monitor.defaultIntervalSeconds) : '',
    defaultTimeoutMs: monitor.defaultTimeoutMs != null ? String(monitor.defaultTimeoutMs) : '',
    clearDefaultIntervalSeconds: false,
    clearDefaultTimeoutMs: false,
    syncScheduleAnchor: monitor.syncScheduleAnchor,
    endpoints: (monitor.endpoints ?? []).map(mapResponseToInlineRow),
  };
}

function hasConfiguredDefaultRequestConfig(draft: RequestConfigDraft): boolean {
  return draft.headers.length > 0 || draft.auth.type !== 'NONE';
}

interface MonitorFormBodyProps {
  monitor: MonitorResponse | null;
  onClose: () => void;
  onDirtyStateChange: (dirty: boolean) => void;
  onPendingChange: (pending: boolean) => void;
  onSuccess?: (saved: MonitorResponse) => void;
}

function MonitorFormBody({
  monitor,
  onClose,
  onDirtyStateChange,
  onPendingChange,
  onSuccess,
}: MonitorFormBodyProps) {
  const isEditMode = Boolean(monitor);
  const queryClient = useQueryClient();

  const [isDefaultRequestConfigDirty, setIsDefaultRequestConfigDirty] = useState<boolean>(
    !isEditMode,
  );
  const [defaultConfigDraft, setDefaultConfigDraft] = useState<RequestConfigDraft>(() =>
    createInitialRequestConfigDraft(monitor?.defaultRequestConfig ?? null),
  );
  const [defaultConfigErrors, setDefaultConfigErrors] = useState<Record<string, string>>({});
  const [upsertEnabled, setUpsertEnabled] = useState<boolean>(false);
  const [submitError, setSubmitError] = useState<string | null>(null);

  const {
    control,
    register,
    setValue,
    setError,
    clearErrors,
    handleSubmit,
    formState: { errors, isDirty: isFormFieldsDirty },
  } = useForm<MonitorFormValues>({
    defaultValues: buildInitialMonitorFormValues(monitor),
  });

  const { fields, append, remove } = useFieldArray({
    control,
    name: 'endpoints',
  });

  const watchedUrl = useWatch({ control, name: 'url' }) ?? '';
  const watchedIsActive = useWatch({ control, name: 'isActive' }) ?? true;
  const watchedDefaultTimeoutMs = useWatch({ control, name: 'defaultTimeoutMs' }) ?? '';
  const watchedClearInterval = useWatch({ control, name: 'clearDefaultIntervalSeconds' }) ?? false;
  const watchedClearTimeout = useWatch({ control, name: 'clearDefaultTimeoutMs' }) ?? false;
  const watchedSyncAnchor = useWatch({ control, name: 'syncScheduleAnchor' }) ?? false;
  const watchedEndpoints = useWatch({ control, name: 'endpoints' }) ?? [];

  const ssrfWarnings = detectClientSsrfWarnings(watchedUrl);

  const parsedTimeoutPreview = parseOptionalInt(watchedDefaultTimeoutMs);
  const showTimeoutClampHint =
    !watchedClearTimeout &&
    watchedDefaultTimeoutMs.trim() !== '' &&
    parsedTimeoutPreview !== null &&
    Number.isFinite(parsedTimeoutPreview) &&
    parsedTimeoutPreview > MAX_REQUEST_TIMEOUT_WORKER_MS;

  const existingChildren = monitor?.endpoints ?? [];
  const omittedExistingCount = isEditMode
    ? existingChildren.filter(
        (existing) => !watchedEndpoints.some((row) => row.endpointId === existing.id),
      ).length
    : 0;
  const projectedTotalEndpoints = isEditMode
    ? upsertEnabled
      ? omittedExistingCount + watchedEndpoints.length
      : existingChildren.length
    : watchedEndpoints.length;
  const quotaSummary = computeQuota(projectedTotalEndpoints);
  const remainingSlots = Math.max(0, quotaSummary.configuredLimit - projectedTotalEndpoints);
  const exceedsQuota = projectedTotalEndpoints > quotaSummary.configuredLimit;

  const mutation = useMutation({
    mutationFn: async (payload: {
      createDto?: CreateMonitorRequest;
      updateDto?: UpdateMonitorRequest;
    }) => {
      if (isEditMode && monitor && payload.updateDto) {
        return updateMonitor(monitor.id, payload.updateDto);
      }
      if (payload.createDto) {
        return createMonitor(payload.createDto);
      }
      throw new Error('Missing monitor payload');
    },
    onSettled: () => {
      onPendingChange(false);
    },
    onSuccess: async (saved) => {
      await Promise.all([
        queryClient.invalidateQueries({ queryKey: monitorKeys.all }),
        ...(isEditMode && monitor
          ? [queryClient.invalidateQueries({ queryKey: monitorKeys.detail(monitor.id) })]
          : []),
      ]);
      onSuccess?.(saved);
      onClose();
    },
    onError: (err) => {
      if (err instanceof ApiError) {
        if (err.status === 409) {
          setSubmitError(
            `Per-monitor endpoint limit reached (${quotaSummary.endpointCount} / ${quotaSummary.displayQuota} configured). Delete an unused endpoint or create a separate parent monitor to add more checks.`,
          );
          return;
        }

        const nextConfigErrors: Record<string, string> = {};
        let mappedCount = 0;

        for (const fieldErr of err.fieldErrors) {
          if (fieldErr.field.startsWith('defaultRequestConfig.')) {
            const subPath = fieldErr.field
              .slice('defaultRequestConfig.'.length)
              .replace(/\[(\d+)\]/g, '.$1');
            nextConfigErrors[subPath] = fieldErr.message;
            mappedCount += 1;
          } else if (fieldErr.field.startsWith('endpoints[')) {
            const match = /^endpoints\[(\d+)\]\.(.+)$/.exec(fieldErr.field);
            if (match) {
              const rowIdx = Number(match[1]);
              const subField = match[2] as keyof InlineEndpointRowValues;
              setError(`endpoints.${rowIdx}.${subField}`, { message: fieldErr.message });
              mappedCount += 1;
            }
          } else if (
            fieldErr.field === 'name' ||
            fieldErr.field === 'url' ||
            fieldErr.field === 'defaultIntervalSeconds' ||
            fieldErr.field === 'defaultTimeoutMs' ||
            fieldErr.field === 'clearDefaultIntervalSeconds' ||
            fieldErr.field === 'clearDefaultTimeoutMs' ||
            fieldErr.field === 'syncScheduleAnchor'
          ) {
            setError(fieldErr.field, { message: fieldErr.message });
            mappedCount += 1;
          }
        }

        if (Object.keys(nextConfigErrors).length > 0) {
          setDefaultConfigErrors(nextConfigErrors);
        }

        if (err.status === 400 || err.status === 422) {
          if (mappedCount > 0) {
            const baseMsg = `Validation failed on ${mappedCount} field(s). Correct the highlighted fields below—ensure URLs omit fragments and private hosts, literal '********' placeholders are replaced, and monitor defaults exclude body or assertions.`;
            const hasDetail =
              err.message &&
              err.message !== 'Validation failed' &&
              err.message !== 'Constraint violation';
            setSubmitError(hasDetail ? `${baseMsg} (${err.message})` : baseMsg);
          } else {
            setSubmitError(
              err.message ||
                "Validation failed. Correct the highlighted fields below—ensure URLs omit fragments and private hosts, literal '********' placeholders are replaced, and monitor defaults exclude body or assertions.",
            );
          }
          return;
        }

        setSubmitError(err.message);
        return;
      }

      setSubmitError(
        'Request could not be completed (Network error: API server unreachable). Check connectivity and click Retry Request.',
      );
    },
  });

  const handleDefaultConfigDirtyChange = (nextDirty: boolean) => {
    setIsDefaultRequestConfigDirty(nextDirty);
    setDefaultConfigErrors({});
    onDirtyStateChange(isFormFieldsDirty || (isEditMode && nextDirty) || upsertEnabled);
  };

  const handleDefaultConfigDraftChange = (nextDraft: RequestConfigDraft) => {
    setDefaultConfigDraft(nextDraft);
    setDefaultConfigErrors({});
    onDirtyStateChange(true);
  };

  const onSubmit = (values: MonitorFormValues) => {
    if (mutation.isPending) {
      return;
    }
    setSubmitError(null);
    setDefaultConfigErrors({});

    const parsedDefaultInterval = values.clearDefaultIntervalSeconds
      ? null
      : parseOptionalInt(values.defaultIntervalSeconds);
    const parsedDefaultTimeout = values.clearDefaultTimeoutMs
      ? null
      : parseOptionalInt(values.defaultTimeoutMs);

    const shouldIncludeEndpoints = !isEditMode
      ? values.endpoints.length > 0
      : upsertEnabled;

    const candidateEndpoints = shouldIncludeEndpoints
      ? values.endpoints.map((row) => ({
          name: row.name,
          path: row.path,
          requestMethod: row.requestMethod,
          intervalSeconds: parseOptionalInt(row.intervalSeconds),
          timeoutMs: parseOptionalInt(row.timeoutMs),
          expectedStatusCode: parseOptionalInt(row.expectedStatusCode) ?? Number.NaN,
          expectedResponseTimeMs: parseOptionalInt(row.expectedResponseTimeMs),
          failureThreshold: parseOptionalInt(row.failureThreshold) ?? Number.NaN,
          recoveryThreshold: parseOptionalInt(row.recoveryThreshold) ?? Number.NaN,
          isActive: row.isActive,
          inheritsMonitorDefaults: row.inheritsMonitorDefaults,
          requestConfig: null,
        }))
      : undefined;

    let builtDefaultRequestConfig: RequestConfigInput | undefined;
    let hasError = false;

    const shouldValidateDefaultConfig = isEditMode
      ? isDefaultRequestConfigDirty
      : hasConfiguredDefaultRequestConfig(defaultConfigDraft);

    if (shouldValidateDefaultConfig) {
      const configResult = validateRequestConfigDraft(defaultConfigDraft, 'monitor-defaults');
      if (!configResult.ok) {
        hasError = true;
        setDefaultConfigErrors(configResult.errors);
      } else {
        builtDefaultRequestConfig = configResult.input;
      }
    }

    const schemaResult = MonitorFormSchema.safeParse({
      name: values.name,
      url: values.url,
      isActive: values.isActive,
      defaultIntervalSeconds: parsedDefaultInterval,
      defaultTimeoutMs: parsedDefaultTimeout,
      clearDefaultIntervalSeconds: isEditMode ? values.clearDefaultIntervalSeconds : undefined,
      clearDefaultTimeoutMs: isEditMode ? values.clearDefaultTimeoutMs : undefined,
      syncScheduleAnchor: values.syncScheduleAnchor,
      defaultRequestConfig: builtDefaultRequestConfig ?? null,
      endpoints: candidateEndpoints,
    });

    if (!schemaResult.success) {
      hasError = true;
      for (const issue of schemaResult.error.issues) {
        const root = issue.path[0];
        if (root === 'endpoints' && typeof issue.path[1] === 'number') {
          const idx = issue.path[1];
          const subField = issue.path[2];
          if (typeof subField === 'string') {
            setError(`endpoints.${idx}.${subField as keyof InlineEndpointRowValues}`, {
              message: issue.message,
            });
          }
        } else if (
          root === 'name' ||
          root === 'url' ||
          root === 'defaultIntervalSeconds' ||
          root === 'defaultTimeoutMs' ||
          root === 'clearDefaultIntervalSeconds' ||
          root === 'clearDefaultTimeoutMs' ||
          root === 'syncScheduleAnchor'
        ) {
          setError(root, { message: issue.message });
        }
      }
    }

    if (shouldIncludeEndpoints) {
      const omittedKeys = new Set(
        isEditMode
          ? existingChildren
              .filter((existing) => !values.endpoints.some((row) => row.endpointId === existing.id))
              .map((existing) => {
                const pathRes = normalizeRelativePath(existing.path);
                const normPath = pathRes.ok ? pathRes.normalized : existing.path.trim();
                return `${String(existing.requestMethod).trim().toUpperCase()}::${normPath}`;
              })
          : [],
      );

      values.endpoints.forEach((row, idx) => {
        const pathRes = normalizeRelativePath(row.path);
        const normPath = pathRes.ok ? pathRes.normalized : row.path.trim();
        const normMethod = row.requestMethod.trim().toUpperCase();
        const tupleKey = `${normMethod}::${normPath}`;

        if (row.endpointId === null && omittedKeys.has(tupleKey)) {
          hasError = true;
          setError(`endpoints.${idx}.path`, {
            message: `Duplicate endpoint (${normMethod} ${normPath}) already exists on this monitor`,
          });
        }

        const intervalVal = parseOptionalInt(row.intervalSeconds);
        const timeoutVal = parseOptionalInt(row.timeoutMs);

        const intervalRequired =
          !row.inheritsMonitorDefaults &&
          (row.endpointId === null || !row.wasInheritingInterval);
        const timeoutRequired =
          !row.inheritsMonitorDefaults &&
          (row.endpointId === null || !row.wasInheritingTimeout);

        if (intervalRequired && intervalVal === null) {
          hasError = true;
          setError(`endpoints.${idx}.intervalSeconds`, {
            message: 'intervalSeconds is required when inheritsMonitorDefaults is disabled',
          });
        }
        if (timeoutRequired && timeoutVal === null) {
          hasError = true;
          setError(`endpoints.${idx}.timeoutMs`, {
            message: 'timeoutMs is required when inheritsMonitorDefaults is disabled',
          });
        }
      });
    }

    if (hasError) {
      setSubmitError(
        'Validation failed on highlighted field(s). Correct the highlighted fields below—ensure URLs omit fragments and private hosts, literal \'********\' placeholders are replaced, and monitor defaults exclude body or assertions.',
      );
      return;
    }

    onPendingChange(true);

    if (isEditMode && monitor) {
      const upsertEndpoints: UpsertMonitorEndpointDto[] | undefined = shouldIncludeEndpoints
        ? values.endpoints.map((row) => {
            const pathRes = normalizeRelativePath(row.path);
            const normPath = pathRes.ok ? pathRes.normalized : '/';
            const intervalVal = parseOptionalInt(row.intervalSeconds);
            const timeoutVal = parseOptionalInt(row.timeoutMs);
            const statusVal = parseOptionalInt(row.expectedStatusCode) ?? 200;
            const respTimeVal = parseOptionalInt(row.expectedResponseTimeMs);
            const failVal = parseOptionalInt(row.failureThreshold) ?? 3;
            const recVal = parseOptionalInt(row.recoveryThreshold) ?? 2;

            return {
              id: row.endpointId,
              name: row.name.trim(),
              path: normPath,
              requestMethod: row.requestMethod,
              inheritsMonitorDefaults: row.inheritsMonitorDefaults,
              // Omit intervalSeconds/timeoutMs when blank on inheriting children so M-2 preserves inheritance flags.
              ...(intervalVal !== null ? { intervalSeconds: intervalVal } : {}),
              ...(timeoutVal !== null ? { timeoutMs: timeoutVal } : {}),
              expectedStatusCode: statusVal,
              ...(respTimeVal !== null ? { expectedResponseTimeMs: respTimeVal } : {}),
              failureThreshold: failVal,
              recoveryThreshold: recVal,
              isActive: row.isActive,
            };
          })
        : undefined;

      const updateDto: UpdateMonitorRequest = {
        name: values.name.trim(),
        url: values.url.trim(),
        isActive: values.isActive,
        ...(values.clearDefaultIntervalSeconds
          ? { clearDefaultIntervalSeconds: true }
          : parsedDefaultInterval !== null
            ? { defaultIntervalSeconds: parsedDefaultInterval }
            : {}),
        ...(values.clearDefaultTimeoutMs
          ? { clearDefaultTimeoutMs: true }
          : parsedDefaultTimeout !== null
            ? { defaultTimeoutMs: parsedDefaultTimeout }
            : {}),
        ...(isDefaultRequestConfigDirty && builtDefaultRequestConfig
          ? { defaultRequestConfig: builtDefaultRequestConfig }
          : {}),
        syncScheduleAnchor: values.syncScheduleAnchor,
        ...(upsertEndpoints !== undefined ? { endpoints: upsertEndpoints } : {}),
      };
      mutation.mutate({ updateDto });
    } else {
      const createEndpoints: CreateMonitorRequestDto[] | undefined = shouldIncludeEndpoints
        ? values.endpoints.map((row) => {
            const pathRes = normalizeRelativePath(row.path);
            const normPath = pathRes.ok ? pathRes.normalized : '/';
            const intervalVal = parseOptionalInt(row.intervalSeconds);
            const timeoutVal = parseOptionalInt(row.timeoutMs);
            const statusVal = parseOptionalInt(row.expectedStatusCode) ?? 200;
            const respTimeVal = parseOptionalInt(row.expectedResponseTimeMs);
            const failVal = parseOptionalInt(row.failureThreshold) ?? 3;
            const recVal = parseOptionalInt(row.recoveryThreshold) ?? 2;

            return {
              name: row.name.trim(),
              path: normPath,
              requestMethod: row.requestMethod,
              inheritsMonitorDefaults: row.inheritsMonitorDefaults,
              ...(intervalVal !== null ? { intervalSeconds: intervalVal } : {}),
              ...(timeoutVal !== null ? { timeoutMs: timeoutVal } : {}),
              expectedStatusCode: statusVal,
              ...(respTimeVal !== null ? { expectedResponseTimeMs: respTimeVal } : {}),
              failureThreshold: failVal,
              recoveryThreshold: recVal,
              isActive: row.isActive,
            };
          })
        : undefined;

      const createDto: CreateMonitorRequest = {
        name: values.name.trim(),
        url: values.url.trim(),
        isActive: values.isActive,
        ...(parsedDefaultInterval !== null
          ? { defaultIntervalSeconds: parsedDefaultInterval }
          : {}),
        ...(parsedDefaultTimeout !== null ? { defaultTimeoutMs: parsedDefaultTimeout } : {}),
        ...(builtDefaultRequestConfig
          ? { defaultRequestConfig: builtDefaultRequestConfig }
          : {}),
        syncScheduleAnchor: values.syncScheduleAnchor,
        ...(createEndpoints !== undefined ? { endpoints: createEndpoints } : {}),
      };
      mutation.mutate({ createDto });
    }
  };

  return (
    <form
      id={MONITOR_FORM_ID}
      onSubmit={(e) => {
        if (mutation.isPending) {
          e.preventDefault();
          return;
        }
        onDirtyStateChange(true);
        void handleSubmit(onSubmit)(e);
      }}
      noValidate
      className="space-y-lg"
    >
      {submitError && <Alert tone="error">{submitError}</Alert>}

      <div className="space-y-md">
        <div className="grid grid-cols-1 gap-md sm:grid-cols-2">
          <div className="sm:col-span-2">
            <FieldLabel htmlFor="monitor-name" required>
              Monitor Name
            </FieldLabel>
            <Input
              id="monitor-name"
              maxLength={255}
              hasError={Boolean(errors.name)}
              placeholder="e.g. Core Billing API"
              {...register('name', {
                onChange: () => onDirtyStateChange(true),
              })}
            />
            <FieldError message={errors.name?.message} />
          </div>

          <div className="sm:col-span-2">
            <FieldLabel htmlFor="monitor-url" required>
              Base Target URL
            </FieldLabel>
            <Input
              id="monitor-url"
              maxLength={2048}
              hasError={Boolean(errors.url)}
              className="tabular-telemetry"
              placeholder="https://api.example.com"
              {...register('url', {
                onChange: () => onDirtyStateChange(true),
              })}
            />
            <FieldError message={errors.url?.message} />
            {ssrfWarnings.length > 0 && (
              <Alert tone="warning" title="SSRF Pre-Flight Hint" className="mt-sm">
                <ul className="list-disc space-y-xs pl-md">
                  {ssrfWarnings.map((warning, idx) => (
                    <li key={idx}>{warning}</li>
                  ))}
                </ul>
              </Alert>
            )}
            {isEditMode && (
              <Alert tone="info" className="mt-sm">
                Workers cache monitor base URLs for 15-30 seconds; updated targets propagate
                shortly after saving.
              </Alert>
            )}
          </div>
        </div>

        <div className="flex items-center justify-between gap-md rounded border border-border bg-canvas px-md py-sm">
          <div>
            <label htmlFor="monitor-active-switch" className="text-[14px] font-semibold text-ink">
              Monitor Active State
            </label>
            <p className="text-[12px] font-normal text-muted">
              Pausing the parent monitor pauses all child endpoints without resetting their
              schedules.
            </p>
          </div>
          <RadixSwitch
            id="monitor-active-switch"
            checked={watchedIsActive}
            ariaLabel="Monitor Active State"
            onCheckedChange={(checked) => {
              setValue('isActive', checked, { shouldDirty: true });
              onDirtyStateChange(true);
            }}
          />
        </div>
      </div>

      <section className="space-y-md rounded-2xl border border-border bg-well p-md">
        <div>
          <h3 className="text-[14px] font-semibold text-ink">Shared Monitor Defaults</h3>
          <p className="text-[12px] font-normal text-muted">
            Inherited by child endpoints unless overridden. Blank fields leave fallback defaults
            (60s / 5000ms).
          </p>
        </div>

        <div className="grid grid-cols-1 gap-md sm:grid-cols-2">
          <div>
            <FieldLabel htmlFor="monitor-default-interval">Default Interval (seconds)</FieldLabel>
            <Input
              id="monitor-default-interval"
              type="number"
              min={60}
              disabled={watchedClearInterval}
              hasError={Boolean(errors.defaultIntervalSeconds)}
              className="tabular-telemetry"
              placeholder="Not configured (60s fallback)"
              {...register('defaultIntervalSeconds', {
                onChange: () => onDirtyStateChange(true),
              })}
            />
            <FieldError message={errors.defaultIntervalSeconds?.message} />
            {isEditMode && (
              <label className="mt-sm flex min-h-[44px] cursor-pointer items-center gap-sm text-[12px] font-semibold text-ink">
                <input
                  type="checkbox"
                  checked={watchedClearInterval}
                  onChange={(e) => {
                    const checked = e.target.checked;
                    setValue('clearDefaultIntervalSeconds', checked, { shouldDirty: true });
                    if (checked) {
                      setValue('defaultIntervalSeconds', '', { shouldDirty: true });
                      clearErrors('defaultIntervalSeconds');
                    }
                    onDirtyStateChange(true);
                  }}
                />
                <span>Clear default interval (resets inheriting endpoints to 60s)</span>
              </label>
            )}
          </div>

          <div>
            <FieldLabel htmlFor="monitor-default-timeout">Default Timeout (ms)</FieldLabel>
            <Input
              id="monitor-default-timeout"
              type="number"
              min={100}
              max={60000}
              disabled={watchedClearTimeout}
              hasError={Boolean(errors.defaultTimeoutMs)}
              className="tabular-telemetry"
              placeholder="Not configured (5000ms fallback)"
              {...register('defaultTimeoutMs', {
                onChange: () => onDirtyStateChange(true),
              })}
            />
            <FieldError message={errors.defaultTimeoutMs?.message} />
            {showTimeoutClampHint && (
              <Alert tone="warning" className="mt-sm">
                Workers cap per-check HTTP timeouts at 30,000 ms.
              </Alert>
            )}
            {isEditMode && (
              <label className="mt-sm flex min-h-[44px] cursor-pointer items-center gap-sm text-[12px] font-semibold text-ink">
                <input
                  type="checkbox"
                  checked={watchedClearTimeout}
                  onChange={(e) => {
                    const checked = e.target.checked;
                    setValue('clearDefaultTimeoutMs', checked, { shouldDirty: true });
                    if (checked) {
                      setValue('defaultTimeoutMs', '', { shouldDirty: true });
                      clearErrors('defaultTimeoutMs');
                    }
                    onDirtyStateChange(true);
                  }}
                />
                <span>Clear default timeout (resets inheriting endpoints to 5000ms)</span>
              </label>
            )}
          </div>
        </div>

        <div className="flex items-center justify-between gap-md rounded border border-border bg-surface px-md py-sm">
          <div>
            <label htmlFor="monitor-sync-anchor" className="text-[14px] font-semibold text-ink">
              Synchronize Schedule Anchor
            </label>
            <p className="text-[12px] font-normal text-muted">
              Enabling synchronized scheduling sets sharedAnchorAt and aligns all child endpoints&apos;
              scheduleAnchorAt timestamps (incrementing version).
            </p>
            {isEditMode && (
              <p className="tabular-telemetry mt-xs text-[12px] text-muted">
                Current sharedAnchorAt:{' '}
                {monitor?.sharedAnchorAt ? formatUtcTimestamp(monitor.sharedAnchorAt) : 'Not configured'}
              </p>
            )}
          </div>
          <RadixSwitch
            id="monitor-sync-anchor"
            checked={watchedSyncAnchor}
            ariaLabel="Synchronize Schedule Anchor"
            onCheckedChange={(checked) => {
              setValue('syncScheduleAnchor', checked, { shouldDirty: true });
              onDirtyStateChange(true);
            }}
          />
        </div>

        <RequestConfigEditor
          mode="monitor-defaults"
          initialView={monitor?.defaultRequestConfig ?? null}
          isEditMode={isEditMode}
          isDirty={isDefaultRequestConfigDirty}
          onDirtyChange={handleDefaultConfigDirtyChange}
          value={defaultConfigDraft}
          onChange={handleDefaultConfigDraftChange}
          errors={defaultConfigErrors}
        />
      </section>

      <section className="space-y-md rounded-2xl border border-border bg-well p-md">
        <div className="flex flex-wrap items-center justify-between gap-sm">
          <div>
            <h3 className="text-[14px] font-semibold text-ink">
              {isEditMode ? 'Inline Endpoints Upsert (Optional)' : 'Inline Endpoints (Optional)'}
            </h3>
            <p className="text-[12px] font-normal text-muted">
              {isEditMode
                ? 'Leave disabled to keep existing endpoints untouched, or unlock to upsert matched rows and add new endpoints.'
                : 'Attach initial endpoints atomically in the same monitor creation transaction.'}
            </p>
          </div>

          <div className="flex flex-wrap items-center gap-sm">
            {isEditMode ? (
              <Button
                variant="secondary"
                onClick={() => {
                  const next = !upsertEnabled;
                  setUpsertEnabled(next);
                  onDirtyStateChange(isFormFieldsDirty || isDefaultRequestConfigDirty || next);
                }}
              >
                {upsertEnabled ? 'Keep Endpoints Untouched' : 'Upsert Inline Endpoints'}
              </Button>
            ) : (
              <Button
                variant="secondary"
                onClick={() => {
                  append(createEmptyInlineEndpointRow());
                  onDirtyStateChange(true);
                }}
              >
                <Plus className="h-4 w-4" aria-hidden="true" />
                <span>Add Inline Endpoint</span>
              </Button>
            )}
          </div>
        </div>

        <div className="flex flex-wrap items-center justify-between gap-md rounded border border-border bg-surface px-md py-sm">
          <div className="w-56">
            <QuotaBar endpointCount={projectedTotalEndpoints} />
          </div>
          <div className="flex flex-wrap items-center gap-sm">
            {exceedsQuota && (
              <Badge variant="amber">
                Exceeds default {quotaSummary.configuredLimit} quota
              </Badge>
            )}
            <span className="tabular-telemetry text-[12px] font-semibold text-muted">
              {remainingSlots} slot{remainingSlots === 1 ? '' : 's'} remaining (limit{' '}
              {quotaSummary.configuredLimit})
            </span>
          </div>
        </div>

        {isEditMode && upsertEnabled && (
          <Alert tone="info" title="Non-Destructive Upsert">
            Submitting inline endpoints updates matched id rows and adds new rows; omitted child
            endpoints are never deleted by PUT /api/v1/monitors/{'{id}'}.
          </Alert>
        )}

        {((!isEditMode && fields.length > 0) || (isEditMode && upsertEnabled)) && (
          <div className="space-y-md">
            {isEditMode && (
              <div className="flex justify-end">
                <Button
                  variant="secondary"
                  onClick={() => {
                    append(createEmptyInlineEndpointRow());
                    onDirtyStateChange(true);
                  }}
                >
                  <Plus className="h-4 w-4" aria-hidden="true" />
                  <span>Add Inline Endpoint</span>
                </Button>
              </div>
            )}

            {fields.length === 0 ? (
              <p className="rounded border border-dashed border-border bg-surface p-md text-[14px] text-muted">
                No inline endpoints queued in this payload.
              </p>
            ) : (
              fields.map((field, index) => {
                const row = watchedEndpoints[index] ?? field;
                const rowErrors = errors.endpoints?.[index];
                const isExistingRow = row.endpointId !== null;

                return (
                  <div
                    key={field.id}
                    className="space-y-md rounded-md border border-border bg-surface p-md"
                  >
                    <div className="flex flex-wrap items-center justify-between gap-sm">
                      <div className="flex flex-wrap items-center gap-xs">
                        <span className="tabular-telemetry text-[12px] font-semibold text-ink">
                          Endpoint #{index + 1}
                        </span>
                        {isExistingRow ? (
                          <Badge variant="slate" className="tabular-telemetry">
                            ID: {row.endpointId?.slice(0, 8)}
                          </Badge>
                        ) : (
                          <Badge variant="accent">New Endpoint</Badge>
                        )}
                      </div>
                      <Button
                        variant="secondary"
                        onClick={() => {
                          remove(index);
                          onDirtyStateChange(true);
                        }}
                      >
                        <Trash2 className="h-4 w-4" aria-hidden="true" />
                        <span>{isExistingRow ? 'Omit from Upsert' : 'Remove Endpoint'}</span>
                      </Button>
                    </div>

                    <NonIdempotentBanner method={row.requestMethod} />

                    <div className="grid grid-cols-1 gap-sm sm:grid-cols-3">
                      <div className="sm:col-span-3">
                        <FieldLabel htmlFor={`inline-ep-name-${field.id}`} required>
                          Endpoint Name
                        </FieldLabel>
                        <Input
                          id={`inline-ep-name-${field.id}`}
                          maxLength={255}
                          hasError={Boolean(rowErrors?.name)}
                          placeholder="e.g. Health Check"
                          {...register(`endpoints.${index}.name`, {
                            onChange: () => onDirtyStateChange(true),
                          })}
                        />
                        <FieldError message={rowErrors?.name?.message} />
                      </div>

                      <div>
                        <FieldLabel htmlFor={`inline-ep-method-${field.id}`} required>
                          HTTP Method
                        </FieldLabel>
                        <RadixSelect
                          id={`inline-ep-method-${field.id}`}
                          ariaLabel={`Inline endpoint ${index + 1} method`}
                          value={row.requestMethod}
                          options={HTTP_METHOD_OPTIONS}
                          onValueChange={(nextMethod) => {
                            setValue(`endpoints.${index}.requestMethod`, nextMethod as HttpMethod, {
                              shouldDirty: true,
                            });
                            onDirtyStateChange(true);
                          }}
                        />
                      </div>

                      <div className="sm:col-span-2">
                        <FieldLabel htmlFor={`inline-ep-path-${field.id}`} required>
                          Relative Path
                        </FieldLabel>
                        <Input
                          id={`inline-ep-path-${field.id}`}
                          maxLength={2048}
                          hasError={Boolean(rowErrors?.path)}
                          className="tabular-telemetry"
                          placeholder="/health"
                          {...register(`endpoints.${index}.path`, {
                            onChange: () => onDirtyStateChange(true),
                          })}
                        />
                        <FieldError message={rowErrors?.path?.message} />
                      </div>
                    </div>

                    <div className="flex items-center justify-between gap-md rounded border border-border bg-canvas px-sm py-xs">
                      <label
                        htmlFor={`inline-ep-inherits-${field.id}`}
                        className="text-[12px] font-semibold text-ink"
                      >
                        Inherits Monitor Defaults (interval, timeout, headers &amp; auth)
                      </label>
                      <RadixSwitch
                        id={`inline-ep-inherits-${field.id}`}
                        checked={row.inheritsMonitorDefaults}
                        ariaLabel={`Inline endpoint ${index + 1} inherits monitor defaults`}
                        onCheckedChange={(checked) => {
                          setValue(`endpoints.${index}.inheritsMonitorDefaults`, checked, {
                            shouldDirty: true,
                          });
                          onDirtyStateChange(true);
                        }}
                      />
                    </div>

                    <div className="grid grid-cols-1 gap-sm sm:grid-cols-3">
                      <div>
                        <FieldLabel htmlFor={`inline-ep-interval-${field.id}`}>
                          Interval (seconds)
                        </FieldLabel>
                        <Input
                          id={`inline-ep-interval-${field.id}`}
                          type="number"
                          min={60}
                          hasError={Boolean(rowErrors?.intervalSeconds)}
                          className="tabular-telemetry"
                          placeholder={
                            row.wasInheritingInterval && isExistingRow
                              ? 'Inherits monitor default'
                              : row.inheritsMonitorDefaults
                                ? 'Inherit (or override)'
                                : '60'
                          }
                          {...register(`endpoints.${index}.intervalSeconds`, {
                            onChange: () => onDirtyStateChange(true),
                          })}
                        />
                        <FieldError message={rowErrors?.intervalSeconds?.message} />
                      </div>

                      <div>
                        <FieldLabel htmlFor={`inline-ep-timeout-${field.id}`}>
                          Timeout (ms)
                        </FieldLabel>
                        <Input
                          id={`inline-ep-timeout-${field.id}`}
                          type="number"
                          min={100}
                          max={60000}
                          hasError={Boolean(rowErrors?.timeoutMs)}
                          className="tabular-telemetry"
                          placeholder={
                            row.wasInheritingTimeout && isExistingRow
                              ? 'Inherits monitor default'
                              : row.inheritsMonitorDefaults
                                ? 'Inherit (or override)'
                                : '5000'
                          }
                          {...register(`endpoints.${index}.timeoutMs`, {
                            onChange: () => onDirtyStateChange(true),
                          })}
                        />
                        <FieldError message={rowErrors?.timeoutMs?.message} />
                      </div>

                      <div>
                        <FieldLabel htmlFor={`inline-ep-status-${field.id}`} required>
                          Expected Status Code
                        </FieldLabel>
                        <Input
                          id={`inline-ep-status-${field.id}`}
                          type="number"
                          min={100}
                          max={599}
                          hasError={Boolean(rowErrors?.expectedStatusCode)}
                          className="tabular-telemetry"
                          {...register(`endpoints.${index}.expectedStatusCode`, {
                            onChange: () => onDirtyStateChange(true),
                          })}
                        />
                        <FieldError message={rowErrors?.expectedStatusCode?.message} />
                      </div>

                      <div>
                        <FieldLabel htmlFor={`inline-ep-latency-${field.id}`}>
                          Expected Latency (ms)
                        </FieldLabel>
                        <Input
                          id={`inline-ep-latency-${field.id}`}
                          type="number"
                          min={1}
                          hasError={Boolean(rowErrors?.expectedResponseTimeMs)}
                          className="tabular-telemetry"
                          placeholder="Optional"
                          {...register(`endpoints.${index}.expectedResponseTimeMs`, {
                            onChange: () => onDirtyStateChange(true),
                          })}
                        />
                        <FieldError message={rowErrors?.expectedResponseTimeMs?.message} />
                      </div>

                      <div>
                        <FieldLabel htmlFor={`inline-ep-failure-${field.id}`} required>
                          Failure Threshold
                        </FieldLabel>
                        <Input
                          id={`inline-ep-failure-${field.id}`}
                          type="number"
                          min={1}
                          hasError={Boolean(rowErrors?.failureThreshold)}
                          className="tabular-telemetry"
                          {...register(`endpoints.${index}.failureThreshold`, {
                            onChange: () => onDirtyStateChange(true),
                          })}
                        />
                        <FieldError message={rowErrors?.failureThreshold?.message} />
                      </div>

                      <div>
                        <FieldLabel htmlFor={`inline-ep-recovery-${field.id}`} required>
                          Recovery Threshold
                        </FieldLabel>
                        <Input
                          id={`inline-ep-recovery-${field.id}`}
                          type="number"
                          min={1}
                          hasError={Boolean(rowErrors?.recoveryThreshold)}
                          className="tabular-telemetry"
                          {...register(`endpoints.${index}.recoveryThreshold`, {
                            onChange: () => onDirtyStateChange(true),
                          })}
                        />
                        <FieldError message={rowErrors?.recoveryThreshold?.message} />
                      </div>
                    </div>

                    <div className="flex items-center justify-between gap-sm">
                      <label
                        htmlFor={`inline-ep-active-${field.id}`}
                        className="text-[12px] font-semibold text-ink"
                      >
                        Endpoint Active
                      </label>
                      <RadixSwitch
                        id={`inline-ep-active-${field.id}`}
                        checked={row.isActive}
                        ariaLabel={`Inline endpoint ${index + 1} active`}
                        onCheckedChange={(checked) => {
                          setValue(`endpoints.${index}.isActive`, checked, {
                            shouldDirty: true,
                          });
                          onDirtyStateChange(true);
                        }}
                      />
                    </div>
                  </div>
                );
              })
            )}
          </div>
        )}
      </section>
    </form>
  );
}

export function MonitorFormDialog({
  open,
  onOpenChange,
  monitor = null,
  onSuccess,
}: MonitorFormDialogProps) {
  const [isDirty, setIsDirty] = useState(false);
  const [isPending, setIsPending] = useState(false);

  const isEditMode = Boolean(monitor);
  const title = isEditMode && monitor ? `Edit Monitor: ${monitor.name}` : 'Create Monitor';

  const handleOpenChange = (nextOpen: boolean) => {
    if (!nextOpen) {
      setIsDirty(false);
      setIsPending(false);
    }
    onOpenChange(nextOpen);
  };

  return (
    <ModalDialog
      open={open}
      onOpenChange={handleOpenChange}
      title={title}
      description="Configure parent monitor base URL, shared schedule/header/auth defaults, and optional inline endpoints."
      isDirty={isDirty}
      className="max-w-[780px]"
      footer={({ requestClose }) => (
        <>
          <Button
            variant="secondary"
            disabled={isPending}
            onClick={requestClose}
          >
            Close Dialog
          </Button>
          <Button
            type="submit"
            form={MONITOR_FORM_ID}
            variant="primary"
            isLoading={isPending}
            disabled={isPending}
          >
            {isEditMode ? 'Update Monitor' : 'Create Monitor'}
          </Button>
        </>
      )}
    >
      {open && (
        <MonitorFormBody
          key={monitor?.id ?? 'new'}
          monitor={monitor}
          onClose={() => handleOpenChange(false)}
          onDirtyStateChange={setIsDirty}
          onPendingChange={setIsPending}
          onSuccess={onSuccess}
        />
      )}
    </ModalDialog>
  );
}
