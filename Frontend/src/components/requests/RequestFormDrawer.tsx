import { useState } from 'react';
import { useForm, useWatch } from 'react-hook-form';
import { useMutation, useQueryClient } from '@tanstack/react-query';
import {
  MAX_REQUEST_TIMEOUT_WORKER_MS,
  type CreateMonitorRequestDto,
  type HttpMethod,
  type MonitorRequestResponse,
  type MonitorResponse,
  type UpdateMonitorRequestDto,
} from '../../types/monitor';
import {
  createMonitorRequest,
  monitorRequestKeys,
  updateMonitorRequest,
} from '../../api/monitorRequests';
import { ApiError } from '../../lib/apiClient';
import { computeQuota } from '../../lib/schedule';
import { MonitorRequestFormSchema, normalizeRelativePath } from '../../lib/validators';
import { Alert } from '../ui/Surface';
import {
  Button,
  FieldError,
  FieldLabel,
  Input,
  RadixSelect,
  RadixSwitch,
} from '../ui/FormControls';
import { SlideDrawer } from '../ui/Dialog';
import { NonIdempotentBanner } from '../ui/StatusBadges';
import {
  createInitialRequestConfigDraft,
  RequestConfigEditor,
  validateRequestConfigDraft,
  type RequestConfigDraft,
} from './RequestConfigEditor';

export interface RequestFormDrawerProps {
  open: boolean;
  onOpenChange: (open: boolean) => void;
  monitor: MonitorResponse;
  initialRequest?: MonitorRequestResponse | null;
  onSuccess?: (saved: MonitorRequestResponse) => void;
}

interface RequestFormValues {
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

const HTTP_METHOD_OPTIONS: Array<{ value: HttpMethod; label: string }> = [
  { value: 'GET', label: 'GET' },
  { value: 'HEAD', label: 'HEAD' },
  { value: 'OPTIONS', label: 'OPTIONS' },
  { value: 'POST', label: 'POST' },
  { value: 'PUT', label: 'PUT' },
  { value: 'DELETE', label: 'DELETE' },
  { value: 'PATCH', label: 'PATCH' },
];

const FORM_ID = 'request-form-drawer-form';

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

function buildInitialFormValues(initialRequest?: MonitorRequestResponse | null): RequestFormValues {
  if (!initialRequest) {
    return {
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

  const normalizedMethod = String(initialRequest.requestMethod || 'GET').toUpperCase() as HttpMethod;

  return {
    name: initialRequest.name,
    path: initialRequest.path,
    requestMethod: normalizedMethod,
    inheritsMonitorDefaults: initialRequest.inheritsMonitorDefaults,
    intervalSeconds: initialRequest.inheritsDefaultInterval
      ? ''
      : String(initialRequest.intervalSeconds),
    timeoutMs: initialRequest.inheritsDefaultTimeout ? '' : String(initialRequest.timeoutMs),
    expectedStatusCode: String(initialRequest.expectedStatusCode),
    expectedResponseTimeMs:
      initialRequest.expectedResponseTimeMs != null
        ? String(initialRequest.expectedResponseTimeMs)
        : '',
    failureThreshold: String(initialRequest.failureThreshold),
    recoveryThreshold: String(initialRequest.recoveryThreshold),
    isActive: initialRequest.isActive,
  };
}

interface RequestFormBodyProps {
  monitor: MonitorResponse;
  initialRequest: MonitorRequestResponse | null;
  onClose: () => void;
  onDirtyStateChange: (dirty: boolean) => void;
  onPendingChange: (pending: boolean) => void;
  onSuccess?: (saved: MonitorRequestResponse) => void;
}

function RequestFormBody({
  monitor,
  initialRequest,
  onClose,
  onDirtyStateChange,
  onPendingChange,
  onSuccess,
}: RequestFormBodyProps) {
  const isEditMode = Boolean(initialRequest);
  const queryClient = useQueryClient();

  const [isRequestConfigDirty, setIsRequestConfigDirty] = useState<boolean>(!isEditMode);
  const [requestConfigDraft, setRequestConfigDraft] = useState<RequestConfigDraft>(() =>
    createInitialRequestConfigDraft(initialRequest?.requestConfig ?? null),
  );
  const [requestConfigErrors, setRequestConfigErrors] = useState<Record<string, string>>({});
  const [submitError, setSubmitError] = useState<string | null>(null);

  const {
    control,
    register,
    setValue,
    setError,
    handleSubmit,
    formState: { errors, isDirty: isFormFieldsDirty },
  } = useForm<RequestFormValues>({
    defaultValues: buildInitialFormValues(initialRequest),
  });

  const watchedMethod = useWatch({ control, name: 'requestMethod' });
  const watchedPath = useWatch({ control, name: 'path' });
  const watchedInheritsDefaults = useWatch({ control, name: 'inheritsMonitorDefaults' });
  const watchedTimeoutMs = useWatch({ control, name: 'timeoutMs' });
  const watchedIsActive = useWatch({ control, name: 'isActive' });

  const pathResult = normalizeRelativePath(watchedPath);
  const resolvedPreviewPath = pathResult.ok ? pathResult.normalized : watchedPath.trim() || '/';

  const parsedTimeout = parseOptionalInt(watchedTimeoutMs);
  const effectiveTimeoutPreview =
    watchedTimeoutMs.trim() !== '' && Number.isFinite(parsedTimeout)
      ? parsedTimeout
      : watchedInheritsDefaults
        ? (monitor.defaultTimeoutMs ?? 5000)
        : null;
  const showTimeoutClampHint =
    effectiveTimeoutPreview !== null &&
    Number.isFinite(effectiveTimeoutPreview) &&
    effectiveTimeoutPreview > MAX_REQUEST_TIMEOUT_WORKER_MS;

  const showInheritSnapWarning =
    isEditMode &&
    initialRequest !== null &&
    !initialRequest.inheritsMonitorDefaults &&
    watchedInheritsDefaults;

  const showExpectedResponseTimeEditWarning =
    isEditMode &&
    initialRequest !== null &&
    initialRequest.expectedResponseTimeMs !== null;

  const mutation = useMutation({
    mutationFn: async (payload: {
      createDto?: CreateMonitorRequestDto;
      updateDto?: UpdateMonitorRequestDto;
    }) => {
      if (isEditMode && initialRequest && payload.updateDto) {
        return updateMonitorRequest(monitor.id, initialRequest.id, payload.updateDto);
      }
      if (payload.createDto) {
        return createMonitorRequest(monitor.id, payload.createDto);
      }
      throw new Error('Missing request payload');
    },
    onSettled: () => {
      onPendingChange(false);
    },
    onSuccess: async (saved) => {
      await Promise.all([
        queryClient.invalidateQueries({ queryKey: ['monitors'] }),
        queryClient.invalidateQueries({ queryKey: ['monitors', monitor.id] }),
        queryClient.invalidateQueries({ queryKey: monitorRequestKeys.list(monitor.id) }),
        ...(isEditMode && initialRequest
          ? [
              queryClient.invalidateQueries({
                queryKey: monitorRequestKeys.detail(monitor.id, initialRequest.id),
              }),
            ]
          : []),
      ]);
      onSuccess?.(saved);
      onClose();
    },
    onError: (err) => {
      if (err instanceof ApiError) {
        if (err.status === 409) {
          const quota = computeQuota(monitor.endpoints?.length ?? 0);
          setSubmitError(
            `Per-monitor endpoint limit reached (${quota.endpointCount} / ${quota.displayQuota} configured). Delete an unused endpoint or create a separate parent monitor to add more checks.`,
          );
          return;
        }

        const nextConfigErrors: Record<string, string> = {};
        let mappedFieldCount = 0;

        for (const fieldErr of err.fieldErrors) {
          if (fieldErr.field.startsWith('requestConfig.')) {
            const subPath = fieldErr.field
              .slice('requestConfig.'.length)
              .replace(/\[(\d+)\]/g, '.$1');
            nextConfigErrors[subPath] = fieldErr.message;
            mappedFieldCount += 1;
          } else if (
            fieldErr.field === 'name' ||
            fieldErr.field === 'path' ||
            fieldErr.field === 'requestMethod' ||
            fieldErr.field === 'intervalSeconds' ||
            fieldErr.field === 'timeoutMs' ||
            fieldErr.field === 'expectedStatusCode' ||
            fieldErr.field === 'expectedResponseTimeMs' ||
            fieldErr.field === 'failureThreshold' ||
            fieldErr.field === 'recoveryThreshold'
          ) {
            setError(fieldErr.field, { message: fieldErr.message });
            mappedFieldCount += 1;
          }
        }

        if (Object.keys(nextConfigErrors).length > 0) {
          setRequestConfigErrors(nextConfigErrors);
        }

        if (err.status === 400 || err.status === 422) {
          if (mappedFieldCount > 0) {
            const baseMsg = `Validation failed on ${mappedFieldCount} field(s). Correct the highlighted fields below—ensure URLs omit fragments and private hosts, literal '********' placeholders are replaced, and monitor defaults exclude body or assertions.`;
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

  const handleRequestConfigDirtyChange = (nextDirty: boolean) => {
    setIsRequestConfigDirty(nextDirty);
    setRequestConfigErrors({});
    onDirtyStateChange(isFormFieldsDirty || (isEditMode && nextDirty));
  };

  const handleRequestConfigDraftChange = (nextDraft: RequestConfigDraft) => {
    setRequestConfigDraft(nextDraft);
    setRequestConfigErrors({});
    onDirtyStateChange(true);
  };

  const onSubmit = (values: RequestFormValues) => {
    if (mutation.isPending) {
      return;
    }
    setSubmitError(null);
    setRequestConfigErrors({});

    const parsedInterval = parseOptionalInt(values.intervalSeconds);
    const parsedTimeoutVal = parseOptionalInt(values.timeoutMs);
    const parsedStatusCode = parseOptionalInt(values.expectedStatusCode);
    const parsedResponseTime = parseOptionalInt(values.expectedResponseTimeMs);
    const parsedFailure = parseOptionalInt(values.failureThreshold);
    const parsedRecovery = parseOptionalInt(values.recoveryThreshold);

    const candidateFields = {
      name: values.name,
      path: values.path,
      requestMethod: values.requestMethod,
      intervalSeconds: parsedInterval,
      timeoutMs: parsedTimeoutVal,
      expectedStatusCode: parsedStatusCode ?? Number.NaN,
      expectedResponseTimeMs: parsedResponseTime,
      failureThreshold: parsedFailure ?? Number.NaN,
      recoveryThreshold: parsedRecovery ?? Number.NaN,
      isActive: values.isActive,
      inheritsMonitorDefaults: values.inheritsMonitorDefaults,
      requestConfig: null,
    };

    const formValidation = MonitorRequestFormSchema.safeParse(candidateFields);
    let hasError = false;

    if (!formValidation.success) {
      hasError = true;
      for (const issue of formValidation.error.issues) {
        const field = issue.path[0];
        if (
          field === 'name' ||
          field === 'path' ||
          field === 'requestMethod' ||
          field === 'intervalSeconds' ||
          field === 'timeoutMs' ||
          field === 'expectedStatusCode' ||
          field === 'expectedResponseTimeMs' ||
          field === 'failureThreshold' ||
          field === 'recoveryThreshold'
        ) {
          setError(field, { message: issue.message });
        }
      }
    }

    if (!values.inheritsMonitorDefaults && parsedInterval === null) {
      hasError = true;
      setError('intervalSeconds', {
        message: 'intervalSeconds is required when inheritsMonitorDefaults is disabled',
      });
    }
    if (!values.inheritsMonitorDefaults && parsedTimeoutVal === null) {
      hasError = true;
      setError('timeoutMs', {
        message: 'timeoutMs is required when inheritsMonitorDefaults is disabled',
      });
    }

    let builtRequestConfig = undefined;
    if (!isEditMode || isRequestConfigDirty) {
      const configResult = validateRequestConfigDraft(requestConfigDraft, 'request', {
        requestMethod: values.requestMethod,
      });
      if (!configResult.ok) {
        hasError = true;
        setRequestConfigErrors(configResult.errors);
      } else {
        builtRequestConfig = configResult.input;
      }
    }

    if (hasError) {
      setSubmitError(
        'Validation failed on highlighted field(s). Correct the highlighted fields below—ensure URLs omit fragments and private hosts, literal \'********\' placeholders are replaced, and monitor defaults exclude body or assertions.',
      );
      return;
    }

    const normalizedPathRes = normalizeRelativePath(values.path);
    const normalizedPath = normalizedPathRes.ok ? normalizedPathRes.normalized : '/';

    onPendingChange(true);

    if (isEditMode && initialRequest) {
      const updateDto: UpdateMonitorRequestDto = {
        name: values.name.trim(),
        path: normalizedPath,
        requestMethod: values.requestMethod,
        inheritsMonitorDefaults: values.inheritsMonitorDefaults,
        intervalSeconds: parsedInterval,
        timeoutMs: parsedTimeoutVal,
        expectedStatusCode: parsedStatusCode ?? 200,
        ...(parsedResponseTime !== null ? { expectedResponseTimeMs: parsedResponseTime } : {}),
        failureThreshold: parsedFailure ?? 3,
        recoveryThreshold: parsedRecovery ?? 2,
        isActive: values.isActive,
        ...(isRequestConfigDirty ? { requestConfig: builtRequestConfig } : {}),
      };
      mutation.mutate({ updateDto });
    } else {
      const createDto: CreateMonitorRequestDto = {
        name: values.name.trim(),
        path: normalizedPath,
        requestMethod: values.requestMethod,
        inheritsMonitorDefaults: values.inheritsMonitorDefaults,
        ...(parsedInterval !== null ? { intervalSeconds: parsedInterval } : {}),
        ...(parsedTimeoutVal !== null ? { timeoutMs: parsedTimeoutVal } : {}),
        expectedStatusCode: parsedStatusCode ?? 200,
        ...(parsedResponseTime !== null ? { expectedResponseTimeMs: parsedResponseTime } : {}),
        failureThreshold: parsedFailure ?? 3,
        recoveryThreshold: parsedRecovery ?? 2,
        isActive: values.isActive,
        requestConfig: builtRequestConfig,
      };
      mutation.mutate({ createDto });
    }
  };

  return (
    <form
      id={FORM_ID}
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

      <div className="grid grid-cols-1 gap-md sm:grid-cols-2">
        <div className="sm:col-span-2">
          <FieldLabel htmlFor="endpoint-name" required>
            Endpoint Name
          </FieldLabel>
          <Input
            id="endpoint-name"
            maxLength={255}
            hasError={Boolean(errors.name)}
            placeholder="e.g. Health Check"
            {...register('name', {
              onChange: () => onDirtyStateChange(true),
            })}
          />
          <FieldError message={errors.name?.message} />
        </div>

        <div>
          <FieldLabel htmlFor="endpoint-method" required>
            HTTP Method
          </FieldLabel>
          <RadixSelect
            id="endpoint-method"
            ariaLabel="HTTP Method"
            value={watchedMethod}
            options={HTTP_METHOD_OPTIONS}
            onValueChange={(nextMethod) => {
              setValue('requestMethod', nextMethod as HttpMethod, { shouldDirty: true });
              onDirtyStateChange(true);
            }}
          />
          <FieldError message={errors.requestMethod?.message} />
        </div>

        <div>
          <FieldLabel htmlFor="endpoint-path">Relative Path</FieldLabel>
          <Input
            id="endpoint-path"
            maxLength={2048}
            hasError={Boolean(errors.path)}
            className="tabular-telemetry"
            placeholder="/v1/health"
            {...register('path', {
              onChange: () => onDirtyStateChange(true),
            })}
          />
          <p className="tabular-telemetry mt-xs break-all text-[12px] text-muted">
            Resolved target: {monitor.url}
            {resolvedPreviewPath}
          </p>
          <FieldError message={errors.path?.message} />
        </div>
      </div>

      <NonIdempotentBanner method={watchedMethod} />

      <div className="space-y-sm rounded-2xl border border-border bg-well p-md">
        <div className="flex items-start gap-sm">
          <input
            id="endpoint-inherits-defaults"
            type="checkbox"
            className="mt-1 h-4 w-4 cursor-pointer rounded border-border accent-primary"
            {...register('inheritsMonitorDefaults', {
              onChange: () => onDirtyStateChange(true),
            })}
          />
          <div>
            <label
              htmlFor="endpoint-inherits-defaults"
              className="text-[14px] font-semibold text-ink cursor-pointer"
            >
              Inherit Monitor Defaults
            </label>
            <p className="text-[12px] font-normal text-muted">
              Omitted intervalSeconds and timeoutMs inherit monitor defaults (
              {monitor.defaultIntervalSeconds ?? 60}s / {monitor.defaultTimeoutMs ?? 5000}ms fallback)
              and merge parent defaultRequestConfig headers/auth.
            </p>
          </div>
        </div>

        {showInheritSnapWarning && (
          <Alert tone="warning">
            Enabling inheritance snaps blank intervalSeconds or timeoutMs back to monitor defaults (
            {monitor.defaultIntervalSeconds ?? 60}s / {monitor.defaultTimeoutMs ?? 5000}ms).
          </Alert>
        )}
      </div>

      <div className="grid grid-cols-1 gap-md sm:grid-cols-2">
        <div>
          <FieldLabel htmlFor="endpoint-interval" required={!watchedInheritsDefaults}>
            Interval (seconds, min 60)
          </FieldLabel>
          <Input
            id="endpoint-interval"
            type="number"
            min={60}
            hasError={Boolean(errors.intervalSeconds)}
            className="tabular-telemetry"
            placeholder={
              watchedInheritsDefaults
                ? `Inherited (${monitor.defaultIntervalSeconds ?? 60}s)`
                : '60'
            }
            {...register('intervalSeconds', {
              onChange: () => onDirtyStateChange(true),
            })}
          />
          <FieldError message={errors.intervalSeconds?.message} />
        </div>

        <div>
          <FieldLabel htmlFor="endpoint-timeout" required={!watchedInheritsDefaults}>
            Timeout (ms, 100..60000)
          </FieldLabel>
          <Input
            id="endpoint-timeout"
            type="number"
            min={100}
            max={60000}
            hasError={Boolean(errors.timeoutMs)}
            className="tabular-telemetry"
            placeholder={
              watchedInheritsDefaults
                ? `Inherited (${monitor.defaultTimeoutMs ?? 5000} ms)`
                : '5000'
            }
            {...register('timeoutMs', {
              onChange: () => onDirtyStateChange(true),
            })}
          />
          {showTimeoutClampHint && (
            <p className="mt-xs text-[12px] font-semibold text-amber-ink">
              Workers cap per-check HTTP timeouts at 30,000 ms.
            </p>
          )}
          <FieldError message={errors.timeoutMs?.message} />
        </div>

        <div>
          <FieldLabel htmlFor="endpoint-expected-status" required>
            Expected Status Code (100..599)
          </FieldLabel>
          <Input
            id="endpoint-expected-status"
            type="number"
            min={100}
            max={599}
            hasError={Boolean(errors.expectedStatusCode)}
            className="tabular-telemetry"
            {...register('expectedStatusCode', {
              onChange: () => onDirtyStateChange(true),
            })}
          />
          <FieldError message={errors.expectedStatusCode?.message} />
        </div>

        <div>
          <FieldLabel htmlFor="endpoint-expected-latency">
            Expected Response Time (ms, optional)
          </FieldLabel>
          <Input
            id="endpoint-expected-latency"
            type="number"
            min={1}
            hasError={Boolean(errors.expectedResponseTimeMs)}
            className="tabular-telemetry"
            placeholder="Optional latency cap in ms"
            {...register('expectedResponseTimeMs', {
              onChange: () => onDirtyStateChange(true),
            })}
          />
          <FieldError message={errors.expectedResponseTimeMs?.message} />
        </div>

        {showExpectedResponseTimeEditWarning && (
          <div className="sm:col-span-2">
            <Alert tone="warning">
              Backend PUT ignores null for expectedResponseTimeMs; enter a new threshold (ms) to
              update, or recreate the endpoint to remove the latency threshold.
            </Alert>
          </div>
        )}

        <div>
          <FieldLabel htmlFor="endpoint-failure-threshold" required>
            Failure Threshold (min 1)
          </FieldLabel>
          <Input
            id="endpoint-failure-threshold"
            type="number"
            min={1}
            hasError={Boolean(errors.failureThreshold)}
            className="tabular-telemetry"
            {...register('failureThreshold', {
              onChange: () => onDirtyStateChange(true),
            })}
          />
          <FieldError message={errors.failureThreshold?.message} />
        </div>

        <div>
          <FieldLabel htmlFor="endpoint-recovery-threshold" required>
            Recovery Threshold (min 1)
          </FieldLabel>
          <Input
            id="endpoint-recovery-threshold"
            type="number"
            min={1}
            hasError={Boolean(errors.recoveryThreshold)}
            className="tabular-telemetry"
            {...register('recoveryThreshold', {
              onChange: () => onDirtyStateChange(true),
            })}
          />
          <FieldError message={errors.recoveryThreshold?.message} />
        </div>
      </div>

      <div className="flex items-center justify-between rounded border border-border bg-canvas px-md py-sm">
        <div>
          <p className="text-[14px] font-semibold text-ink">Endpoint Scheduling Active</p>
          <p className="text-[12px] font-normal text-muted">
            Effective scheduling requires both parent monitor and child endpoint to be active.
          </p>
        </div>
        <RadixSwitch
          id="endpoint-active-switch"
          checked={watchedIsActive}
          ariaLabel="Endpoint active toggle"
          onCheckedChange={(checked) => {
            setValue('isActive', checked, { shouldDirty: true });
            onDirtyStateChange(true);
          }}
        />
      </div>

      <RequestConfigEditor
        mode="request"
        initialView={initialRequest?.requestConfig ?? null}
        requestMethod={watchedMethod}
        isEditMode={isEditMode}
        isDirty={isRequestConfigDirty}
        onDirtyChange={handleRequestConfigDirtyChange}
        value={requestConfigDraft}
        onChange={handleRequestConfigDraftChange}
        errors={requestConfigErrors}
        inheritsMonitorDefaults={watchedInheritsDefaults}
        parentDefaults={monitor.defaultRequestConfig ?? null}
      />
    </form>
  );
}

export function RequestFormDrawer({
  open,
  onOpenChange,
  monitor,
  initialRequest = null,
  onSuccess,
}: RequestFormDrawerProps) {
  const [isDirty, setIsDirty] = useState(false);
  const [isPending, setIsPending] = useState(false);

  const isEditMode = Boolean(initialRequest);
  const title = isEditMode && initialRequest
    ? `Edit Endpoint: ${initialRequest.name}`
    : 'Add Endpoint';

  const handleOpenChange = (nextOpen: boolean) => {
    if (!nextOpen) {
      setIsDirty(false);
      setIsPending(false);
    }
    onOpenChange(nextOpen);
  };

  return (
    <SlideDrawer
      open={open}
      onOpenChange={handleOpenChange}
      title={title}
      description={`Configure scheduled HTTP endpoint checks under ${monitor.name}`}
      isDirty={isDirty}
      className="max-w-[740px]"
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
            form={FORM_ID}
            variant="primary"
            isLoading={isPending}
            disabled={isPending}
          >
            {isEditMode ? 'Save Endpoint Changes' : 'Add Endpoint'}
          </Button>
        </>
      )}
    >
      {open && (
        <RequestFormBody
          key={initialRequest?.id ?? 'new'}
          monitor={monitor}
          initialRequest={initialRequest}
          onClose={() => handleOpenChange(false)}
          onDirtyStateChange={setIsDirty}
          onPendingChange={setIsPending}
          onSuccess={onSuccess}
        />
      )}
    </SlideDrawer>
  );
}
