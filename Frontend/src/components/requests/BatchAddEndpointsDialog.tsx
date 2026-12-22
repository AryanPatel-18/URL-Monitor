import { useState } from 'react';
import { useFieldArray, useForm, useWatch } from 'react-hook-form';
import { useMutation, useQueryClient } from '@tanstack/react-query';
import { Plus, Trash2 } from 'lucide-react';
import {
  MAX_REQUEST_TIMEOUT_WORKER_MS,
  type CreateMonitorRequestDto,
  type HttpMethod,
  type MonitorRequestResponse,
  type MonitorResponse,
} from '../../types/monitor';
import { createMonitorRequestsBatch, monitorRequestKeys } from '../../api/monitorRequests';
import { ApiError } from '../../lib/apiClient';
import { computeQuota, isNonIdempotentMethod } from '../../lib/schedule';
import { BatchEndpointsSchema, normalizeRelativePath } from '../../lib/validators';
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
import { NonIdempotentBanner } from '../ui/StatusBadges';

export interface BatchAddEndpointsDialogProps {
  open: boolean;
  onOpenChange: (open: boolean) => void;
  monitor: MonitorResponse;
  existingEndpoints?: MonitorRequestResponse[];
  onSuccess?: (created: MonitorRequestResponse[]) => void;
}

interface BatchEndpointRowValues {
  name: string;
  path: string;
  requestMethod: HttpMethod;
  inheritsMonitorDefaults: boolean;
  intervalSeconds: string;
  timeoutMs: string;
  expectedStatusCode: string;
  failureThreshold: string;
  recoveryThreshold: string;
  isActive: boolean;
}

interface BatchFormValues {
  endpoints: BatchEndpointRowValues[];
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

const BATCH_FORM_ID = 'batch-add-endpoints-form';

function createEmptyRow(): BatchEndpointRowValues {
  return {
    name: '',
    path: '/',
    requestMethod: 'GET',
    inheritsMonitorDefaults: true,
    intervalSeconds: '',
    timeoutMs: '',
    expectedStatusCode: '200',
    failureThreshold: '3',
    recoveryThreshold: '2',
    isActive: true,
  };
}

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

interface BatchDialogBodyProps {
  monitor: MonitorResponse;
  existingEndpoints: MonitorRequestResponse[];
  onClose: () => void;
  onDirtyStateChange: (dirty: boolean) => void;
  onPendingChange: (pending: boolean) => void;
  onSuccess?: (created: MonitorRequestResponse[]) => void;
}

function BatchDialogBody({
  monitor,
  existingEndpoints,
  onClose,
  onDirtyStateChange,
  onPendingChange,
  onSuccess,
}: BatchDialogBodyProps) {
  const queryClient = useQueryClient();
  const [submitError, setSubmitError] = useState<string | null>(null);

  const {
    control,
    register,
    setValue,
    setError,
    clearErrors,
    handleSubmit,
    formState: { errors },
  } = useForm<BatchFormValues>({
    defaultValues: {
      endpoints: [createEmptyRow()],
    },
  });

  const { fields, append, remove } = useFieldArray({
    control,
    name: 'endpoints',
  });

  const watchedRows = useWatch({ control, name: 'endpoints' }) ?? [];
  const existingCount = existingEndpoints.length;
  const projectedTotal = existingCount + watchedRows.length;
  const quota = computeQuota(projectedTotal);
  const exceedsQuota = projectedTotal > quota.configuredLimit;

  const firstNonIdempotentMethod =
    watchedRows.find((row) => isNonIdempotentMethod(row.requestMethod))?.requestMethod ?? null;

  const mutation = useMutation({
    mutationFn: (endpoints: CreateMonitorRequestDto[]) =>
      createMonitorRequestsBatch(monitor.id, { endpoints }),
    onSettled: () => {
      onPendingChange(false);
    },
    onSuccess: async (created) => {
      await Promise.all([
        queryClient.invalidateQueries({ queryKey: ['monitors'] }),
        queryClient.invalidateQueries({ queryKey: ['monitors', monitor.id] }),
        queryClient.invalidateQueries({ queryKey: monitorRequestKeys.list(monitor.id) }),
      ]);
      onSuccess?.(created);
      onClose();
    },
    onError: (err) => {
      if (err instanceof ApiError) {
        if (err.status === 409) {
          const currentQuota = computeQuota(existingCount);
          setSubmitError(
            `Per-monitor endpoint limit reached (${currentQuota.endpointCount} / ${currentQuota.displayQuota} configured). Delete an unused endpoint or create a separate parent monitor to add more checks.`,
          );
          return;
        }
        if (err.status === 400 || err.status === 422) {
          let mappedCount = 0;
          for (const fieldErr of err.fieldErrors) {
            const match = /^endpoints\[(\d+)\]\.(.+)$/.exec(fieldErr.field);
            if (match) {
              const rowIdx = Number(match[1]);
              const subField = match[2] as keyof BatchEndpointRowValues;
              setError(`endpoints.${rowIdx}.${subField}`, { message: fieldErr.message });
              mappedCount += 1;
            }
          }
          if (mappedCount > 0) {
            const baseMsg = `Validation failed on ${mappedCount} field(s). Correct the highlighted fields below.`;
            const hasDetail =
              err.message &&
              err.message !== 'Validation failed' &&
              err.message !== 'Constraint violation';
            setSubmitError(hasDetail ? `${baseMsg} (${err.message})` : baseMsg);
          } else {
            setSubmitError(err.message || 'Validation failed. Correct the highlighted fields below.');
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

  const onSubmit = (values: BatchFormValues) => {
    if (mutation.isPending) {
      return;
    }
    setSubmitError(null);
    clearErrors();

    const parsedCandidate = values.endpoints.map((row) => ({
      name: row.name,
      path: row.path,
      requestMethod: row.requestMethod,
      intervalSeconds: parseOptionalInt(row.intervalSeconds),
      timeoutMs: parseOptionalInt(row.timeoutMs),
      expectedStatusCode: parseOptionalInt(row.expectedStatusCode) ?? Number.NaN,
      expectedResponseTimeMs: null,
      failureThreshold: parseOptionalInt(row.failureThreshold) ?? Number.NaN,
      recoveryThreshold: parseOptionalInt(row.recoveryThreshold) ?? Number.NaN,
      isActive: row.isActive,
      inheritsMonitorDefaults: row.inheritsMonitorDefaults,
      requestConfig: null,
    }));

    let hasError = false;

    const schemaResult = BatchEndpointsSchema.safeParse({ endpoints: parsedCandidate });
    if (!schemaResult.success) {
      hasError = true;
      for (const issue of schemaResult.error.issues) {
        if (issue.path[0] === 'endpoints' && typeof issue.path[1] === 'number') {
          const rowIdx = issue.path[1];
          const subField = issue.path[2];
          if (typeof subField === 'string') {
            setError(`endpoints.${rowIdx}.${subField as keyof BatchEndpointRowValues}`, {
              message: issue.message,
            });
          }
        }
      }
    }

    const existingKeys = new Set(
      existingEndpoints.map((ep) => {
        const pathRes = normalizeRelativePath(ep.path);
        const normPath = pathRes.ok ? pathRes.normalized : ep.path.trim();
        return `${String(ep.requestMethod).trim().toUpperCase()}::${normPath}`;
      }),
    );

    values.endpoints.forEach((row, idx) => {
      const pathRes = normalizeRelativePath(row.path);
      const normPath = pathRes.ok ? pathRes.normalized : row.path.trim();
      const normMethod = row.requestMethod.trim().toUpperCase();
      const key = `${normMethod}::${normPath}`;
      if (existingKeys.has(key)) {
        hasError = true;
        setError(`endpoints.${idx}.path`, {
          message: `Duplicate endpoint (${normMethod} ${normPath}) already exists on this monitor`,
        });
      }

      const intervalVal = parseOptionalInt(row.intervalSeconds);
      const timeoutVal = parseOptionalInt(row.timeoutMs);
      if (!row.inheritsMonitorDefaults && intervalVal === null) {
        hasError = true;
        setError(`endpoints.${idx}.intervalSeconds`, {
          message: 'intervalSeconds is required when inheritsMonitorDefaults is disabled',
        });
      }
      if (!row.inheritsMonitorDefaults && timeoutVal === null) {
        hasError = true;
        setError(`endpoints.${idx}.timeoutMs`, {
          message: 'timeoutMs is required when inheritsMonitorDefaults is disabled',
        });
      }
    });

    if (hasError) {
      setSubmitError(
        'Validation failed on highlighted field(s). Resolve duplicate endpoints or invalid bounds before submitting.',
      );
      return;
    }

    const dtoEndpoints: CreateMonitorRequestDto[] = values.endpoints.map((row) => {
      const pathRes = normalizeRelativePath(row.path);
      const normPath = pathRes.ok ? pathRes.normalized : '/';
      const intervalVal = parseOptionalInt(row.intervalSeconds);
      const timeoutVal = parseOptionalInt(row.timeoutMs);
      const statusVal = parseOptionalInt(row.expectedStatusCode) ?? 200;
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
        failureThreshold: failVal,
        recoveryThreshold: recVal,
        isActive: row.isActive,
      };
    });

    onPendingChange(true);
    mutation.mutate(dtoEndpoints);
  };

  return (
    <form
      id={BATCH_FORM_ID}
      onSubmit={(e) => {
        if (mutation.isPending) {
          e.preventDefault();
          return;
        }
        onDirtyStateChange(true);
        void handleSubmit(onSubmit)(e);
      }}
      noValidate
      className="space-y-md"
    >
      <div className="flex flex-wrap items-center justify-between gap-sm rounded border border-border bg-canvas px-md py-sm">
        <div className="space-y-xs">
          <p className="text-[12px] font-semibold text-muted">Endpoint Quota Projection</p>
          <p className="tabular-telemetry text-[14px] font-semibold text-ink">
            {existingCount} + {watchedRows.length} / {quota.displayQuota} endpoints
          </p>
        </div>
        <div className="flex items-center gap-sm">
          {exceedsQuota && (
            <Badge variant="amber">Exceeds default {quota.configuredLimit} quota</Badge>
          )}
          <Button
            variant="secondary"
            onClick={() => {
              append(createEmptyRow());
              onDirtyStateChange(true);
            }}
          >
            <Plus className="h-4 w-4" aria-hidden="true" />
            <span>Add Endpoint Row</span>
          </Button>
        </div>
      </div>

      {firstNonIdempotentMethod && <NonIdempotentBanner method={firstNonIdempotentMethod} />}

      {submitError && <Alert tone="error">{submitError}</Alert>}

      <div className="space-y-md">
        {fields.map((field, idx) => {
          const row = watchedRows[idx] ?? createEmptyRow();
          const rowErrors = errors.endpoints?.[idx];
          const pathRes = normalizeRelativePath(row.path ?? '');
          const previewPath = pathRes.ok ? pathRes.normalized : (row.path ?? '/');
          const parsedTimeout = parseOptionalInt(row.timeoutMs ?? '');
          const showClampHint =
            parsedTimeout !== null &&
            Number.isFinite(parsedTimeout) &&
            parsedTimeout > MAX_REQUEST_TIMEOUT_WORKER_MS;

          return (
            <fieldset
              key={field.id}
              className="space-y-sm rounded-2xl border border-border bg-well p-md"
            >
              <div className="flex flex-wrap items-center justify-between gap-sm">
                <legend className="text-[14px] font-semibold text-ink">
                  Endpoint Row {idx + 1}
                </legend>
                <Button
                  variant="secondary"
                  disabled={fields.length <= 1}
                  onClick={() => {
                    remove(idx);
                    onDirtyStateChange(true);
                  }}
                >
                  <Trash2 className="h-4 w-4" aria-hidden="true" />
                  <span>Remove Endpoint Row</span>
                </Button>
              </div>

              <div className="grid grid-cols-1 gap-sm sm:grid-cols-3">
                <div>
                  <FieldLabel htmlFor={`batch-name-${idx}`} required>
                    Name
                  </FieldLabel>
                  <Input
                    id={`batch-name-${idx}`}
                    maxLength={255}
                    hasError={Boolean(rowErrors?.name)}
                    placeholder="e.g. Health Check"
                    {...register(`endpoints.${idx}.name`, {
                      onChange: () => onDirtyStateChange(true),
                    })}
                  />
                  <FieldError message={rowErrors?.name?.message} />
                </div>

                <div>
                  <FieldLabel htmlFor={`batch-method-${idx}`} required>
                    Method
                  </FieldLabel>
                  <RadixSelect
                    id={`batch-method-${idx}`}
                    ariaLabel={`Row ${idx + 1} HTTP Method`}
                    value={row.requestMethod}
                    options={HTTP_METHOD_OPTIONS}
                    onValueChange={(nextMethod) => {
                      setValue(`endpoints.${idx}.requestMethod`, nextMethod as HttpMethod, {
                        shouldDirty: true,
                      });
                      onDirtyStateChange(true);
                    }}
                  />
                </div>

                <div>
                  <FieldLabel htmlFor={`batch-path-${idx}`}>Path</FieldLabel>
                  <Input
                    id={`batch-path-${idx}`}
                    maxLength={2048}
                    hasError={Boolean(rowErrors?.path)}
                    className="tabular-telemetry"
                    placeholder="/v1/health"
                    {...register(`endpoints.${idx}.path`, {
                      onChange: () => onDirtyStateChange(true),
                    })}
                  />
                  <p className="tabular-telemetry mt-xs break-all text-[12px] text-muted">
                    {monitor.url}
                    {previewPath}
                  </p>
                  <FieldError message={rowErrors?.path?.message} />
                </div>
              </div>

              <div className="grid grid-cols-1 gap-sm sm:grid-cols-5">
                <div>
                  <FieldLabel htmlFor={`batch-interval-${idx}`}>Interval (s)</FieldLabel>
                  <Input
                    id={`batch-interval-${idx}`}
                    type="number"
                    min={60}
                    hasError={Boolean(rowErrors?.intervalSeconds)}
                    className="tabular-telemetry"
                    placeholder={
                      row.inheritsMonitorDefaults
                        ? `Inherited (${monitor.defaultIntervalSeconds ?? 60}s)`
                        : '60'
                    }
                    {...register(`endpoints.${idx}.intervalSeconds`, {
                      onChange: () => onDirtyStateChange(true),
                    })}
                  />
                  <FieldError message={rowErrors?.intervalSeconds?.message} />
                </div>

                <div>
                  <FieldLabel htmlFor={`batch-timeout-${idx}`}>Timeout (ms)</FieldLabel>
                  <Input
                    id={`batch-timeout-${idx}`}
                    type="number"
                    min={100}
                    max={60000}
                    hasError={Boolean(rowErrors?.timeoutMs)}
                    className="tabular-telemetry"
                    placeholder={
                      row.inheritsMonitorDefaults
                        ? `Inherited (${monitor.defaultTimeoutMs ?? 5000})`
                        : '5000'
                    }
                    {...register(`endpoints.${idx}.timeoutMs`, {
                      onChange: () => onDirtyStateChange(true),
                    })}
                  />
                  {showClampHint && (
                    <p className="mt-xs text-[12px] font-semibold text-amber-ink">
                      Clamped to 30,000 ms in workers
                    </p>
                  )}
                  <FieldError message={rowErrors?.timeoutMs?.message} />
                </div>

                <div>
                  <FieldLabel htmlFor={`batch-status-${idx}`}>Status</FieldLabel>
                  <Input
                    id={`batch-status-${idx}`}
                    type="number"
                    min={100}
                    max={599}
                    hasError={Boolean(rowErrors?.expectedStatusCode)}
                    className="tabular-telemetry"
                    {...register(`endpoints.${idx}.expectedStatusCode`, {
                      onChange: () => onDirtyStateChange(true),
                    })}
                  />
                  <FieldError message={rowErrors?.expectedStatusCode?.message} />
                </div>

                <div>
                  <FieldLabel htmlFor={`batch-fail-${idx}`}>Fail Thresh</FieldLabel>
                  <Input
                    id={`batch-fail-${idx}`}
                    type="number"
                    min={1}
                    hasError={Boolean(rowErrors?.failureThreshold)}
                    className="tabular-telemetry"
                    {...register(`endpoints.${idx}.failureThreshold`, {
                      onChange: () => onDirtyStateChange(true),
                    })}
                  />
                  <FieldError message={rowErrors?.failureThreshold?.message} />
                </div>

                <div>
                  <FieldLabel htmlFor={`batch-recover-${idx}`}>Recover Thresh</FieldLabel>
                  <Input
                    id={`batch-recover-${idx}`}
                    type="number"
                    min={1}
                    hasError={Boolean(rowErrors?.recoveryThreshold)}
                    className="tabular-telemetry"
                    {...register(`endpoints.${idx}.recoveryThreshold`, {
                      onChange: () => onDirtyStateChange(true),
                    })}
                  />
                  <FieldError message={rowErrors?.recoveryThreshold?.message} />
                </div>
              </div>

              <div className="flex flex-wrap items-center justify-between gap-sm pt-xs">
                <label className="inline-flex items-center gap-sm text-[12px] font-semibold text-ink cursor-pointer">
                  <input
                    type="checkbox"
                    className="h-4 w-4 rounded border-border accent-primary"
                    {...register(`endpoints.${idx}.inheritsMonitorDefaults`, {
                      onChange: () => onDirtyStateChange(true),
                    })}
                  />
                  <span>Inherit Monitor Defaults</span>
                </label>

                <div className="flex items-center gap-xs">
                  <RadixSwitch
                    id={`batch-active-${idx}`}
                    checked={row.isActive}
                    ariaLabel={`Row ${idx + 1} active`}
                    onCheckedChange={(checked) => {
                      setValue(`endpoints.${idx}.isActive`, checked, { shouldDirty: true });
                      onDirtyStateChange(true);
                    }}
                  />
                  <span className="text-[12px] font-semibold text-ink">Active</span>
                </div>
              </div>
            </fieldset>
          );
        })}
      </div>
    </form>
  );
}

export function BatchAddEndpointsDialog({
  open,
  onOpenChange,
  monitor,
  existingEndpoints,
  onSuccess,
}: BatchAddEndpointsDialogProps) {
  const [isDirty, setIsDirty] = useState(false);
  const [isPending, setIsPending] = useState(false);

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
      title="Batch Add Endpoints"
      description={`Atomically register multiple scheduled endpoints under ${monitor.name} in preserved order.`}
      isDirty={isDirty}
      className="max-w-[920px]"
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
            form={BATCH_FORM_ID}
            variant="primary"
            isLoading={isPending}
            disabled={isPending}
          >
            Batch Add Endpoints
          </Button>
        </>
      )}
    >
      {open && (
        <BatchDialogBody
          monitor={monitor}
          existingEndpoints={existingEndpoints ?? monitor.endpoints ?? []}
          onClose={() => handleOpenChange(false)}
          onDirtyStateChange={setIsDirty}
          onPendingChange={setIsPending}
          onSuccess={onSuccess}
        />
      )}
    </ModalDialog>
  );
}
