import { useMemo, useState, type FormEvent } from 'react';
import { Link, useParams } from 'react-router';
import { useQuery } from '@tanstack/react-query';
import { ArrowLeft, Pencil, ShieldCheck } from 'lucide-react';
import { getMonitor, monitorKeys } from '../api/monitors';
import { getMonitorRequest, monitorRequestKeys } from '../api/monitorRequests';
import { listRequestResults, MAX_RESULT_PAGE_SIZE, resultKeys } from '../api/results';
import { usePolling } from '../context/PollingContext';
import { ApiError } from '../lib/apiClient';
import { computeNextRunAt } from '../lib/schedule';
import { cn, formatUtcTimestamp } from '../lib/utils';
import { DateRangeSchema } from '../lib/validators';
import { MAX_REQUEST_TIMEOUT_WORKER_MS } from '../types/monitor';
import {
  Alert,
  Badge,
  Card,
  CardContent,
  CardHeader,
  CardTitle,
  EmptyState,
  Pagination,
  SkeletonBlock,
} from '../components/ui/Surface';
import { Button, FieldError, FieldLabel, Input, RadixSelect } from '../components/ui/FormControls';
import { EffectiveActiveBadge, NonIdempotentBanner } from '../components/ui/StatusBadges';
import { InfoTooltip } from '../components/ui/Tooltip';
import { RequestConfigSummary } from '../components/requests/RequestConfigSummary';
import { RequestFormDrawer } from '../components/requests/RequestFormDrawer';
import { LatencyTrendChart } from '../components/results/LatencyTrendChart';
import { CheckStatusStrip } from '../components/results/CheckStatusStrip';
import { ErrorBreakdownBar } from '../components/results/ErrorBreakdownBar';

const PAGE_SIZE_OPTIONS = [
  { value: '25', label: '25 per page' },
  { value: '50', label: '50 per page' },
  { value: '100', label: '100 per page' },
  { value: '200', label: '200 per page (max)' },
];

export function RequestDetailPage() {
  const { monitorId = '', requestId = '' } = useParams<{
    monitorId: string;
    requestId: string;
  }>();
  const { pollingIntervalMs } = usePolling();

  const [editDrawerOpen, setEditDrawerOpen] = useState(false);

  const [fromInput, setFromInput] = useState('');
  const [toInput, setToInput] = useState('');
  const [sizeInput, setSizeInput] = useState(50);

  const [appliedFrom, setAppliedFrom] = useState<string | undefined>(undefined);
  const [appliedTo, setAppliedTo] = useState<string | undefined>(undefined);
  const [appliedSize, setAppliedSize] = useState(50);
  const [page, setPage] = useState(0);
  const [filterError, setFilterError] = useState<string | null>(null);

  const monitorQuery = useQuery({
    queryKey: monitorKeys.detail(monitorId),
    queryFn: () => getMonitor(monitorId),
    enabled: Boolean(monitorId),
    refetchInterval: pollingIntervalMs,
    retry: false,
  });

  const requestQuery = useQuery({
    queryKey: monitorRequestKeys.detail(monitorId, requestId),
    queryFn: () => getMonitorRequest(monitorId, requestId),
    enabled: Boolean(monitorId && requestId),
    refetchInterval: pollingIntervalMs,
    retry: false,
  });

  const resultsQuery = useQuery({
    queryKey: resultKeys.list(monitorId, requestId, {
      from: appliedFrom,
      to: appliedTo,
      page,
      size: appliedSize,
    }),
    queryFn: () =>
      listRequestResults(monitorId, requestId, {
        from: appliedFrom,
        to: appliedTo,
        page,
        size: appliedSize,
      }),
    enabled: Boolean(
      monitorId && requestId && monitorQuery.isSuccess && requestQuery.isSuccess,
    ),
    refetchInterval: pollingIntervalMs,
  });

  const isNotFoundOrForbidden =
    (monitorQuery.error instanceof ApiError &&
      (monitorQuery.error.status === 404 || monitorQuery.error.status === 403)) ||
    (requestQuery.error instanceof ApiError &&
      (requestQuery.error.status === 404 || requestQuery.error.status === 403));

  const handleApplyTimeFilter = (e: FormEvent) => {
    e.preventDefault();
    setFilterError(null);

    const parsed = DateRangeSchema.safeParse({ from: fromInput, to: toInput });
    if (!parsed.success) {
      setFilterError(parsed.error.issues[0]?.message ?? 'Invalid UTC date range');
      return;
    }

    const nextFrom = fromInput.trim() ? new Date(Date.parse(fromInput.trim())).toISOString() : undefined;
    const nextTo = toInput.trim() ? new Date(Date.parse(toInput.trim())).toISOString() : undefined;
    const clampedSize = Math.min(Math.max(Math.trunc(sizeInput), 1), MAX_RESULT_PAGE_SIZE);

    setAppliedFrom(nextFrom);
    setAppliedTo(nextTo);
    setAppliedSize(clampedSize);
    setPage(0);
  };

  const handleResetFilters = () => {
    setFromInput('');
    setToInput('');
    setSizeInput(50);
    setAppliedFrom(undefined);
    setAppliedTo(undefined);
    setAppliedSize(50);
    setPage(0);
    setFilterError(null);
  };

  const request = requestQuery.data;
  const monitor = monitorQuery.data;

  const nextRunIso = useMemo(() => {
    if (!request) {
      return null;
    }
    const nextDate = computeNextRunAt(request.scheduleAnchorAt, request.intervalSeconds);
    return nextDate ? nextDate.toISOString() : null;
  }, [request]);

  if (monitorQuery.isPending || requestQuery.isPending) {
    return (
      <div className="mx-auto max-w-6xl space-y-lg" aria-label="Loading endpoint telemetry">
        <SkeletonBlock className="h-10 w-64" />
        <SkeletonBlock className="h-32 w-full" />
        <SkeletonBlock className="h-48 w-full" />
      </div>
    );
  }

  if (isNotFoundOrForbidden) {
    return (
      <div className="mx-auto max-w-3xl space-y-md py-xl">
        <Alert tone="error" title="Resource not found">
          Resource not found or your account lacks permission to view it. Return to Monitors and
          select an owned monitor from your fleet.
        </Alert>
        <Link
          to="/monitors"
          className="inline-flex min-h-[44px] items-center justify-center rounded border border-border bg-surface px-md py-sm text-[14px] font-semibold text-ink hover:bg-canvas"
        >
          Return to Monitors
        </Link>
      </div>
    );
  }

  if (monitorQuery.isError || requestQuery.isError || !monitor || !request) {
    return (
      <div className="mx-auto max-w-3xl space-y-md py-xl">
        <Alert tone="error" title="Unable to load endpoint telemetry">
          Request could not be completed. Check connectivity and click Retry Request.
        </Alert>
        <Button
          variant="secondary"
          onClick={() => {
            void monitorQuery.refetch();
            void requestQuery.refetch();
          }}
        >
          Retry Request
        </Button>
      </div>
    );
  }

  const results = resultsQuery.data?.items ?? [];
  const totalPages = Math.max(1, resultsQuery.data?.totalPages ?? 1);
  const totalElements = resultsQuery.data?.totalElements ?? 0;

  return (
    <div className="mx-auto max-w-6xl space-y-lg">
      <div className="flex flex-wrap items-center justify-between gap-md">
        <Link
          to={`/monitors/${encodeURIComponent(monitor.id)}`}
          className="inline-flex min-h-[44px] items-center gap-xs text-[14px] font-semibold text-sky-link hover:text-sky-link-hover hover:underline"
        >
          <ArrowLeft className="h-4 w-4" aria-hidden="true" />
          <span>Back to {monitor.name}</span>
        </Link>

        <Button variant="primary" onClick={() => setEditDrawerOpen(true)}>
          <Pencil className="h-4 w-4" aria-hidden="true" />
          <span>Edit Endpoint</span>
        </Button>
      </div>

      {/* Telemetry Header Strip */}
      <Card>
        <CardContent className="space-y-md">
          <div className="flex flex-wrap items-start justify-between gap-md">
            <div className="space-y-xs">
              <div className="flex flex-wrap items-center gap-sm">
                <Badge variant="accent" className="tabular-telemetry">
                  {request.requestMethod}
                </Badge>
                <EffectiveActiveBadge
                  isActive={request.isActive}
                  effectiveActive={request.effectiveActive}
                />
                <Badge variant="slate" className="tabular-telemetry">
                  v{request.version}
                </Badge>
              </div>
              <h1 className="text-[28px] font-semibold leading-[1.15] text-ink">
                {request.name}
              </h1>
              <div className="flex flex-wrap items-center gap-xs">
                <span className="tabular-telemetry break-all text-[14px] font-normal text-muted">
                  {monitor.url}
                  {request.path}
                </span>
                <InfoTooltip
                  label="Resolved target URL"
                  content="Target URL is composed from the parent monitor base URL and this endpoint's relative path."
                />
              </div>
            </div>

            <div className="flex flex-wrap items-center gap-x-sm gap-y-xs text-[12px] text-muted">
              <span
                className={cn(
                  'rounded-lg border border-control-border bg-well px-sm py-0.5 font-semibold',
                  request.inheritsMonitorDefaults ? 'text-sky-link' : 'text-slate-ink',
                )}
              >
                {request.inheritsMonitorDefaults ? 'Inherits Defaults' : 'Custom Config'}
              </span>
              <span className="rounded-md border border-border bg-canvas px-sm py-0.5">
                {request.inheritsDefaultInterval ? 'Default Interval' : 'Custom Interval'} (
                {request.intervalSeconds}s)
              </span>
              <span className="rounded-md border border-border bg-canvas px-sm py-0.5">
                {request.inheritsDefaultTimeout ? 'Default Timeout' : 'Custom Timeout'} (
                {request.timeoutMs} ms)
              </span>
            </div>
          </div>

          <dl className="grid grid-cols-1 gap-md rounded-2xl border border-border bg-well p-md sm:grid-cols-2 lg:grid-cols-4">
            <div>
              <dt className="text-[12px] font-semibold text-muted">Schedule Anchor (UTC)</dt>
              <dd className="tabular-telemetry mt-xs text-[12px] font-semibold text-ink">
                {formatUtcTimestamp(request.scheduleAnchorAt)}
              </dd>
            </div>
            <div>
              <dt className="text-[12px] font-semibold text-muted">Estimated Next Run</dt>
              <dd className="tabular-telemetry mt-xs text-[12px] font-semibold text-ink">
                {formatUtcTimestamp(nextRunIso)}
              </dd>
            </div>
            <div>
              <dt className="text-[12px] font-semibold text-muted">Expected Status / Latency</dt>
              <dd className="tabular-telemetry mt-xs text-[12px] font-semibold text-ink">
                HTTP {request.expectedStatusCode} ·{' '}
                {request.expectedResponseTimeMs !== null
                  ? `${request.expectedResponseTimeMs} ms`
                  : 'No latency cap'}
              </dd>
            </div>
            <div>
              <dt className="text-[12px] font-semibold text-muted">Thresholds (Fail / Recover)</dt>
              <dd className="tabular-telemetry mt-xs text-[12px] font-semibold text-ink">
                {request.failureThreshold} / {request.recoveryThreshold}
              </dd>
            </div>
          </dl>

          {request.timeoutMs > MAX_REQUEST_TIMEOUT_WORKER_MS && (
            <Alert tone="warning">
              Configured timeout ({request.timeoutMs} ms) exceeds worker limit; per-check execution
              is capped at 30,000 ms.
            </Alert>
          )}

          {request.warnings.length > 0 && (
            <Alert tone="warning" title="Endpoint configuration warnings">
              <ul className="list-disc pl-md">
                {request.warnings.map((warning, idx) => (
                  <li key={`${warning}-${idx}`}>{warning}</li>
                ))}
              </ul>
            </Alert>
          )}

          <NonIdempotentBanner method={request.requestMethod} />
        </CardContent>
      </Card>

      {/* Response Body Policy Notice */}
      <Alert tone="info" title="Response Bodies Not Stored" className="bg-well text-[12px]">
        Result workers persist status codes, latencies, errorType, and assertion summaries only—raw
        response bodies are never stored.
      </Alert>

      {/* Read-only RequestConfig Summary */}
      <Card>
        <CardHeader>
          <CardTitle className="flex items-center gap-sm text-[20px]">
            <ShieldCheck className="h-5 w-5 text-sky-signal" aria-hidden="true" />
            <span>Request Configuration (Redacted View)</span>
          </CardTitle>
        </CardHeader>
        <CardContent>
          <RequestConfigSummary
            config={request.requestConfig}
            inheritsMonitorDefaults={request.inheritsMonitorDefaults}
            parentDefaults={monitor.defaultRequestConfig ?? null}
          />
        </CardContent>
      </Card>

      {/* UTC Filter & Page Size Controls */}
      <Card>
        <CardHeader>
          <CardTitle className="text-[20px]">Execution History &amp; Telemetry</CardTitle>
        </CardHeader>
        <CardContent className="space-y-lg">
          <form
            onSubmit={handleApplyTimeFilter}
            noValidate
            className="grid grid-cols-1 gap-md rounded-2xl border border-border bg-well p-md md:grid-cols-4 md:items-end"
          >
            <div>
              <FieldLabel htmlFor="results-from-utc">From (UTC ISO-8601)</FieldLabel>
              <Input
                id="results-from-utc"
                type="text"
                className="tabular-telemetry"
                placeholder="2026-12-10T00:00:00Z"
                hasError={Boolean(filterError)}
                value={fromInput}
                onChange={(e) => {
                  setFromInput(e.target.value);
                  setFilterError(null);
                }}
              />
            </div>

            <div>
              <FieldLabel htmlFor="results-to-utc">To (UTC ISO-8601)</FieldLabel>
              <Input
                id="results-to-utc"
                type="text"
                className="tabular-telemetry"
                placeholder="2026-12-10T23:59:59Z"
                hasError={Boolean(filterError)}
                value={toInput}
                onChange={(e) => {
                  setToInput(e.target.value);
                  setFilterError(null);
                }}
              />
            </div>

            <div>
              <FieldLabel htmlFor="results-page-size">Page Size (max 200)</FieldLabel>
              <RadixSelect
                id="results-page-size"
                ariaLabel="Results page size"
                value={String(sizeInput)}
                options={PAGE_SIZE_OPTIONS}
                onValueChange={(val) => {
                  const nextSize = Math.min(
                    Math.max(Number(val) || 50, 1),
                    MAX_RESULT_PAGE_SIZE,
                  );
                  setSizeInput(nextSize);
                  setAppliedSize(nextSize);
                  setPage(0);
                }}
              />
            </div>

            <div className="flex flex-wrap items-center gap-sm">
              <Button type="submit" variant="primary">
                Apply Time Filter
              </Button>
              <Button type="button" variant="secondary" onClick={handleResetFilters}>
                Reset Filters
              </Button>
            </div>

            {filterError && (
              <div className="md:col-span-4">
                <FieldError message={filterError} />
              </div>
            )}
          </form>

          {resultsQuery.isError && (
            <Alert tone="error" title="Unable to load check results">
              <div className="flex flex-wrap items-center justify-between gap-sm">
                <span>
                  {resultsQuery.error instanceof Error
                    ? resultsQuery.error.message
                    : 'Request could not be completed. Check connectivity and click Retry Request.'}
                </span>
                <Button variant="secondary" onClick={() => void resultsQuery.refetch()}>
                  Retry Request
                </Button>
              </div>
            </Alert>
          )}

          {/* 3-panel SVG Telemetry Strip */}
          {resultsQuery.isPending ? (
            <div className="grid grid-cols-1 gap-md lg:grid-cols-3">
              <SkeletonBlock className="h-48 w-full lg:col-span-2" />
              <SkeletonBlock className="h-48 w-full" />
              <SkeletonBlock className="h-24 w-full lg:col-span-3" />
            </div>
          ) : (
            <div className="grid grid-cols-1 gap-md lg:grid-cols-3">
              <LatencyTrendChart
                results={results}
                expectedResponseTimeMs={request.expectedResponseTimeMs}
              />
              <CheckStatusStrip results={results} />
              <ErrorBreakdownBar results={results} />
            </div>
          )}

          {/* Paginated CheckResultResponse[] Table (DESC newest first, zero response body column) */}
          {resultsQuery.isPending ? (
            <div className="space-y-sm">
              <SkeletonBlock className="h-10 w-full" />
              <SkeletonBlock className="h-12 w-full" />
              <SkeletonBlock className="h-12 w-full" />
            </div>
          ) : results.length === 0 ? (
            <EmptyState
              heading="No check executions in this UTC window"
              body="Scheduled workers emit results after each interval elapses, or widen the From/To filter range and click Apply Time Filter to load earlier executions."
              action={
                (appliedFrom || appliedTo) && (
                  <Button variant="secondary" onClick={handleResetFilters}>
                    Reset Filters
                  </Button>
                )
              }
            />
          ) : (
            <div className="space-y-md">
              <div className="overflow-x-auto rounded-2xl border border-border bg-surface">
                <table className="w-full min-w-[820px] border-collapse text-left">
                  <thead>
                    <tr className="border-b border-border bg-chrome text-[12px] font-semibold leading-[1.33] text-muted">
                      <th scope="col" className="px-md py-sm">
                        Checked At (UTC)
                      </th>
                      <th scope="col" className="px-md py-sm">
                        Status
                      </th>
                      <th scope="col" className="px-md py-sm text-right">
                        HTTP Status
                      </th>
                      <th scope="col" className="px-md py-sm text-right">
                        Latency
                      </th>
                      <th scope="col" className="px-md py-sm">
                        Error Type
                      </th>
                      <th scope="col" className="px-md py-sm">
                        Error Message
                      </th>
                      <th scope="col" className="px-md py-sm">
                        Execution ID
                      </th>
                    </tr>
                  </thead>
                  <tbody className="divide-y divide-border text-[14px] font-normal text-ink">
                    {results.map((row) => (
                      <tr key={row.id} className="min-h-[48px] hover:bg-chrome/60">
                        <td className="px-md py-sm align-middle">
                          <span className="tabular-telemetry text-[12px] text-ink">
                            {formatUtcTimestamp(row.checkedAt)}
                          </span>
                        </td>
                        <td className="px-md py-sm align-middle">
                          <Badge variant={row.isSuccess ? 'emerald' : 'rose'}>
                            {row.isSuccess ? 'PASS' : 'FAIL'}
                          </Badge>
                        </td>
                        <td className="px-md py-sm text-right align-middle">
                          <span className="tabular-telemetry text-[12px] font-semibold text-ink">
                            {row.httpStatusCode !== null ? row.httpStatusCode : '—'}
                          </span>
                        </td>
                        <td className="px-md py-sm text-right align-middle">
                          <span className="tabular-telemetry text-[12px] font-semibold text-ink">
                            {row.responseTimeMs !== null ? `${row.responseTimeMs} ms` : '—'}
                          </span>
                        </td>
                        <td className="px-md py-sm align-middle">
                          {row.errorType ? (
                            <Badge variant="rose" className="tabular-telemetry">
                              {row.errorType}
                            </Badge>
                          ) : (
                            <span className="text-[12px] text-muted">—</span>
                          )}
                        </td>
                        <td className="max-w-[280px] px-md py-sm align-middle">
                          {row.errorMessage ? (
                            <div className="flex items-center gap-xs">
                              <span
                                className="line-clamp-2 break-words text-[12px] text-ink"
                                title={row.errorMessage}
                              >
                                {row.errorMessage}
                              </span>
                            </div>
                          ) : (
                            <span className="text-[12px] text-muted">—</span>
                          )}
                        </td>
                        <td className="px-md py-sm align-middle">
                          <div className="inline-flex items-center gap-xs">
                            <span className="tabular-telemetry text-[12px] text-muted">
                              {row.executionId.slice(0, 8)}…
                            </span>
                            <InfoTooltip
                              label={`Full execution ID ${row.executionId}`}
                              content={
                                <span className="tabular-telemetry break-all">
                                  {row.executionId}
                                </span>
                              }
                            />
                          </div>
                        </td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>

              <Pagination
                page={page}
                totalPages={totalPages}
                totalElements={totalElements}
                onPageChange={(nextPage) => setPage(nextPage)}
              />
            </div>
          )}
        </CardContent>
      </Card>

      <RequestFormDrawer
        open={editDrawerOpen}
        onOpenChange={setEditDrawerOpen}
        monitor={monitor}
        initialRequest={request}
      />
    </div>
  );
}
