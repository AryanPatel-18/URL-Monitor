import { useEffect, useState } from 'react';
import { useMutation } from '@tanstack/react-query';
import { Tooltip } from 'radix-ui';
import { Play, RefreshCw } from 'lucide-react';
import type { MonitorTestAllResponse } from '../../types/monitor';
import { testAllMonitorEndpoints } from '../../api/monitors';
import { ApiError } from '../../lib/apiClient';
import { formatCountdown, isNonIdempotentMethod } from '../../lib/schedule';
import { cn, formatUtcTimestamp } from '../../lib/utils';
import { Alert, Badge, Card, CardContent, CardHeader, CardTitle, EmptyState } from '../ui/Surface';
import { Button, RadixSwitch } from '../ui/FormControls';
import { InfoTooltip } from '../ui/Tooltip';

export interface TestAllResultsPanelProps {
  monitorId: string;
  monitorName?: string;
  className?: string;
}

export function TestAllResultsPanel({
  monitorId,
  monitorName,
  className,
}: TestAllResultsPanelProps) {
  const [includeInactive, setIncludeInactive] = useState(false);
  const [elapsedSeconds, setElapsedSeconds] = useState(0);

  const mutation = useMutation<MonitorTestAllResponse, Error, boolean>({
    mutationFn: (include: boolean) => testAllMonitorEndpoints(monitorId, include),
  });

  useEffect(() => {
    if (!mutation.isPending) {
      return;
    }
    const timerId = window.setInterval(() => {
      setElapsedSeconds((prev) => prev + 1);
    }, 1000);
    return () => {
      window.clearInterval(timerId);
    };
  }, [mutation.isPending]);

  const runTestAll = () => {
    if (mutation.isPending) {
      return;
    }
    mutation.reset();
    setElapsedSeconds(0);
    mutation.mutate(includeInactive);
  };

  const data = mutation.data;
  const hasDecryptError = Boolean(
    data?.results.some((row) => row.errorType === 'CONFIG_DECRYPT_ERROR'),
  );

  return (
    <Tooltip.Provider delayDuration={200}>
      <Card className={className}>
        <CardHeader>
          <div className="space-y-xs">
            <CardTitle>
              Test All Endpoints{monitorName ? ` — ${monitorName}` : ''}
            </CardTitle>
            <p className="text-[12px] font-normal text-muted">
              On-demand synchronous validation across child endpoints.
            </p>
          </div>

          <div className="flex flex-wrap items-center gap-md">
            <div className="flex items-center gap-sm">
              <RadixSwitch
                id="test-all-include-inactive"
                checked={includeInactive}
                disabled={mutation.isPending}
                ariaLabel="Include Inactive Endpoints"
                onCheckedChange={setIncludeInactive}
              />
              <label
                htmlFor="test-all-include-inactive"
                className="text-[12px] font-semibold text-ink"
              >
                Include Inactive Endpoints
              </label>
            </div>

            <div className="flex items-center gap-sm">
              {mutation.isPending && (
                <span
                  role="status"
                  aria-label="Test All elapsed time"
                  className="tabular-telemetry rounded border border-border bg-canvas px-sm py-xs text-[12px] font-semibold text-ink"
                >
                  {formatCountdown(elapsedSeconds)}
                </span>
              )}
              <Button
                variant="primary"
                isLoading={mutation.isPending}
                disabled={mutation.isPending}
                onClick={runTestAll}
              >
                {!mutation.isPending && <Play className="h-4 w-4" aria-hidden="true" />}
                <span>Test All Endpoints</span>
              </Button>
            </div>
          </div>
        </CardHeader>

        <CardContent className="space-y-md">
          <Alert tone="info" title="Dry-Run Execution Only" className="bg-well text-[12px]">
            Dry-Run Execution Only: Executes concurrent SSRF-guarded checks immediately (65s
            overall cap; 90s proxy window). Results are ephemeral—nothing is persisted to Check
            Results, Incidents, or Scheduler Checkpoints.
          </Alert>

          {mutation.isError && (
            <Alert tone="error" title="Test All Dry-Run Failed">
              <div className="space-y-sm">
                <p>
                  Dry-run execution exceeded the request window or could not reach the API proxy.
                  Verify target connectivity and Nginx proxy_read_timeout (&gt;= 90s), then click
                  Retry Test All.
                </p>
                {mutation.error instanceof ApiError && mutation.error.message && (
                  <p className="tabular-telemetry text-[12px] font-semibold">
                    {mutation.error.message}
                  </p>
                )}
                <div>
                  <Button
                    variant="secondary"
                    disabled={mutation.isPending}
                    onClick={runTestAll}
                  >
                    <RefreshCw className="h-4 w-4" aria-hidden="true" />
                    <span>Retry Test All</span>
                  </Button>
                </div>
              </div>
            </Alert>
          )}

          {data && !mutation.isError && (
            <div className="space-y-md">
              <div className="flex flex-wrap items-center justify-between gap-sm rounded border border-border bg-canvas px-md py-sm">
                <span className="tabular-telemetry text-[12px] font-semibold text-muted">
                  Tested at: {formatUtcTimestamp(data.testedAt)}
                </span>
                <div className="flex flex-wrap items-center gap-xs">
                  <Badge variant="emerald" className="tabular-telemetry">
                    {data.passedCount} Passed
                  </Badge>
                  <Badge variant="rose" className="tabular-telemetry">
                    {data.failedCount} Failed
                  </Badge>
                  <Badge variant="slate" className="tabular-telemetry">
                    {data.totalEndpoints} Total
                  </Badge>
                </div>
              </div>

              {hasDecryptError && (
                <Alert
                  tone="error"
                  title="Encrypted Configuration Decryption Error (CONFIG_DECRYPT_ERROR)"
                >
                  One or more endpoints failed with CONFIG_DECRYPT_ERROR. Unlock Request Config on
                  the affected endpoint or parent monitor defaults and re-save encrypted secrets
                  before retrying.
                </Alert>
              )}

              {data.totalEndpoints === 0 ? (
                <EmptyState
                  heading="No runnable endpoints matched this dry-run"
                  body="Active endpoints are required by default. Enable Include Inactive Endpoints and click Test All Endpoints to inspect paused checks."
                />
              ) : (
                <div className="overflow-x-auto rounded-2xl border border-border bg-surface">
                  <table className="w-full min-w-[780px] border-collapse text-left">
                    <thead>
                      <tr className="border-b border-border bg-chrome text-[12px] font-semibold leading-[1.33] text-muted">
                        <th className="px-md py-sm">Endpoint</th>
                        <th className="px-md py-sm">Result</th>
                        <th className="px-md py-sm text-right">HTTP Status</th>
                        <th className="px-md py-sm text-right">Latency</th>
                        <th className="px-md py-sm">Error &amp; Warnings</th>
                      </tr>
                    </thead>
                    <tbody className="divide-y divide-border text-[14px]">
                      {data.results.map((row) => {
                        const isDecryptErr = row.errorType === 'CONFIG_DECRYPT_ERROR';
                        return (
                          <tr
                            key={row.monitorRequestId}
                            className={cn(
                              'hover:bg-chrome/40',
                              isDecryptErr && 'bg-rose-bg/40',
                            )}
                          >
                            <td className="px-md py-sm align-top">
                              <div className="space-y-xs">
                                <div className="flex flex-wrap items-center gap-xs">
                                  <Badge
                                    variant={
                                      isNonIdempotentMethod(row.requestMethod) ? 'amber' : 'slate'
                                    }
                                    className="tabular-telemetry"
                                  >
                                    {row.requestMethod}
                                  </Badge>
                                  <span className="tabular-telemetry break-all font-semibold text-ink">
                                    {row.path}
                                  </span>
                                  <InfoTooltip
                                    label={`Full endpoint path for ${row.name}`}
                                    content={
                                      <span className="tabular-telemetry break-all">
                                        {row.path}
                                      </span>
                                    }
                                  />
                                </div>
                                <p className="text-[12px] font-normal text-muted">{row.name}</p>
                              </div>
                            </td>

                            <td className="px-md py-sm align-top">
                              <Badge variant={row.isSuccess ? 'emerald' : 'rose'}>
                                {row.isSuccess ? 'PASSED' : 'FAILED'}
                              </Badge>
                            </td>

                            <td className="px-md py-sm text-right align-top">
                              <span className="tabular-telemetry text-[12px] font-semibold text-ink">
                                {row.httpStatusCode != null ? row.httpStatusCode : '—'}
                              </span>
                            </td>

                            <td className="px-md py-sm text-right align-top">
                              <span className="tabular-telemetry text-[12px] font-semibold text-ink">
                                {row.responseTimeMs != null ? `${row.responseTimeMs} ms` : '—'}
                              </span>
                            </td>

                            <td className="px-md py-sm align-top">
                              <div className="space-y-xs">
                                {row.errorType && (
                                  <Badge variant="rose" className="tabular-telemetry">
                                    {row.errorType}
                                  </Badge>
                                )}
                                {row.errorMessage && (
                                  <p
                                    className={cn(
                                      'break-all text-[12px]',
                                      isDecryptErr
                                        ? 'font-semibold text-rose-ink'
                                        : 'font-normal text-muted',
                                    )}
                                  >
                                    {row.errorMessage}
                                  </p>
                                )}
                                {row.warnings.length > 0 && (
                                  <div className="flex flex-wrap gap-xs">
                                    {row.warnings.map((warning, wIdx) => (
                                      <Badge key={wIdx} variant="amber">
                                        {warning}
                                      </Badge>
                                    ))}
                                  </div>
                                )}
                                {!row.errorType &&
                                  !row.errorMessage &&
                                  row.warnings.length === 0 && (
                                    <span className="text-[12px] text-muted">—</span>
                                  )}
                              </div>
                            </td>
                          </tr>
                        );
                      })}
                    </tbody>
                  </table>
                </div>
              )}
            </div>
          )}
        </CardContent>
      </Card>
    </Tooltip.Provider>
  );
}
