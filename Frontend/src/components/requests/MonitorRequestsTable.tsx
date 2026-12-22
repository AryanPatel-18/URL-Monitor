import { useState } from 'react';
import { Link } from 'react-router';
import { useMutation, useQueryClient } from '@tanstack/react-query';
import { Tooltip } from 'radix-ui';
import { Activity, Pencil, Trash2 } from 'lucide-react';
import {
  MAX_REQUEST_TIMEOUT_WORKER_MS,
  type MonitorRequestResponse,
} from '../../types/monitor';
import {
  deleteMonitorRequest,
  monitorRequestKeys,
  updateMonitorRequest,
} from '../../api/monitorRequests';
import { ApiError } from '../../lib/apiClient';
import {
  computeNextRunAt,
  computeQuota,
  isNonIdempotentMethod,
} from '../../lib/schedule';
import { cn, formatUtcTimestamp } from '../../lib/utils';
import { Alert, Badge, EmptyState } from '../ui/Surface';
import { Button, RadixSwitch } from '../ui/FormControls';
import { ConfirmDestructiveDialog } from '../ui/Dialog';
import { InfoTooltip } from '../ui/Tooltip';
import { EffectiveActiveBadge, QuotaBar } from '../ui/StatusBadges';

export interface MonitorRequestsTableProps {
  monitorId: string;
  endpoints: MonitorRequestResponse[];
  onAddEndpoint: () => void;
  onBatchAddEndpoints: () => void;
  onEditEndpoint: (endpoint: MonitorRequestResponse) => void;
  onDeleted?: (requestId: string) => void;
  nowMs?: number;
}

export function MonitorRequestsTable({
  monitorId,
  endpoints,
  onAddEndpoint,
  onBatchAddEndpoints,
  onEditEndpoint,
  onDeleted,
  nowMs,
}: MonitorRequestsTableProps) {
  const queryClient = useQueryClient();
  const [pendingDelete, setPendingDelete] = useState<MonitorRequestResponse | null>(null);
  const [actionError, setActionError] = useState<string | null>(null);
  const [togglingIds, setTogglingIds] = useState<Set<string>>(() => new Set());

  const toggleMutation = useMutation({
    mutationFn: ({ requestId, nextActive }: { requestId: string; nextActive: boolean }) =>
      updateMonitorRequest(monitorId, requestId, { isActive: nextActive }),
    onMutate: ({ requestId }) => {
      setActionError(null);
      setTogglingIds((prev) => {
        const next = new Set(prev);
        next.add(requestId);
        return next;
      });
    },
    onSettled: (_data, _error, variables) => {
      setTogglingIds((prev) => {
        if (!prev.has(variables.requestId)) {
          return prev;
        }
        const next = new Set(prev);
        next.delete(variables.requestId);
        return next;
      });
    },
    onSuccess: async (updated) => {
      await Promise.all([
        queryClient.invalidateQueries({ queryKey: ['monitors'] }),
        queryClient.invalidateQueries({ queryKey: ['monitors', monitorId] }),
        queryClient.invalidateQueries({ queryKey: monitorRequestKeys.list(monitorId) }),
        queryClient.invalidateQueries({
          queryKey: monitorRequestKeys.detail(monitorId, updated.id),
        }),
      ]);
    },
    onError: (err) => {
      setActionError(
        err instanceof ApiError ? err.message : 'Unable to update endpoint active state.',
      );
    },
  });

  const deleteMutation = useMutation({
    mutationFn: (requestId: string) => deleteMonitorRequest(monitorId, requestId),
    onMutate: () => {
      setActionError(null);
    },
    onSuccess: async (_, requestId) => {
      setPendingDelete(null);
      await Promise.all([
        queryClient.invalidateQueries({ queryKey: ['monitors'] }),
        queryClient.invalidateQueries({ queryKey: ['monitors', monitorId] }),
        queryClient.invalidateQueries({ queryKey: monitorRequestKeys.list(monitorId) }),
      ]);
      onDeleted?.(requestId);
    },
    onError: (err) => {
      setActionError(err instanceof ApiError ? err.message : 'Unable to delete endpoint.');
    },
  });

  if (endpoints.length === 0) {
    return (
      <EmptyState
        heading="No scheduled endpoints on this monitor"
        body="Parent monitors hold shared defaults only until at least one endpoint path is registered. Click Add Endpoint or Batch Add Endpoints to start scheduling checks."
        action={
          <>
            <Button variant="primary" onClick={onAddEndpoint}>
              Add Endpoint
            </Button>
            <Button variant="secondary" onClick={onBatchAddEndpoints}>
              Batch Add Endpoints
            </Button>
          </>
        }
      />
    );
  }

  const quota = computeQuota(endpoints.length);

  return (
    <Tooltip.Provider delayDuration={200}>
      <div className="space-y-md">
        <div className="flex flex-wrap items-center justify-between gap-md rounded-2xl border border-border bg-well px-md py-sm">
          <div className="flex flex-wrap items-center gap-md">
            <span className="tabular-telemetry text-[14px] font-semibold text-ink">
              {quota.endpointCountLabel}
            </span>
            <div className="w-48">
              <QuotaBar endpointCount={endpoints.length} />
            </div>
          </div>

          <div className="flex flex-wrap items-center gap-sm">
            <Button variant="secondary" onClick={onBatchAddEndpoints}>
              Batch Add Endpoints
            </Button>
            <Button variant="primary" onClick={onAddEndpoint}>
              Add Endpoint
            </Button>
          </div>
        </div>

        {actionError && (
          <Alert tone="error" onDismiss={() => setActionError(null)}>
            {actionError}
          </Alert>
        )}

        <div className="overflow-x-auto rounded-2xl border border-border bg-surface">
          <table className="w-full min-w-[780px] border-collapse text-left">
            <thead>
              <tr className="border-b border-border bg-chrome text-[12px] font-semibold leading-[1.33] text-muted">
                <th className="px-sm py-sm">Endpoint</th>
                <th className="px-sm py-sm">Status &amp; Inheritance</th>
                <th className="px-sm py-sm">Schedule &amp; Next Run</th>
                <th className="px-sm py-sm">Target &amp; Warnings</th>
                <th className="px-sm py-sm">Active</th>
                <th className="px-sm py-sm text-right">Actions</th>
              </tr>
            </thead>
            <tbody className="divide-y divide-border text-[14px]">
              {endpoints.map((ep) => {
                const methodStr = String(ep.requestMethod || 'GET').toUpperCase();
                const nonIdempotent = isNonIdempotentMethod(methodStr);
                const nextRun = computeNextRunAt(
                  ep.scheduleAnchorAt,
                  ep.intervalSeconds,
                  nowMs,
                );
                const nextRunIso = nextRun ? nextRun.toISOString() : null;
                const detailPath = `/monitors/${encodeURIComponent(monitorId)}/requests/${encodeURIComponent(ep.id)}`;

                return (
                  <tr
                    key={ep.id}
                    className="min-h-[48px] transition-colors hover:bg-chrome/60"
                  >
                    <td className="px-sm py-sm align-top">
                      <div className="space-y-xs">
                        <div className="flex flex-wrap items-center gap-xs">
                          <Badge
                            variant={nonIdempotent ? 'amber' : 'slate'}
                            className={cn(
                              'tabular-telemetry px-1.5 py-0',
                              nonIdempotent && 'border-amber-border',
                            )}
                          >
                            {methodStr}
                          </Badge>
                          <Link
                            to={detailPath}
                            className="font-semibold text-ink hover:text-sky-link hover:underline"
                          >
                            {ep.name}
                          </Link>
                        </div>

                        <Tooltip.Root>
                          <Tooltip.Trigger asChild>
                            <span
                              tabIndex={0}
                              className="tabular-telemetry block max-w-[220px] break-all text-[12px] font-normal text-muted"
                            >
                              {ep.path}
                            </span>
                          </Tooltip.Trigger>
                          <Tooltip.Portal>
                            <Tooltip.Content
                              side="top"
                              sideOffset={6}
                              className="tabular-telemetry z-50 max-w-[360px] break-all rounded-xl border border-tile-border bg-control px-sm py-xs text-[12px] text-ink shadow-[0_14px_32px_-12px_rgba(0,0,0,0.85)]"
                            >
                              {ep.path}
                              <Tooltip.Arrow className="fill-control" />
                            </Tooltip.Content>
                          </Tooltip.Portal>
                        </Tooltip.Root>
                      </div>
                    </td>

                    <td className="px-sm py-sm align-top">
                      <div className="space-y-1">
                        <div>
                          <EffectiveActiveBadge
                            isActive={ep.isActive}
                            effectiveActive={ep.effectiveActive}
                          />
                        </div>
                        <div className="flex flex-wrap items-center gap-x-1.5 gap-y-0.5 text-[12px] text-muted">
                          <span
                            className={cn(
                              'font-normal',
                              ep.inheritsMonitorDefaults && 'text-sky-link font-semibold',
                            )}
                          >
                            {ep.inheritsMonitorDefaults ? 'Inherits Defaults' : 'Custom Schedule'}
                          </span>
                          <span aria-hidden="true">·</span>
                          <span>
                            {ep.inheritsDefaultInterval ? 'Default Interval' : 'Custom Interval'}
                          </span>
                          <span aria-hidden="true">·</span>
                          <span>
                            {ep.inheritsDefaultTimeout ? 'Default Timeout' : 'Custom Timeout'}
                          </span>
                        </div>
                      </div>
                    </td>

                    <td className="px-sm py-sm align-top">
                      <div className="space-y-xs text-[12px]">
                        <div className="flex flex-wrap items-center gap-xs">
                          <span className="tabular-telemetry font-semibold text-ink">
                            {ep.intervalSeconds}s · {ep.timeoutMs}ms
                          </span>
                          <Badge variant="slate" className="tabular-telemetry">
                            v{ep.version}
                          </Badge>
                          {ep.timeoutMs > MAX_REQUEST_TIMEOUT_WORKER_MS && (
                            <Badge variant="amber">&gt; 30s clamped</Badge>
                          )}
                        </div>
                        <p className="tabular-telemetry text-muted">
                          Anchor: {formatUtcTimestamp(ep.scheduleAnchorAt)}
                        </p>
                        <p className="tabular-telemetry text-ink">
                          Next run: {formatUtcTimestamp(nextRunIso)}
                        </p>
                      </div>
                    </td>

                    <td className="px-sm py-sm align-top">
                      <div className="space-y-xs text-[12px]">
                        <div className="tabular-telemetry font-semibold text-ink">
                          HTTP {ep.expectedStatusCode} ·{' '}
                          {ep.expectedResponseTimeMs != null
                            ? `≤ ${ep.expectedResponseTimeMs} ms`
                            : '—'}
                        </div>
                        {ep.warnings.length > 0 && (
                          <div className="flex items-center gap-xs">
                            <Badge variant="amber">
                              {ep.warnings.length} warning{ep.warnings.length === 1 ? '' : 's'}
                            </Badge>
                            <InfoTooltip
                              label={`Warnings for ${ep.name}`}
                              content={
                                <ul className="space-y-xs">
                                  {ep.warnings.map((warning, idx) => (
                                    <li key={idx}>{warning}</li>
                                  ))}
                                </ul>
                              }
                            />
                          </div>
                        )}
                      </div>
                    </td>

                    <td className="px-sm py-sm align-top">
                      <RadixSwitch
                        checked={ep.isActive}
                        disabled={togglingIds.has(ep.id)}
                        ariaLabel={`Toggle active state for ${ep.name}`}
                        onCheckedChange={(checked) =>
                          toggleMutation.mutate({ requestId: ep.id, nextActive: checked })
                        }
                      />
                    </td>

                    <td className="px-sm py-sm align-top">
                      <div className="flex items-center justify-end gap-xs">
                        <Tooltip.Root>
                          <Tooltip.Trigger asChild>
                            <Link
                              to={detailPath}
                              aria-label={`View Telemetry & Results for ${ep.name}`}
                              className="inline-flex min-h-[44px] min-w-[44px] items-center justify-center rounded-xl border border-control-border bg-control px-sm text-[12px] font-semibold text-ink hover:bg-control-hover md:min-h-[34px] md:min-w-[34px]"
                            >
                              <Activity className="h-4 w-4 shrink-0" aria-hidden="true" />
                              <span className="sr-only">View Telemetry &amp; Results</span>
                            </Link>
                          </Tooltip.Trigger>
                          <Tooltip.Portal>
                            <Tooltip.Content
                              side="top"
                              sideOffset={6}
                              className="z-50 rounded-xl border border-tile-border bg-control px-sm py-xs text-[12px] text-ink shadow-[0_14px_32px_-12px_rgba(0,0,0,0.85)]"
                            >
                              View Telemetry &amp; Results
                              <Tooltip.Arrow className="fill-control" />
                            </Tooltip.Content>
                          </Tooltip.Portal>
                        </Tooltip.Root>

                        <Tooltip.Root>
                          <Tooltip.Trigger asChild>
                            <Button
                              variant="icon"
                              aria-label={`Edit Endpoint ${ep.name}`}
                              onClick={() => onEditEndpoint(ep)}
                              className="md:min-h-[34px] md:min-w-[34px]"
                            >
                              <Pencil className="h-4 w-4" aria-hidden="true" />
                            </Button>
                          </Tooltip.Trigger>
                          <Tooltip.Portal>
                            <Tooltip.Content
                              side="top"
                              sideOffset={6}
                              className="z-50 rounded-xl border border-tile-border bg-control px-sm py-xs text-[12px] text-ink shadow-[0_14px_32px_-12px_rgba(0,0,0,0.85)]"
                            >
                              Edit Endpoint
                              <Tooltip.Arrow className="fill-control" />
                            </Tooltip.Content>
                          </Tooltip.Portal>
                        </Tooltip.Root>

                        <Tooltip.Root>
                          <Tooltip.Trigger asChild>
                            <Button
                              variant="icon"
                              aria-label={`Delete Endpoint ${ep.name}`}
                              onClick={() => setPendingDelete(ep)}
                              className="border-rose-border/70 hover:bg-rose-bg md:min-h-[34px] md:min-w-[34px]"
                            >
                              <Trash2 className="h-4 w-4 text-rose-ink" aria-hidden="true" />
                            </Button>
                          </Tooltip.Trigger>
                          <Tooltip.Portal>
                            <Tooltip.Content
                              side="top"
                              sideOffset={6}
                              className="z-50 rounded-xl border border-tile-border bg-control px-sm py-xs text-[12px] text-ink shadow-[0_14px_32px_-12px_rgba(0,0,0,0.85)]"
                            >
                              Delete Endpoint
                              <Tooltip.Arrow className="fill-control" />
                            </Tooltip.Content>
                          </Tooltip.Portal>
                        </Tooltip.Root>
                      </div>
                    </td>
                  </tr>
                );
              })}
            </tbody>
          </table>
        </div>

        <ConfirmDestructiveDialog
          open={pendingDelete !== null}
          onOpenChange={(open) => {
            if (!open && !deleteMutation.isPending) {
              setPendingDelete(null);
            }
          }}
          title={pendingDelete ? `Delete Endpoint '${pendingDelete.name}'` : 'Delete Endpoint'}
          description={
            pendingDelete
              ? `Stops scheduled execution for ${pendingDelete.requestMethod} ${pendingDelete.path} via REQUEST_DELETED outbox event and removes its check results and incidents.`
              : ''
          }
          confirmLabel="Delete Endpoint"
          isPending={deleteMutation.isPending}
          onConfirm={() => {
            if (pendingDelete) {
              deleteMutation.mutate(pendingDelete.id);
            }
          }}
        />
      </div>
    </Tooltip.Provider>
  );
}
