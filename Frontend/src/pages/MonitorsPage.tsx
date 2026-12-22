import { useMemo, useState } from 'react';
import { Link } from 'react-router';
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { Tooltip } from 'radix-ui';
import { ArrowUpRight, Pencil, Plus, RefreshCw, Search, Trash2 } from 'lucide-react';
import type { MonitorResponse } from '../types/monitor';
import {
  deleteMonitor,
  listMonitors,
  monitorKeys,
  updateMonitor,
} from '../api/monitors';
import { usePolling } from '../context/PollingContext';
import { ApiError } from '../lib/apiClient';
import { computeQuota } from '../lib/schedule';
import { cn, formatUtcTimestamp } from '../lib/utils';
import {
  Alert,
  Badge,
  Card,
  CardContent,
  CardHeader,
  CardTitle,
  EmptyState,
  SkeletonBlock,
} from '../components/ui/Surface';
import { Button, Input, RadixSwitch } from '../components/ui/FormControls';
import { ConfirmDestructiveDialog } from '../components/ui/Dialog';
import { InfoTooltip } from '../components/ui/Tooltip';
import { EffectiveActiveBadge, QuotaBar } from '../components/ui/StatusBadges';
import { MonitorFormDialog } from '../components/monitors/MonitorFormDialog';

type MonitorStatusFilter = 'ALL' | 'ACTIVE' | 'PAUSED';

export function MonitorsPage() {
  const queryClient = useQueryClient();
  const { pollingIntervalMs } = usePolling();

  const [searchQuery, setSearchQuery] = useState('');
  const [statusFilter, setStatusFilter] = useState<MonitorStatusFilter>('ALL');
  const [formState, setFormState] = useState<{ open: boolean; monitor: MonitorResponse | null }>({
    open: false,
    monitor: null,
  });
  const [pendingDelete, setPendingDelete] = useState<MonitorResponse | null>(null);
  const [propagationNotice, setPropagationNotice] = useState<string | null>(null);
  const [actionError, setActionError] = useState<string | null>(null);
  const [togglingIds, setTogglingIds] = useState<Set<string>>(() => new Set());

  const monitorsQuery = useQuery({
    queryKey: monitorKeys.all,
    queryFn: listMonitors,
    refetchInterval: pollingIntervalMs,
  });

  const toggleMutation = useMutation({
    mutationFn: ({ monitorId, nextActive }: { monitorId: string; nextActive: boolean }) =>
      // Omit defaultRequestConfig and endpoints so pause/resume stays idempotent (S-2).
      updateMonitor(monitorId, { isActive: nextActive }),
    onMutate: ({ monitorId }) => {
      setActionError(null);
      setTogglingIds((prev) => {
        const next = new Set(prev);
        next.add(monitorId);
        return next;
      });
    },
    onSettled: (_data, _error, variables) => {
      setTogglingIds((prev) => {
        if (!prev.has(variables.monitorId)) {
          return prev;
        }
        const next = new Set(prev);
        next.delete(variables.monitorId);
        return next;
      });
    },
    onSuccess: async (updated) => {
      setPropagationNotice(
        `Monitor state updated (isActive: ${updated.isActive ? 'true' : 'false'}). Child endpoints were updated while preserving their existing schedule anchors.`,
      );
      await Promise.all([
        queryClient.invalidateQueries({ queryKey: monitorKeys.all }),
        queryClient.invalidateQueries({ queryKey: monitorKeys.detail(updated.id) }),
      ]);
    },
    onError: (err) => {
      setActionError(
        err instanceof ApiError
          ? err.message
          : 'Request could not be completed (Network error: API server unreachable). Check connectivity and click Retry Request.',
      );
    },
  });

  const deleteMutation = useMutation({
    mutationFn: (monitorId: string) => deleteMonitor(monitorId),
    onMutate: () => {
      setActionError(null);
    },
    onSuccess: async (_, monitorId) => {
      setPendingDelete(null);
      await Promise.all([
        queryClient.invalidateQueries({ queryKey: monitorKeys.all }),
        queryClient.invalidateQueries({ queryKey: monitorKeys.detail(monitorId) }),
      ]);
    },
    onError: (err) => {
      setActionError(
        err instanceof ApiError
          ? err.message
          : 'Request could not be completed (Network error: API server unreachable). Check connectivity and click Retry Request.',
      );
    },
  });

  const monitors = useMemo(() => monitorsQuery.data ?? [], [monitorsQuery.data]);

  const filteredMonitors = useMemo(() => {
    const query = searchQuery.trim().toLowerCase();
    return monitors.filter((monitor) => {
      if (statusFilter === 'ACTIVE' && !monitor.isActive) {
        return false;
      }
      if (statusFilter === 'PAUSED' && monitor.isActive) {
        return false;
      }
      if (!query) {
        return true;
      }
      return (
        monitor.name.toLowerCase().includes(query) ||
        monitor.url.toLowerCase().includes(query)
      );
    });
  }, [monitors, searchQuery, statusFilter]);

  const openCreateDialog = () => {
    setFormState({ open: true, monitor: null });
  };

  const openEditDialog = (monitor: MonitorResponse) => {
    setFormState({ open: true, monitor });
  };

  return (
    <Tooltip.Provider delayDuration={200}>
      <div className="space-y-lg">
        <div className="flex flex-wrap items-start justify-between gap-md">
          <div>
            <h1 className="text-[28px] font-semibold leading-[1.15] tracking-[-0.02em] text-ink">
              Monitors
            </h1>
            <p className="mt-xs text-[14px] font-normal text-muted">
              Manage parent target base URLs, shared scheduling/auth defaults, and child endpoint
              quotas.
            </p>
          </div>
          <Button variant="primary" onClick={openCreateDialog}>
            <Plus className="h-4 w-4" aria-hidden="true" />
            <span>Create Monitor</span>
          </Button>
        </div>

        <div className="flex flex-wrap items-center justify-between gap-md rounded-2xl border border-border bg-surface p-sm sm:p-md">
          <div className="relative min-w-[240px] flex-1">
            <Search
              className="pointer-events-none absolute left-3 top-1/2 h-4 w-4 -translate-y-1/2 text-muted"
              aria-hidden="true"
            />
            <Input
              aria-label="Search monitors"
              value={searchQuery}
              onChange={(e) => setSearchQuery(e.target.value)}
              placeholder="Search monitors by name or URL..."
              className="pl-9"
            />
          </div>

          <div className="flex flex-wrap items-center gap-xs" role="group" aria-label="Status filter">
            {(
              [
                { value: 'ALL', label: 'All Monitors' },
                { value: 'ACTIVE', label: 'Active' },
                { value: 'PAUSED', label: 'Paused' },
              ] as const
            ).map((opt) => {
              const selected = statusFilter === opt.value;
              return (
                <Button
                  key={opt.value}
                  variant="secondary"
                  aria-pressed={selected}
                  onClick={() => setStatusFilter(opt.value)}
                  className={cn(
                    selected && 'border-sky-signal bg-[#0369A1]/25 text-sky-link',
                  )}
                >
                  {opt.label}
                </Button>
              );
            })}
          </div>
        </div>

        {propagationNotice && (
          <Alert
            tone="warning"
            title="Schedule State Updated"
            onDismiss={() => setPropagationNotice(null)}
          >
            {propagationNotice}
          </Alert>
        )}

        {actionError && (
          <Alert tone="error" onDismiss={() => setActionError(null)}>
            {actionError}
          </Alert>
        )}

        {monitorsQuery.isLoading ? (
          <div className="grid grid-cols-1 gap-md md:grid-cols-2" aria-label="Loading monitors">
            <SkeletonBlock className="h-64 w-full" />
            <SkeletonBlock className="h-64 w-full" />
          </div>
        ) : monitorsQuery.isError ? (
          <Alert tone="error" title="Unable to Load Monitors">
            <div className="space-y-sm">
              <p>
                {monitorsQuery.error instanceof ApiError
                  ? monitorsQuery.error.message
                  : 'Request could not be completed (Network error: API server unreachable). Check connectivity and click Retry Request.'}
              </p>
              <div>
                <Button variant="secondary" onClick={() => void monitorsQuery.refetch()}>
                  <RefreshCw className="h-4 w-4" aria-hidden="true" />
                  <span>Retry Request</span>
                </Button>
              </div>
            </div>
          </Alert>
        ) : monitors.length === 0 ? (
          <EmptyState
            heading="No monitors configured yet"
            body="Register a target base URL (http:// or https://) and attach endpoints to begin scheduled uptime monitoring. Click Create Monitor to add your first service."
            action={
              <Button variant="primary" onClick={openCreateDialog}>
                Create Monitor
              </Button>
            }
          />
        ) : filteredMonitors.length === 0 ? (
          <EmptyState
            heading="No monitors match your current filter"
            body="Clear your search text or switch the status filter back to All Monitors to view your fleet."
            action={
              <Button
                variant="secondary"
                onClick={() => {
                  setSearchQuery('');
                  setStatusFilter('ALL');
                }}
              >
                Reset Filters
              </Button>
            }
          />
        ) : (
          <div className="grid grid-cols-1 gap-md md:grid-cols-2">
            {filteredMonitors.map((monitor) => {
              const endpoints = monitor.endpoints ?? [];
              const quota = computeQuota(endpoints.length);
              const defaultHeaderCount = monitor.defaultRequestConfig?.headers?.length ?? 0;
              const defaultAuthType = monitor.defaultRequestConfig?.auth?.type ?? 'NONE';
              const hasDefaultConfig =
                defaultHeaderCount > 0 || (defaultAuthType !== 'NONE' && Boolean(defaultAuthType));

              return (
                <Card key={monitor.id} className="min-w-0 overflow-hidden">
                  <CardHeader>
                    <div className="min-w-0 flex-1 space-y-xs">
                      <div className="flex flex-wrap items-center gap-sm">
                        <CardTitle className="truncate">{monitor.name}</CardTitle>
                        <EffectiveActiveBadge
                          isActive={monitor.isActive}
                          effectiveActive={monitor.isActive}
                          pausedLabel="PAUSED"
                        />
                      </div>
                      <div className="flex min-w-0 items-center gap-xs">
                        <span className="tabular-telemetry min-w-0 flex-1 break-all text-[12px] text-muted sm:text-[14px]">
                          {monitor.url}
                        </span>
                        <InfoTooltip
                          label={`Full URL for ${monitor.name}`}
                          content={
                            <span className="tabular-telemetry break-all">{monitor.url}</span>
                          }
                        />
                      </div>
                    </div>

                    <div className="flex items-center gap-xs">
                      <RadixSwitch
                        checked={monitor.isActive}
                        disabled={togglingIds.has(monitor.id)}
                        ariaLabel={
                          monitor.isActive
                            ? `Pause Monitor ${monitor.name}`
                            : `Resume Monitor ${monitor.name}`
                        }
                        onCheckedChange={(checked) =>
                          toggleMutation.mutate({ monitorId: monitor.id, nextActive: checked })
                        }
                      />
                    </div>
                  </CardHeader>

                  <CardContent className="space-y-md">
                    <div className="grid grid-cols-2 gap-sm rounded-2xl border border-border bg-well p-sm text-[12px]">
                      <div>
                        <span className="block font-semibold text-muted">Default Interval</span>
                        <span className="tabular-telemetry font-semibold text-ink">
                          {monitor.defaultIntervalSeconds != null
                            ? `${monitor.defaultIntervalSeconds}s`
                            : 'Not configured'}
                        </span>
                      </div>
                      <div>
                        <span className="block font-semibold text-muted">Default Timeout</span>
                        <span className="tabular-telemetry font-semibold text-ink">
                          {monitor.defaultTimeoutMs != null
                            ? `${monitor.defaultTimeoutMs} ms`
                            : 'Not configured'}
                        </span>
                      </div>
                      <div>
                        <span className="block font-semibold text-muted">Shared Anchor</span>
                        <span className="tabular-telemetry font-semibold text-ink">
                          {monitor.sharedAnchorAt
                            ? formatUtcTimestamp(monitor.sharedAnchorAt)
                            : 'Not configured'}
                        </span>
                      </div>
                      <div>
                        <span className="block font-semibold text-muted">Default Config</span>
                        <span className="tabular-telemetry font-semibold text-ink">
                          {hasDefaultConfig
                            ? `${defaultHeaderCount} hdr · ${defaultAuthType}`
                            : 'Not configured'}
                        </span>
                      </div>
                    </div>

                    <div className="flex flex-wrap items-center gap-xs">
                      {monitor.syncScheduleAnchor && (
                        <Badge variant="accent">Sync Anchor Enabled</Badge>
                      )}
                      <Badge variant="slate" className="tabular-telemetry">
                        {quota.endpointCountLabel}
                      </Badge>
                    </div>

                    <QuotaBar endpointCount={endpoints.length} />

                    <div className="flex flex-wrap items-center justify-between gap-sm border-t border-border pt-md">
                      <Link
                        to={`/monitors/${monitor.id}`}
                        className="inline-flex min-h-[40px] items-center gap-xs rounded-xl border border-control-border bg-control px-md py-sm text-[14px] font-semibold text-ink hover:border-control-border-hover hover:bg-control-hover"
                      >
                        <span>Inspect Monitor</span>
                        <ArrowUpRight className="h-4 w-4" aria-hidden="true" />
                      </Link>

                      <div className="flex items-center gap-xs">
                        <Tooltip.Root>
                          <Tooltip.Trigger asChild>
                            <Button
                              variant="icon"
                              aria-label={`Edit Monitor ${monitor.name}`}
                              onClick={() => openEditDialog(monitor)}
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
                              Edit Monitor
                              <Tooltip.Arrow className="fill-control" />
                            </Tooltip.Content>
                          </Tooltip.Portal>
                        </Tooltip.Root>

                        <Tooltip.Root>
                          <Tooltip.Trigger asChild>
                            <Button
                              variant="icon"
                              aria-label={`Delete Monitor ${monitor.name}`}
                              onClick={() => setPendingDelete(monitor)}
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
                              Delete Monitor
                              <Tooltip.Arrow className="fill-control" />
                            </Tooltip.Content>
                          </Tooltip.Portal>
                        </Tooltip.Root>
                      </div>
                    </div>
                  </CardContent>
                </Card>
              );
            })}
          </div>
        )}

        <MonitorFormDialog
          open={formState.open}
          onOpenChange={(nextOpen) =>
            setFormState((prev) => ({ ...prev, open: nextOpen }))
          }
          monitor={formState.monitor}
        />

        <ConfirmDestructiveDialog
          open={Boolean(pendingDelete)}
          onOpenChange={(nextOpen) => {
            if (!nextOpen) {
              setPendingDelete(null);
            }
          }}
          title={`Delete Monitor '${pendingDelete?.name ?? ''}'`}
          description={`Permanently deletes this parent monitor and cascades removal to all ${
            pendingDelete?.endpoints?.length ?? 0
          } child monitor_requests, dispatching REQUEST_DELETED outbox events and removing result/incident history.`}
          confirmLabel="Delete Monitor"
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
