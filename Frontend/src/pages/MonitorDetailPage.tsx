import { useMemo, useState } from 'react';
import { Link, useNavigate, useParams } from 'react-router';
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { Tooltip } from 'radix-ui';
import { ArrowLeft, Check, Copy, Pencil, RefreshCw, Trash2 } from 'lucide-react';
import {
  deleteMonitor,
  getMonitor,
  monitorKeys,
  updateMonitor,
} from '../api/monitors';
import { listMonitorRequests, monitorRequestKeys } from '../api/monitorRequests';
import {
  buildRequestIndexFromMonitors,
  incidentKeys,
  listMonitorIncidents,
} from '../api/incidents';
import { usePolling } from '../context/PollingContext';
import { ApiError } from '../lib/apiClient';
import { computeQuota } from '../lib/schedule';
import { formatUtcTimestamp } from '../lib/utils';
import type { MonitorRequestResponse } from '../types/monitor';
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
import {
  Button,
  FieldLabel,
  RadixSelect,
  RadixSwitch,
  RadixTabs,
} from '../components/ui/FormControls';
import { ConfirmDestructiveDialog } from '../components/ui/Dialog';
import { EffectiveActiveBadge, QuotaBar } from '../components/ui/StatusBadges';
import { MonitorFormDialog } from '../components/monitors/MonitorFormDialog';
import { TestAllResultsPanel } from '../components/monitors/TestAllResultsPanel';
import { RequestConfigSummary } from '../components/requests/RequestConfigSummary';
import { MonitorRequestsTable } from '../components/requests/MonitorRequestsTable';
import { RequestFormDrawer } from '../components/requests/RequestFormDrawer';
import { BatchAddEndpointsDialog } from '../components/requests/BatchAddEndpointsDialog';
import { IncidentTable, type IncidentTableRow } from '../components/incidents/IncidentTable';
import { IncidentDetailDrawer } from '../components/incidents/IncidentDetailDrawer';

type DetailTab = 'endpoints' | 'incidents';
type IncidentStatusFilter = 'ALL' | 'OPEN' | 'RESOLVED';

const INCIDENT_PAGE_SIZE = 20;

export function MonitorDetailPage() {
  const { monitorId = '' } = useParams<{ monitorId: string }>();
  const navigate = useNavigate();
  const queryClient = useQueryClient();
  const { pollingIntervalMs } = usePolling();

  const [activeTab, setActiveTab] = useState<DetailTab>('endpoints');
  const [copiedUrl, setCopiedUrl] = useState(false);
  const [propagationNotice, setPropagationNotice] = useState<string | null>(null);
  const [actionError, setActionError] = useState<string | null>(null);

  const [editMonitorOpen, setEditMonitorOpen] = useState(false);
  const [deleteDialogOpen, setDeleteDialogOpen] = useState(false);
  const [requestDrawer, setRequestDrawer] = useState<{
    open: boolean;
    request: MonitorRequestResponse | null;
  }>({ open: false, request: null });
  const [batchDialogOpen, setBatchDialogOpen] = useState(false);

  const [incidentStatusFilter, setIncidentStatusFilter] =
    useState<IncidentStatusFilter>('ALL');
  const [selectedEndpointId, setSelectedEndpointId] = useState<string>('ALL');
  const [incidentPage, setIncidentPage] = useState<number>(0);
  const [selectedIncidentId, setSelectedIncidentId] = useState<string | null>(null);

  const monitorQuery = useQuery({
    queryKey: monitorKeys.detail(monitorId),
    queryFn: () => getMonitor(monitorId),
    enabled: Boolean(monitorId),
    refetchInterval: pollingIntervalMs,
    retry: false,
  });

  const fallbackRequestsQuery = useQuery({
    queryKey: monitorRequestKeys.list(monitorId),
    queryFn: () => listMonitorRequests(monitorId),
    enabled: Boolean(
      monitorId && monitorQuery.isSuccess && monitorQuery.data?.endpoints === undefined,
    ),
    refetchInterval: pollingIntervalMs,
  });

  const resolvedParam =
    incidentStatusFilter === 'ALL' ? undefined : incidentStatusFilter === 'RESOLVED';

  const incidentsQuery = useQuery({
    queryKey: incidentKeys.monitor(monitorId, {
      resolved: resolvedParam,
      requestId: selectedEndpointId === 'ALL' ? undefined : selectedEndpointId,
      page: incidentPage,
      size: INCIDENT_PAGE_SIZE,
    }),
    queryFn: () =>
      listMonitorIncidents(monitorId, {
        resolved: resolvedParam,
        requestId: selectedEndpointId === 'ALL' ? undefined : selectedEndpointId,
        page: incidentPage,
        size: INCIDENT_PAGE_SIZE,
      }),
    enabled: Boolean(monitorId && monitorQuery.isSuccess && activeTab === 'incidents'),
    refetchInterval: pollingIntervalMs,
  });

  const toggleMonitorMutation = useMutation({
    mutationFn: (nextActive: boolean) =>
      // Omit defaultRequestConfig and endpoints to preserve encrypted secrets and scheduleAnchorAt (S-2).
      updateMonitor(monitorId, { isActive: nextActive }),
    onMutate: () => {
      setActionError(null);
    },
    onSuccess: async (updated) => {
      setPropagationNotice(
        `Monitor state updated (isActive: ${updated.isActive ? 'true' : 'false'}). Child endpoints were updated while preserving their existing schedule anchors.`,
      );
      await Promise.all([
        queryClient.invalidateQueries({ queryKey: monitorKeys.all }),
        queryClient.invalidateQueries({ queryKey: monitorKeys.detail(updated.id) }),
        queryClient.invalidateQueries({ queryKey: monitorRequestKeys.list(updated.id) }),
      ]);
    },
    onError: (err) => {
      setActionError(
        err instanceof ApiError
          ? err.message
          : 'Request could not be completed. Check connectivity and click Retry Request.',
      );
    },
  });

  const deleteMonitorMutation = useMutation({
    mutationFn: () => deleteMonitor(monitorId),
    onMutate: () => {
      setActionError(null);
    },
    onSuccess: async () => {
      setDeleteDialogOpen(false);
      await queryClient.invalidateQueries({ queryKey: monitorKeys.all });
      queryClient.removeQueries({ queryKey: monitorKeys.detail(monitorId) });
      void navigate('/monitors', { replace: true });
    },
    onError: (err) => {
      setActionError(
        err instanceof ApiError
          ? err.message
          : 'Request could not be completed. Check connectivity and click Retry Request.',
      );
    },
  });

  const monitor = monitorQuery.data;
  const endpoints = useMemo<MonitorRequestResponse[]>(
    () => monitor?.endpoints ?? fallbackRequestsQuery.data ?? [],
    [fallbackRequestsQuery.data, monitor?.endpoints],
  );

  const requestIndex = useMemo(
    () =>
      monitor
        ? buildRequestIndexFromMonitors([{ ...monitor, endpoints }])
        : {},
    [endpoints, monitor],
  );

  const endpointFilterOptions = useMemo(
    () => [
      { value: 'ALL', label: `All Endpoints (${endpoints.length})` },
      ...endpoints.map((ep) => ({
        value: ep.id,
        label: `${ep.requestMethod} ${ep.path} — ${ep.name}`,
      })),
    ],
    [endpoints],
  );

  const incidentRows = useMemo<IncidentTableRow[]>(() => {
    const items = incidentsQuery.data?.items ?? [];
    return items.map((item) => {
      const meta = requestIndex[item.monitorRequestId];
      return {
        ...item,
        monitorId: monitor?.id ?? monitorId,
        monitorName: monitor?.name,
        requestName: meta?.requestName ?? item.monitorRequestId,
        requestPath: meta?.path ?? '',
        requestMethod: meta?.requestMethod ?? '',
      };
    });
  }, [incidentsQuery.data?.items, monitor?.id, monitor?.name, monitorId, requestIndex]);

  const selectedIncidentMeta = useMemo(() => {
    if (!selectedIncidentId) {
      return null;
    }
    const found = incidentRows.find((row) => row.id === selectedIncidentId);
    if (!found) {
      return null;
    }
    return (
      requestIndex[found.monitorRequestId] ?? {
        monitorId: monitor?.id ?? monitorId,
        monitorName: monitor?.name ?? 'Monitor',
        requestId: found.monitorRequestId,
      }
    );
  }, [incidentRows, monitor?.id, monitor?.name, monitorId, requestIndex, selectedIncidentId]);

  const isNotFoundOrForbidden =
    monitorQuery.error instanceof ApiError &&
    (monitorQuery.error.status === 404 || monitorQuery.error.status === 403);

  const handleCopyUrl = async () => {
    if (!monitor?.url) {
      return;
    }
    try {
      await navigator.clipboard?.writeText(monitor.url);
    } catch {
      // Clipboard may be unavailable in restricted contexts.
    }
    setCopiedUrl(true);
    window.setTimeout(() => setCopiedUrl(false), 1800);
  };

  if (monitorQuery.isPending) {
    return (
      <div className="mx-auto max-w-6xl space-y-lg" aria-label="Loading monitor detail">
        <SkeletonBlock className="h-10 w-64" />
        <SkeletonBlock className="h-44 w-full" />
        <SkeletonBlock className="h-64 w-full" />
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

  if (monitorQuery.isError || !monitor) {
    return (
      <div className="mx-auto max-w-3xl space-y-md py-xl">
        <Alert tone="error" title="Unable to Load Monitor">
          {monitorQuery.error instanceof ApiError
            ? monitorQuery.error.message
            : 'Request could not be completed. Check connectivity and click Retry Request.'}
        </Alert>
        <Button variant="secondary" onClick={() => void monitorQuery.refetch()}>
          <RefreshCw className="h-4 w-4" aria-hidden="true" />
          <span>Retry Request</span>
        </Button>
      </div>
    );
  }

  const quota = computeQuota(endpoints.length);
  const totalIncidentPages = Math.max(1, incidentsQuery.data?.totalPages ?? 1);
  const totalIncidentElements = incidentsQuery.data?.totalElements ?? 0;

  return (
    <Tooltip.Provider delayDuration={200}>
      <div className="mx-auto max-w-6xl space-y-lg">
        <div className="flex flex-wrap items-center justify-between gap-md">
          <Link
            to="/monitors"
            className="inline-flex min-h-[44px] items-center gap-xs text-[14px] font-semibold text-sky-link hover:text-sky-link-hover hover:underline"
          >
            <ArrowLeft className="h-4 w-4" aria-hidden="true" />
            <span>Return to Monitors</span>
          </Link>
        </div>

        {/* Monitor Command Header */}
        <Card>
          <CardContent className="space-y-md">
            <div className="flex flex-wrap items-start justify-between gap-md">
              <div className="min-w-0 flex-1 space-y-xs">
                <div className="flex flex-wrap items-center gap-sm">
                  <h1 className="text-[28px] font-semibold leading-[1.15] text-ink">
                    {monitor.name}
                  </h1>
                  <EffectiveActiveBadge
                    isActive={monitor.isActive}
                    effectiveActive={monitor.isActive}
                    pausedLabel="PAUSED"
                  />
                  {monitor.syncScheduleAnchor && (
                    <Badge variant="accent">Sync Anchor Enabled</Badge>
                  )}
                </div>

                <div className="flex flex-wrap items-center gap-xs">
                  <span className="tabular-telemetry break-all text-[14px] font-normal text-muted">
                    {monitor.url}
                  </span>
                  <Tooltip.Root>
                    <Tooltip.Trigger asChild>
                      <Button
                        variant="icon"
                        aria-label={`Copy URL for ${monitor.name}`}
                        onClick={() => void handleCopyUrl()}
                      >
                        {copiedUrl ? (
                          <Check className="h-4 w-4 text-emerald-ink" aria-hidden="true" />
                        ) : (
                          <Copy className="h-4 w-4" aria-hidden="true" />
                        )}
                      </Button>
                    </Tooltip.Trigger>
                    <Tooltip.Portal>
                      <Tooltip.Content
                        side="top"
                        sideOffset={6}
                        className="z-50 rounded-xl border border-tile-border bg-control px-sm py-xs text-[12px] text-ink shadow-[0_14px_32px_-12px_rgba(0,0,0,0.85)]"
                      >
                        {copiedUrl ? 'Copied URL' : 'Copy Base URL'}
                        <Tooltip.Arrow className="fill-control" />
                      </Tooltip.Content>
                    </Tooltip.Portal>
                  </Tooltip.Root>
                </div>
              </div>

              <div className="flex flex-wrap items-center gap-sm">
                <div className="flex items-center gap-sm rounded-xl border border-control-border bg-well px-sm py-xs">
                  <RadixSwitch
                    id="monitor-detail-active-switch"
                    checked={monitor.isActive}
                    disabled={toggleMonitorMutation.isPending}
                    ariaLabel={
                      monitor.isActive
                        ? `Pause Monitor ${monitor.name}`
                        : `Resume Monitor ${monitor.name}`
                    }
                    onCheckedChange={(checked) => toggleMonitorMutation.mutate(checked)}
                  />
                  <label
                    htmlFor="monitor-detail-active-switch"
                    className="text-[12px] font-semibold text-ink"
                  >
                    {monitor.isActive ? 'Pause Monitor' : 'Resume Monitor'}
                  </label>
                </div>

                <Button variant="secondary" onClick={() => setEditMonitorOpen(true)}>
                  <Pencil className="h-4 w-4" aria-hidden="true" />
                  <span>Edit Monitor</span>
                </Button>

                <Button
                  variant="secondary"
                  onClick={() => setDeleteDialogOpen(true)}
                  className="border-rose-border bg-rose-bg text-rose-ink hover:border-rose-stroke hover:bg-rose-bg/80 sm:ml-xs"
                >
                  <Trash2 className="h-4 w-4" aria-hidden="true" />
                  <span>Delete Monitor</span>
                </Button>
              </div>
            </div>

            <div className="max-w-sm">
              <QuotaBar endpointCount={endpoints.length} />
            </div>
          </CardContent>
        </Card>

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

        {/* Shared Defaults Summary Card */}
        <Card>
          <CardHeader>
            <CardTitle>Shared Defaults</CardTitle>
            <Badge variant={monitor.syncScheduleAnchor ? 'accent' : 'slate'}>
              Sync Anchor: {monitor.syncScheduleAnchor ? 'Enabled' : 'Disabled'}
            </Badge>
          </CardHeader>
          <CardContent className="space-y-md">
            <dl className="grid grid-cols-1 gap-md rounded-2xl border border-border bg-well p-md sm:grid-cols-2 lg:grid-cols-4">
              <div>
                <dt className="text-[12px] font-semibold text-muted">Default Interval</dt>
                <dd className="tabular-telemetry mt-xs text-[14px] font-semibold text-ink">
                  {monitor.defaultIntervalSeconds != null
                    ? `${monitor.defaultIntervalSeconds}s`
                    : 'Not configured'}
                </dd>
              </div>
              <div>
                <dt className="text-[12px] font-semibold text-muted">Default Timeout</dt>
                <dd className="tabular-telemetry mt-xs text-[14px] font-semibold text-ink">
                  {monitor.defaultTimeoutMs != null
                    ? `${monitor.defaultTimeoutMs} ms`
                    : 'Not configured'}
                </dd>
              </div>
              <div>
                <dt className="text-[12px] font-semibold text-muted">Sync Schedule Anchor</dt>
                <dd className="mt-xs text-[14px] font-semibold text-ink">
                  {monitor.syncScheduleAnchor ? 'Enabled' : 'Disabled'}
                </dd>
              </div>
              <div>
                <dt className="text-[12px] font-semibold text-muted">Shared Anchor (UTC)</dt>
                <dd className="tabular-telemetry mt-xs text-[14px] font-semibold text-ink">
                  {monitor.sharedAnchorAt
                    ? formatUtcTimestamp(monitor.sharedAnchorAt)
                    : 'Not configured'}
                </dd>
              </div>
            </dl>

            <div className="space-y-xs">
              <p className="text-[12px] font-semibold text-muted">
                Default Request Configuration (Redacted View)
              </p>
              <RequestConfigSummary config={monitor.defaultRequestConfig} isMonitorDefaults />
            </div>
          </CardContent>
        </Card>

        {/* M-1 Dry-Run Validation Card */}
        <TestAllResultsPanel monitorId={monitor.id} monitorName={monitor.name} />

        {/* Endpoints & Monitor Incidents Tabs */}
        <Card>
          <CardContent>
            <RadixTabs
              value={activeTab}
              onValueChange={(next) => setActiveTab(next as DetailTab)}
              ariaLabel="Monitor sections"
              items={[
                {
                  value: 'endpoints',
                  label: `Endpoints (${endpoints.length} / ${quota.displayQuota})`,
                  content: (
                    <MonitorRequestsTable
                      monitorId={monitor.id}
                      endpoints={endpoints}
                      onAddEndpoint={() => setRequestDrawer({ open: true, request: null })}
                      onBatchAddEndpoints={() => setBatchDialogOpen(true)}
                      onEditEndpoint={(ep) => setRequestDrawer({ open: true, request: ep })}
                    />
                  ),
                },
                {
                  value: 'incidents',
                  label: 'Monitor Incidents',
                  content: (
                    <div className="space-y-md">
                      <div className="flex flex-col gap-md rounded-2xl border border-border bg-well p-md md:flex-row md:items-end md:justify-between">
                        <div className="space-y-xs">
                          <p className="text-[12px] font-semibold text-muted">Incident Status</p>
                          <div
                            role="group"
                            aria-label="Filter monitor incidents by status"
                            className="inline-flex flex-wrap items-center gap-xs"
                          >
                            {(['ALL', 'OPEN', 'RESOLVED'] as const).map((status) => {
                              const selected = incidentStatusFilter === status;
                              return (
                                <Button
                                  key={status}
                                  variant="secondary"
                                  aria-pressed={selected}
                                  onClick={() => {
                                    setIncidentStatusFilter(status);
                                    setIncidentPage(0);
                                  }}
                                  className={
                                    selected
                                      ? 'border-sky-signal bg-[#0369A1]/25 text-sky-link'
                                      : undefined
                                  }
                                >
                                  {status}
                                </Button>
                              );
                            })}
                          </div>
                        </div>

                        <div className="w-full md:w-80">
                          <FieldLabel htmlFor="monitor-incidents-endpoint-filter">
                            Endpoint Filter
                          </FieldLabel>
                          <RadixSelect
                            id="monitor-incidents-endpoint-filter"
                            ariaLabel="Filter incidents by endpoint"
                            value={selectedEndpointId}
                            options={endpointFilterOptions}
                            onValueChange={(val) => {
                              setSelectedEndpointId(val);
                              setIncidentPage(0);
                            }}
                          />
                        </div>
                      </div>

                      {incidentsQuery.isError && (
                        <Alert tone="error" title="Unable to load monitor incidents">
                          <div className="flex flex-wrap items-center justify-between gap-md">
                            <span>
                              {incidentsQuery.error instanceof Error
                                ? incidentsQuery.error.message
                                : 'Request could not be completed. Check connectivity and click Retry Request.'}
                            </span>
                            <Button
                              variant="secondary"
                              onClick={() => void incidentsQuery.refetch()}
                            >
                              Retry Request
                            </Button>
                          </div>
                        </Alert>
                      )}

                      {incidentsQuery.isPending ? (
                        <div className="space-y-sm">
                          <SkeletonBlock className="h-10 w-full" />
                          <SkeletonBlock className="h-12 w-full" />
                        </div>
                      ) : incidentRows.length === 0 ? (
                        <EmptyState
                          heading="No incidents recorded for this scope"
                          body="Monitored endpoints are healthy or have not crossed consecutive failure thresholds. Switch status filters to inspect historical resolved incidents."
                          action={
                            (incidentStatusFilter !== 'ALL' ||
                              selectedEndpointId !== 'ALL') && (
                              <Button
                                variant="secondary"
                                onClick={() => {
                                  setIncidentStatusFilter('ALL');
                                  setSelectedEndpointId('ALL');
                                  setIncidentPage(0);
                                }}
                              >
                                Reset Filters
                              </Button>
                            )
                          }
                        />
                      ) : (
                        <div className="space-y-md">
                          <IncidentTable
                            incidents={incidentRows}
                            fallbackMonitorId={monitor.id}
                            fallbackMonitorName={monitor.name}
                            requestIndex={requestIndex}
                            onInspectIncident={(id) => setSelectedIncidentId(id)}
                          />
                          <Pagination
                            page={incidentPage}
                            totalPages={totalIncidentPages}
                            totalElements={totalIncidentElements}
                            onPageChange={(nextPage) => setIncidentPage(nextPage)}
                          />
                        </div>
                      )}
                    </div>
                  ),
                },
              ]}
            />
          </CardContent>
        </Card>

        <MonitorFormDialog
          open={editMonitorOpen}
          onOpenChange={setEditMonitorOpen}
          monitor={monitor}
        />

        <RequestFormDrawer
          open={requestDrawer.open}
          onOpenChange={(open) => setRequestDrawer((prev) => ({ ...prev, open }))}
          monitor={monitor}
          initialRequest={requestDrawer.request}
        />

        <BatchAddEndpointsDialog
          open={batchDialogOpen}
          onOpenChange={setBatchDialogOpen}
          monitor={monitor}
          existingEndpoints={endpoints}
        />

        <ConfirmDestructiveDialog
          open={deleteDialogOpen}
          onOpenChange={setDeleteDialogOpen}
          title={`Delete Monitor '${monitor.name}'`}
          description={`Permanently deletes this parent monitor and cascades removal to all ${endpoints.length} child monitor_requests, dispatching REQUEST_DELETED outbox events and removing result/incident history.`}
          confirmLabel="Delete Monitor"
          isPending={deleteMonitorMutation.isPending}
          onConfirm={() => deleteMonitorMutation.mutate()}
        />

        <IncidentDetailDrawer
          incidentId={selectedIncidentId}
          onOpenChange={(open) => {
            if (!open) {
              setSelectedIncidentId(null);
            }
          }}
          requestMeta={selectedIncidentMeta}
        />
      </div>
    </Tooltip.Provider>
  );
}
