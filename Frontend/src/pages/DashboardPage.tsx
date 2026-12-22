import { useMemo, useState } from 'react';
import { Link } from 'react-router';
import { useQuery } from '@tanstack/react-query';
import { Tooltip } from 'radix-ui';
import {
  Activity,
  AlertTriangle,
  ArrowUpRight,
  Globe,
  Radio,
  RefreshCw,
} from 'lucide-react';
import {
  buildRequestIndexFromMonitors,
  incidentKeys,
  listFleetIncidents,
} from '../api/incidents';
import { listMonitors, monitorKeys } from '../api/monitors';
import { usePolling } from '../context/PollingContext';
import { ApiError } from '../lib/apiClient';
import { cn } from '../lib/utils';
import {
  Alert,
  Card,
  CardContent,
  CardHeader,
  CardTitle,
  EmptyState,
  SkeletonBlock,
} from '../components/ui/Surface';
import { Button } from '../components/ui/FormControls';
import { EffectiveActiveBadge, QuotaBar } from '../components/ui/StatusBadges';
import { IncidentTable } from '../components/incidents/IncidentTable';
import { IncidentDetailDrawer } from '../components/incidents/IncidentDetailDrawer';

const MAX_QUICK_MONITORS = 6;
const MAX_OPEN_INCIDENTS_PREVIEW = 5;

export function DashboardPage() {
  const { pollingIntervalMs } = usePolling();
  const [selectedIncidentId, setSelectedIncidentId] = useState<string | null>(null);

  // API Connectivity is strictly derived from authenticated GET /api/v1/monitors (never :9091 /actuator/health).
  const monitorsQuery = useQuery({
    queryKey: monitorKeys.all,
    queryFn: listMonitors,
    refetchInterval: pollingIntervalMs,
  });

  const monitors = useMemo(() => monitorsQuery.data ?? [], [monitorsQuery.data]);
  const monitorIdsKey = useMemo(() => monitors.map((m) => m.id).join(','), [monitors]);

  const openIncidentsQuery = useQuery({
    queryKey: [...incidentKeys.fleet({ monitorId: 'ALL', resolved: false }), monitorIdsKey] as const,
    queryFn: () => listFleetIncidents(monitors, { resolved: false, size: 100 }),
    enabled: monitorsQuery.isSuccess,
    refetchInterval: pollingIntervalMs,
  });

  const requestIndex = useMemo(
    () => buildRequestIndexFromMonitors(monitors),
    [monitors],
  );

  const stats = useMemo(() => {
    let activeMonitors = 0;
    let totalChecks = 0;
    let activeChecks = 0;

    for (const monitor of monitors) {
      if (monitor.isActive) {
        activeMonitors += 1;
      }
      const endpoints = monitor.endpoints ?? [];
      totalChecks += endpoints.length;
      activeChecks += endpoints.filter((ep) => ep.effectiveActive).length;
    }

    return {
      totalMonitors: monitors.length,
      activeMonitors,
      totalChecks,
      activeChecks,
    };
  }, [monitors]);

  const openIncidents = useMemo(
    () => openIncidentsQuery.data?.items ?? [],
    [openIncidentsQuery.data?.items],
  );
  const failedIncidentMonitorsCount = openIncidentsQuery.data?.failedMonitors.length ?? 0;

  const selectedIncidentMeta = useMemo(() => {
    if (!selectedIncidentId) {
      return null;
    }
    const found = openIncidents.find((item) => item.id === selectedIncidentId);
    if (!found) {
      return null;
    }
    return (
      requestIndex[found.monitorRequestId] ?? {
        monitorId: found.monitorId,
        monitorName: found.monitorName,
        monitorUrl: found.monitorUrl,
        requestId: found.monitorRequestId,
        requestName: found.requestName,
        path: found.requestPath,
        requestMethod: found.requestMethod,
      }
    );
  }, [openIncidents, requestIndex, selectedIncidentId]);

  const connectivityState = monitorsQuery.isSuccess
    ? {
        label: 'Connected',
        badgeVariant: 'emerald' as const,
        valueClass: 'text-emerald-ink',
        hint: 'GET /api/v1/monitors OK',
      }
    : monitorsQuery.isError
      ? {
          label: 'Degraded',
          badgeVariant: 'rose' as const,
          valueClass: 'text-rose-ink',
          hint: 'GET /api/v1/monitors unreachable',
        }
      : {
          label: 'Checking',
          badgeVariant: 'slate' as const,
          valueClass: 'text-muted',
          hint: 'Querying /api/v1/monitors',
        };

  return (
    <Tooltip.Provider delayDuration={200}>
      <div className="mx-auto max-w-6xl space-y-lg">
        <div className="flex flex-wrap items-start justify-between gap-md">
          <div>
            <h1 className="text-[28px] font-semibold leading-[1.15] tracking-[-0.02em] text-ink">
              Telemetry Console
            </h1>
            <p className="mt-xs text-[14px] font-normal text-muted">
              Fleet overview for monitored services, active checks, open incidents, and API
              connectivity.
            </p>
          </div>
          <div className="flex flex-wrap items-center gap-sm">
            <Link
              to="/monitors"
              className="inline-flex min-h-[44px] items-center justify-center rounded-xl bg-gradient-to-r from-[#1D4ED8] via-[#0369A1] to-[#0F766E] px-md py-sm text-[14px] font-semibold text-white shadow-[0_12px_28px_-10px_rgba(3,105,161,0.5)] transition-all hover:from-[#1E40AF] hover:via-[#075985] hover:to-[#115E59]"
            >
              View Monitors
            </Link>
            <Link
              to="/incidents"
              className="inline-flex min-h-[44px] items-center justify-center rounded-xl border border-control-border bg-control px-md py-sm text-[14px] font-semibold text-ink transition-colors hover:border-control-border-hover hover:bg-control-hover"
            >
              View Incidents
            </Link>
          </div>
        </div>

        {/* 4-Card Fleet KPI Strip (1 col < 640px, 2 cols 768px, 4 cols >= 1024px) */}
        <section
          aria-label="Fleet KPI summary"
          className="grid grid-cols-1 gap-md sm:grid-cols-2 lg:grid-cols-4"
        >
          <Card>
            <CardContent className="space-y-xs">
              <div className="flex items-center justify-between gap-sm">
                <span className="text-[12px] font-semibold leading-[1.33] text-muted">
                  Monitors
                </span>
                <Globe className="h-4 w-4 text-muted" aria-hidden="true" />
              </div>
              {monitorsQuery.isLoading ? (
                <SkeletonBlock className="h-8 w-20" />
              ) : (
                <p className="tabular-telemetry text-[28px] font-semibold leading-[1.15] text-ink">
                  {stats.totalMonitors}
                </p>
              )}
              <p className="tabular-telemetry text-[12px] font-normal text-muted">
                {stats.activeMonitors} active in fleet
              </p>
            </CardContent>
          </Card>

          <Card>
            <CardContent className="space-y-xs">
              <div className="flex items-center justify-between gap-sm">
                <span className="text-[12px] font-semibold leading-[1.33] text-muted">
                  Active Checks
                </span>
                <Activity className="h-4 w-4 text-muted" aria-hidden="true" />
              </div>
              {monitorsQuery.isLoading ? (
                <SkeletonBlock className="h-8 w-20" />
              ) : (
                <p className="tabular-telemetry text-[28px] font-semibold leading-[1.15] text-ink">
                  {stats.activeChecks}
                </p>
              )}
              <p className="tabular-telemetry text-[12px] font-normal text-muted">
                of {stats.totalChecks} scheduled endpoint{stats.totalChecks === 1 ? '' : 's'}
              </p>
            </CardContent>
          </Card>

          <Card>
            <CardContent className="space-y-xs">
              <div className="flex items-center justify-between gap-sm">
                <span className="text-[12px] font-semibold leading-[1.33] text-muted">
                  Open Incidents
                </span>
                <AlertTriangle className="h-4 w-4 text-muted" aria-hidden="true" />
              </div>
              {monitorsQuery.isLoading || (monitors.length > 0 && openIncidentsQuery.isPending) ? (
                <SkeletonBlock className="h-8 w-20" />
              ) : (
                <p
                  className={cn(
                    'tabular-telemetry text-[28px] font-semibold leading-[1.15]',
                    openIncidents.length > 0 ? 'text-rose-ink' : 'text-ink',
                  )}
                >
                  {openIncidents.length}
                </p>
              )}
              <p className="text-[12px] font-normal text-muted">
                {failedIncidentMonitorsCount > 0
                  ? `${failedIncidentMonitorsCount} monitor scan(s) failed`
                  : 'Across all owned monitors'}
              </p>
            </CardContent>
          </Card>

          <Card>
            <CardContent className="space-y-xs">
              <div className="flex items-center justify-between gap-sm">
                <span className="text-[12px] font-semibold leading-[1.33] text-muted">
                  API Connectivity
                </span>
                <Radio className="h-4 w-4 text-muted" aria-hidden="true" />
              </div>
              <div className="flex items-center gap-sm">
                <p
                  className={cn(
                    'text-[28px] font-semibold leading-[1.15] tracking-[-0.02em]',
                    connectivityState.valueClass,
                  )}
                >
                  {connectivityState.label}
                </p>
              </div>
              <div className="flex items-center gap-xs">
                <span
                  aria-hidden="true"
                  className={cn(
                    'h-2 w-2 shrink-0 rounded-full',
                    monitorsQuery.isSuccess
                      ? 'bg-emerald-stroke'
                      : monitorsQuery.isError
                        ? 'bg-rose-stroke'
                        : 'bg-slate-dot',
                  )}
                />
                <span className="tabular-telemetry truncate text-[12px] font-normal text-muted">
                  {connectivityState.hint}
                </span>
              </div>
            </CardContent>
          </Card>
        </section>

        {monitorsQuery.isError && (
          <Alert tone="error" title="Unable to Load Fleet Overview">
            <div className="flex flex-wrap items-center justify-between gap-md">
              <span>
                {monitorsQuery.error instanceof ApiError
                  ? monitorsQuery.error.message
                  : 'Request could not be completed (Network error: API server unreachable). Check connectivity and click Retry Request.'}
              </span>
              <Button variant="secondary" onClick={() => void monitorsQuery.refetch()}>
                <RefreshCw className="h-4 w-4" aria-hidden="true" />
                <span>Retry Request</span>
              </Button>
            </div>
          </Alert>
        )}

        {/* Quick Monitor Cards */}
        <Card>
          <CardHeader>
            <CardTitle>Quick Monitor Cards</CardTitle>
            <Link
              to="/monitors"
              className="text-[14px] font-semibold text-sky-link hover:text-sky-link-hover hover:underline"
            >
              Manage Monitors
            </Link>
          </CardHeader>
          <CardContent>
            {monitorsQuery.isLoading ? (
              <div className="grid grid-cols-1 gap-md md:grid-cols-2" aria-label="Loading fleet monitors">
                <SkeletonBlock className="h-36 w-full" />
                <SkeletonBlock className="h-36 w-full" />
              </div>
            ) : monitors.length === 0 ? (
              <EmptyState
                heading="No monitors configured yet"
                body="Register a target base URL (http:// or https://) and attach endpoints to begin scheduled uptime monitoring. Click Create Monitor to add your first service."
                action={
                  <Link
                    to="/monitors"
                    className="inline-flex min-h-[44px] items-center justify-center rounded-xl bg-gradient-to-r from-[#1D4ED8] via-[#0369A1] to-[#0F766E] px-md py-sm text-[14px] font-semibold text-white transition-all hover:from-[#1E40AF] hover:via-[#075985] hover:to-[#115E59]"
                  >
                    Create Monitor
                  </Link>
                }
              />
            ) : (
              <div className="grid grid-cols-1 gap-md md:grid-cols-2">
                {monitors.slice(0, MAX_QUICK_MONITORS).map((monitor) => {
                  const endpoints = monitor.endpoints ?? [];
                  const activeCount = endpoints.filter((ep) => ep.effectiveActive).length;

                  return (
                    <div
                      key={monitor.id}
                      className="flex flex-col justify-between gap-md rounded-2xl border border-border bg-well p-md transition-colors hover:border-control-border-hover hover:bg-control/60"
                    >
                      <div className="flex items-start justify-between gap-sm">
                        <div className="min-w-0 flex-1 space-y-xs">
                          <div className="flex flex-wrap items-center gap-sm">
                            <Link
                              to={`/monitors/${encodeURIComponent(monitor.id)}`}
                              className="truncate text-[14px] font-semibold text-ink hover:text-sky-link hover:underline"
                            >
                              {monitor.name}
                            </Link>
                            <EffectiveActiveBadge
                              isActive={monitor.isActive}
                              effectiveActive={monitor.isActive}
                              pausedLabel="PAUSED"
                            />
                          </div>
                          <p className="tabular-telemetry truncate text-[12px] text-muted">
                            {monitor.url}
                          </p>
                        </div>

                        <Tooltip.Root>
                          <Tooltip.Trigger asChild>
                            <Link
                              to={`/monitors/${encodeURIComponent(monitor.id)}`}
                              aria-label={`Inspect monitor ${monitor.name}`}
                              className="inline-flex min-h-[44px] min-w-[44px] shrink-0 items-center justify-center rounded-xl border border-control-border bg-control text-ink hover:border-control-border-hover hover:bg-control-hover"
                            >
                              <ArrowUpRight className="h-4 w-4" aria-hidden="true" />
                            </Link>
                          </Tooltip.Trigger>
                          <Tooltip.Portal>
                            <Tooltip.Content
                              side="top"
                              sideOffset={6}
                              className="z-50 rounded-xl border border-tile-border bg-control px-sm py-xs text-[12px] text-ink shadow-[0_14px_32px_-12px_rgba(0,0,0,0.85)]"
                            >
                              Inspect monitor {monitor.name}
                              <Tooltip.Arrow className="fill-control" />
                            </Tooltip.Content>
                          </Tooltip.Portal>
                        </Tooltip.Root>
                      </div>

                      <div className="space-y-xs">
                        <QuotaBar endpointCount={endpoints.length} />
                        <p className="tabular-telemetry text-[12px] text-muted">
                          {activeCount} active check{activeCount === 1 ? '' : 's'} ·{' '}
                          {monitor.defaultIntervalSeconds != null
                            ? `Default ${monitor.defaultIntervalSeconds}s`
                            : 'Default 60s fallback'}
                        </p>
                      </div>
                    </div>
                  );
                })}
              </div>
            )}
          </CardContent>
        </Card>

        {/* Active Open Incidents Feed */}
        <Card>
          <CardHeader>
            <CardTitle>Open Incidents Feed</CardTitle>
            <Link
              to="/incidents"
              className="text-[14px] font-semibold text-sky-link hover:text-sky-link-hover hover:underline"
            >
              Open Incidents Explorer
            </Link>
          </CardHeader>
          <CardContent className="space-y-md">
            {failedIncidentMonitorsCount > 0 && (
              <Alert tone="warning" title="Partial fleet scan failure">
                <div className="flex flex-wrap items-center justify-between gap-md">
                  <span>
                    Loaded incidents for {openIncidentsQuery.data?.totalSucceededMonitors ?? 0} of{' '}
                    {monitors.length} monitors ({failedIncidentMonitorsCount} monitor request(s)
                    failed).
                  </span>
                  <Button
                    variant="secondary"
                    onClick={() => void openIncidentsQuery.refetch()}
                  >
                    <RefreshCw className="h-4 w-4" aria-hidden="true" />
                    <span>Retry Request</span>
                  </Button>
                </div>
              </Alert>
            )}

            {monitorsQuery.isLoading || (monitors.length > 0 && openIncidentsQuery.isPending) ? (
              <div className="space-y-sm" aria-label="Loading open incidents">
                <SkeletonBlock className="h-10 w-full" />
                <SkeletonBlock className="h-12 w-full" />
              </div>
            ) : openIncidents.length === 0 ? (
              <EmptyState
                heading="No incidents recorded for this scope"
                body="Monitored endpoints are healthy or have not crossed consecutive failure thresholds. Switch status filters to inspect historical resolved incidents."
                action={
                  <Link
                    to="/incidents"
                    className="inline-flex min-h-[44px] items-center justify-center rounded-xl border border-control-border bg-control px-md py-sm text-[14px] font-semibold text-ink hover:border-control-border-hover hover:bg-control-hover"
                  >
                    View Incidents
                  </Link>
                }
              />
            ) : (
              <IncidentTable
                incidents={openIncidents.slice(0, MAX_OPEN_INCIDENTS_PREVIEW)}
                requestIndex={requestIndex}
                onInspectIncident={(id) => setSelectedIncidentId(id)}
              />
            )}
          </CardContent>
        </Card>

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
