import { useMemo, useState } from 'react';
import { useQuery, useQueryClient } from '@tanstack/react-query';
import { Tabs } from 'radix-ui';
import { RefreshCw } from 'lucide-react';
import {
  buildRequestIndexFromMonitors,
  incidentKeys,
  listFleetIncidents,
  listMonitorIncidents,
  sortIncidentsDesc,
  type FleetIncidentsResult,
} from '../api/incidents';
import { listMonitors, monitorKeys } from '../api/monitors';
import { usePolling } from '../context/PollingContext';
import type { MonitorResponse } from '../types/monitor';
import { Alert, EmptyState, Pagination, SkeletonBlock } from '../components/ui/Surface';
import { Button, FieldLabel, RadixSelect } from '../components/ui/FormControls';
import { IncidentTable, type IncidentTableRow } from '../components/incidents/IncidentTable';
import { IncidentDetailDrawer } from '../components/incidents/IncidentDetailDrawer';

type StatusFilter = 'ALL' | 'OPEN' | 'RESOLVED';

const FLEET_PAGE_SIZE = 20;

export function IncidentsPage() {
  const queryClient = useQueryClient();
  const { pollingIntervalMs } = usePolling();

  const [statusFilter, setStatusFilter] = useState<StatusFilter>('ALL');
  const [selectedMonitorId, setSelectedMonitorId] = useState<string>('ALL');
  const [page, setPage] = useState<number>(0);
  const [selectedIncidentId, setSelectedIncidentId] = useState<string | null>(null);
  const [fleetProgress, setFleetProgress] = useState<{ completed: number; total: number } | null>(
    null,
  );
  const [isRetryingFailed, setIsRetryingFailed] = useState<boolean>(false);

  const resolvedParam =
    statusFilter === 'ALL' ? undefined : statusFilter === 'RESOLVED';

  const monitorsQuery = useQuery({
    queryKey: monitorKeys.all,
    queryFn: listMonitors,
    refetchInterval: pollingIntervalMs,
  });

  const monitors = useMemo<MonitorResponse[]>(
    () => monitorsQuery.data ?? [],
    [monitorsQuery.data],
  );

  const requestIndex = useMemo(
    () => buildRequestIndexFromMonitors(monitors),
    [monitors],
  );

  const isFleetMode = selectedMonitorId === 'ALL';
  const fleetQueryKey = useMemo(
    () => incidentKeys.fleet({ monitorId: 'ALL', resolved: resolvedParam }),
    [resolvedParam],
  );

  const fleetQuery = useQuery({
    queryKey: [...fleetQueryKey, monitors.map((m) => m.id).join(',')] as const,
    queryFn: async () => {
      setFleetProgress({ completed: 0, total: monitors.length });
      return listFleetIncidents(monitors, {
        resolved: resolvedParam,
        size: 100,
        onProgress: (completed, total) => {
          setFleetProgress({ completed, total });
        },
      });
    },
    enabled: isFleetMode && monitorsQuery.isSuccess,
    refetchInterval: pollingIntervalMs,
  });

  const singleMonitorQuery = useQuery({
    queryKey: incidentKeys.monitor(selectedMonitorId, {
      resolved: resolvedParam,
      page,
      size: FLEET_PAGE_SIZE,
    }),
    queryFn: () =>
      listMonitorIncidents(selectedMonitorId, {
        resolved: resolvedParam,
        page,
        size: FLEET_PAGE_SIZE,
      }),
    enabled: !isFleetMode && monitorsQuery.isSuccess,
    refetchInterval: pollingIntervalMs,
  });

  const selectedMonitor = useMemo(
    () => monitors.find((m) => m.id === selectedMonitorId) ?? null,
    [monitors, selectedMonitorId],
  );

  const monitorSelectOptions = useMemo(
    () => [
      { value: 'ALL', label: `All Monitors (${monitors.length})` },
      ...monitors.map((m) => ({ value: m.id, label: m.name })),
    ],
    [monitors],
  );

  const handleResetFilters = () => {
    setStatusFilter('ALL');
    setSelectedMonitorId('ALL');
    setPage(0);
  };

  const handleRetryFailedMonitors = async () => {
    const current = fleetQuery.data;
    if (!current || current.failedMonitors.length === 0 || isRetryingFailed) {
      return;
    }
    const exactKey = [...fleetQueryKey, monitors.map((m) => m.id).join(',')] as const;
    const capturedResolvedParam = resolvedParam;
    setIsRetryingFailed(true);
    try {
      setFleetProgress({ completed: 0, total: current.failedMonitors.length });
      const retryResult = await listFleetIncidents(current.failedMonitors, {
        resolved: capturedResolvedParam,
        size: 100,
        onProgress: (completed, total) => {
          setFleetProgress({ completed, total });
        },
      });

      queryClient.setQueryData<FleetIncidentsResult>(exactKey, (prev) => {
        if (!prev) {
          return retryResult;
        }
        const byId = new Map(prev.items.map((item) => [item.id, item]));
        for (const item of retryResult.items) {
          byId.set(item.id, item);
        }
        const truncatedById = new Map(
          [...prev.truncatedMonitors, ...retryResult.truncatedMonitors].map((m) => [m.id, m]),
        );
        return {
          items: sortIncidentsDesc(Array.from(byId.values())),
          failedMonitors: retryResult.failedMonitors,
          truncatedMonitors: Array.from(truncatedById.values()),
          totalSucceededMonitors: prev.totalSucceededMonitors + retryResult.totalSucceededMonitors,
          requestIndex: { ...prev.requestIndex, ...retryResult.requestIndex },
        };
      });
    } finally {
      setIsRetryingFailed(false);
    }
  };

  const activeRows: IncidentTableRow[] = useMemo(() => {
    if (isFleetMode) {
      const allItems = fleetQuery.data?.items ?? [];
      const start = page * FLEET_PAGE_SIZE;
      return allItems.slice(start, start + FLEET_PAGE_SIZE);
    }
    return (singleMonitorQuery.data?.items ?? []).map((item) => {
      const meta = requestIndex[item.monitorRequestId];
      return {
        ...item,
        monitorId: meta?.monitorId ?? selectedMonitorId,
        monitorName: meta?.monitorName ?? selectedMonitor?.name,
        requestName: meta?.requestName ?? item.monitorRequestId,
        requestPath: meta?.path ?? '',
        requestMethod: meta?.requestMethod ?? '',
      };
    });
  }, [
    fleetQuery.data?.items,
    isFleetMode,
    page,
    requestIndex,
    selectedMonitor?.name,
    selectedMonitorId,
    singleMonitorQuery.data?.items,
  ]);

  const totalElements = isFleetMode
    ? (fleetQuery.data?.items.length ?? 0)
    : (singleMonitorQuery.data?.totalElements ?? 0);
  const totalPages = isFleetMode
    ? Math.max(1, Math.ceil(totalElements / FLEET_PAGE_SIZE))
    : Math.max(1, singleMonitorQuery.data?.totalPages ?? 1);

  const selectedIncidentRow = useMemo(() => {
    if (!selectedIncidentId) {
      return null;
    }
    const fromFleet = fleetQuery.data?.items.find((i) => i.id === selectedIncidentId);
    if (fromFleet) {
      return requestIndex[fromFleet.monitorRequestId] ?? {
        monitorId: fromFleet.monitorId,
        monitorName: fromFleet.monitorName,
        requestName: fromFleet.requestName,
        path: fromFleet.requestPath,
        requestMethod: fromFleet.requestMethod,
      };
    }
    const fromSingle = singleMonitorQuery.data?.items.find((i) => i.id === selectedIncidentId);
    if (fromSingle) {
      return (
        requestIndex[fromSingle.monitorRequestId] ?? {
          monitorId: selectedMonitorId,
          monitorName: selectedMonitor?.name ?? 'Monitor',
        }
      );
    }
    return null;
  }, [
    fleetQuery.data?.items,
    requestIndex,
    selectedIncidentId,
    selectedMonitor?.name,
    selectedMonitorId,
    singleMonitorQuery.data?.items,
  ]);

  const isLoadingInitial =
    monitorsQuery.isPending ||
    (isFleetMode ? fleetQuery.isPending && monitors.length > 0 : singleMonitorQuery.isPending);

  const failedMonitorsCount = isFleetMode ? (fleetQuery.data?.failedMonitors.length ?? 0) : 0;
  const succeededMonitorsCount = isFleetMode ? (fleetQuery.data?.totalSucceededMonitors ?? 0) : 0;
  const truncatedMonitors = isFleetMode ? (fleetQuery.data?.truncatedMonitors ?? []) : [];

  return (
    <div className="mx-auto max-w-6xl space-y-lg">
      <div className="flex flex-wrap items-start justify-between gap-md">
        <div>
          <h1 className="text-[28px] font-semibold leading-[1.15] tracking-[-0.02em] text-ink">
            Incidents
          </h1>
          <p className="mt-xs text-[14px] font-normal text-muted">
            Monitor-scoped and fleet-wide downtime incidents sorted by most recent start time.
          </p>
        </div>

        {(statusFilter !== 'ALL' || selectedMonitorId !== 'ALL') && (
          <Button variant="secondary" onClick={handleResetFilters}>
            Reset Filters
          </Button>
        )}
      </div>

      <Alert tone="info" title="Email Notifications: Background Worker Only" className="bg-well text-[12px]">
        Open and resolved incident email alerts are sent automatically by background workers.
        Delivery history is not yet exposed in this console.
      </Alert>

      <div className="flex flex-col gap-md rounded-2xl border border-border bg-surface p-sm sm:p-md md:flex-row md:items-end md:justify-between">
        <div className="space-y-xs">
          <p className="text-[12px] font-semibold text-muted">Incident Status</p>
          <Tabs.Root
            value={statusFilter}
            onValueChange={(next) => {
              setStatusFilter(next as StatusFilter);
              setPage(0);
            }}
          >
            <Tabs.List
              aria-label="Filter incidents by status"
              className="inline-flex items-center gap-xs rounded-xl border border-control-border bg-well p-xs"
            >
              {(['ALL', 'OPEN', 'RESOLVED'] as const).map((tab) => (
                <Tabs.Trigger
                  key={tab}
                  value={tab}
                  className="min-h-[40px] cursor-pointer rounded-lg px-md py-xs text-[14px] font-semibold text-muted transition-colors hover:text-ink data-[state=active]:bg-control data-[state=active]:text-sky-signal data-[state=active]:ring-1 data-[state=active]:ring-inset data-[state=active]:ring-tile-border"
                >
                  {tab}
                </Tabs.Trigger>
              ))}
            </Tabs.List>
          </Tabs.Root>
        </div>

        <div className="w-full md:w-72">
          <FieldLabel htmlFor="incidents-monitor-filter">Monitor Scope</FieldLabel>
          <RadixSelect
            id="incidents-monitor-filter"
            ariaLabel="Filter by monitor"
            value={selectedMonitorId}
            options={monitorSelectOptions}
            onValueChange={(val) => {
              setSelectedMonitorId(val);
              setPage(0);
            }}
          />
        </div>
      </div>

      {monitorsQuery.isError && (
        <Alert tone="error" title="Unable to load monitors">
          <div className="flex flex-wrap items-center justify-between gap-sm">
            <span>
              {monitorsQuery.error instanceof Error
                ? monitorsQuery.error.message
                : 'Request could not be completed. Check connectivity and click Retry Request.'}
            </span>
            <Button variant="secondary" onClick={() => void monitorsQuery.refetch()}>
              Retry Request
            </Button>
          </div>
        </Alert>
      )}

      {!isFleetMode && singleMonitorQuery.isError && (
        <Alert tone="error" title="Unable to load monitor incidents">
          <div className="flex flex-wrap items-center justify-between gap-sm">
            <span>
              {singleMonitorQuery.error instanceof Error
                ? singleMonitorQuery.error.message
                : 'Request could not be completed. Check connectivity and click Retry Request.'}
            </span>
            <Button variant="secondary" onClick={() => void singleMonitorQuery.refetch()}>
              Retry Request
            </Button>
          </div>
        </Alert>
      )}

      {isFleetMode && fleetQuery.isFetching && monitors.length > 0 && (
        <Alert tone="info">
          <span className="tabular-telemetry">
            Scanning {fleetProgress?.completed ?? 0} of {fleetProgress?.total ?? monitors.length}{' '}
            monitors (max 4 concurrent)
          </span>
        </Alert>
      )}

      {isFleetMode && failedMonitorsCount > 0 && (
        <Alert tone="warning" title="Partial fleet scan failure">
          <div className="flex flex-wrap items-center justify-between gap-md">
            <span>
              Loaded incidents for {succeededMonitorsCount} of {monitors.length} monitors (
              {failedMonitorsCount} monitor request(s) failed). Click Retry Failed Monitors to fetch
              remaining rows.
            </span>
            <Button
              variant="secondary"
              onClick={() => void handleRetryFailedMonitors()}
              isLoading={isRetryingFailed}
            >
              <RefreshCw className="h-4 w-4" aria-hidden="true" />
              <span>Retry Failed Monitors</span>
            </Button>
          </div>
        </Alert>
      )}

      {isFleetMode && truncatedMonitors.length > 0 && (
        <Alert tone="warning" title="Fleet view truncated at 100 incidents per monitor">
          Showing the first 100 incidents for{' '}
          {truncatedMonitors.map((m) => m.name).join(', ')}. Select a specific monitor in Monitor
          Scope above to paginate through all incidents.
        </Alert>
      )}

      {isLoadingInitial ? (
        <div className="space-y-sm rounded-2xl border border-border bg-surface p-md">
          <SkeletonBlock className="h-10 w-full" />
          <SkeletonBlock className="h-12 w-full" />
          <SkeletonBlock className="h-12 w-full" />
        </div>
      ) : activeRows.length === 0 ? (
        <EmptyState
          heading="No incidents recorded for this scope"
          body="Monitored endpoints are healthy or have not crossed consecutive failure thresholds. Switch status filters to inspect historical resolved incidents."
          action={
            <Button variant="secondary" onClick={handleResetFilters}>
              Reset Filters
            </Button>
          }
        />
      ) : (
        <div className="space-y-md">
          <IncidentTable
            incidents={activeRows}
            fallbackMonitorId={isFleetMode ? undefined : selectedMonitorId}
            fallbackMonitorName={isFleetMode ? undefined : selectedMonitor?.name}
            requestIndex={requestIndex}
            onInspectIncident={(id) => setSelectedIncidentId(id)}
          />
          <Pagination
            page={page}
            totalPages={totalPages}
            totalElements={totalElements}
            onPageChange={(nextPage) => setPage(nextPage)}
          />
        </div>
      )}

      <IncidentDetailDrawer
        incidentId={selectedIncidentId}
        onOpenChange={(open) => {
          if (!open) {
            setSelectedIncidentId(null);
          }
        }}
        requestMeta={selectedIncidentRow}
      />
    </div>
  );
}
