import { Link } from 'react-router';
import { useQuery } from '@tanstack/react-query';
import { BellOff, ExternalLink } from 'lucide-react';
import { getIncident, incidentKeys, type FleetRequestMeta } from '../../api/incidents';
import { ApiError } from '../../lib/apiClient';
import { formatDurationMs, formatUtcTimestamp } from '../../lib/utils';
import { Alert, Badge, SkeletonBlock } from '../ui/Surface';
import { Button } from '../ui/FormControls';
import { SlideDrawer } from '../ui/Dialog';
import { InfoTooltip } from '../ui/Tooltip';

export interface IncidentDetailDrawerProps {
  incidentId: string | null;
  onOpenChange: (open: boolean) => void;
  requestMeta?: Partial<FleetRequestMeta> | null;
}

export function IncidentDetailDrawer({
  incidentId,
  onOpenChange,
  requestMeta = null,
}: IncidentDetailDrawerProps) {
  const incidentQuery = useQuery({
    queryKey: incidentKeys.detail(incidentId ?? ''),
    queryFn: () => getIncident(incidentId ?? ''),
    enabled: Boolean(incidentId),
    retry: false,
  });

  const isNotFoundOrForbidden =
    incidentQuery.error instanceof ApiError &&
    (incidentQuery.error.status === 404 || incidentQuery.error.status === 403);

  return (
    <SlideDrawer
      open={incidentId !== null}
      onOpenChange={onOpenChange}
      title="Incident Details"
      description="Persisted incident timeline, failure count, and notification boundary"
      footer={
        <Button variant="secondary" onClick={() => onOpenChange(false)}>
          Close Dialog
        </Button>
      }
    >
      {incidentQuery.isPending && (
        <div className="space-y-md" aria-label="Loading incident details">
          <SkeletonBlock className="h-8 w-40" />
          <SkeletonBlock className="h-24 w-full" />
          <SkeletonBlock className="h-32 w-full" />
        </div>
      )}

      {incidentQuery.isError && isNotFoundOrForbidden && (
        <div className="space-y-md">
          <Alert tone="error" title="Incident not found or access denied">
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
      )}

      {incidentQuery.isError && !isNotFoundOrForbidden && (
        <div className="space-y-md">
          <Alert tone="error" title="Unable to load incident">
            {incidentQuery.error instanceof Error
              ? incidentQuery.error.message
              : 'Request could not be completed. Check connectivity and click Retry Request.'}
          </Alert>
          <Button variant="secondary" onClick={() => void incidentQuery.refetch()}>
            Retry Request
          </Button>
        </div>
      )}

      {incidentQuery.data && (
        <div className="space-y-lg">
          <div className="flex flex-wrap items-center justify-between gap-sm rounded-2xl border border-border bg-well p-md">
            <div className="space-y-xs">
              <p className="text-[12px] font-semibold text-muted">Incident UUID</p>
              <p className="tabular-telemetry break-all text-[14px] font-semibold text-ink">
                {incidentQuery.data.id}
              </p>
            </div>
            <Badge variant={incidentQuery.data.isResolved ? 'emerald' : 'rose'}>
              {incidentQuery.data.isResolved ? 'RESOLVED' : 'OPEN'}
            </Badge>
          </div>

          <div className="space-y-sm rounded-2xl border border-border bg-well p-md">
            <p className="text-[12px] font-semibold text-muted">Linked Monitor &amp; Endpoint</p>
            {requestMeta?.monitorName && (
              <p className="text-[14px] font-semibold text-ink">{requestMeta.monitorName}</p>
            )}
            <div className="flex flex-wrap items-center justify-between gap-sm">
              <div className="space-y-xs">
                {requestMeta?.requestName && (
                  <p className="text-[14px] text-ink">
                    {requestMeta.requestMethod ? `${requestMeta.requestMethod} ` : ''}
                    {requestMeta.requestName}{' '}
                    {requestMeta.path && (
                      <span className="tabular-telemetry text-[12px] text-muted">
                        {requestMeta.path}
                      </span>
                    )}
                  </p>
                )}
                <p className="tabular-telemetry break-all text-[12px] text-muted">
                  monitorRequestId: {incidentQuery.data.monitorRequestId}
                </p>
              </div>
              {requestMeta?.monitorId && (
                <Link
                  to={`/monitors/${encodeURIComponent(requestMeta.monitorId)}/requests/${encodeURIComponent(incidentQuery.data.monitorRequestId)}`}
                  className="inline-flex min-h-[44px] items-center gap-xs rounded-xl border border-control-border bg-control px-md py-sm text-[14px] font-semibold text-sky-link hover:border-control-border-hover hover:bg-control-hover"
                >
                  <span>View Endpoint Telemetry</span>
                  <ExternalLink className="h-4 w-4" aria-hidden="true" />
                </Link>
              )}
            </div>
          </div>

          <dl className="grid grid-cols-1 gap-md rounded-2xl border border-border bg-well p-md sm:grid-cols-2">
            <div>
              <dt className="text-[12px] font-semibold text-muted">Started At (UTC)</dt>
              <dd className="tabular-telemetry mt-xs text-[14px] text-ink">
                {formatUtcTimestamp(incidentQuery.data.startedAt)}
              </dd>
            </div>
            <div>
              <dt className="text-[12px] font-semibold text-muted">Resolved At (UTC)</dt>
              <dd className="mt-xs text-[14px] text-ink">
                {incidentQuery.data.resolvedAt === null ? (
                  <span className="font-semibold text-rose-ink">Ongoing</span>
                ) : (
                  <span className="tabular-telemetry">
                    {formatUtcTimestamp(incidentQuery.data.resolvedAt)}
                  </span>
                )}
              </dd>
            </div>
            <div>
              <dt className="text-[12px] font-semibold text-muted">Duration</dt>
              <dd className="tabular-telemetry mt-xs text-[14px] font-semibold text-ink">
                {formatDurationMs(incidentQuery.data.startedAt, incidentQuery.data.resolvedAt)}
              </dd>
            </div>
            <div>
              <dt className="flex items-center gap-xs text-[12px] font-semibold text-muted">
                <span>Failure Count</span>
                <InfoTooltip
                  label="Failure count definition"
                  content="Total failed check executions recorded while this incident remained open"
                />
              </dt>
              <dd className="tabular-telemetry mt-xs text-[20px] font-semibold text-ink">
                {incidentQuery.data.failureCount}
              </dd>
            </div>
            <div className="sm:col-span-2">
              <dt className="text-[12px] font-semibold text-muted">Persisted At (UTC)</dt>
              <dd className="tabular-telemetry mt-xs text-[12px] text-muted">
                {formatUtcTimestamp(incidentQuery.data.createdAt)}
              </dd>
            </div>
          </dl>

          <section
            aria-label="Phase 6 Notification Boundary"
            className="rounded-2xl border border-border bg-well p-md text-muted"
          >
            <div className="flex items-start gap-sm">
              <BellOff className="mt-0.5 h-4 w-4 shrink-0" aria-hidden="true" />
              <div className="space-y-xs">
                <h3 className="text-[14px] font-semibold text-ink">
                  Email Notifications: Background Worker Only
                </h3>
                <p className="text-[14px] font-normal leading-[1.5] text-slate-ink">
                  Open and resolved incident email alerts are sent automatically by background
                  workers. Delivery history is not yet exposed in this console.
                </p>
              </div>
            </div>
          </section>
        </div>
      )}
    </SlideDrawer>
  );
}
