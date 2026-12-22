import { Link } from 'react-router';
import type { FleetRequestMeta } from '../../api/incidents';
import type { IncidentResponse } from '../../types/incident';
import { cn, formatDurationMs, formatUtcTimestamp } from '../../lib/utils';
import { Badge } from '../ui/Surface';
import { Button } from '../ui/FormControls';
import { InfoTooltip } from '../ui/Tooltip';

export interface IncidentTableRow extends IncidentResponse {
  monitorId?: string;
  monitorName?: string;
  requestName?: string;
  requestPath?: string;
  requestMethod?: string;
}

export interface IncidentTableProps {
  incidents: IncidentTableRow[];
  fallbackMonitorId?: string;
  fallbackMonitorName?: string;
  requestIndex?: Record<string, FleetRequestMeta>;
  onInspectIncident: (incidentId: string, monitorId?: string) => void;
  className?: string;
}

export function IncidentTable({
  incidents,
  fallbackMonitorId,
  fallbackMonitorName,
  requestIndex = {},
  onInspectIncident,
  className,
}: IncidentTableProps) {
  return (
    <div
      className={cn(
        'overflow-x-auto rounded-2xl border border-border bg-surface',
        className,
      )}
    >
      <table className="w-full min-w-[820px] border-collapse text-left">
        <thead>
          <tr className="border-b border-border bg-chrome text-[12px] font-semibold leading-[1.33] text-muted">
            <th scope="col" className="px-md py-sm">
              Status
            </th>
            <th scope="col" className="px-md py-sm">
              Monitor &amp; Endpoint
            </th>
            <th scope="col" className="px-md py-sm">
              Started (UTC)
            </th>
            <th scope="col" className="px-md py-sm">
              Resolved (UTC)
            </th>
            <th scope="col" className="px-md py-sm text-right">
              Duration
            </th>
            <th scope="col" className="px-md py-sm text-right">
              <div className="inline-flex items-center justify-end gap-xs">
                <span>Failures</span>
                <InfoTooltip
                  label="Failure count definition"
                  content="Total failed check executions recorded while this incident remained open"
                />
              </div>
            </th>
            <th scope="col" className="px-md py-sm text-right">
              Actions
            </th>
          </tr>
        </thead>
        <tbody className="divide-y divide-border text-[14px] font-normal text-ink">
          {incidents.map((incident) => {
            const meta = requestIndex[incident.monitorRequestId];
            const monitorId = incident.monitorId ?? meta?.monitorId ?? fallbackMonitorId;
            const monitorName =
              incident.monitorName ?? meta?.monitorName ?? fallbackMonitorName ?? 'Monitor';
            const requestName =
              incident.requestName ?? meta?.requestName ?? incident.monitorRequestId;
            const requestPath = incident.requestPath ?? meta?.path ?? '';
            const requestMethod = incident.requestMethod ?? meta?.requestMethod ?? '';

            const isOngoing = incident.resolvedAt === null;
            const durationText = formatDurationMs(incident.startedAt, incident.resolvedAt);
            const targetHref = monitorId
              ? `/monitors/${encodeURIComponent(monitorId)}/requests/${encodeURIComponent(incident.monitorRequestId)}`
              : null;

            return (
              <tr
                key={incident.id}
                className="min-h-[48px] transition-colors hover:bg-chrome/60"
              >
                <td className="px-md py-sm align-middle">
                  <Badge variant={incident.isResolved ? 'emerald' : 'rose'}>
                    {incident.isResolved ? 'RESOLVED' : 'OPEN'}
                  </Badge>
                </td>
                <td className="px-md py-sm align-middle">
                  <div className="space-y-xs">
                    <p className="text-[14px] font-semibold text-ink">{monitorName}</p>
                    {targetHref ? (
                      <Link
                        to={targetHref}
                        className="inline-flex flex-wrap items-center gap-xs text-[12px] font-semibold text-sky-link hover:text-sky-link-hover hover:underline"
                      >
                        {requestMethod && (
                          <span className="tabular-telemetry rounded border border-border bg-canvas px-xs py-0.5 text-ink">
                            {requestMethod}
                          </span>
                        )}
                        <span>{requestName}</span>
                        {requestPath && (
                          <span className="tabular-telemetry break-all text-muted">
                            {requestPath}
                          </span>
                        )}
                      </Link>
                    ) : (
                      <span className="tabular-telemetry block break-all text-[12px] text-muted">
                        {requestName}
                      </span>
                    )}
                  </div>
                </td>
                <td className="px-md py-sm align-middle">
                  <span className="tabular-telemetry text-[12px] font-normal text-ink">
                    {formatUtcTimestamp(incident.startedAt)}
                  </span>
                </td>
                <td className="px-md py-sm align-middle">
                  {isOngoing ? (
                    <span className="text-[12px] font-semibold text-rose-ink">Ongoing</span>
                  ) : (
                    <span className="tabular-telemetry text-[12px] font-normal text-ink">
                      {formatUtcTimestamp(incident.resolvedAt)}
                    </span>
                  )}
                </td>
                <td className="px-md py-sm text-right align-middle">
                  <span
                    className={cn(
                      'tabular-telemetry text-[12px] font-semibold',
                      isOngoing ? 'text-rose-ink' : 'text-muted',
                    )}
                  >
                    {durationText}
                  </span>
                </td>
                <td className="px-md py-sm text-right align-middle">
                  <span className="tabular-telemetry text-[14px] font-semibold text-ink">
                    {incident.failureCount}
                  </span>
                </td>
                <td className="px-md py-sm text-right align-middle">
                  <Button
                    variant="secondary"
                    onClick={() => onInspectIncident(incident.id, monitorId)}
                  >
                    Inspect Incident Details
                  </Button>
                </td>
              </tr>
            );
          })}
        </tbody>
      </table>
    </div>
  );
}
