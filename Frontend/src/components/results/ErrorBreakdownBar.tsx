import { useMemo } from 'react';
import {
  ALL_CHECK_ERROR_TYPES,
  type CheckResultResponse,
} from '../../types/incident';
import { cn } from '../../lib/utils';
import { Badge, Card, CardContent, CardHeader, CardTitle, type BadgeVariant } from '../ui/Surface';

export interface ErrorBreakdownBarProps {
  results: CheckResultResponse[];
  className?: string;
}

interface ErrorTypeMeta {
  color: string;
  badgeVariant: BadgeVariant;
}

const ERROR_TYPE_META: Record<string, ErrorTypeMeta> = {
  TIMEOUT: { color: 'var(--color-amber-stroke)', badgeVariant: 'amber' },
  RESPONSE_TOO_LARGE: { color: 'var(--color-amber-ink)', badgeVariant: 'amber' },
  SSRF_BLOCKED: { color: 'var(--color-rose-stroke)', badgeVariant: 'rose' },
  DNS_ERROR: { color: 'var(--color-rose-ink)', badgeVariant: 'rose' },
  TLS_ERROR: { color: 'var(--color-rose-stroke)', badgeVariant: 'rose' },
  CONNECT_ERROR: { color: 'var(--color-rose-ink)', badgeVariant: 'rose' },
  HTTP_ERROR: { color: 'var(--color-rose-stroke)', badgeVariant: 'rose' },
  RESPONSE_TIME_EXCEEDED: { color: 'var(--color-amber-stroke)', badgeVariant: 'amber' },
  STATUS_MISMATCH: { color: 'var(--color-amber-ink)', badgeVariant: 'amber' },
  ASSERTION_FAILED: { color: 'var(--color-rose-ink)', badgeVariant: 'rose' },
  CONFIG_DECRYPT_ERROR: { color: 'var(--color-rose-stroke)', badgeVariant: 'rose' },
  OTHER: { color: 'var(--color-slate-dot)', badgeVariant: 'slate' },
};

const ORDERED_CATEGORIES = [...ALL_CHECK_ERROR_TYPES, 'OTHER'] as const;

export function ErrorBreakdownBar({ results, className }: ErrorBreakdownBarProps) {
  const { entries, totalFailures } = useMemo(() => {
    const counts = new Map<string, number>();
    let failedTotal = 0;

    for (const item of results) {
      if (item.isSuccess && item.errorType === null) {
        continue;
      }
      failedTotal += 1;
      const rawType = item.errorType?.trim() ?? '';
      const category = rawType && rawType in ERROR_TYPE_META ? rawType : 'OTHER';
      counts.set(category, (counts.get(category) ?? 0) + 1);
    }

    const orderedEntries: Array<{ type: string; count: number; meta: ErrorTypeMeta }> = [];
    for (const cat of ORDERED_CATEGORIES) {
      const count = counts.get(cat);
      if (count && count > 0) {
        orderedEntries.push({
          type: cat,
          count,
          meta: ERROR_TYPE_META[cat],
        });
      }
    }

    return {
      entries: orderedEntries,
      totalFailures: failedTotal,
    };
  }, [results]);

  const segments = useMemo(() => {
    if (totalFailures === 0) {
      return [];
    }
    let cursor = 0;
    return entries.map((entry, idx) => {
      const isLast = idx === entries.length - 1;
      const width = isLast
        ? Math.max(0, Number((400 - cursor).toFixed(2)))
        : Number(((entry.count / totalFailures) * 400).toFixed(2));
      const x = Number(cursor.toFixed(2));
      cursor += width;
      return {
        ...entry,
        x,
        width,
      };
    });
  }, [entries, totalFailures]);

  return (
    <Card className={cn('lg:col-span-3', className)}>
      <CardHeader className="py-sm">
        <CardTitle className="text-[14px]">Failure Breakdown by Error Type</CardTitle>
        <span className="tabular-telemetry text-[12px] font-semibold text-muted">
          {totalFailures} failed check{totalFailures === 1 ? '' : 's'}
        </span>
      </CardHeader>
      <CardContent className="space-y-sm p-md">
        <svg
          role="img"
          aria-label={`Failure errorType breakdown: ${totalFailures} failures`}
          viewBox="0 0 400 16"
          className="h-auto w-full"
        >
          <title>Error Breakdown Bar</title>
          <desc>Proportion of failed check executions categorized by worker errorType.</desc>
          {totalFailures === 0 ? (
            <rect
              x={0}
              y={0}
              width={400}
              height={16}
              rx={4}
              fill="var(--color-emerald-bg)"
              stroke="var(--color-emerald-border)"
            />
          ) : (
            segments.map((seg) => (
              <rect
                key={seg.type}
                x={seg.x}
                y={0}
                width={seg.width}
                height={16}
                fill={seg.meta.color}
              >
                <title>{`${seg.type}: ${seg.count}`}</title>
              </rect>
            ))
          )}
        </svg>

        {totalFailures === 0 ? (
          <p className="text-[12px] font-normal text-muted">
            0 failed checks in this slice.
          </p>
        ) : (
          <div className="flex flex-wrap gap-xs">
            {entries.map((entry) => (
              <Badge
                key={entry.type}
                variant={entry.meta.badgeVariant}
                className="tabular-telemetry"
              >
                {entry.type}: {entry.count}
              </Badge>
            ))}
          </div>
        )}
      </CardContent>
    </Card>
  );
}
