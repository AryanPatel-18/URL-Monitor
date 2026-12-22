import { useMemo } from 'react';
import type { CheckResultResponse } from '../../types/incident';
import { cn, formatUtcTimestamp } from '../../lib/utils';
import { Card, CardContent, CardHeader, CardTitle } from '../ui/Surface';

export interface CheckStatusStripProps {
  results: CheckResultResponse[];
  className?: string;
}

export function CheckStatusStrip({ results, className }: CheckStatusStripProps) {
  // Clone and reverse DESC results chronologically without mutating cached React Query array.
  const chronological = useMemo(() => [...results].reverse(), [results]);

  const total = chronological.length;
  const passed = chronological.filter((item) => item.isSuccess === true).length;
  const passRate = total > 0 ? Math.round((passed / total) * 100) : 0;

  const gap = total > 40 ? 1 : 2;
  const barWidth =
    total > 0 ? Math.max(1, Number(((400 - gap * (total - 1)) / total).toFixed(2))) : 0;

  return (
    <Card className={cn(className)}>
      <CardHeader className="py-sm">
        <CardTitle className="text-[14px]">Check Status Strip</CardTitle>
        <span className="tabular-telemetry text-[12px] font-semibold text-ink">
          {passed} / {total} passed ({passRate}%)
        </span>
      </CardHeader>
      <CardContent className="space-y-sm p-md">
        <svg
          role="img"
          aria-label={`Check status strip: ${passed} of ${total} passed`}
          viewBox="0 0 400 32"
          className="h-auto w-full"
        >
          <title>Check Execution Status Strip</title>
          <desc>
            Chronological execution outcome bars from oldest (left) to newest (right).
          </desc>
          {total === 0 ? (
            <rect
              x={0}
              y={4}
              width={400}
              height={24}
              rx={4}
              fill="var(--color-chrome)"
              stroke="var(--color-slate-border)"
              strokeDasharray="4 4"
            />
          ) : (
            chronological.map((item, idx) => {
              const x = Number((idx * (barWidth + gap)).toFixed(2));
              const fill =
                item.isSuccess === true
                  ? 'var(--color-emerald-ink)'
                  : item.isSuccess === false
                    ? 'var(--color-rose-stroke)'
                    : 'var(--color-slate-dot)';
              return (
                <rect
                  key={item.id}
                  x={x}
                  y={4}
                  width={barWidth}
                  height={24}
                  rx={2}
                  fill={fill}
                >
                  <title>
                    {`${formatUtcTimestamp(item.checkedAt)} — ${item.isSuccess ? 'PASS' : 'FAIL'}`}
                  </title>
                </rect>
              );
            })
          )}
        </svg>

        <div className="flex flex-wrap items-center justify-between gap-sm text-[12px] text-muted">
          <span className="inline-flex items-center gap-xs">
            <span className="inline-block h-2.5 w-2.5 rounded-xs bg-emerald-ink" aria-hidden="true" />
            <span>Pass</span>
          </span>
          <span className="inline-flex items-center gap-xs">
            <span className="inline-block h-2.5 w-2.5 rounded-xs bg-rose-stroke" aria-hidden="true" />
            <span>Fail</span>
          </span>
          <span className="inline-flex items-center gap-xs">
            <span className="inline-block h-2.5 w-2.5 rounded-xs bg-slate-dot" aria-hidden="true" />
            <span>Unknown</span>
          </span>
        </div>
      </CardContent>
    </Card>
  );
}
