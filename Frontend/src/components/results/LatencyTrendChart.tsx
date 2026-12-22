import { useMemo, useState } from 'react';
import type { CheckResultResponse } from '../../types/incident';
import { cn, formatUtcTimestamp } from '../../lib/utils';
import { Card, CardContent, CardHeader, CardTitle } from '../ui/Surface';

export interface LatencyTrendChartProps {
  results: CheckResultResponse[];
  expectedResponseTimeMs?: number | null;
  className?: string;
}

const VIEWBOX_WIDTH = 640;
const VIEWBOX_HEIGHT = 200;
const PAD_LEFT = 48;
const PAD_RIGHT = 20;
const PAD_TOP = 20;
const PAD_BOTTOM = 32;
const PLOT_WIDTH = VIEWBOX_WIDTH - PAD_LEFT - PAD_RIGHT;
const PLOT_HEIGHT = VIEWBOX_HEIGHT - PAD_TOP - PAD_BOTTOM;
const BASELINE_Y = PAD_TOP + PLOT_HEIGHT;

interface PlottedPoint {
  item: CheckResultResponse;
  cx: number;
  cy: number;
  hasLatency: boolean;
  ariaLabel: string;
}

export function LatencyTrendChart({
  results,
  expectedResponseTimeMs = null,
  className,
}: LatencyTrendChartProps) {
  const [selectedId, setSelectedId] = useState<string | null>(null);
  const [focusedId, setFocusedId] = useState<string | null>(null);

  // Clone and reverse DESC API slice chronologically (oldest left -> newest right) without mutating cache.
  const chronological = useMemo(() => [...results].reverse(), [results]);

  const threshold =
    typeof expectedResponseTimeMs === 'number' &&
    Number.isFinite(expectedResponseTimeMs) &&
    expectedResponseTimeMs > 0
      ? expectedResponseTimeMs
      : null;

  const { yMax, thresholdY, points, polylineSegments } = useMemo(() => {
    const numericLatencies = chronological
      .map((item) => item.responseTimeMs)
      .filter((ms): ms is number => typeof ms === 'number' && Number.isFinite(ms) && ms >= 0);

    const maxData = numericLatencies.length > 0 ? Math.max(...numericLatencies) : 0;
    const rawMax = Math.max(maxData, threshold ?? 0, 100);
    const computedYMax = Math.ceil(rawMax * 1.15);

    const toY = (ms: number): number => {
      const clampedRatio = Math.max(0, Math.min(1, ms / computedYMax));
      return Number((BASELINE_Y - clampedRatio * PLOT_HEIGHT).toFixed(2));
    };

    const toX = (idx: number, total: number): number => {
      if (total <= 1) {
        return 320;
      }
      return Number((PAD_LEFT + (idx / (total - 1)) * PLOT_WIDTH).toFixed(2));
    };

    const computedPoints: PlottedPoint[] = chronological.map((item, idx) => {
      const cx = toX(idx, chronological.length);
      const hasLatency =
        typeof item.responseTimeMs === 'number' &&
        Number.isFinite(item.responseTimeMs) &&
        item.responseTimeMs >= 0;
      const cy = hasLatency && item.responseTimeMs !== null ? toY(item.responseTimeMs) : BASELINE_Y;

      const latencyText =
        item.responseTimeMs !== null && Number.isFinite(item.responseTimeMs)
          ? `${item.responseTimeMs} ms`
          : 'null ms';
      const statusText = item.httpStatusCode !== null ? String(item.httpStatusCode) : 'N/A';
      const ariaLabel = `${formatUtcTimestamp(item.checkedAt)}: ${latencyText}, HTTP ${statusText}, ${item.errorType || 'OK'}`;

      return {
        item,
        cx,
        cy,
        hasLatency,
        ariaLabel,
      };
    });

    const segments: string[] = [];
    let currentRun: PlottedPoint[] = [];
    for (const pt of computedPoints) {
      if (pt.hasLatency) {
        currentRun.push(pt);
      } else {
        if (currentRun.length >= 2) {
          segments.push(currentRun.map((p) => `${p.cx},${p.cy}`).join(' '));
        }
        currentRun = [];
      }
    }
    if (currentRun.length >= 2) {
      segments.push(currentRun.map((p) => `${p.cx},${p.cy}`).join(' '));
    }

    return {
      yMax: computedYMax,
      thresholdY: threshold !== null ? toY(threshold) : null,
      points: computedPoints,
      polylineSegments: segments,
    };
  }, [chronological, threshold]);

  const activePoint =
    points.find((p) => p.item.id === selectedId) ??
    (points.length > 0 ? points[points.length - 1] : null);

  return (
    <Card className={cn('lg:col-span-2', className)}>
      <CardHeader className="py-sm">
        <CardTitle className="text-[14px]">Latency Trend (ms, Oldest → Newest)</CardTitle>
        {threshold !== null && (
          <span className="tabular-telemetry text-[12px] font-semibold text-amber-ink">
            Threshold: {threshold} ms
          </span>
        )}
      </CardHeader>
      <CardContent className="space-y-sm p-md">
        {chronological.length === 0 ? (
          <div className="space-y-xs">
            <svg
              role="img"
              aria-label="Latency trend chart (no data)"
              viewBox="0 0 640 200"
              className="h-auto w-full"
            >
              <title>Latency Trend Chart</title>
              <desc>No check executions available in the selected UTC window.</desc>
              <rect
                x={PAD_LEFT}
                y={PAD_TOP}
                width={PLOT_WIDTH}
                height={PLOT_HEIGHT}
                rx={6}
                fill="var(--color-canvas)"
                stroke="var(--color-slate-border)"
                strokeDasharray="4 4"
              />
              <text
                x={320}
                y={104}
                textAnchor="middle"
                fill="var(--color-muted)"
                fontSize="12"
              >
                No check executions in this UTC window
              </text>
            </svg>
          </div>
        ) : (
          <>
            <svg
              role="img"
              aria-label="Latency trend chart"
              viewBox="0 0 640 200"
              className="h-auto w-full"
            >
              <title>Latency Trend Chart</title>
              <desc>
                Chronological HTTP check response latency in milliseconds with failure markers and
                optional threshold line.
              </desc>

              {/* Horizontal gridlines */}
              <line
                x1={PAD_LEFT}
                y1={PAD_TOP}
                x2={PAD_LEFT + PLOT_WIDTH}
                y2={PAD_TOP}
                stroke="var(--color-border)"
                strokeWidth="1"
              />
              <line
                x1={PAD_LEFT}
                y1={PAD_TOP + PLOT_HEIGHT / 2}
                x2={PAD_LEFT + PLOT_WIDTH}
                y2={PAD_TOP + PLOT_HEIGHT / 2}
                stroke="var(--color-border)"
                strokeWidth="1"
              />
              <line
                x1={PAD_LEFT}
                y1={BASELINE_Y}
                x2={PAD_LEFT + PLOT_WIDTH}
                y2={BASELINE_Y}
                stroke="var(--color-slate-border)"
                strokeWidth="1"
              />

              {/* Y-axis scale labels */}
              <text
                x={PAD_LEFT - 6}
                y={PAD_TOP + 4}
                textAnchor="end"
                fill="var(--color-muted)"
                fontSize="12"
              >
                {yMax}
              </text>
              <text
                x={PAD_LEFT - 6}
                y={BASELINE_Y + 4}
                textAnchor="end"
                fill="var(--color-muted)"
                fontSize="12"
              >
                0
              </text>

              {/* Threshold line */}
              {thresholdY !== null && threshold !== null && (
                <g>
                  <line
                    x1={PAD_LEFT}
                    y1={thresholdY}
                    x2={PAD_LEFT + PLOT_WIDTH}
                    y2={thresholdY}
                    stroke="var(--color-amber-stroke)"
                    strokeWidth="1.5"
                    strokeDasharray="5 4"
                    data-testid="latency-threshold-line"
                  />
                  <text
                    x={PAD_LEFT + PLOT_WIDTH}
                    y={Math.max(PAD_TOP + 12, thresholdY - 4)}
                    textAnchor="end"
                    fill="var(--color-amber-ink)"
                    fontSize="12"
                  >
                    {threshold} ms
                  </text>
                </g>
              )}

              {/* Latency polylines */}
              {polylineSegments.map((pts, idx) => (
                <polyline
                  key={`seg-${idx}`}
                  fill="none"
                  stroke="var(--color-sky-signal)"
                  strokeWidth="2"
                  strokeLinejoin="round"
                  strokeLinecap="round"
                  points={pts}
                />
              ))}

              {/* Interactive circle markers */}
              {points.map((pt) => {
                const isSelected = activePoint?.item.id === pt.item.id;
                const isFocused = focusedId === pt.item.id;
                const fillColor =
                  pt.hasLatency && pt.item.isSuccess
                    ? 'var(--color-sky-signal)'
                    : 'var(--color-rose-stroke)';
                return (
                  <g key={pt.item.id}>
                    {isFocused && (
                      <circle
                        cx={pt.cx}
                        cy={pt.cy}
                        r={8}
                        fill="none"
                        stroke="#2563EB"
                        strokeWidth={2}
                        pointerEvents="none"
                        data-testid="latency-focus-ring"
                      />
                    )}
                    <circle
                      cx={pt.cx}
                      cy={pt.cy}
                      r={isSelected ? 5.5 : 4}
                      fill={fillColor}
                      stroke="var(--color-surface)"
                      strokeWidth={1.5}
                      tabIndex={0}
                      role="button"
                      aria-label={pt.ariaLabel}
                      className="cursor-pointer focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-primary"
                      onFocus={() => {
                        setSelectedId(pt.item.id);
                        setFocusedId(pt.item.id);
                      }}
                      onBlur={() =>
                        setFocusedId((prev) => (prev === pt.item.id ? null : prev))
                      }
                      onMouseEnter={() => setSelectedId(pt.item.id)}
                      onClick={() => setSelectedId(pt.item.id)}
                      onKeyDown={(e) => {
                        if (e.key === 'Enter' || e.key === ' ') {
                          e.preventDefault();
                          setSelectedId(pt.item.id);
                        }
                      }}
                    />
                  </g>
                );
              })}

              {/* X-axis endpoints */}
              <text x={PAD_LEFT} y={VIEWBOX_HEIGHT - 6} textAnchor="start" fill="var(--color-muted)" fontSize="12">
                Oldest
              </text>
              <text
                x={PAD_LEFT + PLOT_WIDTH}
                y={VIEWBOX_HEIGHT - 6}
                textAnchor="end"
                fill="var(--color-muted)"
                fontSize="12"
              >
                Newest
              </text>
            </svg>

            {activePoint && (
              <div
                role="status"
                aria-live="polite"
                className="flex flex-wrap items-center justify-between gap-sm rounded border border-border bg-canvas px-sm py-xs text-[12px]"
              >
                <span className="tabular-telemetry font-semibold text-ink">
                  {formatUtcTimestamp(activePoint.item.checkedAt)}
                </span>
                <span className="tabular-telemetry text-muted">
                  Latency:{' '}
                  <strong className="font-semibold text-ink">
                    {activePoint.item.responseTimeMs !== null
                      ? `${activePoint.item.responseTimeMs} ms`
                      : '—'}
                  </strong>{' '}
                  · HTTP {activePoint.item.httpStatusCode ?? 'N/A'} ·{' '}
                  {activePoint.item.errorType ?? 'OK'}
                </span>
              </div>
            )}
          </>
        )}
      </CardContent>
    </Card>
  );
}
