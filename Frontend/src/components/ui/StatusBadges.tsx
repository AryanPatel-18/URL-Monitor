import { computeQuota, isNonIdempotentMethod } from '../../lib/schedule';
import { cn } from '../../lib/utils';
import { Alert, Badge } from './Surface';

export interface EffectiveActiveBadgeProps {
  isActive: boolean;
  effectiveActive: boolean;
  pausedLabel?: string;
  className?: string;
}

export function EffectiveActiveBadge({
  isActive,
  effectiveActive,
  pausedLabel = 'REQUEST PAUSED',
  className,
}: EffectiveActiveBadgeProps) {
  if (effectiveActive) {
    return (
      <Badge variant="emerald" className={className}>
        ACTIVE
      </Badge>
    );
  }
  if (isActive && !effectiveActive) {
    return (
      <Badge variant="amber" className={className}>
        PARENT PAUSED
      </Badge>
    );
  }
  return (
    <Badge variant="slate" className={className}>
      {pausedLabel}
    </Badge>
  );
}

export interface NonIdempotentBannerProps {
  method: string;
  className?: string;
}

export function NonIdempotentBanner({ method, className }: NonIdempotentBannerProps) {
  if (!isNonIdempotentMethod(method)) {
    return null;
  }
  const normalized = method.trim().toUpperCase();
  return (
    <Alert tone="warning" className={className}>
      HTTP {normalized} is non-idempotent; scheduled monitoring executions may trigger side effects on
      the target service.
    </Alert>
  );
}

export interface QuotaBarProps {
  endpointCount: number;
  className?: string;
}

export function QuotaBar({ endpointCount, className }: QuotaBarProps) {
  const { displayQuota, percentage, tone } = computeQuota(endpointCount);

  const fillClass =
    tone === 'full'
      ? 'bg-destructive'
      : tone === 'warning'
        ? 'bg-amber-stroke'
        : 'bg-primary';

  return (
    <div className={cn('space-y-xs', className)}>
      <div className="flex items-center justify-between gap-sm">
        <span className="tabular-telemetry text-[12px] font-semibold text-muted">
          {endpointCount} / {displayQuota} endpoints
        </span>
      </div>
      <div
        role="progressbar"
        aria-valuemin={0}
        aria-valuemax={displayQuota}
        aria-valuenow={endpointCount}
        aria-label={`Endpoint quota ${endpointCount} of ${displayQuota}`}
        className="h-1 w-full overflow-hidden rounded-full bg-chrome"
      >
        <div
          className={cn('h-full transition-all', fillClass)}
          style={{ width: `${percentage}%` }}
        />
      </div>
    </div>
  );
}
