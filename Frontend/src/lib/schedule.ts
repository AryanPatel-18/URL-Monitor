import {
  DEFAULT_MAX_REQUESTS_PER_MONITOR,
  NON_IDEMPOTENT_METHODS,
} from '../types/monitor';

export interface QuotaSummary {
  endpointCount: number;
  configuredLimit: number;
  displayQuota: number;
  ratio: number;
  percentage: number;
  tone: 'normal' | 'warning' | 'full';
  endpointCountLabel: string;
}

/**
 * Exact integer-ms S-2 next-run estimator matching the backend circular timing wheel
 * (`t0 + k * interval`, never completion-time drift).
 */
export function computeNextRunAt(
  scheduleAnchorAtIso: string,
  intervalSeconds: number,
  nowMs = Date.now(),
): Date | null {
  const t0 = Date.parse(scheduleAnchorAtIso);
  if (
    !Number.isFinite(t0) ||
    !Number.isFinite(intervalSeconds) ||
    intervalSeconds <= 0 ||
    !Number.isFinite(nowMs)
  ) {
    return null;
  }
  const intervalMs = Math.trunc(intervalSeconds) * 1000;
  if (intervalMs <= 0) {
    return null;
  }
  const k = nowMs < t0 ? 0 : Math.floor((nowMs - t0) / intervalMs) + 1;
  return new Date(t0 + k * intervalMs);
}

export function getConfiguredMaxRequestsPerMonitor(): number {
  const raw = import.meta.env.VITE_MAX_REQUESTS_PER_MONITOR;
  if (raw === undefined || raw === null || String(raw).trim() === '') {
    return DEFAULT_MAX_REQUESTS_PER_MONITOR;
  }
  const parsed = Number(raw);
  if (!Number.isFinite(parsed) || parsed < 1) {
    return DEFAULT_MAX_REQUESTS_PER_MONITOR;
  }
  return Math.trunc(parsed);
}

export function computeQuota(endpointCount: number): QuotaSummary {
  const safeCount = Number.isFinite(endpointCount) ? Math.max(0, Math.trunc(endpointCount)) : 0;
  const configuredLimit = getConfiguredMaxRequestsPerMonitor();
  const displayQuota = Math.max(configuredLimit, safeCount);
  const ratio = displayQuota > 0 ? safeCount / displayQuota : 0;
  const percentage = Math.min(100, Math.round(ratio * 100));
  const tone: QuotaSummary['tone'] =
    safeCount >= displayQuota ? 'full' : ratio >= 0.8 ? 'warning' : 'normal';
  const endpointCountLabel = safeCount === 1 ? '1 endpoint' : `${safeCount} endpoints`;

  return {
    endpointCount: safeCount,
    configuredLimit,
    displayQuota,
    ratio,
    percentage,
    tone,
    endpointCountLabel,
  };
}

export function formatCountdown(totalSeconds: number): string {
  const clamped = Number.isFinite(totalSeconds) ? Math.max(0, Math.floor(totalSeconds)) : 0;
  const mins = Math.floor(clamped / 60);
  const secs = clamped % 60;
  return `${String(mins).padStart(2, '0')}:${String(secs).padStart(2, '0')}`;
}

export function isNonIdempotentMethod(method: string): boolean {
  return (NON_IDEMPOTENT_METHODS as readonly string[]).includes(method.trim().toUpperCase());
}
