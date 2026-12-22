import { clsx, type ClassValue } from 'clsx';
import { twMerge } from 'tailwind-merge';

export function cn(...inputs: ClassValue[]): string {
  return twMerge(clsx(inputs));
}

function pad2(n: number): string {
  return String(n).padStart(2, '0');
}

export function formatUtcTimestamp(iso: string | null | undefined): string {
  if (!iso) {
    return '—';
  }
  const ms = Date.parse(iso);
  if (!Number.isFinite(ms)) {
    return '—';
  }
  const d = new Date(ms);
  return `${d.getUTCFullYear()}-${pad2(d.getUTCMonth() + 1)}-${pad2(d.getUTCDate())} ${pad2(
    d.getUTCHours(),
  )}:${pad2(d.getUTCMinutes())}:${pad2(d.getUTCSeconds())} UTC`;
}

export function formatDurationMs(
  startedAt: string,
  resolvedAt: string | null,
  nowMs?: number,
): string {
  if (resolvedAt === null) {
    void nowMs;
    return 'Ongoing';
  }
  const startMs = Date.parse(startedAt);
  const endMs = Date.parse(resolvedAt);
  if (!Number.isFinite(startMs) || !Number.isFinite(endMs)) {
    return '—';
  }
  const totalSeconds = Math.max(0, Math.floor((endMs - startMs) / 1000));
  const days = Math.floor(totalSeconds / 86_400);
  const hours = Math.floor((totalSeconds % 86_400) / 3_600);
  const minutes = Math.floor((totalSeconds % 3_600) / 60);
  const seconds = totalSeconds % 60;

  if (days > 0) {
    return `${days}d ${hours}h ${minutes}m ${seconds}s`;
  }
  if (hours > 0) {
    return `${hours}h ${minutes}m ${seconds}s`;
  }
  if (minutes > 0) {
    return `${minutes}m ${seconds}s`;
  }
  return `${seconds}s`;
}
