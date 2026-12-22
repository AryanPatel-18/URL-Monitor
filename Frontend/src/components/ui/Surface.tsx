import type { ReactNode } from 'react';
import {
  AlertTriangle,
  CheckCircle2,
  ChevronLeft,
  ChevronRight,
  Info,
  ShieldAlert,
  X,
} from 'lucide-react';
import { cn } from '../../lib/utils';

export interface CardProps {
  children: ReactNode;
  className?: string;
}

export function Card({ children, className }: CardProps) {
  return (
    <section
      className={cn(
        'rounded-[28px] border border-border bg-surface text-ink shadow-[0_32px_80px_-24px_rgba(0,0,0,0.72),0_12px_30px_-14px_rgba(14,116,144,0.16)]',
        className,
      )}
    >
      {children}
    </section>
  );
}

export function CardHeader({ children, className }: CardProps) {
  return (
    <div
      className={cn(
        'flex flex-wrap items-center justify-between gap-sm border-b border-border px-lg py-md',
        className,
      )}
    >
      {children}
    </div>
  );
}

export function CardTitle({ children, className }: CardProps) {
  return (
    <h2 className={cn('text-[20px] font-semibold leading-[1.2] tracking-[-0.01em] text-ink', className)}>
      {children}
    </h2>
  );
}

export function CardContent({ children, className }: CardProps) {
  return <div className={cn('p-lg', className)}>{children}</div>;
}

export type BadgeVariant = 'emerald' | 'amber' | 'rose' | 'slate' | 'accent';

const BADGE_VARIANT_CLASSES: Record<BadgeVariant, string> = {
  emerald: 'border-emerald-border bg-emerald-bg text-emerald-ink',
  amber: 'border-amber-border bg-amber-bg text-amber-ink',
  rose: 'border-rose-border bg-rose-bg text-rose-ink',
  slate: 'border-slate-border bg-slate-bg text-slate-ink',
  accent: 'border-[#0369A1]/45 bg-[#0369A1]/20 text-sky-link',
};

export interface BadgeProps {
  variant?: BadgeVariant;
  children: ReactNode;
  className?: string;
}

export function Badge({ variant = 'slate', children, className }: BadgeProps) {
  return (
    <span
      className={cn(
        'inline-flex items-center gap-xs rounded-lg border px-sm py-xs text-[12px] font-semibold leading-[1.33]',
        BADGE_VARIANT_CLASSES[variant],
        className,
      )}
    >
      {children}
    </span>
  );
}

export type AlertTone = 'info' | 'success' | 'warning' | 'error';

const ALERT_TONE_CLASSES: Record<AlertTone, string> = {
  info: 'border-control-border bg-well text-silver',
  success: 'border-emerald-border bg-emerald-bg text-emerald-ink',
  warning: 'border-amber-border bg-amber-bg text-amber-ink',
  error: 'border-rose-border bg-rose-bg text-rose-ink',
};

const ALERT_ICONS: Record<AlertTone, typeof Info> = {
  info: Info,
  success: CheckCircle2,
  warning: AlertTriangle,
  error: ShieldAlert,
};

export interface AlertProps {
  tone?: AlertTone;
  title?: string;
  children: ReactNode;
  onDismiss?: () => void;
  className?: string;
}

export function Alert({
  tone = 'info',
  title,
  children,
  onDismiss,
  className,
}: AlertProps) {
  const Icon = ALERT_ICONS[tone];
  const role = tone === 'error' || tone === 'warning' ? 'alert' : 'status';

  return (
    <div
      role={role}
      className={cn(
        'flex items-start justify-between gap-sm rounded-2xl border px-md py-sm text-[14px] font-normal leading-[1.5]',
        ALERT_TONE_CLASSES[tone],
        className,
      )}
    >
      <div className="flex items-start gap-sm">
        <Icon className="mt-0.5 h-4 w-4 shrink-0" aria-hidden="true" />
        <div className="space-y-xs">
          {title && <p className="text-[14px] font-semibold">{title}</p>}
          <div>{children}</div>
        </div>
      </div>
      {onDismiss && (
        <button
          type="button"
          onClick={onDismiss}
          aria-label="Dismiss Alert"
          className="-mr-xs -mt-xs inline-flex min-h-[44px] min-w-[44px] shrink-0 items-center justify-center rounded-xl hover:bg-white/10 cursor-pointer"
        >
          <X className="h-4 w-4" aria-hidden="true" />
        </button>
      )}
    </div>
  );
}

export interface SkeletonBlockProps {
  className?: string;
}

export function SkeletonBlock({ className }: SkeletonBlockProps) {
  return (
    <div
      aria-hidden="true"
      className={cn('animate-pulse rounded-xl bg-control-hover/80', className)}
    />
  );
}

export interface EmptyStateProps {
  heading: string;
  body: string;
  action?: ReactNode;
  className?: string;
}

export function EmptyState({ heading, body, action, className }: EmptyStateProps) {
  return (
    <div
      className={cn(
        'flex flex-col items-center justify-center rounded-2xl border border-dashed border-control-border bg-well/70 px-lg py-xl text-center',
        className,
      )}
    >
      <h3 className="text-[20px] font-semibold leading-[1.2] text-ink">{heading}</h3>
      <p className="mt-sm max-w-[520px] text-[14px] font-normal leading-[1.5] text-muted">
        {body}
      </p>
      {action && <div className="mt-md flex flex-wrap justify-center gap-sm">{action}</div>}
    </div>
  );
}

export interface PaginationProps {
  page: number;
  totalPages: number;
  totalElements: number;
  onPageChange: (nextPage: number) => void;
  className?: string;
}

export function Pagination({
  page,
  totalPages,
  totalElements,
  onPageChange,
  className,
}: PaginationProps) {
  const safeTotalPages = Math.max(1, totalPages);
  const canPrev = page > 0;
  const canNext = page + 1 < safeTotalPages;

  return (
    <nav
      aria-label="Pagination"
      className={cn(
        'flex flex-wrap items-center justify-between gap-md border-t border-border pt-md',
        className,
      )}
    >
      <p className="tabular-telemetry text-[12px] font-semibold text-muted">
        Page {page + 1} of {safeTotalPages} · {totalElements} total
      </p>
      <div className="flex items-center gap-xs">
        <button
          type="button"
          disabled={!canPrev}
          onClick={() => onPageChange(page - 1)}
          aria-label="Previous Page"
          className="inline-flex min-h-[44px] items-center gap-xs rounded-xl border border-control-border bg-control px-md text-[14px] font-semibold text-ink hover:border-control-border-hover hover:bg-control-hover disabled:cursor-not-allowed disabled:opacity-50 cursor-pointer"
        >
          <ChevronLeft className="h-4 w-4" aria-hidden="true" />
          <span>Previous Page</span>
        </button>

        <span
          aria-current="page"
          className="tabular-telemetry inline-flex min-h-[44px] min-w-[44px] items-center justify-center rounded-xl bg-gradient-to-r from-[#1D4ED8] via-[#0369A1] to-[#0F766E] px-sm text-[14px] font-semibold text-white"
        >
          {page + 1}
        </span>

        <button
          type="button"
          disabled={!canNext}
          onClick={() => onPageChange(page + 1)}
          aria-label="Next Page"
          className="inline-flex min-h-[44px] items-center gap-xs rounded-xl border border-control-border bg-control px-md text-[14px] font-semibold text-ink hover:border-control-border-hover hover:bg-control-hover disabled:cursor-not-allowed disabled:opacity-50 cursor-pointer"
        >
          <span>Next Page</span>
          <ChevronRight className="h-4 w-4" aria-hidden="true" />
        </button>
      </div>
    </nav>
  );
}
