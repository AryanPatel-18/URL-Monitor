import type { ReactNode } from 'react';
import { Tooltip } from 'radix-ui';
import { Info } from 'lucide-react';
import { cn } from '../../lib/utils';

export interface InfoTooltipProps {
  content: ReactNode;
  label: string;
  children?: ReactNode;
  side?: 'top' | 'right' | 'bottom' | 'left';
  className?: string;
}

export function InfoTooltip({
  content,
  label,
  children,
  side = 'top',
  className,
}: InfoTooltipProps) {
  return (
    <Tooltip.Provider delayDuration={200}>
      <Tooltip.Root>
        <Tooltip.Trigger asChild>
          <button
            type="button"
            aria-label={label}
            className={cn(
              'inline-flex min-h-[44px] min-w-[44px] items-center justify-center rounded-xl text-muted hover:bg-control hover:text-ink md:min-h-[28px] md:min-w-[28px] cursor-pointer',
              className,
            )}
          >
            {children ?? <Info className="h-4 w-4" aria-hidden="true" />}
          </button>
        </Tooltip.Trigger>
        <Tooltip.Portal>
          <Tooltip.Content
            side={side}
            sideOffset={6}
            className="z-50 max-w-[300px] rounded-xl border border-tile-border bg-control px-sm py-xs text-[12px] font-normal leading-[1.33] text-ink shadow-[0_14px_32px_-12px_rgba(0,0,0,0.85)]"
          >
            {content}
            <Tooltip.Arrow className="fill-control" />
          </Tooltip.Content>
        </Tooltip.Portal>
      </Tooltip.Root>
    </Tooltip.Provider>
  );
}
