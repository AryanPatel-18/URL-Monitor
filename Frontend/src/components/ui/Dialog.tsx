import { useState, type ReactNode } from 'react';
import { Dialog } from 'radix-ui';
import { AlertTriangle, X } from 'lucide-react';
import { cn } from '../../lib/utils';
import { Button } from './FormControls';

export interface BaseDialogProps {
  open: boolean;
  onOpenChange: (open: boolean) => void;
  title: string;
  description?: string;
  isDirty?: boolean;
  children: ReactNode;
  footer?: ReactNode | ((actions: { requestClose: () => void }) => ReactNode);
  className?: string;
}

function DirtyDiscardPrompt({
  onKeepEditing,
  onDiscard,
}: {
  onKeepEditing: () => void;
  onDiscard: () => void;
}) {
  return (
    <div
      role="alert"
      className="border-b border-amber-border bg-amber-bg px-lg py-md text-amber-ink"
    >
      <div className="flex flex-wrap items-center justify-between gap-md">
        <div className="flex items-start gap-sm">
          <AlertTriangle className="mt-0.5 h-4 w-4 shrink-0" aria-hidden="true" />
          <div>
            <p className="text-[14px] font-semibold">Unsaved Draft Changes</p>
            <p className="text-[12px] font-normal">
              Discard draft changes or keep editing your current form values.
            </p>
          </div>
        </div>
        <div className="flex flex-wrap items-center gap-sm">
          <Button variant="secondary" onClick={onKeepEditing}>
            Keep Editing
          </Button>
          <Button variant="destructive" onClick={onDiscard}>
            Discard Draft Changes
          </Button>
        </div>
      </div>
    </div>
  );
}

interface BaseDialogContentProps {
  onOpenChange: (open: boolean) => void;
  title: string;
  description?: string;
  isDirty: boolean;
  children: ReactNode;
  footer?: BaseDialogProps['footer'];
  contentClassName: string;
}

function BaseDialogContent({
  onOpenChange,
  title,
  description,
  isDirty,
  children,
  footer,
  contentClassName,
}: BaseDialogContentProps) {
  const [confirmingDiscard, setConfirmingDiscard] = useState(false);

  const requestClose = () => {
    if (isDirty) {
      setConfirmingDiscard(true);
      return;
    }
    setConfirmingDiscard(false);
    onOpenChange(false);
  };

  const renderedFooter = typeof footer === 'function' ? footer({ requestClose }) : footer;

  return (
    <Dialog.Portal>
      <Dialog.Overlay className="fixed inset-0 z-40 bg-[#04070D]/75 backdrop-blur-[2px]" />
      <Dialog.Content
        onEscapeKeyDown={(event) => {
          if (isDirty) {
            event.preventDefault();
            setConfirmingDiscard(true);
          }
        }}
        onPointerDownOutside={(event) => {
          if (isDirty) {
            event.preventDefault();
            setConfirmingDiscard(true);
          }
        }}
        className={contentClassName}
      >
        <div className="flex items-start justify-between gap-md border-b border-border px-lg py-md">
          <div>
            <Dialog.Title className="text-[20px] font-semibold leading-[1.2] text-ink">
              {title}
            </Dialog.Title>
            <Dialog.Description
              data-dialog-desc="true"
              className="mt-xs text-[14px] font-normal text-muted"
            >
              {description ?? title}
            </Dialog.Description>
          </div>
          <button
            type="button"
            onClick={requestClose}
            aria-label="Close Dialog"
            className="inline-flex min-h-[44px] min-w-[44px] shrink-0 items-center justify-center rounded-xl border border-control-border bg-control text-muted hover:border-control-border-hover hover:bg-control-hover hover:text-ink cursor-pointer"
          >
            <X className="h-4 w-4" aria-hidden="true" />
          </button>
        </div>

        {confirmingDiscard && (
          <DirtyDiscardPrompt
            onKeepEditing={() => setConfirmingDiscard(false)}
            onDiscard={() => {
              setConfirmingDiscard(false);
              onOpenChange(false);
            }}
          />
        )}

        <div className="flex-1 overflow-y-auto p-lg">{children}</div>

        {renderedFooter && (
          <div className="flex flex-wrap items-center justify-end gap-sm border-t border-border bg-well px-lg py-md">
            {renderedFooter}
          </div>
        )}
      </Dialog.Content>
    </Dialog.Portal>
  );
}

function BaseDialogShell({
  open,
  onOpenChange,
  title,
  description,
  isDirty = false,
  children,
  footer,
  contentClassName,
}: BaseDialogProps & { contentClassName: string }) {
  const handleOpenChange = (nextOpen: boolean) => {
    if (nextOpen) {
      onOpenChange(true);
      return;
    }
    if (!isDirty) {
      onOpenChange(false);
    }
  };

  return (
    <Dialog.Root open={open} onOpenChange={handleOpenChange}>
      {open && (
        <BaseDialogContent
          onOpenChange={onOpenChange}
          title={title}
          description={description}
          isDirty={isDirty}
          footer={footer}
          contentClassName={contentClassName}
        >
          {children}
        </BaseDialogContent>
      )}
    </Dialog.Root>
  );
}

export function ModalDialog({ className, ...props }: BaseDialogProps) {
  return (
    <BaseDialogShell
      {...props}
      contentClassName={cn(
        'fixed left-1/2 top-1/2 z-50 flex max-h-[90vh] w-[calc(100vw-32px)] max-w-[680px] -translate-x-1/2 -translate-y-1/2 flex-col overflow-hidden rounded-[28px] border border-border bg-surface text-ink shadow-[0_32px_80px_-20px_rgba(0,0,0,0.85),0_12px_30px_-14px_rgba(14,116,144,0.2)] outline-none',
        className,
      )}
    />
  );
}

export function SlideDrawer({ className, ...props }: BaseDialogProps) {
  return (
    <BaseDialogShell
      {...props}
      contentClassName={cn(
        'fixed inset-y-0 right-0 z-50 flex h-full w-full max-w-[640px] flex-col border-l border-border bg-surface text-ink shadow-[-24px_0_64px_-20px_rgba(0,0,0,0.85)] outline-none',
        className,
      )}
    />
  );
}

export interface ConfirmDestructiveDialogProps {
  open: boolean;
  onOpenChange: (open: boolean) => void;
  title: string;
  description: string;
  confirmLabel: string;
  onConfirm: () => void;
  isPending?: boolean;
}

export function ConfirmDestructiveDialog({
  open,
  onOpenChange,
  title,
  description,
  confirmLabel,
  onConfirm,
  isPending = false,
}: ConfirmDestructiveDialogProps) {
  return (
    <ModalDialog
      open={open}
      onOpenChange={onOpenChange}
      title={title}
      description={description}
      className="max-w-[520px] [&_[data-dialog-desc]]:sr-only"
      footer={
        <>
          <Button
            variant="secondary"
            onClick={() => onOpenChange(false)}
            disabled={isPending}
          >
            Cancel
          </Button>
          <Button
            variant="destructive"
            onClick={onConfirm}
            isLoading={isPending}
          >
            {confirmLabel}
          </Button>
        </>
      }
    >
      <div className="rounded-2xl border border-rose-border bg-rose-bg p-md text-[14px] font-normal text-rose-ink">
        {description}
      </div>
    </ModalDialog>
  );
}
