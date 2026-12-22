import type {
  ButtonHTMLAttributes,
  InputHTMLAttributes,
  LabelHTMLAttributes,
  ReactNode,
  TextareaHTMLAttributes,
} from 'react';
import { Select, Switch, Tabs } from 'radix-ui';
import { Check, ChevronDown, Loader2 } from 'lucide-react';
import { cn } from '../../lib/utils';

export type ButtonVariant = 'primary' | 'secondary' | 'destructive' | 'ghost' | 'icon';

export interface ButtonProps extends ButtonHTMLAttributes<HTMLButtonElement> {
  variant?: ButtonVariant;
  isLoading?: boolean;
}

const BUTTON_VARIANT_CLASSES: Record<ButtonVariant, string> = {
  primary:
    'min-h-[44px] bg-gradient-to-r from-[#1D4ED8] via-[#0369A1] to-[#0F766E] px-md py-sm text-[14px] font-semibold text-white shadow-[0_12px_28px_-10px_rgba(3,105,161,0.5)] hover:from-[#1E40AF] hover:via-[#075985] hover:to-[#115E59] hover:shadow-[0_16px_32px_-10px_rgba(3,105,161,0.62)]',
  secondary:
    'min-h-[44px] border border-control-border bg-control px-md py-sm text-[14px] font-semibold text-ink shadow-[0_6px_18px_-8px_rgba(0,0,0,0.5)] hover:border-control-border-hover hover:bg-control-hover',
  destructive:
    'min-h-[44px] bg-destructive px-md py-sm text-[14px] font-semibold text-white hover:opacity-90',
  ghost:
    'min-h-[44px] bg-transparent px-md py-sm text-[14px] font-semibold text-ink hover:bg-control',
  icon: 'min-h-[44px] min-w-[44px] border border-control-border bg-control p-sm text-ink hover:border-control-border-hover hover:bg-control-hover',
};

export function Button({
  variant = 'primary',
  isLoading = false,
  disabled,
  className,
  children,
  type = 'button',
  ...props
}: ButtonProps) {
  return (
    <button
      type={type}
      disabled={disabled || isLoading}
      className={cn(
        'inline-flex items-center justify-center gap-sm rounded-xl transition-all cursor-pointer disabled:cursor-not-allowed disabled:opacity-60',
        BUTTON_VARIANT_CLASSES[variant],
        className,
      )}
      {...props}
    >
      {isLoading && <Loader2 className="h-4 w-4 animate-spin" aria-hidden="true" />}
      {children}
    </button>
  );
}

export interface InputProps extends InputHTMLAttributes<HTMLInputElement> {
  hasError?: boolean;
}

export function Input({ hasError = false, className, ...props }: InputProps) {
  return (
    <input
      aria-invalid={hasError ? 'true' : props['aria-invalid']}
      className={cn(
        'w-full rounded-xl border bg-well px-md py-sm text-[14px] font-normal leading-[1.5] text-ink placeholder:text-placeholder transition-colors focus:border-sky-signal focus:bg-well-focus disabled:cursor-not-allowed disabled:bg-control/50 disabled:text-muted',
        hasError ? 'border-destructive' : 'border-input-border hover:border-input-border-hover',
        className,
      )}
      {...props}
    />
  );
}

export interface TextareaProps extends TextareaHTMLAttributes<HTMLTextAreaElement> {
  hasError?: boolean;
}

export function Textarea({ hasError = false, className, ...props }: TextareaProps) {
  return (
    <textarea
      aria-invalid={hasError ? 'true' : props['aria-invalid']}
      className={cn(
        'w-full rounded-xl border bg-well px-md py-sm text-[14px] font-normal leading-[1.5] text-ink placeholder:text-placeholder transition-colors focus:border-sky-signal focus:bg-well-focus disabled:cursor-not-allowed disabled:bg-control/50 disabled:text-muted',
        hasError ? 'border-destructive' : 'border-input-border hover:border-input-border-hover',
        className,
      )}
      {...props}
    />
  );
}

export interface FieldLabelProps extends LabelHTMLAttributes<HTMLLabelElement> {
  required?: boolean;
}

export function FieldLabel({
  required = false,
  className,
  children,
  ...props
}: FieldLabelProps) {
  return (
    <label
      className={cn(
        'mb-xs block text-[12px] font-semibold leading-[1.33] text-silver',
        className,
      )}
      {...props}
    >
      {children}
      {required && (
        <span className="ml-xs text-rose-ink" aria-hidden="true">
          *
        </span>
      )}
    </label>
  );
}

export interface FieldErrorProps {
  message?: string | null;
  id?: string;
  className?: string;
}

export function FieldError({ message, id, className }: FieldErrorProps) {
  if (!message) {
    return null;
  }
  return (
    <p
      id={id}
      role="alert"
      className={cn(
        'mt-xs text-[12px] font-semibold leading-[1.33] text-field-error',
        className,
      )}
    >
      {message}
    </p>
  );
}

export interface RadixSwitchProps {
  id?: string;
  checked: boolean;
  onCheckedChange: (checked: boolean) => void;
  disabled?: boolean;
  ariaLabel?: string;
  className?: string;
}

export function RadixSwitch({
  id,
  checked,
  onCheckedChange,
  disabled = false,
  ariaLabel,
  className,
}: RadixSwitchProps) {
  return (
    <span className="inline-flex min-h-[44px] min-w-[44px] items-center justify-center">
      <Switch.Root
        id={id}
        checked={checked}
        onCheckedChange={onCheckedChange}
        disabled={disabled}
        aria-label={ariaLabel}
        className={cn(
          'relative inline-flex h-6 w-11 shrink-0 cursor-pointer items-center rounded-full border border-transparent transition-colors disabled:cursor-not-allowed disabled:opacity-50 data-[state=checked]:bg-[#0369A1] data-[state=unchecked]:bg-control-border',
          className,
        )}
      >
        <Switch.Thumb className="pointer-events-none block h-5 w-5 translate-x-0.5 rounded-full bg-ink shadow-xs transition-transform data-[state=checked]:translate-x-[22px]" />
      </Switch.Root>
    </span>
  );
}

export interface RadixSelectOption {
  value: string;
  label: string;
  disabled?: boolean;
}

export interface RadixSelectProps {
  id?: string;
  value: string;
  onValueChange: (value: string) => void;
  options: RadixSelectOption[];
  placeholder?: string;
  ariaLabel?: string;
  disabled?: boolean;
  hasError?: boolean;
  className?: string;
}

export function RadixSelect({
  id,
  value,
  onValueChange,
  options,
  placeholder = 'Select an option',
  ariaLabel,
  disabled = false,
  hasError = false,
  className,
}: RadixSelectProps) {
  return (
    <Select.Root value={value} onValueChange={onValueChange} disabled={disabled}>
      <Select.Trigger
        id={id}
        aria-label={ariaLabel}
        className={cn(
          'inline-flex min-h-[44px] w-full items-center justify-between gap-sm rounded-xl border bg-well px-md py-sm text-[14px] font-normal text-ink transition-colors hover:border-input-border-hover hover:bg-well-focus disabled:cursor-not-allowed disabled:bg-control/50 disabled:text-muted cursor-pointer',
          hasError ? 'border-destructive' : 'border-input-border',
          className,
        )}
      >
        <Select.Value placeholder={placeholder} />
        <Select.Icon className="text-muted">
          <ChevronDown className="h-4 w-4" aria-hidden="true" />
        </Select.Icon>
      </Select.Trigger>
      <Select.Portal>
        <Select.Content
          position="popper"
          sideOffset={4}
          className="z-50 max-h-64 min-w-[var(--radix-select-trigger-width)] overflow-hidden rounded-xl border border-control-border bg-surface text-ink shadow-[0_20px_50px_-16px_rgba(0,0,0,0.85)]"
        >
          <Select.Viewport className="p-xs">
            {options.map((option) => (
              <Select.Item
                key={option.value}
                value={option.value}
                disabled={option.disabled}
                className="relative flex min-h-[36px] cursor-pointer select-none items-center rounded-lg px-sm py-xs pr-xl text-[14px] font-normal text-ink outline-none data-[disabled]:pointer-events-none data-[disabled]:opacity-50 data-[highlighted]:bg-control-hover"
              >
                <Select.ItemText>{option.label}</Select.ItemText>
                <Select.ItemIndicator className="absolute right-2 inline-flex items-center text-sky-signal">
                  <Check className="h-4 w-4" aria-hidden="true" />
                </Select.ItemIndicator>
              </Select.Item>
            ))}
          </Select.Viewport>
        </Select.Content>
      </Select.Portal>
    </Select.Root>
  );
}

export interface RadixTabItem {
  value: string;
  label: string;
  errorCount?: number;
  content: ReactNode;
  disabled?: boolean;
}

export interface RadixTabsProps {
  value?: string;
  defaultValue?: string;
  onValueChange?: (value: string) => void;
  items: RadixTabItem[];
  ariaLabel?: string;
  className?: string;
}

export function RadixTabs({
  value,
  defaultValue,
  onValueChange,
  items,
  ariaLabel,
  className,
}: RadixTabsProps) {
  return (
    <Tabs.Root
      value={value}
      defaultValue={defaultValue ?? items[0]?.value}
      onValueChange={onValueChange}
      className={cn('w-full', className)}
    >
      <Tabs.List
        aria-label={ariaLabel}
        className="flex flex-wrap items-center gap-md border-b border-border"
      >
        {items.map((item) => (
          <Tabs.Trigger
            key={item.value}
            value={item.value}
            disabled={item.disabled}
            aria-description={
              item.errorCount && item.errorCount > 0
                ? `${item.errorCount} validation error${item.errorCount === 1 ? '' : 's'}`
                : undefined
            }
            data-has-errors={item.errorCount && item.errorCount > 0 ? 'true' : undefined}
            className="inline-flex min-h-[44px] cursor-pointer items-center gap-xs border-b-2 border-transparent px-sm py-sm text-[14px] font-semibold text-muted transition-colors hover:text-ink disabled:cursor-not-allowed disabled:opacity-50 data-[state=active]:border-sky-signal data-[state=active]:text-sky-signal"
          >
            <span>{item.label}</span>
            {typeof item.errorCount === 'number' && item.errorCount > 0 && (
              <span
                aria-hidden="true"
                data-testid={`tab-error-badge-${item.value}`}
                className="tabular-telemetry inline-flex items-center gap-1 rounded-full border border-rose-border bg-rose-bg px-1.5 py-0.5 text-[12px] font-semibold leading-none text-rose-ink"
              >
                <span className="h-1.5 w-1.5 rounded-full bg-destructive" />
                {item.errorCount}
              </span>
            )}
          </Tabs.Trigger>
        ))}
      </Tabs.List>
      {items.map((item) => (
        <Tabs.Content key={item.value} value={item.value} className="pt-md outline-none">
          {item.content}
        </Tabs.Content>
      ))}
    </Tabs.Root>
  );
}
