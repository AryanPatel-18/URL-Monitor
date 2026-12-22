import { Dialog } from 'radix-ui';
import { NavLink } from 'react-router';
import { AlertTriangle, Globe, LayoutDashboard, X } from 'lucide-react';
import { cn } from '../../lib/utils';

export interface SidebarProps {
  mobileOpen: boolean;
  onMobileOpenChange: (open: boolean) => void;
}

const NAV_ITEMS = [
  { to: '/dashboard', label: 'Dashboard', icon: LayoutDashboard, end: true },
  { to: '/monitors', label: 'Monitors', icon: Globe, end: false },
  { to: '/incidents', label: 'Incidents', icon: AlertTriangle, end: false },
] as const;

function SidebarNavList({ onNavigate }: { onNavigate?: () => void }) {
  return (
    <nav aria-label="Primary Navigation" className="flex-1 space-y-xs px-sm py-md">
      {NAV_ITEMS.map((item) => {
        const Icon = item.icon;
        return (
          <NavLink
            key={item.to}
            to={item.to}
            end={item.end}
            onClick={onNavigate}
            className={({ isActive }) =>
              cn(
                'flex min-h-[40px] items-center gap-sm rounded-xl border px-sm py-sm text-[14px] font-semibold transition-colors',
                isActive
                  ? 'border-primary bg-rail-active text-white'
                  : 'border-transparent text-rail-muted hover:bg-rail-hover hover:text-rail-ink',
              )
            }
          >
            <Icon className="h-4 w-4 shrink-0" aria-hidden="true" />
            <span>{item.label}</span>
          </NavLink>
        );
      })}
    </nav>
  );
}

function SidebarBrandHeader() {
  return (
    <div className="flex h-[60px] items-center gap-sm border-b border-rail-border px-md">
      <span className="inline-flex h-9 w-9 shrink-0 items-center justify-center overflow-hidden rounded-xl border border-tile-border bg-logo-mist p-1 shadow-[0_8px_18px_-8px_rgba(0,0,0,0.6)]">
        <img
          src="/Urls-Logo.webp"
          alt="Monitor URLs"
          className="h-full w-full object-contain"
        />
      </span>
      <div className="min-w-0">
        <p className="truncate text-[14px] font-semibold leading-tight text-white">Monitor URLs</p>
        <p className="truncate text-[12px] font-semibold leading-tight text-sky-signal">
          Uptime Telemetry
        </p>
      </div>
    </div>
  );
}

export function Sidebar({ mobileOpen, onMobileOpenChange }: SidebarProps) {
  return (
    <>
      <aside
        aria-label="Desktop Navigation"
        className="hidden w-[228px] shrink-0 flex-col border-r border-rail-border bg-rail text-rail-ink lg:flex"
      >
        <SidebarBrandHeader />
        <SidebarNavList />
      </aside>

      <Dialog.Root open={mobileOpen} onOpenChange={onMobileOpenChange}>
        <Dialog.Portal>
          <Dialog.Overlay className="fixed inset-0 z-40 bg-[#04070D]/75 backdrop-blur-[2px] lg:hidden" />
          <Dialog.Content className="fixed inset-y-0 left-0 z-50 flex h-full w-[240px] flex-col border-r border-rail-border bg-rail text-rail-ink shadow-xl outline-none lg:hidden">
            <div className="flex h-[60px] items-center justify-between gap-sm border-b border-rail-border px-md">
              <div className="flex items-center gap-sm">
                <span className="inline-flex h-9 w-9 shrink-0 items-center justify-center overflow-hidden rounded-xl border border-tile-border bg-logo-mist p-1 shadow-[0_8px_18px_-8px_rgba(0,0,0,0.6)]">
                  <img
                    src="/Urls-Logo.webp"
                    alt="Monitor URLs"
                    className="h-full w-full object-contain"
                  />
                </span>
                <div>
                  <Dialog.Title className="text-[14px] font-semibold leading-tight text-white">
                    Monitor URLs
                  </Dialog.Title>
                  <Dialog.Description className="text-[12px] font-semibold leading-tight text-rail-muted">
                    Navigation Menu
                  </Dialog.Description>
                </div>
              </div>
              <button
                type="button"
                onClick={() => onMobileOpenChange(false)}
                aria-label="Close navigation menu"
                className="inline-flex min-h-[44px] min-w-[44px] items-center justify-center rounded-md border border-rail-border bg-rail-hover text-rail-muted hover:text-white cursor-pointer"
              >
                <X className="h-4 w-4" aria-hidden="true" />
              </button>
            </div>
            <SidebarNavList onNavigate={() => onMobileOpenChange(false)} />
          </Dialog.Content>
        </Dialog.Portal>
      </Dialog.Root>
    </>
  );
}
