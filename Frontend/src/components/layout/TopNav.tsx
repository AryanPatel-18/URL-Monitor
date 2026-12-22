import { useQuery } from '@tanstack/react-query';
import { useLocation } from 'react-router';
import { Clock, LogOut, Menu, Radio } from 'lucide-react';
import { useAuth } from '../../context/AuthContext';
import { usePolling, type PollingInterval } from '../../context/PollingContext';
import { apiFetch } from '../../lib/apiClient';
import { formatCountdown } from '../../lib/schedule';
import { cn } from '../../lib/utils';
import { Alert, Badge } from '../ui/Surface';
import { Button, RadixSelect } from '../ui/FormControls';

export interface TopNavProps {
  mobileNavOpen?: boolean;
  onOpenMobileNav?: () => void;
}

function getRouteTitle(pathname: string): string {
  if (pathname === '/dashboard') {
    return 'Fleet Dashboard';
  }
  if (pathname === '/monitors') {
    return 'Monitors';
  }
  if (/^\/monitors\/[^/]+\/requests\/[^/]+/.test(pathname)) {
    return 'Endpoint Telemetry';
  }
  if (/^\/monitors\/[^/]+/.test(pathname)) {
    return 'Monitor Detail';
  }
  if (pathname === '/incidents') {
    return 'Incidents';
  }
  return 'Telemetry Console';
}

export function TopNav({ mobileNavOpen = false, onOpenMobileNav }: TopNavProps) {
  const { session, isAuthenticated, remainingSeconds, logout } = useAuth();
  const { pollingIntervalMs, setPollingIntervalMs } = usePolling();
  const location = useLocation();

  // API Connectivity pill strictly reflects authenticated /api/v1/monitors status (never internal health ports).
  const connectivityQuery = useQuery({
    queryKey: ['monitors'],
    queryFn: () => apiFetch<unknown[]>('/api/v1/monitors'),
    enabled: isAuthenticated,
    refetchInterval: pollingIntervalMs,
    retry: 1,
  });

  const routeTitle = getRouteTitle(location.pathname);
  const showExpiryWarning = isAuthenticated && remainingSeconds > 0 && remainingSeconds <= 120;
  const countdownText = `Session ${formatCountdown(remainingSeconds)}`;

  const handleReauthenticate = () => {
    logout('/login?reason=reauthenticate');
  };

  const pollingValue = pollingIntervalMs === false ? 'paused' : String(pollingIntervalMs);

  const handlePollingChange = (val: string) => {
    const next: PollingInterval =
      val === 'paused' ? false : val === '15000' ? 15000 : 30000;
    setPollingIntervalMs(next);
  };

  return (
    <div className="sticky top-0 z-30">
      <header className="flex min-h-[60px] flex-wrap items-center justify-between gap-x-sm gap-y-xs border-b border-border bg-[#0A1120]/95 px-sm py-xs sm:px-md lg:px-lg lg:py-0">
        <div className="flex min-w-0 items-center gap-sm">
          {onOpenMobileNav && (
            <button
              type="button"
              onClick={onOpenMobileNav}
              aria-label="Open navigation menu"
              aria-expanded={mobileNavOpen}
              className="inline-flex min-h-[40px] min-w-[40px] items-center justify-center rounded-xl border border-control-border bg-control text-ink hover:bg-control-hover lg:hidden cursor-pointer"
            >
              <Menu className="h-4 w-4" aria-hidden="true" />
            </button>
          )}
          <div className="min-w-0">
            <p className="truncate text-[12px] font-semibold uppercase leading-tight tracking-wider text-sky-signal">
              {routeTitle}
            </p>
            {session?.email && (
              <p className="hidden truncate text-[12px] font-normal leading-tight text-ink/80 sm:block">
                {session.email}
              </p>
            )}
          </div>
        </div>

        <div className="flex flex-wrap items-center gap-xs sm:gap-sm">
          {connectivityQuery.isSuccess ? (
            <Badge variant="emerald" className="py-0.5">
              <span className="h-1.5 w-1.5 rounded-full bg-emerald-stroke" aria-hidden="true" />
              <Radio className="h-3.5 w-3.5" aria-hidden="true" />
              <span>API Connected</span>
            </Badge>
          ) : connectivityQuery.isError ? (
            <Badge variant="rose" className="py-0.5">
              <span className="h-1.5 w-1.5 rounded-full bg-rose-stroke" aria-hidden="true" />
              <Radio className="h-3.5 w-3.5" aria-hidden="true" />
              <span>API Unreachable</span>
            </Badge>
          ) : (
            <Badge variant="slate" className="py-0.5">
              <Radio className="h-3.5 w-3.5" aria-hidden="true" />
              <span>API Checking</span>
            </Badge>
          )}

          <div
            role="status"
            aria-label="Session time remaining"
            className={cn(
              'tabular-telemetry inline-flex min-h-[34px] items-center gap-xs rounded-xl border px-sm py-0.5 text-[12px] font-semibold',
              showExpiryWarning
                ? 'border-amber-border bg-amber-bg text-amber-ink'
                : 'border-control-border bg-control text-silver',
            )}
          >
            <Clock className="h-3.5 w-3.5 shrink-0" aria-hidden="true" />
            <span>{countdownText}</span>
          </div>

          <div className="w-[100px] sm:w-[116px]">
            <RadixSelect
              ariaLabel="Polling interval"
              value={pollingValue}
              onValueChange={handlePollingChange}
              className="min-h-[34px] py-1 text-[12px] font-semibold"
              options={[
                { value: '15000', label: '15s' },
                { value: '30000', label: '30s' },
                { value: 'paused', label: 'Paused' },
              ]}
            />
          </div>

          <Button
            variant="secondary"
            onClick={() => logout()}
            className="min-h-[34px] px-sm py-1 text-[12px] sm:min-h-[36px] sm:px-md sm:text-[14px]"
          >
            <LogOut className="h-3.5 w-3.5 sm:h-4 sm:w-4" aria-hidden="true" />
            <span>Sign Out</span>
          </Button>
        </div>
      </header>

      {showExpiryWarning && (
        <div className="border-b border-amber-border bg-amber-bg px-md py-xs lg:px-lg">
          <Alert
            tone="warning"
            className="border-0 bg-transparent p-0"
          >
            <div className="flex flex-wrap items-center justify-between gap-sm">
              <p className="text-[12px] text-amber-ink sm:text-[14px]">
                Stateless 30-minute JWT expires in{' '}
                <span className="tabular-telemetry font-semibold">
                  {formatCountdown(remainingSeconds)}
                </span>
                . Sessions do not auto-renew (no refresh tokens); re-authenticate before expiry to
                preserve unsaved changes.
              </p>
              <Button variant="secondary" onClick={handleReauthenticate} className="min-h-[34px] py-1 text-[12px]">
                Re-authenticate Now
              </Button>
            </div>
          </Alert>
        </div>
      )}
    </div>
  );
}
