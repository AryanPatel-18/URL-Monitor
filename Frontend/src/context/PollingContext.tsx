import { createContext, useContext, useMemo, useState, type ReactNode } from 'react';

export type PollingInterval = 15000 | 30000 | false;

interface PollingContextValue {
  pollingIntervalMs: PollingInterval;
  setPollingIntervalMs: (interval: PollingInterval) => void;
  pollingLabel: '15s' | '30s' | 'Paused';
}

const PollingContext = createContext<PollingContextValue | null>(null);

export function PollingProvider({ children }: { children: ReactNode }) {
  const [pollingIntervalMs, setPollingIntervalMs] = useState<PollingInterval>(30000);

  const pollingLabel: PollingContextValue['pollingLabel'] =
    pollingIntervalMs === 15000 ? '15s' : pollingIntervalMs === 30000 ? '30s' : 'Paused';

  const value = useMemo<PollingContextValue>(
    () => ({
      pollingIntervalMs,
      setPollingIntervalMs,
      pollingLabel,
    }),
    [pollingIntervalMs, pollingLabel],
  );

  return <PollingContext.Provider value={value}>{children}</PollingContext.Provider>;
}

// eslint-disable-next-line react-refresh/only-export-components
export function usePolling(): PollingContextValue {
  const ctx = useContext(PollingContext);
  if (!ctx) {
    throw new Error('usePolling must be used inside a PollingProvider');
  }
  return ctx;
}
