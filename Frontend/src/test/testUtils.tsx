import type { ReactElement, ReactNode } from 'react';
import { render, type RenderOptions, type RenderResult } from '@testing-library/react';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { MemoryRouter } from 'react-router';
import { Tooltip } from 'radix-ui';
import { PollingProvider } from '../context/PollingContext';
import { AuthProvider } from '../context/AuthContext';
import { AUTH_SESSION_STORAGE_KEY } from '../lib/apiClient';
import type { AuthSession } from '../types/auth';

export interface RenderWithProvidersOptions extends Omit<RenderOptions, 'wrapper'> {
  route?: string;
  initialSession?: AuthSession | null;
  queryClient?: QueryClient;
}

export interface RenderWithProvidersResult extends RenderResult {
  queryClient: QueryClient;
}

export function createTestQueryClient(): QueryClient {
  return new QueryClient({
    defaultOptions: {
      queries: {
        retry: false,
      },
    },
  });
}

export function renderWithProviders(
  ui: ReactElement,
  {
    route = '/',
    initialSession = null,
    queryClient = createTestQueryClient(),
    ...renderOptions
  }: RenderWithProvidersOptions = {},
): RenderWithProvidersResult {
  if (initialSession) {
    sessionStorage.setItem(AUTH_SESSION_STORAGE_KEY, JSON.stringify(initialSession));
  } else {
    sessionStorage.removeItem(AUTH_SESSION_STORAGE_KEY);
  }

  function Wrapper({ children }: { children: ReactNode }) {
    return (
      <MemoryRouter initialEntries={[route]}>
        <QueryClientProvider client={queryClient}>
          <Tooltip.Provider delayDuration={0}>
            <PollingProvider>
              <AuthProvider>{children}</AuthProvider>
            </PollingProvider>
          </Tooltip.Provider>
        </QueryClientProvider>
      </MemoryRouter>
    );
  }

  const result = render(ui, { wrapper: Wrapper, ...renderOptions });
  return {
    ...result,
    queryClient,
  };
}
