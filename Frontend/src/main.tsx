import { StrictMode } from 'react';
import { createRoot } from 'react-dom/client';
import { BrowserRouter } from 'react-router';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { Tooltip } from 'radix-ui';
import { PollingProvider } from './context/PollingContext';
import { AuthProvider } from './context/AuthContext';
import App from './App';
import './index.css';

const queryClient = new QueryClient({
  defaultOptions: {
    queries: {
      retry: 1,
      refetchOnWindowFocus: false,
    },
  },
});

createRoot(document.getElementById('root')!).render(
  <StrictMode>
    <BrowserRouter>
      <QueryClientProvider client={queryClient}>
        <Tooltip.Provider delayDuration={200}>
          <PollingProvider>
            <AuthProvider>
              <App />
            </AuthProvider>
          </PollingProvider>
        </Tooltip.Provider>
      </QueryClientProvider>
    </BrowserRouter>
  </StrictMode>,
);
