import {
  createContext,
  useCallback,
  useContext,
  useEffect,
  useMemo,
  useRef,
  useState,
  type ReactNode,
} from 'react';
import { useQueryClient } from '@tanstack/react-query';
import { useNavigate } from 'react-router';
import {
  AUTH_SESSION_STORAGE_KEY,
  configureUnauthorizedHandler,
  resetUnauthorizedGuard,
} from '../lib/apiClient';
import type { AuthSession, LoginResponse } from '../types/auth';

interface AuthContextValue {
  session: AuthSession | null;
  isAuthenticated: boolean;
  remainingSeconds: number;
  login: (response: LoginResponse) => void;
  logout: (redirectTo?: string) => void;
  expireSession: () => void;
}

const AuthContext = createContext<AuthContextValue | null>(null);

function decodeJwtExpMs(token: string): number | null {
  try {
    const parts = token.split('.');
    if (parts.length !== 3) {
      return null;
    }
    const base64Url = parts[1];
    const base64 = base64Url.replace(/-/g, '+').replace(/_/g, '/');
    const padded = base64.padEnd(base64.length + ((4 - (base64.length % 4)) % 4), '=');
    const json = atob(padded);
    const payload = JSON.parse(json) as { exp?: unknown };
    if (typeof payload.exp === 'number' && Number.isFinite(payload.exp)) {
      return payload.exp * 1000;
    }
    return null;
  } catch {
    return null;
  }
}

function readStoredSession(): AuthSession | null {
  try {
    const raw = sessionStorage.getItem(AUTH_SESSION_STORAGE_KEY);
    if (!raw) {
      return null;
    }
    const parsed = JSON.parse(raw) as Partial<AuthSession>;
    if (
      typeof parsed.accessToken !== 'string' ||
      typeof parsed.userId !== 'string' ||
      typeof parsed.email !== 'string' ||
      typeof parsed.expiresAtMs !== 'number'
    ) {
      sessionStorage.removeItem(AUTH_SESSION_STORAGE_KEY);
      return null;
    }
    if (parsed.expiresAtMs <= Date.now()) {
      sessionStorage.removeItem(AUTH_SESSION_STORAGE_KEY);
      return null;
    }
    return parsed as AuthSession;
  } catch {
    sessionStorage.removeItem(AUTH_SESSION_STORAGE_KEY);
    return null;
  }
}

export function AuthProvider({ children }: { children: ReactNode }) {
  const queryClient = useQueryClient();
  const navigate = useNavigate();

  const [session, setSession] = useState<AuthSession | null>(() => readStoredSession());
  const [nowMs, setNowMs] = useState<number>(() => Date.now());

  const login = useCallback(
    (response: LoginResponse) => {
      const expiresAtMs =
        decodeJwtExpMs(response.accessToken) ?? Date.now() + response.expiresInSeconds * 1000;
      const nextSession: AuthSession = {
        accessToken: response.accessToken,
        userId: response.userId,
        email: response.email,
        expiresAtMs,
      };
      sessionStorage.setItem(AUTH_SESSION_STORAGE_KEY, JSON.stringify(nextSession));
      resetUnauthorizedGuard();
      queryClient.clear();
      setNowMs(Date.now());
      setSession(nextSession);
    },
    [queryClient],
  );

  const logout = useCallback(
    (redirectTo = '/login') => {
      sessionStorage.removeItem(AUTH_SESSION_STORAGE_KEY);
      queryClient.clear();
      setSession(null);
      const target = typeof redirectTo === 'string' && redirectTo ? redirectTo : '/login';
      void navigate(target, { replace: true });
    },
    [navigate, queryClient],
  );

  const expireSession = useCallback(() => {
    sessionStorage.removeItem(AUTH_SESSION_STORAGE_KEY);
    queryClient.clear();
    setSession(null);
    void navigate('/login?reason=session-expired', { replace: true });
  }, [navigate, queryClient]);

  const expireSessionRef = useRef(expireSession);

  useEffect(() => {
    expireSessionRef.current = expireSession;
  }, [expireSession]);

  useEffect(() => {
    configureUnauthorizedHandler(() => {
      expireSessionRef.current();
    });
    return () => {
      configureUnauthorizedHandler(null);
    };
  }, []);

  useEffect(() => {
    if (!session) {
      return;
    }
    const timer = window.setInterval(() => {
      const current = Date.now();
      setNowMs(current);
      if (current >= session.expiresAtMs) {
        window.clearInterval(timer);
        expireSessionRef.current();
      }
    }, 1000);
    return () => {
      window.clearInterval(timer);
    };
  }, [session]);

  const remainingSeconds = session
    ? Math.max(0, Math.ceil((session.expiresAtMs - nowMs) / 1000))
    : 0;

  const value = useMemo<AuthContextValue>(
    () => ({
      session,
      isAuthenticated: session !== null && session.expiresAtMs > nowMs,
      remainingSeconds,
      login,
      logout,
      expireSession,
    }),
    [session, nowMs, remainingSeconds, login, logout, expireSession],
  );

  return <AuthContext.Provider value={value}>{children}</AuthContext.Provider>;
}

// eslint-disable-next-line react-refresh/only-export-components
export function useAuth(): AuthContextValue {
  const ctx = useContext(AuthContext);
  if (!ctx) {
    throw new Error('useAuth must be used inside an AuthProvider');
  }
  return ctx;
}
