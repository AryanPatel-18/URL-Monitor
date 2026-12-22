import { useEffect, useRef, useState } from 'react';
import { Link, useNavigate, useSearchParams } from 'react-router';
import { Loader2 } from 'lucide-react';
import { loginWithGoogle } from '../api/auth';
import { useAuth } from '../context/AuthContext';
import { ApiError } from '../lib/apiClient';
import {
  consumeGoogleOAuthTransaction,
  sanitizeReturnTo,
} from '../lib/googleOAuth';
import { Alert } from '../components/ui/Surface';
import type { LoginResponse } from '../types/auth';

type CallbackResult =
  | { ok: true; response: LoginResponse; returnTo: string }
  | { ok: false; message: string };

function mapGoogleCallbackError(err: unknown): string {
  if (err instanceof ApiError) {
    if (err.status === 401) {
      return err.message || 'Google authentication failed. Please try signing in again.';
    }
    if (err.status === 502) {
      return 'Google authentication service returned an error (502). Please try again shortly.';
    }
    if (err.status === 503) {
      return 'Google sign-in is temporarily unavailable (503). Please try again or use email and password.';
    }
    return err.message || `Unable to complete Google sign-in (${err.status}).`;
  }
  return 'Network error while completing Google sign-in. Check your connection and try again.';
}

const KNOWN_OAUTH_ERRORS = new Map<string, string>([
  ['access_denied', 'Google sign-in was cancelled. No changes were made to your account.'],
  ['invalid_request', 'Google sign-in request was invalid. Please try again from the login page.'],
  ['unauthorized_client', 'Google sign-in client is not authorized. Please contact support.'],
  [
    'unsupported_response_type',
    'Google sign-in configuration is unsupported. Please contact support.',
  ],
  ['invalid_scope', 'Google sign-in permissions request was invalid. Please try again.'],
  ['server_error', 'Google returned a server error. Please try again.'],
  [
    'temporarily_unavailable',
    'Google sign-in is temporarily unavailable. Please try again shortly.',
  ],
]);

const GENERIC_OAUTH_ERROR = 'Google sign-in failed. Please try again from the login page.';

async function runGoogleCallbackExchange(
  oauthError: string | null,
  code: string | null,
  state: string | null,
): Promise<CallbackResult> {
  if (oauthError) {
    consumeGoogleOAuthTransaction();
    return {
      ok: false,
      message: KNOWN_OAUTH_ERRORS.get(oauthError) ?? GENERIC_OAUTH_ERROR,
    };
  }

  const trimmedCode = code?.trim() ?? '';
  const trimmedState = state?.trim() ?? '';
  if (!trimmedCode || !trimmedState) {
    consumeGoogleOAuthTransaction();
    return {
      ok: false,
      message: 'Invalid Google OAuth callback: missing authorization code or state parameter.',
    };
  }

  const tx = consumeGoogleOAuthTransaction();
  if (!tx || tx.state !== trimmedState) {
    return {
      ok: false,
      message:
        'Google sign-in session expired or state validation failed. Please start sign-in again from the login page.',
    };
  }

  try {
    const response = await loginWithGoogle({
      code: trimmedCode,
      redirectUri: tx.redirectUri,
      codeVerifier: tx.codeVerifier,
    });
    return {
      ok: true,
      response,
      returnTo: sanitizeReturnTo(tx.returnTo),
    };
  } catch (err) {
    return {
      ok: false,
      message: mapGoogleCallbackError(err),
    };
  }
}

export function GoogleCallbackPage() {
  const [searchParams] = useSearchParams();
  const { login } = useAuth();
  const navigate = useNavigate();

  const oauthError = searchParams.get('error');
  const code = searchParams.get('code');
  const state = searchParams.get('state');
  const exchangeKey = `${oauthError ?? ''}|${code ?? ''}|${state ?? ''}`;

  const [errorState, setErrorState] = useState<{ key: string; message: string } | null>(null);
  const errorMessage = errorState?.key === exchangeKey ? errorState.message : null;
  const exchangePromiseRef = useRef<{ key: string; promise: Promise<CallbackResult> } | null>(null);
  const loginRef = useRef(login);
  const navigateRef = useRef(navigate);

  useEffect(() => {
    loginRef.current = login;
    navigateRef.current = navigate;
  }, [login, navigate]);

  useEffect(() => {
    let isActive = true;

    // Cache the single-use sessionStorage consumption + code exchange promise per query string across React 19 <StrictMode> double-mounts.
    if (exchangePromiseRef.current?.key !== exchangeKey) {
      exchangePromiseRef.current = {
        key: exchangeKey,
        promise: runGoogleCallbackExchange(oauthError, code, state),
      };
    }

    void exchangePromiseRef.current.promise.then((result) => {
      if (!isActive) {
        return;
      }
      if (result.ok) {
        loginRef.current(result.response);
        void navigateRef.current(result.returnTo, { replace: true });
      } else {
        setErrorState({ key: exchangeKey, message: result.message });
      }
    });

    return () => {
      isActive = false;
    };
  }, [exchangeKey, oauthError, code, state]);

  return (
    <main className="login-aurora-bg flex min-h-screen flex-col items-center justify-center px-md py-xl sm:py-2xl">
      <div className="w-full max-w-[448px] space-y-md rounded-[28px] border border-[#1E2E4A] bg-[#0D1526] p-lg shadow-[0_32px_80px_-24px_rgba(0,0,0,0.82),0_12px_30px_-14px_rgba(14,116,144,0.22)] sm:p-xl">
        <div className="flex items-center gap-md">
          <span className="inline-flex h-14 w-14 shrink-0 items-center justify-center overflow-hidden rounded-2xl border border-[#2C4166] bg-[#EBF2FA] p-1.5 shadow-[0_10px_24px_-10px_rgba(0,0,0,0.6)]">
            <img
              src="/Urls-Logo.webp"
              alt="Monitor URLs"
              className="h-full w-full object-contain"
            />
          </span>
          <div className="min-w-0">
            <p className="text-[12px] font-semibold uppercase tracking-wider text-[#38BDF8]">
              Monitor URLs
            </p>
            <h1 className="text-[20px] font-semibold leading-[1.2] tracking-[-0.015em] text-[#F1F5F9]">
              Google Sign-In
            </h1>
          </div>
        </div>

        {errorMessage ? (
          <Alert tone="error" title="Sign-In Failed">
            <p>{errorMessage}</p>
            <div className="mt-sm">
              <Link
                to="/login"
                className="inline-flex min-h-[44px] items-center justify-center rounded-xl bg-gradient-to-r from-[#1D4ED8] via-[#0369A1] to-[#0F766E] px-md py-sm text-[14px] font-semibold text-white hover:from-[#1E40AF] hover:via-[#075985] hover:to-[#115E59]"
              >
                Back to Sign In
              </Link>
            </div>
          </Alert>
        ) : (
          <Alert tone="info">
            <div className="flex items-center gap-sm">
              <Loader2 className="h-4 w-4 animate-spin" aria-hidden="true" />
              <span>Completing Google sign-in...</span>
            </div>
          </Alert>
        )}

        <div className="flex flex-wrap items-center justify-between gap-sm border-t border-[#1C2B45] pt-md text-[12px] text-[#8CA1BC]">
          <Link
            to="/login"
            className="rounded-lg px-2 py-1 font-semibold text-[#60A5FA] transition-colors hover:bg-[#13223B] hover:text-[#93C5FD] hover:underline"
          >
            Sign In
          </Link>
          <Link
            to="/register"
            className="rounded-lg px-2 py-1 font-semibold text-[#34D399] transition-colors hover:bg-[#0C2624] hover:text-[#6EE7B7] hover:underline"
          >
            Create Account
          </Link>
        </div>
      </div>
    </main>
  );
}
