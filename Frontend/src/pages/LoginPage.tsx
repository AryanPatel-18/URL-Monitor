import { useEffect, useState } from 'react';
import { useForm } from 'react-hook-form';
import { zodResolver } from '@hookform/resolvers/zod';
import { useQuery } from '@tanstack/react-query';
import { Link, Navigate, useLocation, useNavigate, useSearchParams } from 'react-router';
import { Eye, EyeOff } from 'lucide-react';
import { getAuthProviders, loginUser } from '../api/auth';
import { useAuth } from '../context/AuthContext';
import { ApiError } from '../lib/apiClient';
import { startGoogleOAuthFlow } from '../lib/googleOAuth';
import { LoginSchema } from '../lib/validators';
import { Alert } from '../components/ui/Surface';
import { cn } from '../lib/utils';
import { Button, FieldError, FieldLabel, Input } from '../components/ui/FormControls';
import { GoogleSignInButton, OrDivider } from '../components/auth/GoogleSignInButton';
import type { LoginRequest } from '../types/auth';

interface LocationState {
  from?: {
    pathname?: string;
    search?: string;
  };
}

export function LoginPage() {
  const { isAuthenticated, login } = useAuth();
  const [searchParams] = useSearchParams();
  const location = useLocation();
  const navigate = useNavigate();

  const reason = searchParams.get('reason');
  const isSessionExpired = reason === 'session-expired';
  const isReauthenticate = reason === 'reauthenticate';

  const locationState = location.state as LocationState | null;
  const fromPath =
    locationState?.from?.pathname && locationState.from.pathname !== '/login'
      ? `${locationState.from.pathname}${locationState.from.search ?? ''}`
      : '/dashboard';

  const [showPassword, setShowPassword] = useState(false);
  const [isGoogleRedirecting, setIsGoogleRedirecting] = useState(false);
  const [formError, setFormError] = useState<{
    message: string;
    canRetry: boolean;
  } | null>(null);
  const [unverifiedEmail, setUnverifiedEmail] = useState<string | null>(null);

  const providersQuery = useQuery({
    queryKey: ['auth-providers'],
    queryFn: getAuthProviders,
    enabled: !isAuthenticated || isSessionExpired || isReauthenticate,
    retry: false,
    staleTime: 60_000,
  });

  const googleProvider = providersQuery.data?.google;
  const isGoogleEnabled = Boolean(googleProvider?.enabled && googleProvider.clientId?.trim());

  useEffect(() => {
    const handlePageShow = (event: PageTransitionEvent) => {
      if (event.persisted) {
        setIsGoogleRedirecting(false);
      }
    };
    window.addEventListener('pageshow', handlePageShow);
    return () => window.removeEventListener('pageshow', handlePageShow);
  }, []);

  const {
    register,
    handleSubmit,
    setError,
    formState: { errors, isSubmitting },
  } = useForm<LoginRequest>({
    resolver: zodResolver(LoginSchema),
    defaultValues: {
      email: '',
      password: '',
    },
  });

  if (isAuthenticated && !isSessionExpired && !isReauthenticate) {
    return <Navigate to={fromPath} replace />;
  }

  const onSubmit = async (values: LoginRequest) => {
    setFormError(null);
    setUnverifiedEmail(null);

    try {
      const response = await loginUser(values);
      login(response);
      void navigate(fromPath, { replace: true });
    } catch (err) {
      if (err instanceof ApiError) {
        for (const fieldErr of err.fieldErrors) {
          if (fieldErr.field === 'email' || fieldErr.field === 'password') {
            setError(fieldErr.field, { message: fieldErr.message });
          }
        }

        if (err.status === 403) {
          setUnverifiedEmail(values.email.trim());
          setFormError({
            message:
              'Email address is not verified. Click Enter Verification Token to paste your verification token, or click Resend Verification Email before signing in.',
            canRetry: false,
          });
          return;
        }

        if (err.status === 401) {
          setFormError({
            message: err.message || 'Invalid email or password',
            canRetry: false,
          });
          return;
        }

        if (err.status >= 500) {
          setFormError({
            message: `Request could not be completed (${err.status}: API server unavailable). Check connectivity and click Retry Request.`,
            canRetry: true,
          });
          return;
        }

        setFormError({
          message: err.message || 'Unable to sign in',
          canRetry: false,
        });
        return;
      }

      setFormError({
        message:
          'Request could not be completed (Network error: API server unreachable). Check connectivity and click Retry Request.',
        canRetry: true,
      });
    }
  };

  const handleGoogleSignIn = async () => {
    const clientId = googleProvider?.clientId?.trim();
    if (!clientId) {
      return;
    }
    setFormError(null);
    setUnverifiedEmail(null);
    setIsGoogleRedirecting(true);
    try {
      await startGoogleOAuthFlow(clientId, fromPath);
    } catch (err) {
      setIsGoogleRedirecting(false);
      setFormError({
        message:
          err instanceof Error && err.message
            ? err.message
            : 'Unable to start Google Sign-In. Ensure your browser supports Web Crypto over HTTPS.',
        canRetry: false,
      });
    }
  };

  return (
    <main className="login-aurora-bg flex min-h-screen flex-col items-center justify-center px-md py-xl sm:py-2xl">
      <div className="w-full max-w-[448px] rounded-[28px] border border-[#1E2E4A] bg-[#0D1526] p-lg shadow-[0_32px_80px_-24px_rgba(0,0,0,0.82),0_12px_30px_-14px_rgba(14,116,144,0.22)] sm:p-xl">
        <div className="mb-lg flex items-center gap-md">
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
              Sign In to Monitor URLs
            </h1>
          </div>
        </div>

        {isSessionExpired && (
          <div className="mb-md">
            <Alert
              tone="warning"
              className="rounded-2xl border-amber-500/40 bg-amber-950/55 text-[#FDE68A]"
            >
              <p>
                Your 30-minute JWT session has expired. Stateless sessions do not auto-renew; sign
                in again to resume monitoring.
              </p>
            </Alert>
          </div>
        )}

        {isReauthenticate && (
          <div className="mb-md">
            <Alert
              tone="warning"
              className="rounded-2xl border-amber-500/40 bg-amber-950/55 text-[#FDE68A]"
            >
              <p>
                Re-authentication requested. Your previous 30-minute stateless JWT session has been
                cleared; sign in again to start a fresh session.
              </p>
            </Alert>
          </div>
        )}

        {formError && (
          <div className="mb-md">
            <Alert
              tone={unverifiedEmail ? 'warning' : 'error'}
              className={cn(
                'rounded-2xl',
                unverifiedEmail
                  ? 'border-amber-500/40 bg-amber-950/55 text-[#FDE68A]'
                  : 'border-rose-500/40 bg-rose-950/55 text-[#FECDD3]',
              )}
            >
              <p>{formError.message}</p>
              {unverifiedEmail && (
                <div className="mt-sm flex flex-wrap gap-sm">
                  <Link
                    to="/verify-email"
                    className="inline-flex min-h-[44px] items-center rounded-xl border border-[#2C4166] bg-[#132038] px-sm py-xs text-[12px] font-semibold text-[#E2E8F0] transition-colors hover:bg-[#1B2C4B]"
                  >
                    Enter Verification Token
                  </Link>
                  <Link
                    to={`/resend-verification?email=${encodeURIComponent(unverifiedEmail)}`}
                    className="inline-flex min-h-[44px] items-center rounded-xl border border-[#2C4166] bg-[#132038] px-sm py-xs text-[12px] font-semibold text-[#E2E8F0] transition-colors hover:bg-[#1B2C4B]"
                  >
                    Resend Verification Email
                  </Link>
                </div>
              )}
              {formError.canRetry && (
                <div className="mt-sm">
                  <Button
                    variant="secondary"
                    onClick={() => void handleSubmit(onSubmit)()}
                    disabled={isSubmitting}
                    className="rounded-xl border-[#2C4166] bg-[#132038] text-[#F1F5F9] hover:bg-[#1B2C4B]"
                  >
                    Retry Request
                  </Button>
                </div>
              )}
            </Alert>
          </div>
        )}

        <form
          onSubmit={handleSubmit(onSubmit)}
          noValidate
          className="space-y-md [&_[role=alert]]:text-[#FDA4AF]"
        >
          <div>
            <FieldLabel htmlFor="login-email" className="text-[#CBD5E1]">
              Email Address
            </FieldLabel>
            <Input
              id="login-email"
              type="email"
              autoComplete="email"
              hasError={Boolean(errors.email)}
              placeholder="operator@example.com"
              className={cn(
                'min-h-[48px] rounded-xl bg-[#080E1B] px-4 py-3 text-[#F1F5F9] placeholder:text-[#7E93AE] transition-colors focus:border-[#38BDF8] focus:bg-[#0B1324]',
                !errors.email && 'border-[#243654] hover:border-[#3B5884]',
              )}
              {...register('email')}
            />
            <FieldError message={errors.email?.message} />
          </div>

          <div>
            <FieldLabel htmlFor="login-password" className="text-[#CBD5E1]">
              Password
            </FieldLabel>
            <div className="relative flex items-center">
              <Input
                id="login-password"
                type={showPassword ? 'text' : 'password'}
                autoComplete="current-password"
                hasError={Boolean(errors.password)}
                placeholder="Enter your password"
                className={cn(
                  'min-h-[48px] rounded-xl bg-[#080E1B] px-4 py-3 pr-12 text-[#F1F5F9] placeholder:text-[#7E93AE] transition-colors focus:border-[#38BDF8] focus:bg-[#0B1324]',
                  !errors.password && 'border-[#243654] hover:border-[#3B5884]',
                )}
                {...register('password')}
              />
              <button
                type="button"
                onClick={() => setShowPassword((prev) => !prev)}
                aria-label={showPassword ? 'Hide password' : 'Show password'}
                aria-pressed={showPassword}
                className="absolute right-1 inline-flex h-[40px] w-[40px] items-center justify-center rounded-xl text-[#94A3B8] transition-colors hover:bg-[#162238] hover:text-[#F1F5F9] cursor-pointer"
              >
                {showPassword ? (
                  <EyeOff className="h-4 w-4" aria-hidden="true" />
                ) : (
                  <Eye className="h-4 w-4" aria-hidden="true" />
                )}
              </button>
            </div>
            <FieldError message={errors.password?.message} />
          </div>

          <Button
            type="submit"
            isLoading={isSubmitting}
            disabled={isSubmitting || isGoogleRedirecting}
            className="min-h-[48px] w-full rounded-xl bg-gradient-to-r from-[#1D4ED8] via-[#0369A1] to-[#0F766E] text-white shadow-[0_12px_28px_-10px_rgba(3,105,161,0.55)] transition-all hover:from-[#1E40AF] hover:via-[#075985] hover:to-[#115E59] hover:shadow-[0_16px_32px_-10px_rgba(3,105,161,0.65)]"
          >
            {isSubmitting ? 'Signing In...' : 'Sign In'}
          </Button>

          {isGoogleEnabled && (
            <>
              <div className="[&>div>div]:bg-[#223350] [&>div>span]:text-[#8CA1BC]">
                <OrDivider />
              </div>
              <GoogleSignInButton
                isLoading={isGoogleRedirecting}
                disabled={isSubmitting}
                onClick={() => void handleGoogleSignIn()}
                className="py-3 rounded-xl border-[#263959] bg-[#121D33] text-[#F1F5F9] shadow-[0_6px_18px_-8px_rgba(0,0,0,0.6)] transition-all hover:border-[#3A5682] hover:bg-[#192845]"
              />
            </>
          )}
        </form>

        <div className="mt-lg flex flex-wrap items-center justify-between gap-sm border-t border-[#1C2B45] pt-md text-[12px] text-[#8CA1BC]">
          <Link
            to="/register"
            className="rounded-lg px-2 py-1 font-semibold text-[#60A5FA] transition-colors hover:bg-[#13223B] hover:text-[#93C5FD] hover:underline"
          >
            Create Account
          </Link>
          <Link
            to="/verify-email"
            className="rounded-lg px-2 py-1 font-semibold text-[#34D399] transition-colors hover:bg-[#0C2624] hover:text-[#6EE7B7] hover:underline"
          >
            Verify Email
          </Link>
        </div>
      </div>
    </main>
  );
}
