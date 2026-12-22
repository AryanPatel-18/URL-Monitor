import { useEffect, useState } from 'react';
import { useForm, useWatch } from 'react-hook-form';
import { zodResolver } from '@hookform/resolvers/zod';
import { useQuery } from '@tanstack/react-query';
import { Link, Navigate } from 'react-router';
import { Eye, EyeOff } from 'lucide-react';
import { getAuthProviders, registerUser } from '../api/auth';
import { useAuth } from '../context/AuthContext';
import { ApiError } from '../lib/apiClient';
import { startGoogleOAuthFlow } from '../lib/googleOAuth';
import { cn } from '../lib/utils';
import { RegisterSchema, utf8Bytes } from '../lib/validators';
import { Alert } from '../components/ui/Surface';
import { Button, FieldError, FieldLabel, Input } from '../components/ui/FormControls';
import { GoogleSignInButton, OrDivider } from '../components/auth/GoogleSignInButton';
import type { RegisterRequest, RegisterResponse } from '../types/auth';

const BCRYPT_MAX_BYTES = 72;

export function RegisterPage() {
  const { isAuthenticated } = useAuth();
  const [showPassword, setShowPassword] = useState(false);
  const [isGoogleRedirecting, setIsGoogleRedirecting] = useState(false);
  const [formError, setFormError] = useState<{
    message: string;
    canRetry: boolean;
  } | null>(null);
  const [createdAccount, setCreatedAccount] = useState<RegisterResponse | null>(null);

  const providersQuery = useQuery({
    queryKey: ['auth-providers'],
    queryFn: getAuthProviders,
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
    control,
    handleSubmit,
    setError,
    formState: { errors, isSubmitting },
  } = useForm<RegisterRequest>({
    resolver: zodResolver(RegisterSchema),
    defaultValues: {
      email: '',
      password: '',
    },
  });

  const watchedPassword = useWatch({ control, name: 'password', defaultValue: '' });
  const passwordBytes = utf8Bytes(watchedPassword ?? '');
  const exceedsByteLimit = passwordBytes > BCRYPT_MAX_BYTES;

  if (isAuthenticated) {
    return <Navigate to="/dashboard" replace />;
  }

  const onSubmit = async (values: RegisterRequest) => {
    setFormError(null);

    try {
      const response = await registerUser(values);
      setCreatedAccount(response);
    } catch (err) {
      if (err instanceof ApiError) {
        let mappedFieldError = false;
        for (const fieldErr of err.fieldErrors) {
          if (fieldErr.field === 'email' || fieldErr.field === 'password') {
            setError(fieldErr.field, { message: fieldErr.message });
            mappedFieldError = true;
          }
        }

        if (err.status === 409) {
          setFormError({
            message: err.message || 'An account with this email already exists',
            canRetry: false,
          });
          return;
        }

        if (err.status >= 500) {
          setFormError({
            message: `Request could not be completed (${err.status}: Mail or API service unavailable). Check connectivity and click Retry Request.`,
            canRetry: true,
          });
          return;
        }

        if (!mappedFieldError || err.message) {
          setFormError({
            message: err.message || 'Registration failed. Correct the highlighted fields below.',
            canRetry: false,
          });
        }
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
    setIsGoogleRedirecting(true);
    try {
      await startGoogleOAuthFlow(clientId, '/dashboard');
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
              Create Account
            </h1>
          </div>
        </div>

        {createdAccount ? (
          <div className="space-y-md">
            <Alert tone="success" title="Account Registered">
              <p>{createdAccount.message}</p>
              <p className="mt-xs text-[12px]">
                Verification instructions apply to{' '}
                <span className="tabular-telemetry font-semibold text-ink">
                  {createdAccount.email}
                </span>
                .
              </p>
            </Alert>
            <div className="flex flex-wrap gap-sm">
              <Link
                to="/verify-email"
                className="inline-flex min-h-[44px] items-center justify-center rounded-xl bg-gradient-to-r from-[#1D4ED8] via-[#0369A1] to-[#0F766E] px-md py-sm text-[14px] font-semibold text-white shadow-[0_12px_28px_-10px_rgba(3,105,161,0.5)] hover:from-[#1E40AF] hover:via-[#075985] hover:to-[#115E59]"
              >
                Verify Email
              </Link>
              <Link
                to={`/resend-verification?email=${encodeURIComponent(createdAccount.email)}`}
                className="inline-flex min-h-[44px] items-center justify-center rounded-xl border border-control-border bg-control px-md py-sm text-[14px] font-semibold text-ink hover:border-control-border-hover hover:bg-control-hover"
              >
                Resend Verification Email
              </Link>
            </div>
          </div>
        ) : (
          <>
            {formError && (
              <div className="mb-md space-y-sm">
                <Alert tone="error">
                  <p>{formError.message}</p>
                  {formError.canRetry && (
                    <div className="mt-sm">
                      <Button
                        variant="secondary"
                        onClick={() => void handleSubmit(onSubmit)()}
                        disabled={isSubmitting}
                      >
                        Retry Request
                      </Button>
                    </div>
                  )}
                </Alert>
              </div>
            )}

            <form onSubmit={handleSubmit(onSubmit)} noValidate className="space-y-md">
              <div>
                <FieldLabel htmlFor="register-email" required>
                  Email Address
                </FieldLabel>
                <Input
                  id="register-email"
                  type="email"
                  autoComplete="email"
                  hasError={Boolean(errors.email)}
                  placeholder="operator@example.com"
                  {...register('email')}
                />
                <FieldError message={errors.email?.message} />
              </div>

              <div>
                <FieldLabel htmlFor="register-password" required>
                  Password
                </FieldLabel>
                <div className="relative flex items-center">
                  <Input
                    id="register-password"
                    type={showPassword ? 'text' : 'password'}
                    autoComplete="new-password"
                    hasError={Boolean(errors.password) || exceedsByteLimit}
                    placeholder="Minimum 8 characters (max 72 UTF-8 bytes)"
                    className="min-h-[48px] pr-12"
                    aria-describedby="register-password-bytes"
                    {...register('password')}
                  />
                  <button
                    type="button"
                    onClick={() => setShowPassword((prev) => !prev)}
                    aria-label={showPassword ? 'Hide password' : 'Show password'}
                    aria-pressed={showPassword}
                    className="absolute right-1 inline-flex h-[40px] w-[40px] items-center justify-center rounded-xl text-muted transition-colors hover:bg-control-hover hover:text-ink cursor-pointer"
                  >
                    {showPassword ? (
                      <EyeOff className="h-4 w-4" aria-hidden="true" />
                    ) : (
                      <Eye className="h-4 w-4" aria-hidden="true" />
                    )}
                  </button>
                </div>
                <div className="mt-xs flex items-center justify-between gap-sm">
                  <span
                    id="register-password-bytes"
                    className={cn(
                      'tabular-telemetry text-[12px] font-semibold',
                      exceedsByteLimit ? 'text-rose-ink' : 'text-muted',
                    )}
                  >
                    {passwordBytes} / {BCRYPT_MAX_BYTES} UTF-8 bytes
                  </span>
                </div>
                <FieldError message={errors.password?.message} />
              </div>

              <Button
                type="submit"
                isLoading={isSubmitting}
                disabled={isSubmitting || isGoogleRedirecting}
                  className="min-h-[48px] w-full"
                >
                  {isSubmitting ? 'Creating Account...' : 'Create Account'}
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
                    />
                  </>
                )}
            </form>
          </>
        )}

        <div className="mt-lg flex flex-wrap items-center justify-between gap-sm border-t border-[#1C2B45] pt-md text-[12px] text-[#8CA1BC]">
          <Link
            to="/login"
            className="rounded-lg px-2 py-1 font-semibold text-[#60A5FA] transition-colors hover:bg-[#13223B] hover:text-[#93C5FD] hover:underline"
          >
            Sign In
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
