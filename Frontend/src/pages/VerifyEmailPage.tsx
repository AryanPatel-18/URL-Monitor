import { useState } from 'react';
import { useForm } from 'react-hook-form';
import { zodResolver } from '@hookform/resolvers/zod';
import { useQuery } from '@tanstack/react-query';
import { Link, useSearchParams } from 'react-router';
import { Loader2 } from 'lucide-react';
import { verifyEmailByQuery, verifyEmailByToken } from '../api/auth';
import { ApiError } from '../lib/apiClient';
import { VerifyTokenSchema } from '../lib/validators';
import { Alert } from '../components/ui/Surface';
import { Button, FieldError, FieldLabel, Input } from '../components/ui/FormControls';
import type { VerifyEmailRequest, VerifyEmailResponse } from '../types/auth';

export function VerifyEmailPage() {
  const [searchParams] = useSearchParams();
  const queryToken = searchParams.get('token')?.trim() ?? '';

  const [manualSuccess, setManualSuccess] = useState<VerifyEmailResponse | null>(null);
  const [manualError, setManualError] = useState<{
    message: string;
    canRetry: boolean;
  } | null>(null);

  const queryVerification = useQuery({
    queryKey: ['auth', 'verify-email', queryToken],
    queryFn: () => verifyEmailByQuery(queryToken),
    enabled: queryToken.length > 0,
    retry: false,
    staleTime: Infinity,
    refetchOnWindowFocus: false,
  });

  const {
    register,
    handleSubmit,
    setError,
    formState: { errors, isSubmitting },
  } = useForm<VerifyEmailRequest>({
    resolver: zodResolver(VerifyTokenSchema),
    defaultValues: {
      token: '',
    },
  });

  const onManualSubmit = async (values: VerifyEmailRequest) => {
    setManualError(null);
    setManualSuccess(null);

    try {
      const response = await verifyEmailByToken(values.token);
      setManualSuccess(response);
    } catch (err) {
      if (err instanceof ApiError) {
        for (const fieldErr of err.fieldErrors) {
          if (fieldErr.field === 'token') {
            setError('token', { message: fieldErr.message });
          }
        }
        if (err.status >= 500) {
          setManualError({
            message: `Request could not be completed (${err.status}: Mail or API service unavailable). Check connectivity and click Retry Request.`,
            canRetry: true,
          });
          return;
        }
        setManualError({
          message: err.message || 'Invalid or expired verification token',
          canRetry: false,
        });
        return;
      }

      setManualError({
        message:
          'Request could not be completed (Network error: API server unreachable). Check connectivity and click Retry Request.',
        canRetry: true,
      });
    }
  };

  const queryApiError =
    queryVerification.error instanceof ApiError ? queryVerification.error : null;
  const queryCanRetry =
    queryVerification.isError && (!queryApiError || queryApiError.status >= 500);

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
              Verify Email
            </h1>
          </div>
        </div>

        {queryToken.length > 0 && (
          <div>
            {queryVerification.isPending && (
              <Alert tone="info" className="bg-well p-sm">
                <div className="flex items-center gap-sm">
                  <Loader2 className="h-4 w-4 animate-spin" aria-hidden="true" />
                  <span>Verifying your email token...</span>
                </div>
              </Alert>
            )}

            {queryVerification.isSuccess && (
              <Alert tone="success" title="Email Verified">
                <p>{queryVerification.data.message}</p>
                <p className="mt-xs text-[12px]">
                  Verified account:{' '}
                  <span className="tabular-telemetry font-semibold text-ink">
                    {queryVerification.data.email}
                  </span>
                </p>
                <div className="mt-sm">
                  <Link
                    to="/login"
                    className="inline-flex min-h-[44px] items-center justify-center rounded-xl bg-gradient-to-r from-[#1D4ED8] via-[#0369A1] to-[#0F766E] px-md py-sm text-[14px] font-semibold text-white hover:from-[#1E40AF] hover:via-[#075985] hover:to-[#115E59]"
                  >
                    Sign In
                  </Link>
                </div>
              </Alert>
            )}

            {queryVerification.isError && (
              <Alert tone="error" title="Verification Failed">
                <p>
                  {queryApiError
                    ? queryCanRetry
                      ? `Request could not be completed (${queryApiError.status}: Mail or API service unavailable). Check connectivity and click Retry Request.`
                      : queryApiError.message
                    : 'Request could not be completed (Network error: API server unreachable). Check connectivity and click Retry Request.'}
                </p>
                <div className="mt-sm flex flex-wrap gap-sm">
                  <Link
                    to="/resend-verification"
                    className="inline-flex min-h-[44px] items-center justify-center rounded-xl border border-control-border bg-recovery px-md py-sm text-[14px] font-semibold text-ink hover:bg-recovery-hover"
                  >
                    Resend Verification Email
                  </Link>
                  {queryCanRetry && (
                    <Button
                      variant="secondary"
                      onClick={() => void queryVerification.refetch()}
                    >
                      Retry Request
                    </Button>
                  )}
                </div>
              </Alert>
            )}
          </div>
        )}

        {manualSuccess && (
          <Alert tone="success" title="Email Verified">
            <p>{manualSuccess.message}</p>
            <p className="mt-xs text-[12px]">
              Verified account:{' '}
              <span className="tabular-telemetry font-semibold text-ink">
                {manualSuccess.email}
              </span>
            </p>
            <div className="mt-sm">
              <Link
                to="/login"
                className="inline-flex min-h-[44px] items-center justify-center rounded-xl bg-gradient-to-r from-[#1D4ED8] via-[#0369A1] to-[#0F766E] px-md py-sm text-[14px] font-semibold text-white hover:from-[#1E40AF] hover:via-[#075985] hover:to-[#115E59]"
              >
                Sign In
              </Link>
            </div>
          </Alert>
        )}

        {manualError && (
          <Alert tone="error">
            <p>{manualError.message}</p>
            <div className="mt-sm flex flex-wrap gap-sm">
              <Link
                to="/resend-verification"
                className="inline-flex min-h-[44px] items-center justify-center rounded-xl border border-control-border bg-recovery px-md py-sm text-[14px] font-semibold text-ink hover:bg-recovery-hover"
              >
                Resend Verification Email
              </Link>
              {manualError.canRetry && (
                <Button
                  variant="secondary"
                  onClick={() => void handleSubmit(onManualSubmit)()}
                  disabled={isSubmitting}
                >
                  Retry Request
                </Button>
              )}
            </div>
          </Alert>
        )}

        <form onSubmit={handleSubmit(onManualSubmit)} noValidate className="space-y-md">
          <div>
            <FieldLabel htmlFor="verify-token" required>
              Verification Token
            </FieldLabel>
            <Input
              id="verify-token"
              type="text"
              autoComplete="off"
              hasError={Boolean(errors.token)}
              placeholder="Paste single-use verification token"
              className="tabular-telemetry"
              {...register('token')}
            />
            <FieldError message={errors.token?.message} />
          </div>

          <Button
            type="submit"
            isLoading={isSubmitting}
            disabled={isSubmitting}
            className="w-full"
          >
            {isSubmitting ? 'Verifying Email...' : 'Verify Email'}
          </Button>
        </form>

        <Alert tone="info" className="bg-well p-sm">
          <p className="text-[12px] text-muted">
            Local note: when SMTP is unconfigured,{' '}
            <span className="tabular-telemetry font-semibold text-ink">
              LoggingEmailVerificationSender
            </span>{' '}
            records token issuance without logging raw tokens. Single-use tokens live in Redis at{' '}
            <span className="tabular-telemetry font-semibold text-ink">
              auth:email-verification:&lt;token&gt;
            </span>{' '}
            (3600s TTL).
          </p>
        </Alert>

        <div className="flex flex-wrap items-center justify-between gap-sm border-t border-[#1C2B45] pt-md text-[12px] text-[#8CA1BC]">
          <Link
            to="/login"
            className="rounded-lg px-2 py-1 font-semibold text-[#60A5FA] transition-colors hover:bg-[#13223B] hover:text-[#93C5FD] hover:underline"
          >
            Sign In
          </Link>
          <Link
            to="/resend-verification"
            className="rounded-lg px-2 py-1 font-semibold text-[#34D399] transition-colors hover:bg-[#0C2624] hover:text-[#6EE7B7] hover:underline"
          >
            Resend Verification Email
          </Link>
        </div>
      </div>
    </main>
  );
}
