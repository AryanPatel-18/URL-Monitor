import { useState } from 'react';
import { useForm } from 'react-hook-form';
import { zodResolver } from '@hookform/resolvers/zod';
import { Link, useSearchParams } from 'react-router';
import { resendVerification } from '../api/auth';
import { ApiError } from '../lib/apiClient';
import { ResendEmailSchema } from '../lib/validators';
import { Alert } from '../components/ui/Surface';
import { Button, FieldError, FieldLabel, Input } from '../components/ui/FormControls';
import type { ResendVerificationRequest } from '../types/auth';

export function ResendVerificationPage() {
  const [searchParams] = useSearchParams();
  const initialEmail = searchParams.get('email') ?? '';

  const [successMessage, setSuccessMessage] = useState<string | null>(null);
  const [formError, setFormError] = useState<{
    message: string;
    canRetry: boolean;
  } | null>(null);

  const {
    register,
    handleSubmit,
    setError,
    formState: { errors, isSubmitting },
  } = useForm<ResendVerificationRequest>({
    resolver: zodResolver(ResendEmailSchema),
    defaultValues: {
      email: initialEmail,
    },
  });

  const onSubmit = async (values: ResendVerificationRequest) => {
    setFormError(null);
    setSuccessMessage(null);

    try {
      const response = await resendVerification(values);
      setSuccessMessage(response.message);
    } catch (err) {
      if (err instanceof ApiError) {
        for (const fieldErr of err.fieldErrors) {
          if (fieldErr.field === 'email') {
            setError('email', { message: fieldErr.message });
          }
        }
        if (err.status >= 500) {
          setFormError({
            message: `Request could not be completed (${err.status}: Mail or API service unavailable). Check connectivity and click Retry Request.`,
            canRetry: true,
          });
          return;
        }
        setFormError({
          message: err.message || 'Unable to resend verification email',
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
              Resend Verification Email
            </h1>
          </div>
        </div>

        {successMessage && (
          <Alert tone="success">
            <p>{successMessage}</p>
          </Alert>
        )}

        {formError && (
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
        )}

        <form onSubmit={handleSubmit(onSubmit)} noValidate className="space-y-md">
          <div>
            <FieldLabel htmlFor="resend-email" required>
              Email Address
            </FieldLabel>
            <Input
              id="resend-email"
              type="email"
              autoComplete="email"
              hasError={Boolean(errors.email)}
              placeholder="operator@example.com"
              {...register('email')}
            />
            <FieldError message={errors.email?.message} />
          </div>

          <Button
            type="submit"
            variant="secondary"
            isLoading={isSubmitting}
            disabled={isSubmitting}
            className="w-full"
          >
            {isSubmitting ? 'Resending Verification Email...' : 'Resend Verification Email'}
          </Button>
        </form>

        <div className="flex flex-wrap items-center justify-between gap-sm border-t border-[#1C2B45] pt-md text-[12px] text-[#8CA1BC]">
          <Link
            to="/verify-email"
            className="rounded-lg px-2 py-1 font-semibold text-[#60A5FA] transition-colors hover:bg-[#13223B] hover:text-[#93C5FD] hover:underline"
          >
            Enter Verification Token
          </Link>
          <Link
            to="/login"
            className="rounded-lg px-2 py-1 font-semibold text-[#34D399] transition-colors hover:bg-[#0C2624] hover:text-[#6EE7B7] hover:underline"
          >
            Sign In
          </Link>
        </div>
      </div>
    </main>
  );
}
