// Optional live Docker Playwright smoke spec targeting FRONTEND_BASE_URL (default http://localhost:5173).
// Excluded from tsconfig.app.json, eslint.config.js, and vitest unless @playwright/test is installed and invoked explicitly.
import { expect, test } from '@playwright/test';

const BASE_URL = process.env.FRONTEND_BASE_URL ?? 'http://localhost:5173';
const SMOKE_EMAIL = process.env.SMOKE_EMAIL ?? `smoke-${Date.now()}@example.com`;
const SMOKE_PASSWORD = process.env.SMOKE_PASSWORD ?? 'SmokeTestPass123!';
const SMOKE_VERIFY_TOKEN = process.env.SMOKE_VERIFY_TOKEN ?? '';

test.describe('Monitor URLs Live Docker Smoke', () => {
  test('auth, monitor/batch/test-all, telemetry (R-6), incidents, and sign out', async ({ page }) => {
    await page.goto(`${BASE_URL}/login`);
    await expect(page.getByRole('heading', { name: 'Sign In to Monitor URLs' })).toBeVisible();

    await page.goto(`${BASE_URL}/register`);
    await page.getByLabel(/Email Address/i).fill(SMOKE_EMAIL);
    await page.getByLabel(/^Password/i).fill(SMOKE_PASSWORD);
    await page.getByRole('button', { name: 'Create Account' }).click();

    await expect(page.getByRole('link', { name: 'Verify Email' }).first()).toBeVisible();

    test.skip(!SMOKE_VERIFY_TOKEN, 'Set SMOKE_VERIFY_TOKEN from API logs to continue live authenticated smoke.');

    await page.goto(`${BASE_URL}/verify-email?token=${encodeURIComponent(SMOKE_VERIFY_TOKEN)}`);
    await page.getByRole('link', { name: 'Sign In' }).first().click();

    await page.getByLabel(/Email Address/i).fill(SMOKE_EMAIL);
    await page.getByLabel(/^Password/i).fill(SMOKE_PASSWORD);
    await page.getByRole('button', { name: 'Sign In' }).click();

    await expect(page).toHaveURL(/\/dashboard$/);
    await expect(page.getByRole('heading', { name: 'Telemetry Console' })).toBeVisible();

    await page.getByRole('link', { name: 'Monitors' }).click();
    await page.getByRole('button', { name: 'Create Monitor' }).click();
    await page.getByLabel(/Monitor Name/i).fill('Smoke Service');
    await page.getByLabel(/Base Target URL/i).fill('https://example.com');
    await page.getByRole('button', { name: 'Add Inline Endpoint' }).click();
    await page.getByLabel(/Endpoint Name/i).first().fill('Health Check');
    await page.getByRole('button', { name: 'Create Monitor' }).last().click();

    await page.getByRole('link', { name: 'Inspect Monitor' }).first().click();
    await page.getByRole('button', { name: 'Test All Endpoints' }).click();
    await expect(page.getByText(/Dry-Run Execution Only \(M-1\)/i)).toBeVisible();

    await page.getByRole('button', { name: 'Batch Add Endpoints' }).click();
    await page.getByLabel(/^Name/i).first().fill('Status Check');
    await page.getByLabel(/^Path/i).first().fill('/status');
    await page.getByRole('button', { name: 'Batch Add Endpoints' }).last().click();

    await page.getByRole('link', { name: /View Telemetry & Results/i }).first().click();
    await expect(page.getByText(/Response Body Snippets Disabled \(R-6\)/i)).toBeVisible();

    await page.getByRole('link', { name: 'Incidents' }).click();
    await expect(page.getByText(/Email Notifications: Background Worker Only \(Phase 6\)/i)).toBeVisible();

    await page.getByRole('button', { name: 'Sign Out' }).click();
    await expect(page).toHaveURL(/\/login$/);
  });
});
