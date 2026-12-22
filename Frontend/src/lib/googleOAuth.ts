export const GOOGLE_OAUTH_TX_STORAGE_KEY = 'monitor_urls_google_oauth_tx';
export const GOOGLE_CALLBACK_PATH = '/auth/google/callback';
const GOOGLE_AUTH_ENDPOINT = 'https://accounts.google.com/o/oauth2/v2/auth';
const DEFAULT_RETURN_TO = '/dashboard';

export interface GoogleOAuthTransaction {
  state: string;
  codeVerifier: string;
  redirectUri: string;
  returnTo: string;
}

function hasControlCharacter(value: string): boolean {
  for (let i = 0; i < value.length; i += 1) {
    const code = value.charCodeAt(i);
    if (code <= 0x1f || code === 0x7f) {
      return true;
    }
  }
  return false;
}

function bytesToBase64Url(bytes: Uint8Array): string {
  let binary = '';
  for (const byte of bytes) {
    binary += String.fromCharCode(byte);
  }
  return btoa(binary).replace(/\+/g, '-').replace(/\//g, '_').replace(/=+$/, '');
}

/**
 * Accepts strictly internal single-leading-slash paths, blocking protocol-relative
 * URLs (`//evil.com`), backslashes, URL schemes, and ASCII control characters.
 */
export function sanitizeReturnTo(raw?: string | null): string {
  if (typeof raw !== 'string' || raw.length === 0) {
    return DEFAULT_RETURN_TO;
  }
  if (!raw.startsWith('/') || raw.startsWith('//')) {
    return DEFAULT_RETURN_TO;
  }
  if (raw.includes('\\') || hasControlCharacter(raw)) {
    return DEFAULT_RETURN_TO;
  }
  return raw;
}

export function generateRandomBase64Url(bytes = 32): string {
  if (
    typeof globalThis.crypto === 'undefined' ||
    typeof globalThis.crypto.getRandomValues !== 'function'
  ) {
    throw new Error('Secure random generation is unavailable in this browser context.');
  }
  const buffer = new Uint8Array(bytes);
  globalThis.crypto.getRandomValues(buffer);
  return bytesToBase64Url(buffer);
}

export async function computeS256CodeChallenge(verifier: string): Promise<string> {
  if (
    typeof globalThis.crypto === 'undefined' ||
    !globalThis.crypto.subtle ||
    typeof globalThis.crypto.subtle.digest !== 'function'
  ) {
    throw new Error(
      'Web Crypto SHA-256 is unavailable. Google Sign-In requires HTTPS or localhost.',
    );
  }
  const encoded = new TextEncoder().encode(verifier);
  const digest = await globalThis.crypto.subtle.digest('SHA-256', encoded);
  return bytesToBase64Url(new Uint8Array(digest));
}

export function getGoogleRedirectUri(): string {
  return `${window.location.origin}${GOOGLE_CALLBACK_PATH}`;
}

export function buildGoogleAuthUrl(
  clientId: string,
  redirectUri: string,
  state: string,
  codeChallenge: string,
): string {
  const url = new URL(GOOGLE_AUTH_ENDPOINT);
  url.searchParams.set('client_id', clientId);
  url.searchParams.set('redirect_uri', redirectUri);
  url.searchParams.set('response_type', 'code');
  url.searchParams.set('scope', 'openid email profile');
  url.searchParams.set('state', state);
  url.searchParams.set('code_challenge', codeChallenge);
  url.searchParams.set('code_challenge_method', 'S256');
  url.searchParams.set('prompt', 'select_account');
  return url.toString();
}

export async function startGoogleOAuthFlow(
  clientId: string,
  returnTo?: string,
  navigateFn?: (url: string) => void,
): Promise<void> {
  const trimmedClientId = clientId.trim();
  if (!trimmedClientId) {
    throw new Error('Google OAuth client ID is missing.');
  }

  const state = generateRandomBase64Url(32);
  const codeVerifier = generateRandomBase64Url(32);
  const codeChallenge = await computeS256CodeChallenge(codeVerifier);
  const redirectUri = getGoogleRedirectUri();

  const transaction: GoogleOAuthTransaction = {
    state,
    codeVerifier,
    redirectUri,
    returnTo: sanitizeReturnTo(returnTo),
  };

  sessionStorage.setItem(GOOGLE_OAUTH_TX_STORAGE_KEY, JSON.stringify(transaction));

  const authUrl = buildGoogleAuthUrl(trimmedClientId, redirectUri, state, codeChallenge);
  const redirect = navigateFn ?? ((url: string) => window.location.assign(url));
  redirect(authUrl);
}

/**
 * Reads and immediately removes the stored single-use OAuth transaction from sessionStorage.
 * Fails closed (returns null) if absent, malformed, or incomplete.
 */
export function consumeGoogleOAuthTransaction(): GoogleOAuthTransaction | null {
  try {
    const raw = sessionStorage.getItem(GOOGLE_OAUTH_TX_STORAGE_KEY);
    sessionStorage.removeItem(GOOGLE_OAUTH_TX_STORAGE_KEY);
    if (!raw) {
      return null;
    }

    const parsed = JSON.parse(raw) as Partial<GoogleOAuthTransaction> | null;
    if (
      !parsed ||
      typeof parsed.state !== 'string' ||
      parsed.state.length === 0 ||
      typeof parsed.codeVerifier !== 'string' ||
      parsed.codeVerifier.length === 0 ||
      typeof parsed.redirectUri !== 'string' ||
      parsed.redirectUri.length === 0
    ) {
      return null;
    }

    return {
      state: parsed.state,
      codeVerifier: parsed.codeVerifier,
      redirectUri: parsed.redirectUri,
      returnTo: sanitizeReturnTo(parsed.returnTo),
    };
  } catch {
    try {
      sessionStorage.removeItem(GOOGLE_OAUTH_TX_STORAGE_KEY);
    } catch {
      // Ignore storage errors on cleanup.
    }
    return null;
  }
}
