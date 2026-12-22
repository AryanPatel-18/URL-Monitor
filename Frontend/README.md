# Monitor URLs — Frontend

Web application for Monitor URLs built with React 19, TypeScript, Vite, Tailwind CSS, TanStack Query, React Router, and Vitest.

## Local Development

Prerequisites: Node.js 20+ (with `npm`) and the Monitor URLs backend running on `http://localhost:8080` (with Docker Postgres, Redis, and Kafka up).

### Commands (Windows PowerShell / cmd)

```bash
npm.cmd install
npm.cmd run dev      # Start Vite dev server on http://localhost:5173
npm.cmd run lint     # Run ESLint across the repository
npm.cmd run build    # Type-check (tsc -b) and build production bundle (vite build)
npm.cmd test         # Run Vitest suite once (vitest run)
npm.cmd run preview  # Preview the built production bundle locally
```

(On macOS/Linux, use `npm` instead of `npm.cmd`.)

### Dev Server Proxy

`vite.config.ts` proxies all `/api` requests from `http://localhost:5173` to `http://localhost:8080` with a `90,000 ms` timeout to accommodate synchronous `POST /api/v1/monitors/{id}/test-all` dry-runs.

## Google OAuth 2.0 Setup

Monitor URLs supports optional **Google OAuth 2.0 Authorization Code + PKCE** (`S256` challenge + CSPRNG `state` in `sessionStorage`). The frontend fetches provider availability dynamically from `GET /api/v1/auth/providers` and automatically hides the **Continue with Google** button whenever Google sign-in is disabled.

No JWT is ever placed in URL query strings or fragments; the `/auth/google/callback` route sends the authorization `code`, `redirectUri`, and PKCE `codeVerifier` to the backend `POST /api/v1/auth/google` endpoint.

### 1. Create a Google Cloud Console OAuth 2.0 Web Client

1. Open [Google Cloud Console](https://console.cloud.google.com/) and select or create a project.
2. Configure the **OAuth consent screen** (External or Internal), adding the `openid`, `email`, and `profile` scopes.
3. Go to **APIs & Services → Credentials → Create Credentials → OAuth client ID**.
4. Choose **Application type: Web application**.
5. Configure **Authorized JavaScript origins**:
   - Local development: `http://localhost:5173`
   - Production: `https://<your-domain>`
6. Configure **Authorized redirect URIs** (exact match required):
   - Local Vite dev server: `http://localhost:5173/auth/google/callback`
   - Local backend origin (if served behind port 8080): `http://localhost:8080/auth/google/callback`
   - Production HTTPS: `https://<your-domain>/auth/google/callback`
7. Save and copy the generated **Client ID** and **Client Secret**.

### 2. Configure Backend Environment Variables

Add the values to `UrlMonitor/.env` (copied from `UrlMonitor/.env.example`):

```dotenv
GOOGLE_OAUTH_ENABLED=true
GOOGLE_CLIENT_ID=<your-google-oauth-web-client-id>
GOOGLE_CLIENT_SECRET=<your-google-oauth-client-secret>
GOOGLE_OAUTH_ALLOWED_REDIRECT_URIS=http://localhost:5173/auth/google/callback,http://localhost:8080/auth/google/callback
```

For production, set `GOOGLE_OAUTH_ALLOWED_REDIRECT_URIS` to your HTTPS callback URI(s) (e.g. `https://<your-domain>/auth/google/callback`). When `GOOGLE_OAUTH_ENABLED=true` under the `prod` profile, startup validation requires HTTPS redirect URIs.

### Security Note

- **`GOOGLE_CLIENT_SECRET` is strictly backend-only.** Never commit real client IDs or client secrets to Git, never put them in `Frontend/.env*`, and **never** expose the secret via a `VITE_*` variable (Vite bundles all `VITE_*` variables into public client-side JavaScript).
- The frontend requires **zero** Google OAuth environment variables; it reads `{ google: { enabled, clientId } }` from the public `GET /api/v1/auth/providers` endpoint.
- Leaving `GOOGLE_OAUTH_ENABLED=false` (the default) cleanly disables Google OAuth (`POST /api/v1/auth/google` returns `503 Service Unavailable`) and hides the Google button in the UI.
