# Lovito Task Hub SeaTalk WebApp

SeaTalk WebApp version of the original Electron Airflow GUI Tool. The UI stays close to the desktop task hub, while Airflow login, cookies, and write permissions now live on the server.

## What Changed

- `public/` serves the WebApp UI.
- `server/` exposes Express REST APIs under `/api/*`.
- `src/airflowClient.js` still talks to Airflow, but only from the server.
- SeaTalk SSO signs users in with `getSSOToken()` from the vendored Web SDK browser bundle in `public/vendor/`.
- Admin-only actions are controlled by `SEATALK_ADMIN_EMPLOYEE_CODES`.
- The Add DAG modal downloads generated `.py` files instead of writing to a local folder.
- Desktop-only auto-update and Electron notification flows are removed.

## Local Development

```bash
cd /Users/shaun.pan/shaun/projects_sync_to_github/airflow_gui_tool_webapp
npm install
cp .env.example .env
npm run dev
```

Open `http://127.0.0.1:5178`.

When `ALLOW_DEV_AUTH=true`, a normal browser session logs in as `DEV_USER_EMPLOYEE_CODE`. Disable this in production.
`DEV_USER_EMAIL` must also be a valid email containing `lovito` (case-insensitive); development auth does not bypass the email restriction.

## Access and Filtering

- Only users whose verified SeaTalk email contains `lovito` (case-insensitive) can access task data. For example, `yona.zhu@lovitomobile-external.com` and `shaun.pan@lovito.com` are allowed. Missing or invalid emails are rejected with HTTP 403. The server also rechecks existing sessions on every API request; denied users see an access-restricted page instead of the workspace.
- The Owner filter accepts regular expressions: `Shaun|Yona`, `^Shaun$`, or `/shaun/i`. Bare patterns are case-insensitive; `/pattern/flags` uses the specified flags. Empty input shows all owners. Invalid patterns return HTTP 400 instead of falling back to an unfiltered list.
- The viewport-space warning only applies to the desktop layout. At the existing mobile breakpoint (`max-width: 900px`), the responsive layout is used without the desktop-size warning, including after rotation or keyboard resize.

## Production Env

Required:

```env
SESSION_SECRET=...
SEATALK_APP_ID=...
SEATALK_APP_SECRET=...
SEATALK_ADMIN_EMPLOYEE_CODES=shaun.pan
AIRFLOW_LIST=[{"id":"main","alias":"Shaun Airflow","name":"Shaun Airflow","baseUrl":"https://airflow.example.com","username":"...","password":"...","owner":"Shaun"}]
AIRFLOW_ACTIVE_SERVICE_ID=main
```

Deploy the Node/Express app to an environment that can reach Airflow and `https://openapi.seatalk.io`, then configure the SeaTalk WebApp URL to the deployed HTTPS URL.

### Multiple SeaTalk Apps

Keep the existing `SEATALK_APP_ID` / `SEATALK_APP_SECRET` unchanged. Add extra apps in the server-only `.env.local` file (ignored by Git):

```env
SEATALK_APPS=[{"appId":"SECOND_APP_ID","appSecret":"SECOND_APP_SECRET"}]
```

- The legacy pair is tried first, followed by `SEATALK_APPS` in order. The browser calls `getSSOToken()` separately for each candidate and sends that token with a one-based `appIndex`. The server validates that index against its configured list and verifies the token with only that app. A token is never reused across apps. Each app has its own Access Token cache; concurrent refreshes for the same app are shared.
- Both apps can point to the same deployed WebApp URL. The frontend receives only the configured app count, not App IDs or Secrets. It cannot supply new credentials or bypass official token verification.
- For a single verification without probing other apps, optionally add `?seatalkApp=1` to the first Workspace app's URL and `?seatalkApp=2` to the second (following configured credential order). This pins the selected configured app; failure never falls back to a different one. If the native SDK returns a previously used token during automatic selection, the browser stops instead of replaying it and suggests using a pinned entry.
- The existing `lovito` email restriction and admin rules apply to both apps. Session cookies and UI behavior are unchanged.
- `SEATALK_APPS` must be a JSON array of non-empty `appId` / `appSecret` pairs, without duplicate IDs (including the legacy pair). Invalid configuration stops startup without printing secrets.
- File priority is `.env` < `.env.local` < `AIRFLOW_WEBAPP_ENV_PATH`. Existing process environment variables take priority over all files. Copy the private configuration to the deployment environment (or set the equivalent environment variable) and restart the Node service after changes. Do not commit real credentials.
- `SEATALK_REQUEST_TIMEOUT_MS` optionally sets the per-request timeout (default: 10000 ms). Configuring only `SEATALK_APPS` disables implicit development auth, just like configuring a legacy app.

### Troubleshooting SeaTalk SSO

- On startup, `SeaTalk SSO configured apps: N` shows how many credential pairs the running process loaded. You can place both apps in `SEATALK_APPS` inside `.env.local`; remove the legacy pair if it duplicates a listed app.
- After SSO verification, the Lovito email check and session persistence succeed, the server outputs one `[SeaTalk SSO] authentication succeeded:` JSON line with `timestamp`, `authMode`, the verified app's one-based ordinal (`app`), and `user` (`employeeCode`, `username`, `email`, `name`, `isAdmin`). It does not log the raw profile, credentials, tokens or session cookie. Development login uses `[Dev Auth] authentication succeeded:` with `app: null`. Status checks and ordinary authenticated API requests do not repeat the success log; rejected or failed logins never produce it.
- `INVALID_SEATALK_SSO_TOKEN` means verification failed before the Lovito email check. The server logs one `[SeaTalk SSO] authentication failed` JSON line with each app's ordinal, stage, HTTP status and provider error code. It never logs App IDs, secrets, Access Tokens, SSO Tokens, profiles or raw provider messages. The HTTP response does not expose these diagnostics.
- SeaTalk provider code `100` means an App Access Token was rejected; the server refreshes that app's cached token once. Verification rejections such as `2000` and `2002` immediately end that candidate. The browser requests a new SSO Token before trying the next app. Verification uses only the Bearer header, never query-string or unauthenticated fallback. A Lovito email rejection still ends the login flow immediately.
- Deploy `public/index.html` and `public/apiClient.js` together with the authentication server changes. The versioned script URL and non-cacheable auth status avoid using the old flow from WebView cache. For multiple apps, a request without `appIndex` is rejected with `SEATALK_APP_SELECTION_REQUIRED` so an outdated frontend cannot replay one token across all apps. Single-app callers remain compatible without an explicit index.
- If the current page still fails after a restart, close the WebApp and reopen it from the intended SeaTalk Workspace app to request a fresh SSO Token. Share only the sanitized diagnostic line, not any credentials or tokens.

## Scripts

- `npm run dev`: start local Express server.
- `npm start`: start production-style server.
- `npm test`: run unit/API tests.
