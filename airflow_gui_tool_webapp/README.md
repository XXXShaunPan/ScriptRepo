# Lovito Task Hub SeaTalk WebApp

SeaTalk WebApp version of the original Electron Airflow GUI Tool. The UI stays close to the desktop task hub, while Airflow login, cookies, and write permissions now live on the server.

## What Changed

- `public/` serves the WebApp UI.
- `server/` exposes Express REST APIs under `/api/*`.
- `src/airflowClient.js` still talks to Airflow, but only from the server.
- SeaTalk SSO signs users in with `getSSOToken()` from the vendored Web SDK browser bundle in `public/vendor/`.
- `SEATALK_ADMIN_EMPLOYEE_CODES` bootstraps administrators. Role assignments, tag visibility and user preferences persist under `AIRFLOW_WEBAPP_DATA_DIR`.
- DAG form definitions are served from memory and synchronized with Google Sheets in the background.
- The Add DAG modal downloads generated `.py` files instead of writing to a local folder.
- Desktop-only auto-update and Electron notification flows are removed.

## Local Development

```bash
cd /Users/shaun.pan/shaun/projects_sync_to_github/airflow_gui_tool_webapp
npm ci
# Set the environment described below. Never put new secrets in tracked files.
npm run dev
```

Open `http://127.0.0.1:5178`.

When `ALLOW_DEV_AUTH=true`, a normal browser session logs in as `DEV_USER_EMPLOYEE_CODE`. Disable this in production.
`DEV_USER_EMAIL` must also be a valid email containing `lovito` (case-insensitive); development auth does not bypass the email restriction.

## Access and Filtering

- Only users whose verified SeaTalk email contains `lovito` (case-insensitive) can access task data. For example, `yona.zhu@lovitomobile-external.com` and `shaun.pan@lovito.com` are allowed. Missing or invalid emails are rejected with HTTP 403. The server also rechecks existing sessions on every API request; denied users see an access-restricted page instead of the workspace.
- The Owner filter accepts regular expressions: `Shaun|Yona`, `^Shaun$`, or `/shaun/i`. Bare patterns are case-insensitive; `/pattern/flags` uses the specified flags. Empty input shows all owners. Invalid patterns return HTTP 400 instead of falling back to an unfiltered list.
- The viewport-space warning only applies to the desktop layout. At the existing mobile breakpoint (`max-width: 900px`), the responsive layout is used without the desktop-size warning, including after rotation or keyboard resize.

### Roles and preferences

| Action | User | Admin |
| --- | --- | --- |
| Browse, inspect code/logs, Trigger and Kill Task | Yes | Yes |
| Enable or pause a DAG | No | Yes |
| List visitors and change roles, choose tags, edit form fields | No | Yes |

- The top-right users button lists verified visitors recorded since this version was installed, with their last visit. The visitor identity is the normalized verified email, shared across both SeaTalk apps. Display names are not used to grant privileges. An explicit role takes precedence over the bootstrap list, including after restart. The last administrator cannot be demoted. Server checks use the current role, not a session flag.
- Use the sliders at the right of the tag bar to choose visible tags **for the current Airflow service**, independent of the Owner filter. Automatic mode includes future tags. An empty custom selection keeps only 全部 / 其他. DAGs without a displayed tag remain accessible; tag choices do not grant or revoke access.
- The last service, first-use guide, workspace widths, mobile pane and follow/scroll toggles belong to the user. Owner (including an empty filter), search, selected tag, DAG/run/task/mapped index/try and log position are remembered per service. Run history loads in pages of 30; an older restored run can be fetched by ID without loading all intervening pages.
- Keep `AIRFLOW_WEBAPP_DATA_DIR` (default `./data`) on a **persistent, private volume owned by one Node process**. Do not let replicas share the files. The in-memory store serializes updates and atomically renames private snapshots (`hub-state.json` and `dag-conf-<source>.json`). Back up these files together. Invalid snapshots stop startup rather than silently dropping roles or unsent changes.
- These snapshots do not store SSO tokens, session cookies, raw profiles, log contents or submitted run parameters. Airflow's existing cookie directory is separate. An expired session still requires authentication; reads can reauthenticate without reloading the page. Trigger, Kill and admin writes are never replayed automatically by the browser.

### DAG configuration

The default destination is [Lovito Task Hub → dag_run_conf](https://docs.google.com/spreadsheets/d/1wxiGNoDxeGqhyiNlC7YenPk1k2ceQCNw2SN1SefqNG8/edit#gid=0). The initial 20 DAGs / 28 fields were migrated from the effective GitHub mapping. The service no longer loads GitHub, `.dag-conf.env` or `DAG_CONF_FIELD_MAPPING` at runtime.

Use a service account with **Editor** access to this spreadsheet. Set a server-only environment variable, or add the path in the ignored `.env.sheets.local` (file mode 0600). Only the Sheets OAuth scope is requested.

```env
DAG_CONF_SPREADSHEET_ID=1wxiGNoDxeGqhyiNlC7YenPk1k2ceQCNw2SN1SefqNG8
DAG_CONF_SHEET_NAME=dag_run_conf
GOOGLE_APPLICATION_CREDENTIALS=/run/secrets/task-hub.service-account.json
```

Alternatively set `DAG_CONF_CREDENTIALS_PATH` and `DAG_CONF_CLIENT_KEY=client9` to reference an existing multi-account file shaped like `{"clients":{"client9":{...}}}`. Paths are resolved from the WebApp directory. A standard single-account `GOOGLE_APPLICATION_CREDENTIALS` file takes priority. Never copy a key into `public/` or the repository. The local reference file is not part of a Git checkout; configure the credential separately on deployment.

1. Use literal text in columns A:D with row 1 exactly `dag_name | keys | alias | tips`. Repeat the DAG ID on each field row. Keys are required and unique within a DAG. Empty aliases fall back to the key; tips can be empty or multiline. Blank rows are skipped. Keep credentials and run-specific values out of these definitions.
2. On boot, serve the last good disk snapshot immediately and read the Sheet asynchronously. Further reads run once per 30 minutes, never on a page open, refresh, service switch or save. If the read fails or the table is invalid, retain the last good data and wait for the next scheduled read. Without a valid baseline the editor stays disabled. Open pages check only the server cache. A changed mapping does not replace an active draft unless the user chooses 应用新配置.
3. The pencil next to **dag_run conf** updates this DAG across services. Delete all fields to go back to JSON input. A stale editor gets HTTP 409 rather than overwriting a newer save. HTTP 202 means the new mapping and pending work have been stored locally, **not** that Google has already acknowledged the write. Writes are serialized, retried with backoff, and recovered after restart. A failed read suspends writes until a valid snapshot is available.
4. The service patches the affected A:D rows using cached row positions, clears removed fields and adds new fields at the end. Prefer the WebApp for structural edits. If manually inserting, moving, sorting or deleting rows in Sheets, let the next scheduled read finish before editing from the WebApp. Avoid concurrent manual changes to the same DAG.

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

Deploy the server, public assets and lockfile together, install with `npm ci --omit=dev` and mount the persistent data directory and Sheets credentials. The server needs access to Airflow, `https://openapi.seatalk.io`, `https://oauth2.googleapis.com` and `https://sheets.googleapis.com`. Configure the SeaTalk WebApp URL to point to the deployed HTTPS URL.

### Multiple SeaTalk Apps

Keep the existing `SEATALK_APP_ID` / `SEATALK_APP_SECRET` unchanged. Configure extra apps via the server environment or a private file specified by `AIRFLOW_WEBAPP_ENV_PATH`:

```env
SEATALK_APPS=[{"appId":"SECOND_APP_ID","appSecret":"SECOND_APP_SECRET"}]
```

- The legacy pair is tried first, followed by `SEATALK_APPS` in order. The browser calls `getSSOToken()` separately for each candidate and sends that token with a one-based `appIndex`. The server validates that index against its configured list and verifies the token with only that app. A token is never reused across apps. Each app has its own Access Token cache; concurrent refreshes for the same app are shared.
- Both apps can point to the same deployed WebApp URL. The frontend receives only the configured app count, not App IDs or Secrets. It cannot supply new credentials or bypass official token verification.
- For a single verification without probing other apps, optionally add `?seatalkApp=1` to the first Workspace app's URL and `?seatalkApp=2` to the second (following configured credential order). This pins the selected configured app; failure never falls back to a different one. If the native SDK returns a previously used token during automatic selection, the browser stops instead of replaying it and suggests using a pinned entry.
- The existing `lovito` email restriction and admin rules apply to both apps. Session cookies and UI behavior are unchanged.
- `SEATALK_APPS` must be a JSON array of non-empty `appId` / `appSecret` pairs, without duplicate IDs (including the legacy pair). Invalid configuration stops startup without printing secrets.
- File priority is `.env` < `.env.local` < `.env.sheets.local` < `AIRFLOW_WEBAPP_ENV_PATH`. Existing process environment variables take priority over all files. Restart the Node service after changing configuration. Do not commit real credentials.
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
