# SavikaBee — SAVO First Boot

SavikaBee is a locally runnable visual showcase for SAVO first boot. It keeps initialization in an Express backend worker, stores state in SQLite locally or PostgreSQL when configured, and streams state changes to the existing React dashboard over SSE. Its built-in local demonstration model provides deterministic health and inference responses; it makes no external API calls.

## Requirements and startup

- Node.js 26 and npm 11 (the SQLite native addon supports Node 22+)
- One always-on backend process for background work

Run `npm install`, then `npm run dev`. Open the Vite URL printed by the command; Vite proxies `/api` and `/events` to the Express server on port 3001. The backend loads `.env` from the project root. Create it from `.env.example` and set unique local secrets before signing in.

For a production-style local run, use `npm run build` and `NODE_ENV=production npm start`. Express serves the built frontend and runs the worker in the same process. `DATABASE_BACKEND` defaults to `sqlite`; use `DATABASE_BACKEND=postgres` with `DATABASE_URL` to select PostgreSQL. SQLite uses `DATABASE_PATH`. Authorization secrets are backend-only values in the ignored `.env` file. Keep `.env` and its local backups private; the example file contains placeholders only.

## Authorization

The backend validates five distinct 32-character secrets from `.env`. This showcase's generated values are kept server-side and are not included in this documentation, the frontend, or API/SSE state.

Keys are read and checked by the backend. API responses and history store no key values. Stages must complete in order. Emergency retry, pause, resume, and optional task skip require the emergency key and an operator reason. Only the explicitly optional test inference can be skipped; the completion record says when it was skipped and never claims that an inference response was validated.

## Administrator sign-in

The dashboard requires the `admin` account and the independent `SAVO_ADMIN_PASSWORD` secret in the backend `.env`. Use a unique password of at least 32 characters. The backend hashes it with scrypt at startup, issues expiring HTTP-only SameSite cookies, and temporarily locks an address after repeated failed attempts. Sign-in passwords are not stored in browser storage or returned by APIs. The generated local password is not included here.

## Vercel frontend with an always-on backend

Vercel serves the Vite frontend and routes `/api/*` and `/events` through `api/[...path].js` to an independently hosted Express backend. Set the Vercel project environment variable `SAVO_BACKEND_URL` to the public origin of that always-on backend, then redeploy. Until it is set, the proxy returns a clear `503` instead of Vercel's route-level `404`. Keep the five authorization keys and `SAVO_ADMIN_PASSWORD` only in the backend's `.env`; they do not belong in Vercel frontend variables.

The backend host must run continuously and provide durable storage for its SQLite database. Do not host the worker/database only inside a Vercel function, whose filesystem and function lifetime are not suitable for this persisted six-day background run. The proxy streams SSE; Vercel functions have a finite request duration, so the dashboard reconnects and fetches the latest state when a stream reaches that limit.

## Runtime behavior

Stage 01 is weighted 72 hours, Stage 02 24 hours, and Stage 03 48 hours. Stage 04 runs the final local checks after Stage 03. The one-time questionnaire opens December 31, 2026 at 10:00 AM Asia/Kolkata and pauses task progression globally until all 18 answers are explicitly confirmed and submitted. Its draft, revision, submission, and pause timestamps are stored in the database. After submission before the deadline, unfinished stage allocations are compressed to the fixed January 1, 2027 at 10:00 AM Asia/Kolkata deadline using the 72:24:48 weighting. At the deadline, unfinished work pauses for authenticated administrator review; the deadline never marks tasks complete.

Tasks include persisted subtasks and advance as their stage timer elapses. The always-on backend worker publishes progress, task, activity, ETA, warning, and error changes over SSE. Closing the dashboard or disconnecting SSE does not pause work; reconnecting clients receive the latest full state. Backend restarts resume stages and 30-minute recovery sessions from their saved UTC timestamps.

During active running time, a persisted randomized scheduler targets at least three blocking showcase incidents per rolling 24 hours, with one incident at a time and no incidents during pauses or recovery. Warnings are scheduled separately and more frequently. Critical simulated errors pause their stage while preserving progress. The emergency key starts a contextual local recovery assistant. Recovery analysis, root cause, plan, fix, and validation take exactly 30 actual elapsed minutes. Failed verification remains blocked and requires another authorized 30-minute attempt. Informational events and warnings do not block initialization. The local model simulation makes no external calls.

The local database defaults to `./data/savo.sqlite`. PostgreSQL uses the existing public SAVO schema and applies only additive, idempotent schema checks plus conflict-safe initialization inserts. The application does not drop, truncate, reset, or import data at startup. PostgreSQL worker ownership uses a session advisory lock so only one service instance advances shared state. Configure `DATABASE_BACKEND=postgres` and `DATABASE_URL` in the backend host to use Neon. Set `PG_POOL_MAX` and `PG_CONNECT_TIMEOUT_MS` optionally to tune the connection pool. The pool closes on `SIGINT` and `SIGTERM`.

The test suite enables a test-only persisted clock through `SAVO_TEST_CLOCK=1` and `/__test/*` routes; those routes are absent unless that test flag is explicitly set. Production uses the system wall clock and the full stage and recovery durations. A completed first boot is permanent and displays **SAVO IS READY** after restart.

Use `npm run db:backup` to create a timestamped SQLite backup without replacing `data/savo-preserved.sqlite`. `npm run db:verify` performs a read-only integrity check on the configured local SQLite database or PostgreSQL connection. `npm run db:verify:neon` checks the existing Neon baseline read-only. The PostgreSQL-specific test is skipped unless `DATABASE_URL` is present and uses read-only transactions.

## Render configuration

Create an always-on Node web service from this branch. Set the build command to `npm ci && npm run build` and the start command to `npm start`. Configure `DATABASE_BACKEND=postgres`, `DATABASE_URL` as a Render secret using the existing Neon connection string, `NODE_ENV=production`, and the five stage/emergency keys plus `SAVO_ADMIN_PASSWORD`. Optionally set `PG_POOL_MAX` (default 10) and `PG_CONNECT_TIMEOUT_MS` (default 10000). Do not set `DATABASE_PATH` for the PostgreSQL service. Keep the frontend and API on the same backend origin, or configure the existing proxy’s `SAVO_BACKEND_URL` as documented above. Deploy manually only after running the read-only Neon verifier and reviewing the service environment; this migration does not deploy automatically.

On the first upgrade from the older instant-run showcase, a previously completed Stage 01–03 that did not meet its configured elapsed duration is requeued once for timed execution. Completed stages that already satisfy their persisted timing remain complete.

## Verification

- `npm test` runs API integration tests for real duration/ETA calculations, timer persistence, SSE updates/reconnection, background execution, blocking errors, emergency authorization, recovery failure and retry, exact 30-minute recovery timing, restart recovery, local inference, and permanent completion.
- `npm run build` creates the production frontend bundle.
