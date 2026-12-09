# Chronos – CLAUDE.md

This file helps AI assistants (and humans) understand how Chronos works and what it does.

## What Chronos Is

**Chronos** is a webhook microservice for **TutorCruncher (TC)**. It offloads all webhook delivery from the main TC application so that:

- TC sends **one request** to Chronos per webhook event; Chronos then fans out to client endpoints, stores logs, and manages retries/cleanup.
- Webhook logs and failed deliveries no longer bloat the main TC database or slow down TC jobs.

In short: TC pushes webhook payloads to Chronos; Chronos stores **endpoints** and **webhook logs**, delivers payloads to client URLs, and exposes APIs for TC to manage endpoints and read logs.

## High-Level Architecture

- **Web service**: FastAPI app (uvicorn). Handles HTTP API: receive webhooks from TC, CRUD endpoints, fetch logs. Auth via Bearer token (`tc2_shared_key`).
- **Worker(s)**: Celery workers. Execute `task_send_webhooks` (and the log-deletion task). Pull tasks from the `celery` queue (Redis).
- **Dispatcher**: A **single** long-running Celery task (`job_dispatcher`) on a dedicated worker. Consumes only the `dispatcher` queue. Runs a round-robin loop that moves jobs from **per-branch Redis queues** into the Celery queue so all branches get fair processing.
- **Redis**: Broker and result backend for Celery; also stores per-branch job queues and dispatcher cursor for round-robin.
- **PostgreSQL**: Stores `WebhookEndpoint` and `WebhookLog` (SQLModel).

Process types (see `Procfile` / `Makefile`):

- `web`: uvicorn serving the FastAPI app.
- `worker`: Celery worker for default queue (webhook sending, delete-old-logs).
- `dispatcher`: Celery worker that runs only `job_dispatcher` with no time limits.

## Core Concepts

- **Branch**: A TC entity (e.g. a company/tenant). Each webhook is associated with a `branch_id`. Endpoints are registered per branch. When `use_round_robin` is on, work is queued and dispatched **per branch** so one busy branch cannot starve others.
- **Endpoint**: A client's webhook URL and metadata, stored as `WebhookEndpoint` (provider, tc_id, name, org_id, webhook_url, api_key, active, etc.). TC creates/updates/deletes these via Chronos API.
- **Webhook payload**: Either `TCWebhook` (events + request_time) or `TCPublicProfileWebhook` (public profile fields). Branch can come from `events[0].branch` or `branch_id`; missing branch is treated as `GLOBAL_BRANCH_ID` (0).
- **Round-robin**: When `settings.use_round_robin` is True, the API does **not** push directly to Celery. Instead it enqueues to a Redis per-branch list. The dispatcher task runs a loop, cycling over branches with pending jobs and dispatching one (or a batch) per branch into the Celery queue each cycle, with backpressure when the Celery queue is too long.

## API Endpoints

All TC-facing endpoints require `Authorization: Bearer <tc2_shared_key>`.

| Method + Path | Purpose |
|---------------|--------|
| `GET /` | Health/live check. |
| `POST /send-webhook-callback` | Accept `TCWebhook`, enqueue sending to all active endpoints for the payload's branch. |
| `POST /send-webhook-callback/{url_extension}` | Same but with URL path suffix for endpoints (e.g. public profile). Body: `TCPublicProfileWebhook`. |
| `POST /create-update-callback` | Create or update `WebhookEndpoint`(s) from TC (`TCIntegrations`). |
| `POST /delete-endpoint` | Delete an endpoint by TC payload (`TCDeleteIntegration`: tc_id, branch_id). Deletes its logs first. |
| `GET /{tc_id}/logs/{page}` | Paginated webhook logs for the endpoint with that `tc_id`. Returns up to 50 logs per page (internal query fetches 100, returns 50; count used for "more pages" hint). |

The `/bobbin/*` routes mirror these for the Bobbin product (Bearer `bobbin_shared_key`): `POST /bobbin/create-update-endpoint`, `POST /bobbin/delete-endpoint`, `POST /bobbin/send-webhook`, `GET /bobbin/{organization_id}/{bobbin_endpoint_id}/logs/{page}`. See "Bobbin webhooks" below.

Request/response shapes are defined in the `chronos/pydantic_schema/` package (`tutorcruncher.py`, `bobbin.py`, `shared.py`, re-exported from `__init__.py`; e.g. `TCWebhook`, `TCPublicProfileWebhook`, `TCIntegrations`, `TCDeleteIntegration`, `BobbinIntegration`, `BobbinDeleteIntegration`, `BobbinWebhookSend`).

## Data Models (SQLModel / PostgreSQL)

- **`WebhookEndpoint`** (`chronos/sql_models.py`): id, provider (required: `'tutorcruncher'`|`'bobbin'`), tc_id (nullable, unique), bobbin_id (nullable), name, org_id, webhook_url, api_key, active, timestamp. Shared by both products and discriminated by `provider`: a TC2 row has `tc_id` set / `bobbin_id` NULL with `org_id` = TC branch; a Bobbin row has `bobbin_id` set / `tc_id` NULL with `org_id` = Bobbin organization id. `(org_id, bobbin_id)` is unique. See "Bobbin webhooks" below.
- **`WebhookLog`**: id, request_headers/body, response_headers/body (JSONB), status, status_code, timestamp, webhook_endpoint_id (FK). Written by the worker after each delivery attempt; holds both TC2 and Bobbin logs.

DB session: `chronos/db.py` – engine from `pg_dsn` (or `test_pg_dsn` when `settings.testing`).

Schema is managed with **Alembic**. There is no `alembic.ini` — config lives in `pyproject.toml` `[tool.alembic]` (auto-discovered by Alembic 1.18); migrations are in `migrations/versions/` with timestamped filenames. `migrations/env.py` pulls the DSN from `chronos.settings` and uses `SQLModel.metadata` as the autogenerate target. Apply migrations with `make migrate` (`alembic upgrade head`); `make reset-db` recreates the DBs then migrates. After a model change in `chronos/sql_models.py`, run `uv run alembic revision --autogenerate -m "…"` and review the result. `tests/test_migrations.py` fails CI if migrations drift from the models. On Render, `make migrate` is the web service's pre-deploy command so it runs before new code starts. (Tests themselves still build their schema with `SQLModel.metadata.create_all` in `tests/conftest.py` for speed.)

## Flow: From TC Request to Client Delivery

1. TC sends a webhook to `POST /send-webhook-callback` (or with `url_extension`). Views validate body as `TCWebhook` or `TCPublicProfileWebhook` and check Bearer token.
2. **Enqueue**:
   - If **round-robin**: `dispatch_branch_task(task_send_webhooks, branch_id, payload, url_extension)` is called. For event-style payloads, one job per event is enqueued to the branch's Redis list; otherwise one job. The **dispatcher** later pops from these lists and calls `task_send_webhooks.apply_async(...)` into the Celery queue.
   - If **no round-robin**: `task_send_webhooks.delay(payload_json, url_extension)` is called directly.
3. **Worker** runs `task_send_webhooks`: loads payload, resolves `branch_id`, loads all active `WebhookEndpoint` rows for that branch, then runs `_async_post_webhooks` (async HTTP with httpx). For each endpoint it signs the payload (HMAC-SHA256 with endpoint's api_key), POSTs to endpoint's URL (with optional `url_extension` path), and builds `WebhookLog` rows. Batch events are split into one request per event for compatibility. Logs are written to the DB in the same worker run.
4. **Cleanup**: An APScheduler job runs every hour and, with a Redis lock (`DELETE_JOBS_KEY`), enqueues a Celery task `_delete_old_logs_job` that deletes `WebhookLog` rows older than 15 days (in batches of `WEBHOOK_LOG_DELETE_BATCH_SIZE`, 50,000).

## Round-Robin Dispatcher and Job Queue

- **`chronos/tasks/queue.py`**: `JobQueue` uses Redis:
  - Per-branch list: `jobs:branch:{branch_id}`.
  - Set of active branches: `jobs:branches:active`.
  - Cursor: `jobs:dispatcher:cursor` (last branch that was served).
  - `enqueue(task_name, branch_id, **kwargs)` pushes a `JobPayload` (task_name, branch_id, kwargs, enqueued_at, trace_context) and adds branch to the set.
  - `peek(branch_id)`, `ack(branch_id)`, `get_active_branches()`, `get_cursor()` / `set_cursor()`, `get_celery_queue_length()` (length of Redis list `celery`).

- **`chronos/tasks/dispatcher.py`**: `dispatch_cycle(batch_limit)` runs one round: get active branches, rotate by cursor (bisect_right), for each branch peek → validate → `task.apply_async(kwargs)` → ack → set cursor, until batch_limit or no more branches. Poison payloads (e.g. invalid JSON) are acked and skipped. Trace context is restored when dispatching. `check_job_wait()` peeks every branch's head job and logs an error if the oldest `JobPayload.enqueued_at` is older than `dispatcher_max_job_wait_seconds` — the "round-robin webhooks are late" alert.

- **`chronos/worker.py`**: `job_dispatcher_task` runs in a loop: if no active jobs, sleep idle_delay; if Celery queue length ≥ `dispatcher_max_celery_queue`, sleep cycle_delay; else run `dispatch_cycle()` with `batch_limit` capped to the headroom left under `dispatcher_max_celery_queue` (so a cycle can't overshoot the ceiling), then sleep cycle_delay. While there are active jobs it also calls `check_job_wait()` at most once every `JOB_WAIT_CHECK_INTERVAL_SECONDS` (60s), before the backpressure check so stalled workers still alert. Uses `acks_late=False` so the broker doesn't redeliver this never-ending task.

- **`chronos/tasks/worker_startup.py`**: On `worker_ready`, if the worker consumes the `dispatcher` queue, it starts `job_dispatcher_task.apply_async(countdown=60)`.

Dispatcher must be run with `--soft-time-limit=0 --time-limit=0` so it never times out (see `Procfile` / `Makefile`).

## Configuration (Settings)

`chronos/settings.py` uses pydantic-settings with `.env`. Important options:

- **Dev/Test**: `testing`, `dev_mode`, `log_level`, `on_beta`.
- **Databases**: `pg_dsn`, `test_pg_dsn`, `redis_url`.
- **Auth**: `tc2_shared_key` (Bearer token for TC).
- **Observability**: `logfire_token`, `sentry_dsn`.
- **Round-robin**: `use_round_robin`; `dispatcher_max_celery_queue`, `dispatcher_batch_limit`, `dispatcher_cycle_delay_seconds`, `dispatcher_idle_delay_seconds`, `dispatcher_max_job_wait_seconds`. `celery_queue_alert_length` (1000): `task_send_webhooks` logs "Queue is too long" above this. It is kept well above `dispatcher_max_celery_queue` (which the dispatcher holds the queue at during bursts) so it only catches backlogs from producers that bypass the dispatcher (Bobbin, `use_round_robin=False`, retries).
- **HTTP client**: `webhook_http_timeout_seconds`, `webhook_http_max_connections`.

CORS: in production, origins are beta or secure TutorCruncher; in `dev_mode`, `*`.

## Running the Project

- **Local**: `make install-dev`, set `.env` (e.g. `pg_dsn`, `test_pg_dsn`, `dev_mode=True`), `make reset-db`, `make run-server-dev`, `make run-worker`, and `make run-dispatcher` (round-robin is on by default; without the dispatcher, queued TC2 webhooks are never sent).
- **Production (e.g. Render)**: Web and worker (and dispatcher) as separate services; build `make install`, start with the `Procfile` commands or the `make run-server` / `make run-worker` / `make run-dispatcher` targets (the `make` targets log at `info`, the `Procfile` at `error`, and the worker concurrency differs). Environment: `HOST`, `PORT`, `pg_dsn`, `redis_url`, `tc2_shared_key`, `logfire_token`, etc.

## Testing

- **pytest** in `tests/`, with `TESTING=True` so the app uses `test_pg_dsn`.
- **conftest.py**: Session-scoped engine and table create/drop; per-test transaction rollback; `client` fixture overrides `get_session` with test session; `clear_job_queue` clears Redis job queues after each test; Celery pytest plugin for broker/backend.
- Run: `make test` (runs pytest with coverage). CI (`.github/workflows/main.yml`) runs lint and tests on push/PR; deploy on tags via Render deploy hooks.

## Observability

- **Logfire**: If `logfire_token` is set, `chronos/observability.py` configures Logfire and instruments FastAPI (web only), Celery, httpx and psycopg. Used in both web and worker.
- **Sentry**: If `sentry_dsn` is set, Sentry is initialized in `chronos/main.py` for the web process and in `worker_process_init` (`chronos/worker.py`) for each worker process.
- Worker processes dispose the DB engine on fork (`worker_process_init`) and optionally instrument the worker (Logfire).

## Webhook Retries and Disable-on-Failure

### Retry logic

Retries are non-blocking: on a retryable failure, `task_retry_single_webhook` is enqueued via Celery `apply_async(..., countdown=backoff)` rather than blocking the worker.

**What is retried:**
- No response / timeout — server unreachable or too slow, likely transient.
- `429 Too Many Requests` — server asked us to back off.
- `5xx` — server-side error, likely transient (restart, deploy, overload).

**What is NOT retried:**
- `2xx` — success.
- `3xx` — redirect. We do not follow POST redirects; the customer should update the endpoint URL.
- `4xx` (except 429) — client error (wrong URL, auth failure, resource gone). Retrying the same request won't help. Persistent 4xx failures are caught by the auto-disable threshold instead.

**Backoff schedule** (configurable via settings):
- Attempt 1 → wait 1 s → attempt 2
- Attempt 2 → wait 10 s → attempt 3
- Attempt 3 → wait 100 s → attempt 4
- Attempt 4 → wait 1000 s → attempt 5
- Stop after 4 retries.

Settings: `webhook_retry_backoff_base_seconds` (1.0), `webhook_retry_backoff_multiplier` (10.0), `webhook_retry_max_attempts` (4).

### Disable-on-failure

After each delivery batch, Chronos checks `_check_and_disable_endpoint_if_needed` for every endpoint that had a failure. If **>20%** of attempts in the last 60 minutes are non-`Success` **and** there have been at least 10 attempts in that window, `WebhookEndpoint.active` is set to `False`. On disable, Chronos POSTs to `tc2_endpoint_disabled_url` (if set) so TC2 can surface the event to the customer. Endpoints whose `webhook_url` host is `tutorcruncher.com` or `*.tutorcruncher.com` are skipped (never auto-disabled).

Settings: `webhook_disable_failure_rate_threshold` (0.20), `webhook_disable_min_attempts` (10), `webhook_disable_failure_window_minutes` (60), `tc2_endpoint_disabled_url`.

## Bobbin webhooks

Chronos also delivers outbound webhooks for the **Bobbin** (bobbin-api) product via the `/bobbin/*` routes (`chronos/views/bobbin.py`), authenticated with a separate `bobbin_shared_key`. Bobbin **shares** TC2's `WebhookEndpoint` / `WebhookLog` tables instead of having its own:

- A Bobbin endpoint row has `provider='bobbin'`, `bobbin_id` set (the bobbin-api endpoint id), `tc_id` NULL, and stores the Bobbin `organization_id` in `org_id`.
- **Only the ingest differs per product.** `task_send_webhooks` is shared: `_resolve_send_target(payload)` detects provider + org_id from the payload shape (an `event_type` key ⇒ Bobbin; otherwise TC2, org from `events[0].branch` / `branch_id`), then the query filters `org_id == … AND provider == …` so a TC2 branch and a Bobbin org that share an `org_id` integer never cross-deliver.
- Delivery, signing, the `User-Agent` (derived from `provider` via `_user_agent_for`), retries, auto-disable, endpoint deletion (`task_delete_endpoint`) and the single `_delete_old_logs_job` sweep are all shared. Auto-disable notifications are per-provider: `_notify_endpoint_disabled` posts to `tc2_endpoint_disabled_url` (TC2) or `bobbin_endpoint_disabled_url` (Bobbin); an unset URL disables the endpoint silently.
- `chronos/pydantic_schema/{tutorcruncher,bobbin}.py:{TCIntegration,BobbinIntegration}.to_endpoint_fields()` map each product's wire shape onto the shared columns (setting `provider` and `org_id`).

The Bobbin columns (`provider`, `branch_id`→`org_id`, `bobbin_id`, nullable `tc_id`, the `uq_org_bobbin` constraint) come from Alembic revision `d86426f71dca` in `migrations/versions/`, applied by `make migrate`.

## File Map (Summary)

| Path | Role |
|------|------|
| `chronos/main.py` | FastAPI app, CORS, Sentry, Logfire, router mount, cron router. |
| `chronos/views/` | HTTP endpoints, split by audience: `tutorcruncher.py` (TC2 routes, `main_router`), `bobbin.py` (`/bobbin/*` routes, `bobbin_router`), `shared.py` (bearer auth check + shared get-logs serialization). |
| `chronos/worker.py` | Celery app, Redis cache, JobQueue, `task_send_webhooks` (shared TC2+Bobbin send), `task_retry_single_webhook`, `task_delete_endpoint`, `_delete_old_logs_job`, `job_dispatcher_task`, `dispatch_branch_task`, APScheduler lifespan and delete-old-logs trigger. |
| `chronos/tasks/dispatcher.py` | `dispatch_cycle()` – round-robin from Redis branch queues to Celery. |
| `chronos/tasks/queue.py` | `JobQueue` – Redis per-branch lists and Celery queue length. |
| `chronos/tasks/worker_startup.py` | Start dispatcher task when dispatcher worker is ready. |
| `chronos/sql_models.py` | `WebhookEndpoint`, `WebhookLog`. |
| `chronos/pydantic_schema/` | Request/response models for API and job payloads (`tutorcruncher.py`, `bobbin.py`, `shared.py`). |
| `chronos/db.py` | Engine, `get_session`. |
| `chronos/settings.py` | Pydantic Settings. |
| `chronos/observability.py` | Logfire configure and instrument. |
| `migrations/env.py`, `migrations/versions/` | Alembic env (DSN from settings, `SQLModel.metadata` target) and migration scripts. Config is in `pyproject.toml` `[tool.alembic]`. |

## Claude Code tooling (`.claude/`)

`.claude/agents/`, `.claude/skills/`, `.claude/tools/` and `.claude/settings.json` are committed. Everything else
under `.claude/` (review reports, investigations, plans, UAT runs, worktrees, `settings.local.json`,
`pii-denylist.txt`) is gitignored. The agents read this file for how Chronos works and carry their own checks.

- **Agents** (`.claude/agents/`):
  - `architect`: the five deploy questions below, round-robin fairness and backpressure, scope creep.
  - `code-reviewer`: `tests/conftest.py` fixtures, `respx`, status-and-body assertions, a test for every new branch
    and `except`, ruff, real-looking test data.
  - `security-auditor`: Bearer checks, key separation, HMAC signing, SSRF through `webhook_url` and
    `url_extension`, customer data in logs, Sentry, Logfire or `WebhookLog`, input size limits.
  - `performance-reviewer`: `WebhookLog` growth and the batched delete, indexes, httpx limits, sessions held across
    HTTP calls, dispatcher backpressure, Redis keys without a TTL.

  Each writes a timestamped report under a gitignored directory (`.claude/{architect,reviews,security,performance}/`),
  anchors findings to changed lines, and returns APPROVED / CHANGES_REQUESTED / DISCUSSION_NEEDED.
- **Skills** (`.claude/skills/`):
  - `/start-issue`: plan with the five deploy questions, stop for approval, implement (bugs test-first), review
    loop, PR description, stop. Pushes only on an explicit go.
  - `/bug-investigate`: read-only diagnosis that stops before any edit, then a test-first fix.
  - `/full-review`: deterministic gates (including `full-review/celery_compat.py`), the four agents in parallel,
    one GitHub review and a PR stamp. Report-only.
  - `/pr-description`: the PR body, with the deploy sections Chronos needs.
  - `/pr-uat`: runs a PR's cases, or any test described, on a local stack (web, worker, dispatcher, own database and
    Redis db, test keys, telemetry off). Every endpoint points at a local fake receiver, so nothing is delivered to a
    real endpoint. Publishes screenshots to the PR, or stays local with no PR.
- **Tools** (`.claude/tools/`, standard library only): `post_pr_review.py` (one review with inline comments,
  `CLAUDE SAYS:` prefix, dry-run first), `pr_review_stamp.py` (reviewed-commit stamp in the PR body), `pii_scan.py`
  and the hook (below): `pii_guard_hook.py` (entry point), `pii_guard.py` (shell parser and scan) and `gh_flags.json`
  (gh's options per subcommand, rebuilt by `gh_flags.py` after a gh upgrade). `uv run pytest .claude/tools` tests the
  scanner, the hook (also under the system `python3` with `HOOK_PYTHON=/usr/bin/python3`), the review poster, the
  stamp, the gh tables against the installed gh, and `celery_compat.py`. CI does not run it, because `testpaths` is
  `tests`.

**Deploy questions.** Every plan answers each with yes or no, plus the detail:

1. Schema change? A revision in `migrations/versions/`, safe for the old web and worker code on the new schema, and
   for the new worker code on the old schema. Only web runs `make migrate`, as its pre-deploy command. The dispatcher
   uses Redis only.
2. Celery or queued-job compatibility? Old tasks and `JobPayload` entries reach the new code. The old dispatcher and
   worker also still run during a deploy. The old dispatcher acks and drops a job that names a task it does not know,
   and an old worker fails a call with a keyword argument it does not know. So a release may add a task or an optional
   parameter, but no producer sends it until the next release, unless the PR body shows that no old worker or
   dispatcher can receive it. Renamed Redis keys in `chronos/tasks/queue.py`, or a changed `task_routes` or queue
   name, strand queued jobs.
3. Caller contract change? Routes, models, status codes or auth, and the auto-disable callback that
   `_notify_endpoint_disabled` posts to TC2 or Bobbin, with an impact statement for TC2 (and Bobbin).
4. Outbound webhook change? Payload, signature, headers, `User-Agent`, retries or auto-disable.
5. New setting? Its env var and which of web, worker and dispatcher needs it.

**Tooling facts.** Lint is `make lint` (ruff only; there is no type checker). Tests are `make test`, or
`TESTING=True uv run pytest tests/<file>` for a scoped run. The base branch is `master`. CI uploads coverage to
codecov, with no `fail_under`. Test runs that share `test_pg_dsn` and the Redis db break each other, so the tooling
runs scoped tests and never starts two runs at once. The tooling never deploys, never pushes a tag and never changes
hosting settings; it writes operator steps into the PR's deploy notes.

### Customer data never reaches the repository

This repository is public. Chronos handles customer data: webhook payloads, customer endpoint URLs
(`WebhookEndpoint.webhook_url`), signing keys (`WebhookEndpoint.api_key`) and `WebhookLog` request and response
headers and bodies. The tooling may read these from Logfire, Sentry, Postgres or Redis to diagnose a problem. It never
writes them into code, tests, fixtures, commit messages, branch names, PR bodies, issue or review comments,
screenshots or saved reports. Use ids (`<endpoint_id>`, `<branch_id>`, log ids, trace ids) and placeholders
(`https://example.com/hook`, `foobar@example.org`), and quote the minimum in the terminal too. Every subagent brief
restates this rule.

`.claude/tools/pii_scan.py` enforces part of it. A PreToolUse hook in `.claude/settings.json` parses each Bash
command as the shell will, and finds git and gh wherever they run: after a wrapper or reserved word, inside `$(...)`,
`eval` or `bash -c`. It refuses a git or gh command handed as text to another program (`trap`, a `python3 -c` program
that starts a process), and a script file the command runs is not read. It scans what `git commit` will commit (the staged diff, plus the working tree for `-a` or a
pathspec) and its message, every commit and annotated tag a `git push` sends (each pushed ref, not only the current
branch), and the command text and files before any `gh` command that is not read-only. It reads all of that before
the command runs, so it refuses an add, commit, push or file-reading gh write that follows a command which may change
them (a checkout, a merge, a script, a file write whose text is not in the command), and a file it saw written once
such a command has run: run those as separate Bash calls. It blocks on a hit, when the scan cannot run, when it crashes or times out (`onFailure: block`), and when text,
a path, a directory or a command name comes from something it cannot see. `post_pr_review.py` scans the exact review
it sends, and `/full-review` treats a hit as a BLOCKER. The
scan recognises addresses, phone-number shapes, key shapes, hosting hostnames, URLs whose host is not a placeholder,
local or allowlisted host, and `api_key`-shaped values, plus literal terms from an optional gitignored
`.claude/pii-denylist.txt`. It cannot recognise a customer name on its own, so the written rule still applies in full.

## Updating CLAUDE.md

After adding or materially changing Chronos code (behavior, HTTP API, settings, worker or dispatcher logic, data models, or observability), **review this file** and update any sections that are now inaccurate or missing. Prefer small, targeted edits to the relevant subsection. Skip updates for trivial changes that do not affect how Chronos works (typos, formatting-only refactors, renames with no semantic change).

Use this document to reason about where to add or change behavior (e.g. new webhook types, new endpoints, or dispatcher tuning).
