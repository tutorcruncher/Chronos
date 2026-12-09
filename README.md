# TC - Chronos  
  
Welcome to TC - Chronos.
This is a microservice that takes on all the webhook work from TC. Before creation of Chronos, about 50% of the database was taken up by webhook logs & failed deliveries are causing some slowness in jobs etc. To battle this we will simply send 1 request from TC2 to Chronos per webhook then let chronos manage the rest.

**Current Manager:** Tejas Chendekar

**Dependency uprevs:** monthly, on the first working day of the month. Review and merge the Dependabot PRs, tag, deploy, then check the build and deploy for errors.

# Functionality
This means the Chronos needs some certain functionality:
* An object for storing endpoints where our clients wish webhooks to be sent to
* An object for storing information about the webhook logs

* An endpoint for CRUD operations on the Endpoint objects
* An endpoint for retrieving webhook logs to be displayed in TC2
* An endpoint for distributing webhooks to all Endpoints related to a branch
* Delete-endpoint requests are acknowledged quickly and cleaned up asynchronously on the worker

* A job that runs periodically deleting all logs older than 15 days
* Large webhook-log deletes are processed in batches to avoid overwhelming Postgres

# SetUp Local
To set up the Chronos system locally follow these steps:

1. Create a virtual environment
2. Install the requirements by running `make install-dev`
3. Create a `.env` file in the root of the project with the following content:

Set pg_dsn and test_pg_dsn

4. Create the DB in Postgres by calling `make reset-db` (drops/creates the DBs and runs `make migrate`)
5. Start the server using `make run-server-dev`
6. Start the celery worker with `make run-worker`
7. Start the dispatcher with `make run-dispatcher` (round-robin is on by default; without it, TC2 webhooks are
   queued and never sent)

# Database migrations

The schema is managed with **Alembic**. There is no `alembic.ini` — config lives in `pyproject.toml`
under `[tool.alembic]` (`script_location = "migrations"`), which Alembic 1.18 discovers automatically.
Migrations live in `migrations/versions/` with timestamped filenames. `migrations/env.py` reads the
DSN from `chronos.settings` (`pg_dsn`, or `test_pg_dsn` when `TESTING`), so you don't pass `--url`.

* Apply all migrations: `make migrate` (i.e. `alembic upgrade head`).
* After changing a model in `chronos/sql_models.py`, generate a migration against a local DB:
  `uv run alembic revision --autogenerate -m "describe the change"`, then review the generated file
  before committing (autogenerate is a starting point, not gospel).
* `tests/test_migrations.py` applies every migration to a throwaway DB and fails if the result
  doesn't match the models — so a model change without its migration breaks CI.

> **Adopting Alembic on a pre-existing live DB:** if the `webhookendpoint`/`webhooklog` tables were
> created by the old `create_all` path (no `alembic_version` table yet), baseline the DB once with
> `alembic stamp` and the revision its tables already match, then run `make migrate` for the rest. A
> `webhookendpoint` table that still has `branch_id` matches `1cefaa1e870b`; one that already has
> `provider`, `org_id` and `bobbin_id` matches `d86426f71dca`. `alembic stamp head` would record the
> Bobbin revision without running it. A table that got the Bobbin columns by hand keeps a default on
> `provider` that the revision drops; `ALTER TABLE webhookendpoint ALTER COLUMN provider DROP DEFAULT`
> removes it. Fresh databases just use `make migrate`.

# SetUp a new live system
To set up the Chronos system in render follow these steps:

1. Create a render project with the following services:
    * A Postgres database
    * A Redis database
    * A web service
    * A worker service
    * A dispatcher worker service (`use_round_robin` is on by default, and only this worker starts the
      loop that moves queued webhooks to the worker)
2. Setup web service:
    * Set to build from this repo and deploy from master branch
    * Set `make install` as the build command
    * Set `make migrate` as the **pre-deploy command** so migrations run against the live DB before
      the new code starts serving (Render runs the pre-deploy command once, after build, before the
      new instances go live — set it on the web service only so it runs a single time per deploy)
    * Set `make run-server` as the start command
3. Setup worker service:
    * Set to build from this repo and deploy from master branch
    * Set `make install` as the build command
    * Set `make run-worker` as the start command
4. Setup dispatcher service:
    * Set to build from this repo and deploy from master branch
    * Set `make install` as the build command
    * Set `make run-dispatcher` as the start command (one instance only)
5. Setup a Postgres instance
6. Setup a Redis instance
7. Return to environment variables on web service and set the following:
    * HOST
    * PORT
    * tc2_shared_key
8. Setup shared environment variables from internally created postgres and redis instance
    * pg_dsn
    * redis_url
9. Set `logfire_token` and `sentry_dsn` on the web, worker and dispatcher services: each process reports
   its own errors and alerts (the dispatcher's late-job alert, the worker's "Queue is too long")
10. Set `tc2_shared_key` on the worker service too, and optionally `tc2_endpoint_disabled_url` there: the
    worker posts the auto-disable callback to that URL with `tc2_shared_key` as its Bearer token

# Bobbin webhooks

Chronos also serves the Bobbin (bobbin-api) product's outbound webhooks via the `/bobbin/*`
routes (in `chronos/views/bobbin.py`). Bobbin shares TC2's `WebhookEndpoint` / `WebhookLog`
tables rather than having its own. A required `provider` column (`'tutorcruncher'` | `'bobbin'`)
discriminates the two products; the generic `org_id` column holds the TC2 branch **or** the Bobbin
organization id, and `bobbin_id` holds the bobbin-api endpoint id (`tc_id` stays NULL for Bobbin
rows). Senders filter on `provider`, so a TC2 branch and a Bobbin org that share an `org_id` integer
never cross-deliver.

Only the **ingest** differs per product: Bobbin has its own shared key (`bobbin_shared_key`), its own
routes, and enqueues directly (no round-robin). Everything downstream — the single `task_send_webhooks`
delivery task, signing, retries, auto-disable, and log cleanup — is shared. Auto-disable notifications
are per-provider: TC2 posts to `tc2_endpoint_disabled_url`, Bobbin to `bobbin_endpoint_disabled_url`
(unset ⇒ the endpoint is disabled silently).

Alembic revision `d86426f71dca` (in `migrations/versions/`) adds the Bobbin columns. It adds
`provider` (existing rows get `'tutorcruncher'`) and `bobbin_id`, renames `branch_id` to `org_id`,
makes `tc_id` nullable and adds the `uq_org_bobbin` constraint. `webhooklog` is unchanged: Bobbin
deliveries log into it as-is. `make migrate` applies the revision as the web service's pre-deploy
command, before the new code starts, so no manual DDL is needed. The rename is not
backward-compatible: the old web and worker code read `branch_id` until their new code is live.

When deploying to an existing live system:

1. Set `bobbin_shared_key` (and optionally `bobbin_endpoint_disabled_url`) as environment variables on
   the **web and worker** services. The running code ignores settings it does not know. Until the key
   is set, `/bobbin/*` accepts the default key in `chronos/settings.py`, which is public.
2. Push the tag during low traffic. The web pre-deploy command runs the migration.
