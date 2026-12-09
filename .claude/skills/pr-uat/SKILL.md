---
name: pr-uat
description: >-
  Chronos-specific (tutorcruncher/chronos). Test a PR, or any test the user describes, by hand on a real local
  stack (web server, Celery worker, dispatcher, a fake receiver standing in for every customer endpoint, test keys,
  nothing real reachable). Derives cases from the diff and takes any extra cases the user gives, drives each one as
  TC2 or Bobbin would, checks the API response, the worker log, WebhookLog rows, the Redis queues and what the
  receiver got, and captures terminal screenshots. With a PR, publishes the evidence into the PR description; with
  no PR, stays local. Use when the user runs /pr-uat, says "UAT this", "test this PR by hand", or asks to try a
  scenario on a running stack.
---

# PR UAT

Run real cases on a real stack and hand the reviewer evidence they can read without checking out the branch.

```
/pr-uat                        the open PR for this branch
/pr-uat <PR#> [extra cases]    that PR, plus any extra cases
/pr-uat <any test described>   ad hoc: just these cases, local only, nothing published
```

`<PR#>` that is not this branch's PR means checking that branch out first; the stack always runs the checkout
you are in. With no PR and no cases, ask what to test.

## Hard rules

- **Any case the user gives is run.** Add it to the checklist as written, whichever area of Chronos it touches
  and whether or not the diff touches it. Never drop, merge or reinterpret it. If it truly cannot run, mark it
  NOT RUN with the reason. Existing test coverage is never a reason to skip a case: the tests mock HTTP with respx
  and run no worker or dispatcher, and this does not.
- **Synthetic data only.** This repository and `pr-screenshots` are public. Endpoint names, payload fields and
  keys are made up (`uat-endpoint-1`, `foobar@example.org`, `uat-test-api-key`), and never copied from Logfire,
  Sentry or any real system. Read every screenshot for real data before it is uploaded.
- **Every `webhook_url` is `$RECEIVER_URL/...`.** Never a real host. The stack also routes all other HTTP into
  the receiver, which refuses it, but that is the safety net, not the plan.
- **Only `stack.sh`'s stack.** It uses test keys, turns Logfire and Sentry off, and refuses a remote database or
  Redis. Never point a case at a shared environment or production, and never edit `.env` for a run.
- **Nothing is fixed mid-run.** Log a bug with its repro and severity, then carry on.
- **Report failures as failures.** Publish them with their evidence and never soften them.
- **No deploy actions.** The run never deploys, pushes a tag or changes hosting settings.

## 1. Plan

Set `RUN_DIR=<checkout>/.claude/uat/<PR#>-<yyyy-mm-dd>` (`adhoc-<slug>-<yyyy-mm-dd>` with no PR), always absolute,
and create `$RUN_DIR/screenshots/`. It is gitignored.

With a PR, read `git diff origin/master...HEAD` and the PR body, then derive cases: success, errors, auth, settings
on and off, round-robin on and off, retries and failures, edge cases. Add the user's cases. With no PR, the user's
cases are the plan, plus any obvious check needed to prove each one.

Case 0.1 in every run is the **egress guard**: create an endpoint whose `webhook_url` is
`https://example.com/hook`, send to its branch, and show the receiver log's `blocked` line, a `No response` or 403
`WebhookLog` row, and nothing delivered.

Write `$RUN_DIR/checklist.md` before testing, with cases on exactly this shape (`gate.sh` parses it):

```
- [ ] 1.1 Event send reaches the endpoint -> p1-01-01-send.png, p1-01-02-receiver.png
- [x] 1.1 Event send reaches the endpoint -> p1-01-01-send.png, p1-01-02-receiver.png | PASS: 200, signature ok
- [x] 1.2 Bad branch_id is refused -> p1-02-01-send.png | FAIL: returned 500, expected 422. Severity: high
- [n] 1.3 Case that cannot run -> NOT RUN: reason
```

Every surface a case names gets its own image: "in the API and in the database" is two. Write what you expect to
see in each store before acting, and compare against that afterwards. Log anything you change outside the API
under `## Mutations` so it can be undone.

## 2. Start the stack

```bash
<checkout>/.claude/skills/pr-uat/stack.sh start <checkout> --fresh
```

It prints the URLs and an `env.sh` for journeys to `source`, and starts the web server, worker, dispatcher and
receiver on this checkout's code. Use `--fresh` for the first start of a run: it drops and rebuilds the stack's own
database with `alembic upgrade head`, and flushes its own Redis db. Leave it off when restarting mid-run, to keep
the data.

- A setting a case needs goes on the environment of `start`, e.g.
  `WEBHOOK_RETRY_BACKOFF_BASE_SECONDS=0.1 WEBHOOK_RETRY_BACKOFF_MULTIPLIER=2 stack.sh start <checkout>`. Re-run
  `start` to change one, and after any code change: nothing reloads.
- `USE_ROUND_ROBIN` defaults to `true`. A case on the send path runs once each way: `USE_ROUND_ROBIN=false
  stack.sh start <checkout>`.
- The shared keys, the database, Redis, telemetry and the notify URLs cannot be overridden.
- The dispatcher loop starts about 60 s after its worker is ready. `stack.sh status <checkout>` says when it has
  started, and shows what is running and the log paths. A round-robin send made earlier waits in Redis until then.
- `stack.sh stop <checkout> dispatcher` (or `worker`) pauses one process so a case can look at the queues;
  `stack.sh start <checkout>` resumes everything and keeps the data.
- A full `stack.sh stop <checkout>` empties and releases the stack's Redis db, so its queues are gone. The database
  stays. The stack only claims an empty Redis db, one it already owns, or one whose owning checkout no longer exists.
- A migration case: `uv run alembic downgrade <rev>` with `env.sh` sourced, build the old state, log it under
  `## Mutations`, then `uv run alembic upgrade head` and check old rows and new code.

## 3. Run each case

For each case, in order:

1. **Act as the caller.** Call the route TC2 or Bobbin would call. A direct `task.delay()` or SQL insert proves
   nothing about a route. Call a task directly only for a scheduled one (nothing else calls it), with `env.sh`
   sourced: `uv run python -c "from chronos.worker import _delete_old_logs_job; _delete_old_logs_job.delay()"`.
2. **Check every store the case names**, before and after. Sends run on the worker, behind the dispatcher when
   round-robin is on: the route returns before anything is delivered, so wait for the worker's
   `webhooks sent for` log line first.
3. **Capture every surface**, then read each image. A traceback, an unexpected 500 or wrong data in the shot is a
   finding, even if it is not what the case was about and even if it was already there.
4. **Update the checklist**, and send the user progress at the end of each phase.

### What to drive

| To test | Do this |
|---------|---------|
| TC2 endpoint create or update | `api POST /create-update-callback -d '{"integrations":[{...}],"request_time":<epoch>}'` with `webhook_url` `$RECEIVER_URL/hook/<n>` and `api_key` `uat-test-api-key`. See `TCIntegration` in `chronos/pydantic_schema/tutorcruncher.py` for the fields |
| TC2 endpoint delete | `api POST /delete-endpoint -d '{"tc_id": <n>, "branch_id": <branch_id>}'` |
| TC2 event send | `api POST /send-webhook-callback -d '{"events":[{"branch": <branch_id>, ...}], "request_time": <epoch>}'` |
| Public profile send | `api POST /send-webhook-callback/<url_extension>` with a `TCPublicProfileWebhook` body; the receiver path ends in `/<url_extension>` |
| Logs page | `api GET /<tc_id>/logs/0` |
| Bobbin | `bobbin POST /bobbin/create-update-endpoint`, `/bobbin/send-webhook`, `/bobbin/delete-endpoint`, `bobbin GET /bobbin/<org_id>/<endpoint_id>/logs/0`. Bobbin sends always bypass the dispatcher |
| Auth | Plain `curl` with no `Authorization`, a wrong key, and the other product's key |
| Delivery failure and retries | `webhook_url` `$RECEIVER_URL/status/503` (or `429`, `400`, `301`). Start with short backoff (above) and watch the retry attempts in the receiver log and `WebhookLog` |
| Recovery after failures | `$RECEIVER_URL/flaky/<n>/<name>`: 503 for the first n requests, then 200 |
| Timeout | `$RECEIVER_URL/slow` with `WEBHOOK_HTTP_TIMEOUT_SECONDS=2` on `start` |
| Auto-disable | At least `webhook_disable_min_attempts` (10) failures in the window, then `webhookendpoint.active` and the notify line (`/tc2/endpoint-disabled` or `/bobbin/endpoint-disabled`) in the receiver log |
| Auto-disable exemption | Start with `WEBHOOK_DISABLE_EXEMPT_HOSTS=127.0.0.1`; the endpoint stays active |
| Round-robin fairness | `stack.sh stop <checkout> dispatcher`, send to two branches, `LLEN jobs:branch:<branch_id>` for each, resume, then read the delivery order in the receiver log |
| Backpressure | Start with `DISPATCHER_MAX_CELERY_QUEUE=2`, stop the worker, send, then `LLEN celery` stays at 2 while the branch lists hold the rest |
| Late-job alert | Start with `DISPATCHER_MAX_CELERY_QUEUE=1 DISPATCHER_MAX_JOB_WAIT_SECONDS=5`, stop the worker, send three events to one branch so two stay in its list, wait over 60 s (the check runs once a minute), then the error line in `dispatcher.log` |
| Old-log cleanup | Insert old `webhooklog` rows with `psql` (a mutation), then call `_delete_old_logs_job` directly (above) |
| Anything else | Find the route or task in `chronos/`, call it the way its real caller does, and read the stores it writes |

Postgres tables: `webhookendpoint`, `webhooklog`. Redis keys: `jobs:branches:active`, `jobs:branch:<branch_id>`,
`jobs:dispatcher:cursor`, and the Celery lists `celery` and `dispatcher`.

### Capturing evidence

Screenshots show only real commands and their real output. All narration lives in the checklist and the PR
description.

```bash
<checkout>/.claude/skills/pr-uat/setup-terminal.sh     # once, prints the harness URL
<checkout>/.claude/skills/pr-uat/write-case.sh <checkout> '<title>' <<'JOURNEY'
source /tmp/uat-stack-.../env.sh
ep='{"integrations":[{"tc_id":1,"name":"uat-endpoint-1","branch_id":99,"webhook_url":"'$RECEIVER_URL'/hook/1","api_key":"uat-test-api-key","active":true}],"request_time":1}'
run "api POST /create-update-callback -d '$ep'"
run "api POST /send-webhook-callback -d '{\"events\":[{\"branch\":99,\"action\":\"UAT\"}],\"request_time\":1}'"
sleep 2
run "psql \"\$PG_DSN\" -x -c 'select id, status, status_code, webhook_endpoint_id from webhooklog order by id desc limit 1'"
run "tail -n 1 \$STACK_DIR/receiver-requests.jsonl | jq -c '{path,status,user_agent,signature_ok}'"
JOURNEY
```

`env.sh` gives you `run`, which prints a command before running it, and `api` / `bobbin <METHOD> <path> [curl
args]`, which make a request with that product's Bearer key and JSON headers and print the status. Use plain `curl`
only when a case is about a missing or wrong header. Use the real path from `stack.sh`'s output in place of
`/tmp/uat-stack-...`. Other evidence: `grep 'webhooks sent for' $STACK_DIR/worker.log`,
`redis-cli -u "$REDIS_URL" SMEMBERS jobs:branches:active`, `redis-cli -u "$REDIS_URL" LLEN celery`.

Then, with whichever browser MCP the session has:

1. Navigate to the harness URL. Each navigation runs the case again in a fresh terminal, so a sending case sends again.
2. Wait on elapsed time, because a canvas terminal cannot be read by a text wait.
3. Take the screenshot in a **later message**, to `$RUN_DIR/screenshots/<planned name>` by absolute path. Calls in
   one message run together and would capture a blank terminal.
4. Crop it: `uv run --with pillow python <checkout>/.claude/skills/pr-uat/crop-terminal.py <image>`.
5. Read the image and confirm the output is complete.

The terminal is 40 rows. For more, `TSH_ROWS=<n> setup-terminal.sh`, write the case again, and take a full-page shot.
Do not `2>/dev/null` a command in a journey, because its output vanishes; use `2>&1 | grep -v claude-code-hint`. Avoid
commands that print home-directory paths.

For `/docs` (FastAPI's page, always on), drive it in the browser and screenshot it.

With no browser MCP, save each journey's output to `$RUN_DIR/screenshots/<case>.txt`, tell the user there are no
screenshots, and do not publish.

## 4. Gate

```bash
<checkout>/.claude/skills/pr-uat/gate.sh "$RUN_DIR"
```

It must pass before anything is published. Report its counts. If it fails, capture what is missing and run it again.

## 5. Publish (PR runs only)

An ad hoc run stops here: give the user the verdict and `$RUN_DIR`, then go to step 6.

Upload with the script, which uses the REST API only. Never improvise with git objects: an empty SHA in a push can
delete the branch.

```bash
<checkout>/.claude/skills/pr-uat/upload-screenshots.sh tutorcruncher/chronos pr-screenshots \
  uat-<PR#>-<yyyy-mm-dd> "$RUN_DIR/screenshots"
```

Then fetch the current PR body, append a `---` and the section below, and patch it with
`gh api -X PATCH repos/tutorcruncher/chronos/pulls/<n> --input payload.json` (build it with `jq -Rs '{body: .}'`).
Never touch other sections. If you patch again, rebuild from the original body so the section is not doubled.

```markdown
### Manual Testing

- [x] **Phase 1: <group name>**
  <details><summary>Test cases</summary>

  - [x] 1.1 <short plain description>. <What the screenshots prove>
    <details><summary>Screenshots</summary>

    <img width="820" src="https://github.com/tutorcruncher/chronos/raw/pr-screenshots/<dir>/<image>">
    </details>

  </details>
```

Show failed cases as `- [ ]` with **FAIL** and NOT RUN cases with their reason. Use short, plain wording. Re-fetch the
body and confirm the section appears once and every uploaded filename is in it.

## 6. Clean up

Undo everything under `## Mutations`, remove any temporary prints from the code, and run
`stack.sh stop <checkout>`. Leave `$RUN_DIR` in place. Finish with the verdict, the gate's counts and every failure.
