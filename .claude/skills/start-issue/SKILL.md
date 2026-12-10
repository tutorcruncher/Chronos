---
name: start-issue
description: >-
  Chronos-specific (tutorcruncher/chronos). Take a GitHub issue (or a pasted spec), classify it
  (bug, small feature, large feature, Dependabot), diagnose a bug with no write-up via
  /bug-investigate, consult the architect for a feature, write a plan that answers the five Chronos
  deploy questions, STOP for approval, then implement on a branch off fresh origin/master (bugs
  test-first), run scoped tests and make lint, loop /full-review until APPROVED, draft the PR
  description and STOP. Pushes, opens the PR and runs /pr-uat only on an explicit go. Use when the
  user runs /start-issue, says "start this issue", "implement this ticket", or hands over an issue.
---

# Start Issue

Issue in, reviewed branch and draft PR description out. Two stops: after the plan, and after the
review loop. Finalize (push, PR) runs only when the user says go.

## Hard rules

- **Never push or merge to `master`.** All work goes to a feature branch and a PR; merging is the
  user's decision.
- **Customer data never leaves the diagnosis.** This repository is public. Nothing read from Logfire,
  Sentry, Postgres or Redis appears in code, tests, fixtures, commit messages, branch names, PR
  bodies or comments: no webhook payloads, customer endpoint URLs, `api_key` values, `WebhookLog`
  headers or bodies, or endpoint names. Ids (`<endpoint_id>`, `<branch_id>`, log ids, trace ids) and
  placeholders (`https://example.com/hook`, `foobar@example.org`) only. Every subagent brief restates
  this. The PII scan runs before finalize.
- **Bugs are fixed test-first.** The failing test is written and seen to fail for the reported
  reason before the fix.
- **Tests are scoped, one run at a time.** `TESTING=True uv run pytest tests/<file>` for the files you
  change. Never start two runs at once, and never run while another session may be testing:
  `tests/conftest.py` drops every table at the end of the session and clears the Redis job queues
  after each test, and runs that share `test_pg_dsn` and the Redis db break each other.
- **No deploy actions.** Never deploy, push a tag, call a deploy hook or change hosting settings or
  env vars. Operator steps go in the PR's Deploy notes.
- **Caller-visible text** (HTTP `detail` strings, the auto-disable notify `reason`) uses plain
  words, never internal identifiers or enum values.

## 1. Get the issue

`gh issue view <n> --repo tutorcruncher/chronos --comments`. A pasted spec or a Sentry short id is
accepted too; say which you were given. Read every comment: decisions often live there.

## 2. Classify

- **Bug** with a confirmed root cause in the issue: test-first plan.
- **Bug** without one: run `/bug-investigate` first (its Step 5 stop replaces this skill's plan stop
  until the diagnosis is confirmed), then plan the fix from the confirmed cause.
- **Small feature**: one plan, one PR.
- **Large feature**: phases with an exit check each; propose a split into PRs before planning in
  detail and let the user choose.
- **Dependabot**: one grouped weekly PR for every pip package (`.github/dependabot.yml`). `gh pr view
  <n>` for the bumps, read the changelog of each package that matters (FastAPI, SQLModel,
  SQLAlchemy, Alembic, Celery, kombu, billiard, redis, httpx, respx, pydantic, pydantic-settings,
  logfire, sentry-sdk, uvicorn, APScheduler) between the two versions for breaking changes that touch
  Chronos, run the scoped tests that exercise them, and report. Celery and billiard matter most for
  the dispatcher's `--time-limit=0` and `acks_late=False`. No plan stop unless something breaks.

Restate the issue in a short paragraph: goal, scope, what done looks like. Ask when the spec is
thin; one round of questions, before planning.

## 3. Architect consult (features)

For a feature with a design choice, launch the `architect` agent with the issue, the restatement
and the customer-data rule, asking for the approach, the files involved and answers to the five
questions below. For a bug or a change with no design choice, draft the plan yourself.

## 4. Plan, then STOP

Write `${WT}/.claude/plans/<n>-<slug>.md` (gitignored) and present it. The plan answers each of
these with yes or no, plus the detail:

1. **Schema change?** A change to a table, column, index or constraint in `chronos/sql_models.py`
   needs an Alembic revision in `migrations/versions/` (`uv run alembic revision --autogenerate -m "…"`, then reviewed by hand).
   `tests/test_migrations.py` fails on drift. Only web runs `make migrate`, as its pre-deploy step.
   The migration must be safe for the old web and worker code on the new schema, and for the new
   worker code on the old schema. The dispatcher uses Redis only.
2. **Celery or queued-job compatibility?** A tag push deploys web, worker and dispatcher through
   three separate deploy hooks (`.github/workflows/main.yml`). Tasks already queued by the old code
   reach the new worker, and `JobPayload` entries already in the per-branch Redis lists
   (`chronos/tasks/queue.py`) reach the new dispatcher. If a task is renamed, loses a parameter or
   gains a parameter with no default, say how old and new code coexist. The old dispatcher and
   worker also still run during a deploy. The old dispatcher acks and drops a job that names a task
   it does not know, and an old worker fails a call with a keyword argument it does not know. So a
   release may add a task or an optional parameter, but no producer sends it until the next
   release, unless the PR body shows that no old worker or dispatcher can receive it. Renaming a
   Redis key in `chronos/tasks/queue.py`, a `task_routes` entry or a queue name strands queued jobs.
3. **Caller contract change?** Request and response models in `chronos/pydantic_schema/`, the routes
   in `chronos/views/`, status codes and Bearer auth, and the auto-disable callback that
   `_notify_endpoint_disabled` posts to TC2 or Bobbin. For any change, the impact statement for TC2
   (and Bobbin where it applies) that goes in the PR body.
4. **Outbound webhook change?** Customer endpoints see the payload shape, the HMAC signature, the
   headers, the `User-Agent`, and the retry and auto-disable behaviour. Any change to these is a
   change for customers' integrations; say what they will see.
5. **New setting?** A new field in `chronos/settings.py`: its env var, its default, and which of the
   three services (web, worker, dispatcher) needs it.

Plus: files to change, tests to add (file and assertion), and for a bug the failing test first.
Wait for approval.

## 5. Branch

```bash
git fetch origin master
git checkout -b <fix|feat|chore>/<n>-<slug> origin/master
```

Never use bare `git stash`; the stash is shared across worktrees.

## 6. Implement

- Bug: write the test, run `TESTING=True uv run pytest tests/<file> -k <test>`, see it fail for the
  right reason, then fix.
- Feature: tests alongside the code; every new branch, `except` and early return has a test.
  Coverage goes to codecov with no `fail_under`, so nothing else enforces this.
- Fixtures from `tests/conftest.py` and builders from `tests/test_helpers.py`; outbound HTTP through
  `respx`; assert status code and body; `*.example.com` URLs and placeholders only.
- JSON-serialisable task arguments; provider-scoped endpoint queries; a Bearer check on every new
  route; a revision in `migrations/versions/` for every change to a table, column, index or constraint.
- `TESTING=True uv run pytest tests/<changed files>` and `make lint` (ruff only; there is no type
  checker) green before review. Report counts.
- Update `CLAUDE.md` when behaviour, the API, settings, the worker or dispatcher, data models or
  observability change.
- Commit in logical steps with the issue number (`Fixes #<n>` on the final one).

## 7. Review loop

Run `/full-review` (no PR yet, so it reports locally). Fix every BLOCKER, consider each SUGGESTED,
re-run scoped tests and `make lint`, run `/full-review` again. Loop until the verdict is `APPROVED`.
If a finding is wrong, say why in the terminal rather than silently ignoring it.

## 8. PR description, then STOP

Run `/pr-description`, save the output to `${WT}/.claude/plans/<n>-pr-body.md`, run
`python3 .claude/tools/pii_scan.py --text` on it and `--range origin/master...HEAD` on the branch.
Present the description and stop. Default state: reviewed local commits, draft body, nothing pushed.

## 9. Finalize (explicit go only)

When the user says push, finalize or hand it off:

1. `git fetch origin master`; confirm the branch is based on current `origin/master`, or say how far
   behind it is before doing anything about it.
2. `python3 .claude/tools/pii_scan.py --range origin/master...HEAD` must exit 0.
3. `git push -u origin HEAD`.
4. `gh pr create --repo tutorcruncher/chronos --base master --title "<title from the issue>" --body-file <body> --assignee @me`.
5. `python3 .claude/tools/pr_review_stamp.py stamp <pr> "$(git rev-parse HEAD)" --verdict APPROVED`
   (the verdict from Step 7).
6. `gh pr checks <pr> --watch`; report the result. A red check comes back to Step 6.
7. Once CI is green, run `/pr-uat <pr>`. Skip it only when the diff cannot change how the service
   behaves (docs, tooling, tests only), and say so. A failed case comes back to Step 6, then Step 7
   and this list again from item 2, re-stamping the new commit.

Then report the PR URL and the UAT result. Merging and deploying are the user's call.
