---
name: bug-investigate
description: >-
  Chronos-specific (tutorcruncher/chronos). Investigate a bug from a GitHub issue number, a Sentry
  short id or URL, a Logfire link, a pasted issue, a written description or a traceback: restate
  it, find or offer a tracking issue, check prior PRs, gather evidence read-only (whichever MCP
  tools the session has, such as Sentry and Logfire, plus the code and the local Postgres and Redis),
  separate causation from correlation, then present root cause, evidence, fix and blast radius and
  STOP for confirmation before any edit. After confirmation, fixes test-first. Use when the user runs
  /bug-investigate, says "investigate this bug", "why are webhooks late", "what is causing this
  error", or hands over a Sentry or Logfire link.
---

# Bug Investigate

Diagnose before touching code. Steps 1 to 5 are read-only. The user confirms the diagnosis before
any edit, and every finding is written up so it can be reopened later.

## Hard rules

- **Read-only until confirmed.** No code edits, no database or Redis writes, no task runs until
  Step 5 is confirmed. A question from the user ("why does this happen?") is answered, not acted on.
- **Customer data never leaves the diagnosis.** This repository is public. Logfire, Sentry, Postgres
  and Redis may be read; nothing from them is written into code, tests, fixtures, commit messages,
  branch names, PR bodies, issue or review comments, screenshots or saved reports: no webhook
  payloads, customer endpoint URLs, `api_key` values, `WebhookLog` headers or bodies, or endpoint
  names. Prefer ids (`<endpoint_id>`, `<branch_id>`, log id, trace id). When a value must be quoted,
  use a placeholder (`https://example.com/hook`, `foobar@example.org`). Quote the minimum in the
  terminal too. A subagent brief restates this rule.
- **Evidence first, theory second.** Read the trace, the span or the traceback before forming a
  theory, and confirm the evidence is the reported failure (same request, same time, same error)
  rather than a look-alike.
- **Causation, not correlation.** A deploy near `first_seen`, a branch that appears in every event,
  a worker restart at the same minute: each is a lead, not a cause, until the code path from input
  to failure is traced.
- **Local stores only, read-only.** `psql` against the local `chronos` or `test_chronos` database
  (`SELECT` only) and `redis-cli` against local Redis (`SMEMBERS`, `LLEN`, `LRANGE`, `GET`, `TTL`
  only). Neither holds production data, so they show data shape, not what happened to a customer.
  The test suite uses Redis db 0 too, so a test run elsewhere can change what you see.
- **Never connect to a production database, Redis or hosting dashboard.** Draft the read-only query
  and ask the user to run it and paste back counts and ids only.
- **Never call Seer** or any automated root-cause feature of Sentry; do the analysis yourself.

## Step 1: Restate

Write back what is broken, for whom (by id), since when, and what correct behaviour is. Name the
input type you were given (issue, Sentry id, Logfire link, description, traceback). Note which
checkout and branch you are in (`git rev-parse --show-toplevel`, `git branch --show-current`).

## Step 2: Tracking issue and prior work

- Issue given: `gh issue view <n> --repo tutorcruncher/chronos --comments`. Read every comment.
- No issue: `gh issue list --repo tutorcruncher/chronos --search "<key words>" --state all --limit 50`.
  Offer to create one after Step 5 (with the redacted diagnosis); do not create it now.
- `gh pr list --repo tutorcruncher/chronos --search "<key words>" --state all --limit 50` and
  `git log --oneline -S '<symbol>' -- <path>` for earlier attempts at the same area. A bug that has
  been "fixed" before usually has a reason it came back.

## Step 3: Evidence

Check which MCP tools this session has, including deferred ones (`ToolSearch` for `sentry` and
`logfire`), and use every one that can see the bug. A missing tool never stops the investigation.

Spawn one investigator agent on Fable (`Agent` with `model: fable`) with a read-only brief: the
restatement, the links, which MCP tools are available, the rules above word for word, and "return
evidence with ids and `path:line` citations, no customer values". Ask it for both the confirming
evidence and the evidence that would rule the theory out.

**Logfire (if the MCP is available).** Find the Chronos project with the MCP's project list; never
write its name into a file or comment. Run `query_schema_reference` first. Filter on
`service_name = 'chronos'`, because traces can carry the caller's spans. Discover attribute values
with a `SELECT DISTINCT` query rather than assuming them (environment names, span names, task
names). Use `query_find_exceptions_in_file` when you have a path from a traceback,
`query_exception_context` for a span, and `query_run` for frequency, first and last seen, affected
endpoint or branch ids, and correlated spans (the dispatch that queued a send, the retry that
followed it). Never copy the span `url` attribute.

**Sentry (if the MCP is available).** Use it for the issue, tags and breadcrumbs. Cite the short id
in comments and commit messages.

**No MCP for a source.** Work from what the user gave: a pasted issue, a GitHub issue number or a
written description. Start from the code and the tests, and ask the user to paste only the specific
output that would settle an open question.

**Code.** Trace the path: the route in `chronos/views/` → the model in `chronos/pydantic_schema/` →
`dispatch_branch_task` and `JobQueue` (`chronos/tasks/queue.py`) → `dispatch_cycle`
(`chronos/tasks/dispatcher.py`) → `task_send_webhooks` → `_async_post_webhooks` →
`webhook_request` → `WebhookLog` → `task_retry_single_webhook` and
`_check_and_disable_endpoint_if_needed`. Bobbin sends skip the dispatcher. Check the test that
should have caught it.

**Local stores.** `psql chronos` for data shape (`\d webhooklog`, a `SELECT` by id, counts by
status). `redis-cli SMEMBERS jobs:branches:active`, `LLEN jobs:branch:<branch_id>`, `LLEN celery`
for queue shape. Say which database and Redis db every query ran against.

If the evidence is thin, say so. Do not present a cause with open competing theories; list them and
what would settle each.

## Step 4: Challenge the diagnosis

Before presenting: can the proposed cause produce exactly the observed symptom, every time it is
observed, and nothing else? What else would be true if it were the cause, and is it? Does the fix
touch one of the five deploy questions: the schema, a task or `JobPayload` signature, the caller
contract, what customer endpoints receive, or a setting?

## Step 5: Present and STOP

Write `${WT}/.claude/investigations/<slug>.md` (gitignored). Run
`python3 .claude/tools/pii_scan.py --text <file>` on it before you consider it written, and redact
any hit. Then present in the terminal:

1. **Root cause**: why, not where. Input to failure.
2. **Evidence**: `path:line`, trace or span ids, Sentry short id, query results as counts and ids.
3. **Proposed fix**: file, change, and the test that proves it (name the test file and what it
   asserts).
4. **Blast radius**: local-only, or live behaviour; how many webhooks, endpoints or branches, by
   count; whether any production data needs repair (draft the SQL for the user; never run it).
5. **Risks**: the five deploy questions, each yes or no.

Offer to post the redacted diagnosis on the tracking issue (`CLAUDE SAYS:` first). Wait for the user
to confirm before any edit.

## Step 6: Fix (after confirmation only)

1. Branch from fresh `origin/master` if not already on a feature branch.
2. Write the failing test first in the matching `tests/test_*.py`, using the fixtures in
   `tests/conftest.py` and `respx` for any outbound HTTP. Run
   `TESTING=True uv run pytest tests/<file> -k <test>` and confirm it fails for the reported reason,
   not a setup error. Never run two test runs at once. Placeholders only in test data.
3. Make the minimal fix. One mechanism; no defensive clamp alongside it.
4. `TESTING=True uv run pytest tests/<file>` then `make lint`. Report pass and fail counts.
5. Commit with the issue number or Sentry short id in the message. Do not push; hand back to the
   user, or to `/start-issue` if it called this skill.
