---
name: pr-description
description: >-
  Chronos-specific (tutorcruncher/chronos). Write a PR description for the current branch from its
  diff and commits against origin/master, as raw markdown: Summary, Non-dev summary, Migration
  (mandatory when the schema changed), Celery and queue compatibility, Caller contract, Outbound
  webhooks, New settings, Deploy notes, Manual testing. Empty sections are omitted. Output is run
  through the PII scan. Use when the user runs /pr-description, says "write the PR description", or a
  PR body needs writing or rewriting.
---

# PR Description

A PR body says what changed and what a reviewer or deployer must know to act on it. Not how the
work was arrived at, not alternatives considered, not reassurance. Every sentence carries
information; cut the rest. Plain words a colleague would say aloud.

## Customer data

This repository is public. No webhook payloads, customer endpoint URLs, `api_key` values,
`WebhookLog` headers or bodies, or endpoint names in the body, even when the fix was found from a
real event. Cite ids (Sentry short ids, issue numbers, `<endpoint_id>`, `<branch_id>`) and
placeholders (`https://example.com/hook`, `foobar@example.org`). Name no private repository,
internal site, dashboard or hosting service URL. The finished text is scanned.

## Gather

```bash
git fetch origin master --quiet
git log --oneline origin/master...HEAD
git diff --stat origin/master...HEAD
git diff origin/master...HEAD
```

Read the changed files for anything the diff alone does not show. Check specifically:

- `chronos/sql_models.py` and `migrations/versions/`: schema change, so the Migration section is
  mandatory.
- `chronos/worker.py`, `chronos/tasks/`: task names and signatures, `JobPayload` fields, dispatcher
  behaviour. `python3 .claude/skills/full-review/celery_compat.py` lists incompatible changes.
- `chronos/views/`, `chronos/pydantic_schema/`: routes TC2 and Bobbin call, status codes, response
  keys, validation, auth. `_notify_endpoint_disabled`: the auto-disable callback that TC2 or Bobbin
  receives, so it belongs in Caller contract.
- `webhook_request`, `_build_signed_request`, `WEBHOOK_USER_AGENTS`, `_split_payloads`,
  `_is_retryable`, `_check_and_disable_endpoint_if_needed`: what customer endpoints receive.
- `chronos/settings.py`: a new or changed field needs its env var set where it is read.

## Format

Output raw markdown inside one fenced block (so the terminal does not render it), omitting any
section with nothing to say. Only Summary and Non-dev summary are always present.

```
## Summary

[1-3 sentences: what the PR does and the non-obvious behaviour. Written for a developer who knows
FastAPI and Celery but not this codebase. `Fixes #<n>` or `Closes #<n>` on its own line.]

## Non-dev summary

[1-3 sentences in plain words for support and product: what a TutorCruncher or Bobbin customer, or
the owner of a webhook endpoint, notices, or "Nothing visible, internal change". Describe the
improvement, never the past failure: "Webhooks now reach every branch in turn during busy
periods", not "Webhooks were being delayed".]

## Migration

[Mandatory when the schema changed. The revision id, what it does, and why it is safe for the old
web and worker code on the new schema, and for the new worker code on the old schema. Only web runs
`make migrate`, as its pre-deploy command. The worker deploys separately. For a destructive step,
the release it waits for.]

## Celery and queue compatibility

[New, renamed or removed tasks; new parameters and their defaults; `JobPayload` changes; Redis key,
`task_routes` or queue name changes. How tasks and Redis jobs queued by the old code run on the new
code, including retries queued with a countdown. The forward direction too: the old dispatcher and
worker still run during the deploy. A new task or a new keyword argument is not sent by any producer
until the next release, unless this section shows that no old worker or dispatcher can receive it.]

## Caller contract

[Each route whose status codes, response keys, validation or auth changed, and any change to the
auto-disable callback (`_notify_endpoint_disabled`), and what TC2 or Bobbin sees: a table of route
or callback, before, after. Whether the caller needs a change and which side must deploy first.]

## Outbound webhooks

[What customer endpoints receive differently: payload shape, signature, headers, `User-Agent`,
retries, auto-disable. Whether an endpoint owner must change anything.]

## New settings

| Env var | Default | Services |
|---|---|---|
| `EXAMPLE_SETTING` | `10` | worker |

## Deploy notes

[Operator steps, in order, that the deploy itself does not do: an env var to set first, a manual
check after. The tooling never deploys, pushes a tag or changes hosting settings.]

## Manual testing

- [ ] [One concrete check a human can do, with the command]
- [ ] [...]
```

## Rules

- Tables for anything enumerable (routes, env vars, statements).
- Non-dev summary follows the release-notes rule: never imply the product previously failed
  customers or lost webhooks; describe the capability.
- Nothing about how the bug was investigated; the diagnosis lives in the issue.
- No section with "N/A" or "None".
- End with the attribution footer the session asks for.

## Scan before handing over

Save the body to a file under `${WT}/.claude/plans/` or the scratchpad and run
`python3 .claude/tools/pii_scan.py --text <file>`. Fix any hit before showing the body. The scan
cannot recognise a customer name on its own; read the body once more for one.
