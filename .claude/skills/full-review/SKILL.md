---
name: full-review
description: >-
  Chronos-specific (tutorcruncher/chronos). Review a PR or the current branch against master:
  deterministic gates first (Alembic revision for a schema change, Celery task and JobPayload
  compatibility, caller contract, outbound webhook and new settings sections in the PR body, PII
  scan, stale references), then the four specialist agents (architect, code-reviewer,
  security-auditor, performance-reviewer) in parallel, synthesised into BLOCKER / SUGGESTED with a
  computed verdict, posted as one GitHub review and stamped on the PR. Report-only: never edits code.
  Use when the user runs /full-review, or asks for a full review of a branch or PR.
---

# Full Review

Four specialists in parallel, one synthesis, one GitHub review. Two tiers: **BLOCKER** (the changed
code breaks, loses webhooks, is exploitable, cannot deploy safely, or publishes customer data) and
**SUGGESTED** (everything else, including anything outside the diff). Verdict is computed:
**APPROVED iff zero blockers stand**. This skill never edits source files; it reports.

## Usage

```
/full-review [PR_NUMBER] [--scope PATH]
```

No argument reviews the current branch against `origin/master`. A PR number checks that PR out
first. `--scope` restricts all four reviewers to a path and disables posting and stamping.

## Customer data

This repository is public. Customer data read while reviewing (Logfire, Sentry, Postgres, Redis) is
never written into a report, a finding, a PR comment or the terminal beyond the minimum needed: no
webhook payloads, customer endpoint URLs, `api_key` values, `WebhookLog` headers or bodies, or
endpoint names. Use ids (`<endpoint_id>`, `<branch_id>`, log ids, trace ids) and placeholders
(`https://example.com/hook`, `foobar@example.org`). Every subagent brief below restates this.

## Step 0: Preflight

```bash
WT=$(git rev-parse --show-toplevel)
REPO=tutorcruncher/chronos
TS=$(date +%Y-%m-%d-%H%M)
git fetch origin master --quiet
```

- PR given: `gh pr checkout "$PR"`. Otherwise `PR=$(gh pr view --repo "$REPO" --json number --jq .number)`;
  if that fails there is no PR and Steps 5 and 6 are skipped. Never hide the error with `2>/dev/null`.
- `BODY=$(gh pr view "$PR" --repo "$REPO" --json body --jq .body)` when there is a PR. Read it: the
  gates check its sections and the synthesis drops findings the body already documents.
- Dirty tree (`git status --porcelain` non-empty): review in degraded mode, say so in Step 7, and do
  not stamp. A review of a half-committed tree is not a review of HEAD.
- `DIFF="git diff origin/master...HEAD"` (append `-- <scope>` when scoped). Merge-base form only.
- `mkdir -p "$WT/.claude/"{architect,reviews,security,performance}`.

## Step 1: Deterministic gates

Run all of them; each failure is a BLOCKER carried into the synthesis regardless of what the agents
say. With no PR, a gate that checks the body records the section the body will need instead.

1. **Schema change.** If the diff changes a table, column, index or constraint in
   `chronos/sql_models.py`, it must add a file under `migrations/versions/`, and `uv run alembic heads`
   must print exactly one head. An edit there that leaves the schema alone (an enum used only in
   Python, a `__repr__`) does not trigger the gate. The PR body needs a `Migration` section saying why
   the migration is safe for the old web and worker code on the new schema, and for the new worker
   code on the old schema.
2. **Celery and queued-job compatibility.** `python3 "$WT/.claude/skills/full-review/celery_compat.py"`
   compares, between the merge base with `origin/master` and HEAD: task names and signatures (a moved,
   keyword-only or positional-only parameter fails); `JobPayload` fields, their types and `Field(...)`,
   and the rest of the class; the Redis key constants in `chronos/tasks/queue.py` (a new one fails too);
   the queue and format settings (`task_routes`, `task_default_queue`, `task_queues`, `task_serializer`,
   `accept_content`, `broker_transport_options`, `task_default_exchange_type`, `task_default_priority`,
   the broker URLs, the cache client's URL) set as a keyword, an attribute, `|=`, `del`, a subscript, a
   dict key, `setattr` or a method call; every `queue=`, `exchange=`, `routing_key=` and `priority=`
   keyword; and the queue `queue.py` measures. Not seen: a key built inline, a value held in a name, a
   setting read through `config_from_object`, `-Q` or `-b` in `Procfile` or `Makefile`, and the
   `CELERY_BROKER_URL`, `CELERY_BROKER_READ_URL`, `CELERY_BROKER_WRITE_URL` and `BROKER_URL`
   variables. The architect checks those. Each `FAIL` line is a BLOCKER unless the PR
   body's `Celery and queue compatibility` section explains how old and new code coexist.
3. **Caller contract.** If the diff touches `chronos/views/` or `chronos/pydantic_schema/` in a way
   a caller can observe (route, model field, status code, auth), or changes `_notify_endpoint_disabled`
   (the auto-disable callback to TC2 or Bobbin), the body needs a `Caller contract` section with the
   TC2 (and Bobbin) impact.
4. **Outbound webhook.** If the diff changes `webhook_request`, `_build_signed_request`,
   `WEBHOOK_USER_AGENTS`, `_split_payloads`, `SUCCESS_STATUS_CODES`, `_is_retryable`,
   `_check_and_disable_endpoint_if_needed` or a `webhook_*` setting, the body needs an
   `Outbound webhooks` section saying what customer endpoints will see.
5. **New setting.** A field added to `Settings` in `chronos/settings.py` needs a `New settings` row
   in the body: env var, default, and which of web, worker and dispatcher needs it.
6. **PII scan.** `python3 "$WT/.claude/tools/pii_scan.py" --range origin/master...HEAD` (plus `--text`
   on the PR body saved to a temp file). Exit 1 is a BLOCKER per hit; exit 2 means the scan could not
   run, which is also a BLOCKER until it does. The scan is a safety net with known limits: it cannot
   recognise a customer name or a realistic payload unless the local denylist names it, so the
   code-reviewer's real-looking-data check still matters.
7. **Stale references.** For every symbol, task name, setting, path or route the diff renames or
   removes, `grep -rn` the old name in `CLAUDE.md`, `.claude/`, `README.md`, `Makefile`, `Procfile`
   and `chronos/`. A hit is SUGGESTED, unless it is a task name (then BLOCKER, see gate 2).

## Step 2: Launch the four agents in one message

Four `Agent` calls in a single message: `subagent_type` `architect`, `code-reviewer`,
`security-auditor`, `performance-reviewer`. Each brief contains:

- `${WT}`, `${TS}`, the exact diff command, the PR number and the PR body (or "no PR").
- "Read `CLAUDE.md` first. Shared checkout: read-only. Never run pytest or `make test`: the test
  session drops every table and clears the Redis job queues, and another session may be using them."
- "Customer data read while reviewing is never written into the report: no webhook payloads,
  endpoint URLs, api_key values, WebhookLog headers or bodies, or endpoint names; ids and
  placeholders only."
- "Write `${WT}/.claude/<dir>/${TS}-pr-review.md` and end with the Findings JSON block."
- The gate results from Step 1, so the agents do not re-derive them.

Always fresh: never reuse report files from an earlier run.

## Step 3: Synthesise

Read the four reports. Build `${WT}/.claude/reviews/${TS}-full-review-synthesis.md`:

- Merge the Findings JSON blocks and the Step 1 gate failures. Deduplicate by `path:line` and
  substance; a finding two agents raise is noted as consensus.
- Tier each finding with the rubric above. An agent may call something a blocker that is not under
  the rubric; demote it and say so. Never promote.
- **Drop** findings the PR body already documents as a deliberate choice or a known follow-up, and
  findings that restate a comment in the code explaining why. Record the dropped list.
- Cap at about 15 findings. Past that, keep every BLOCKER and the highest-value SUGGESTED items;
  summarise the rest in one line each.
- Every code finding anchors to a line the diff adds or changes (`path`, `line`); only a finding
  about the change as a whole omits them.
- Verdict: `APPROVED` with zero blockers; `CHANGES_REQUESTED` otherwise; `DISCUSSION_NEEDED` when
  the only open items need a decision from the author (for example a caller contract change that may
  be intended).

Write `${WT}/.claude/reviews/${TS}-findings.json` (`[{path, line, tier, body}]`, body = claim,
evidence, fix in two or three sentences) and `${WT}/.claude/reviews/${TS}-summary.md` (three lines:
verdict, counts, path of the synthesis). No `CLAUDE SAYS:` in the summary file; the poster adds it.

## Step 4: No PR

Present the synthesis in the terminal (blockers first, then suggested, then what was dropped and
why) and stop. Reports stay under `.claude/`, which is gitignored.

## Step 5: Post one GitHub review

Dry-run first; it also runs the PII scan on every comment body:

```bash
python3 "$WT/.claude/tools/post_pr_review.py" "$PR" \
  --findings "$WT/.claude/reviews/${TS}-findings.json" --summary "$WT/.claude/reviews/${TS}-summary.md" --dry-run
```

A code finding printed as `SUMMARY` lost its anchor: open the diff, find the changed line it is
about, fix `line`, dry-run again. Then post with `--event REQUEST_CHANGES` if any blocker stands,
else `--event COMMENT`. GitHub refuses `REQUEST_CHANGES` on a PR the poster's account opened (HTTP
422, "Can not request changes on your own pull request"). The tool then posts the same review as
`COMMENT` on its own, so the blockers still appear. Never `APPROVE`: a bot does not formally approve
a PR. The tool refuses to
post on a PII hit; fix the text, do not work around it. Skip posting on a `--scope` run.

## Step 6: Stamp

```bash
python3 "$WT/.claude/tools/pr_review_stamp.py" stamp "$PR" "$(git rev-parse HEAD)" --verdict <VERDICT>
```

Stamp the SHA GitHub has (the PR head). Never stamp from a `--scope` run or a dirty tree.

## Step 7: Report to the user

Verdict, counts (blockers, suggested, dropped, inline versus summary), any gate that failed, the
degraded-mode note if it applies, and the paths of the five report files. No automatic fixes: the
user decides what to act on.
