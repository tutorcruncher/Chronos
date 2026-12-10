"""Tests for pii_scan.py and the PreToolUse guard hook. Synthetic samples only.

Run with `uv run pytest .claude/tools` (add `HOOK_PYTHON=/usr/bin/python3` to run the hook under the system
python3, as Claude Code does). CI does not run this file (it runs `tests/` only), so run it by hand after changing
the scanner or the hook.

Every sample that must trip the scanner is assembled at runtime (string concatenation) so that
the scanner's own diff never contains a literal that looks like customer data.
"""

import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent))

import pii_scan

AT = '@'
FAKE_EMAIL = 'person' + AT + 'realdomain.test'
FAKE_PHONE = '+44 ' + '7700 ' + '900' + '123'
FAKE_AWS_KEY = 'AKIA' + 'ABCDEFGHIJKLMNOP'
# A generated-looking signing key (24 chars) and a longer bare token (32 chars), mixed case and digits.
FAKE_KEY = 'Zq7Kp2Lm' + '9Xv4Rt8W' + 'b3Nc6Hd1'
FAKE_TOKEN = FAKE_KEY + 'Jf5Gs0Ty'
# A customer-looking endpoint URL: the scheme is split from the host so this file never holds one whole.
REAL_URL = 'https://' + 'acme-tutors.test/hook'


def _diff(*added: str, path: str = 'chronos/foo.py', removed: tuple[str, ...] = ()) -> str:
    plus = ''.join(f'+{line}\n' for line in added)
    minus = ''.join(f'-{line}\n' for line in removed)
    return f'diff --git a/{path} b/{path}\n--- a/{path}\n+++ b/{path}\n@@ -1,{len(removed)} +1,{len(added)} @@\n{minus}{plus}'


def test_unallowlisted_email_hits():
    hits = pii_scan.scan_text(f'to = "{FAKE_EMAIL}"', 'x.py')
    assert [(h.path, h.line, h.rule) for h in hits] == [('x.py', 1, 'email')]
    assert FAKE_EMAIL not in str(hits)


def test_allowlisted_addresses_pass():
    text = (
        "to = ['foobar@example.org', 'testing@example.com', 'noreply@anthropic.com', '1+ci@users.noreply.github.com']"
    )
    assert pii_scan.scan_text(text, 'x.py') == []


def test_reserved_domains_pass_and_lookalikes_hit():
    text = "to = ['a@reply.example.com', 'b@mail.example.org', 'c@sub.example.net', 'd@evil.example']"
    assert pii_scan.scan_text(text, 'x.py') == []
    # a real domain that only ends in the same letters, or has a reserved name in front of it
    for domain in ('notexample.com', 'example.com.co', 'mail.notexample', 'shop.example.xn--p1ai', 'a.example.com2'):
        assert [h.rule for h in pii_scan.scan_text('person' + AT + domain, 'x.py')] == ['email'], domain


def test_package_version_pins_pass():
    assert pii_scan.scan_text('https://cdn.jsdelivr.net/npm/xterm' + AT + '5.3.0/lib/xterm.js', 'x.sh') == []
    assert [h.rule for h in pii_scan.scan_text(FAKE_EMAIL, 'x.py')] == ['email']


def test_phone_number_hits():
    hits = pii_scan.scan_text(f'number = "{FAKE_PHONE}"', 'x.py')
    assert [h.rule for h in hits] == ['phone']


def test_epochs_ids_and_dates_pass():
    text = "'request_time': 1771509452,\nts = '2026-10-30T12:34:56+00:00'\nbranch_id = 99, tc_id = 1234567890"
    assert pii_scan.scan_text(text, 'x.py') == []


def test_secret_shapes_hit():
    url = 'postgresql://app:' + 'hunter2hunter2' + AT + 'db.internal:5432/chronos'
    hits = pii_scan.scan_text(f'{FAKE_AWS_KEY}\npg_dsn={url}\n', 'x.py')
    # the remote DSN is both a credential and a non-placeholder host
    assert [(h.line, h.rule) for h in hits] == [(1, 'secret'), (2, 'secret'), (2, 'url')]


def test_placeholder_assignments_pass():
    text = "tc2_shared_key = 'insecure'\nbobbin_shared_key = 'test-key'\npg_dsn=postgresql://postgres@localhost:5432/chronos"
    assert pii_scan.scan_text(text, 'x.py') == []


def test_hosting_hostname_hits():
    host = 'service-1234' + '.onrender.com'
    assert [h.rule for h in pii_scan.scan_text(f'curl https://{host}/', 'x.py')] == ['hostname', 'url']
    assert [h.rule for h in pii_scan.scan_text(f'host = {host}', 'x.py')] == ['hostname']


def test_non_placeholder_url_hits():
    hits = pii_scan.scan_text(f"webhook_url='{REAL_URL}'", 'x.py')
    assert [h.rule for h in hits] == ['url']
    assert 'acme' not in pii_scan.format_hits(hits)


def test_placeholder_and_local_urls_pass():
    text = (
        'https://example.com/hook\nhttps://api.example.org/hook\nhttps://ep1.example.com/hook\n'
        'http://127.0.0.1:8401/hook/1\nhttp://[::1]:8000/\nhttp://localhost:8000/\nredis://localhost:6379/3\n'
        'http://redis:6379/0\nwebhook_url=f\'https://test_endpoint_{i}.com\'\ncurl "$UAT_URL/x"\n'
        'https://<host>/hook\nhttp://$HOST:8000/\nhttps://shop.example/hook\nhttp://web.localhost/\n'
        '[docs](https://example.com/a), see https://example.com.'
    )
    assert pii_scan.scan_text(text, 'x.md') == []


def test_tooling_and_product_hosts_pass():
    text = (
        '🤖 Generated with [Claude Code](https://claude.com/claude-code)\n'
        '<img src="https://github.com/tutorcruncher/chronos/raw/pr-screenshots/pr-1/case-1.png" width="700">\n'
        'bash <(curl -s https://codecov.io/bash)\n'
        'https://cdn.jsdelivr.net/npm/xterm' + AT + '5.3.0/lib/xterm.js\n'
        'url = "https://files.pythonhosted.org/packages/ab/cd/pkg.whl", hash = "sha256:00ff"\n'
        "webhook_url='https://hooks.tutorcruncher.com/x'\nwebhook_url='https://HOOKS.TUTORCRUNCHER.COM/x'"
    )
    assert pii_scan.scan_text(text, 'x.md') == []


def test_url_lookalikes_and_internal_hosts_hit():
    for url in (
        'https://example.com' + '.evil.co/hook',
        'https://' + 'notexample.com/hook',
        'https://' + 'customer.tutorcruncher.com/hook',
        'redis://' + '10.0.0.5:6379/0',
        'https://' + 'logfire-eu.pydantic.dev/org/project',
        'https://' + 'acme.sentry.io/issues/1/',
        'http://' + '[fe80::1',
        'HTTPS://' + 'acme-tutors.test/hook',
    ):
        assert [h.rule for h in pii_scan.scan_text(url, 'x.md')] == ['url'], url


def test_api_key_values_hit():
    for line in (
        '"api_key": "' + FAKE_KEY + '"',
        'api_key=' + repr(FAKE_KEY),
        'TC2_SHARED_KEY=' + FAKE_KEY,
        "curl -H 'Authorization: Bearer " + FAKE_KEY + "'",
        'signing_key: ' + FAKE_KEY,
        '{\\"api_key\\": \\"' + FAKE_KEY + '\\"}',
    ):
        hits = pii_scan.scan_text(line, 'x.py')
        assert [h.rule for h in hits] == ['api_key'], line
        assert FAKE_KEY not in pii_scan.format_hits(hits)


def test_api_key_placeholders_and_code_pass():
    text = (
        "api_key='test_key'\n\"api_key\": \"secret\"\napi_key=kwargs.get('api_key', 'secret')\n"
        'hmac.new(endpoint.api_key.encode(), body, hashlib.sha256)\napi_key: str\n'
        "headers = {'Authorization': f'Bearer {settings.tc2_shared_key}'}\n"
        'curl -H "Authorization: Bearer $TC2_SHARED_KEY"\napi_key=endpoint_api_key_value\n'
        "TC2_SHARED_KEY=uat-test-tc2-key\napi_key='<api_key>'"
    )
    assert pii_scan.scan_text(text, 'x.py') == []


def test_bare_token_hits_and_hex_ids_pass():
    assert [h.rule for h in pii_scan.scan_text(f'key {FAKE_TOKEN}', 'x.md')] == ['api_key']
    sha = '0123456789abcdef' * 2 + '01234567'
    signature = 'ABCDEF0123456789' * 4
    trace_id = '0123456789abcdef' * 2
    uuid = '12345678-1234-1234-1234-123456789abc'
    assert pii_scan.scan_text(f'{sha} {signature} {trace_id} {uuid}', 'x.md') == []


def test_denylist_hit_does_not_echo_term(tmp_path):
    deny = tmp_path / 'deny.txt'
    deny.write_text('# comment\n\nAcmeTutors\nacme-london\n')
    hits = pii_scan.scan_text('company = "acmetutors"', 'x.py', denylist=pii_scan.load_denylist(deny))
    assert [(h.rule, h.detail) for h in hits] == [('denylist', 'entry 1')]
    assert 'acme' not in pii_scan.format_hits(hits).lower()


def test_missing_denylist_is_not_an_error(tmp_path):
    assert pii_scan.load_denylist(tmp_path / 'absent.txt') == []


def test_diff_scans_added_lines_only():
    diff = _diff('clean = 1', removed=(f'old = "{FAKE_EMAIL}"',))
    assert pii_scan.scan_diff(diff) == []
    diff = _diff('clean = 1', f'to = "{FAKE_EMAIL}"', path='tests/test_x.py')
    hits = pii_scan.scan_diff(diff)
    assert [(h.path, h.line, h.rule) for h in hits] == [('tests/test_x.py', 2, 'email')]


def test_cli_exit_codes(tmp_path):
    tool = Path(__file__).parent / 'pii_scan.py'
    clean = subprocess.run(
        [sys.executable, tool, '--text'],
        input='nothing here\n',
        capture_output=True,
        text=True,
        cwd=tmp_path,
        check=False,
    )
    assert clean.returncode == 0, clean.stderr
    dirty = subprocess.run(
        [sys.executable, tool, '--text'],
        input=f'{FAKE_EMAIL}\n',
        capture_output=True,
        text=True,
        cwd=tmp_path,
        check=False,
    )
    assert dirty.returncode == 1
    assert '<stdin>:1: email' in dirty.stdout
    assert FAKE_EMAIL not in dirty.stdout + dirty.stderr
    missing = subprocess.run(
        [sys.executable, tool, '--text', str(tmp_path / 'nope.md')], capture_output=True, text=True, check=False
    )
    assert missing.returncode == 2


def test_diff_added_line_starting_with_plus_plus_is_content():
    # an added line whose text is "++ x" shows as "+++ x": inside a hunk it is content, not a file header
    diff = (
        'diff --git a/n.md b/n.md\n--- a/n.md\n+++ b/n.md\n@@ -1,1 +1,3 @@\n ctx\n'
        f'+++ {FAKE_EMAIL}\n+@@ -9 +9 @@ {FAKE_PHONE}\n'
    )
    assert [(h.path, h.line, h.rule) for h in pii_scan.scan_diff(diff)] == [('n.md', 2, 'email'), ('n.md', 3, 'phone')]


def test_combined_diff_scans_only_lines_the_merge_adds():
    diff = (
        'diff --cc a.txt\n--- a/a.txt\n+++ b/a.txt\n@@@ -1,2 -1,2 +1,3 @@@\n'
        f'  same\n- {FAKE_PHONE}\n +from one parent\n++{FAKE_EMAIL}\n'
    )
    hits = pii_scan.scan_diff(diff)
    assert [(h.path, h.line, h.rule) for h in hits] == [('a.txt', 3, 'email')]


def test_cli_staged_range_and_diff_modes(tmp_path):
    tool = Path(__file__).parent / 'pii_scan.py'
    git = ['git', '-C', str(tmp_path)]
    subprocess.run(['git', 'init', '-q', '-b', 'master', tmp_path], check=True)
    subprocess.run([*git, 'config', 'user.email', 'ci@example.org'], check=True)
    subprocess.run([*git, 'config', 'user.name', 'ci'], check=True)
    subprocess.run([*git, 'config', 'color.ui', 'always'], check=True)  # must not hide added lines
    subprocess.run([*git, 'commit', '-q', '--allow-empty', '-m', 'base'], check=True)
    (tmp_path / 'a.txt').write_text(f'{FAKE_EMAIL}\n')
    subprocess.run([*git, 'add', 'a.txt'], check=True)

    def run(*args, stdin=None):
        return subprocess.run(
            [sys.executable, tool, *args], input=stdin, capture_output=True, text=True, cwd=tmp_path, check=False
        )

    assert run('--staged').returncode == 1
    subprocess.run([*git, 'commit', '-qm', 'add'], check=True)
    assert 'a.txt:1: email' in run('--range', 'HEAD~1..HEAD').stdout
    diff = subprocess.run([*git, 'diff', 'HEAD~1', 'HEAD'], capture_output=True, text=True, check=True).stdout
    assert run('--diff', stdin=diff).returncode == 1
    assert run('--range', 'nope..HEAD').returncode == 2


# --- guard hook ---------------------------------------------------------------------------------

HOOK = Path(__file__).parent / 'pii_guard_hook.py'
# The live hook runs under the system python3 (3.9 on macOS): HOOK_PYTHON=/usr/bin/python3 tests that one.
HOOK_PYTHON = os.environ.get('HOOK_PYTHON', sys.executable)


def _run_hook(command: str, cwd: Path, env: dict | None = None, hook: Path = HOOK) -> dict:
    payload = json.dumps({'tool_name': 'Bash', 'tool_input': {'command': command}, 'cwd': str(cwd)})
    r = subprocess.run(
        [HOOK_PYTHON, hook],
        input=payload,
        capture_output=True,
        text=True,
        check=False,
        env={**os.environ, **(env or {})},
    )
    assert r.returncode == 0, r.stderr
    return json.loads(r.stdout) if r.stdout.strip() else {}


def _decision(out: dict) -> str | None:
    return out.get('hookSpecificOutput', {}).get('permissionDecision')


@pytest.fixture
def repo(tmp_path):
    subprocess.run(['git', 'init', '-q', '-b', 'master', tmp_path], check=True)
    subprocess.run(['git', '-C', tmp_path, 'config', 'user.email', 'ci@example.org'], check=True)
    subprocess.run(['git', '-C', tmp_path, 'config', 'user.name', 'ci'], check=True)
    (tmp_path / 'a.txt').write_text('base\n')
    subprocess.run(['git', '-C', tmp_path, 'add', '.'], check=True)
    subprocess.run(['git', '-C', tmp_path, 'commit', '-qm', 'base'], check=True)
    remote = tmp_path.parent / f'{tmp_path.name}-remote.git'
    subprocess.run(['git', 'init', '-q', '--bare', remote], check=True)
    subprocess.run(['git', '-C', tmp_path, 'remote', 'add', 'origin', remote], check=True)
    subprocess.run(['git', '-C', tmp_path, 'push', '-q', '-u', 'origin', 'master'], check=True)
    return tmp_path


def test_hook_ignores_read_only_commands(repo):
    for cmd in ('git diff --cached', 'gh pr view 1 --json body', 'gh api repos/o/r/pulls/1', 'ls -la'):
        assert _run_hook(cmd, repo) == {}


def test_hook_blocks_commit_with_pii_in_staged_diff(repo):
    (repo / 'a.txt').write_text(f'contact {FAKE_EMAIL}\n')
    subprocess.run(['git', '-C', repo, 'add', 'a.txt'], check=True)
    out = _run_hook('git commit -m "add contact"', repo)
    assert _decision(out) == 'deny'
    reason = out['hookSpecificOutput']['permissionDecisionReason']
    assert 'a.txt:1: email' in reason
    assert FAKE_EMAIL not in reason


def test_hook_allows_clean_commit(repo):
    (repo / 'a.txt').write_text('contact foobar@example.org\n')
    subprocess.run(['git', '-C', repo, 'add', 'a.txt'], check=True)
    assert _run_hook('git commit -m "add contact"', repo) == {}


def test_hook_blocks_commit_message_with_pii(repo):
    (repo / 'a.txt').write_text('fine\n')
    subprocess.run(['git', '-C', repo, 'add', 'a.txt'], check=True)
    out = _run_hook(f'git commit -m "reported by {FAKE_EMAIL}"', repo)
    assert _decision(out) == 'deny'


def test_hook_blocks_gh_body_text_and_body_file(repo):
    out = _run_hook(f'gh pr comment 1 --body "CLAUDE SAYS: ping {FAKE_EMAIL}"', repo)
    assert _decision(out) == 'deny'
    body = repo / 'body.md'
    body.write_text(f'row for {FAKE_PHONE}\n')
    out = _run_hook(f'gh pr create --title t --body-file {body}', repo)
    assert _decision(out) == 'deny'
    assert 'body.md' in out['hookSpecificOutput']['permissionDecisionReason']
    body.write_text('all placeholders here\n')
    assert _run_hook(f'gh issue comment 1 --body-file {body}', repo) == {}


def test_hook_scans_file_read_by_command_substitution(repo):
    body = repo / 'body.md'
    body.write_text(f'endpoint {REAL_URL}\n')
    for cmd in (f'gh pr create --title t --body "$(cat {body})"', 'git commit -m "$(< \'body.md\')"'):
        out = _run_hook(cmd, repo)
        assert _decision(out) == 'deny', cmd
        assert 'body.md:1: url' in out['hookSpecificOutput']['permissionDecisionReason']
    body.write_text('all placeholders here\n')
    assert _run_hook(f'gh pr comment 1 --body "$(cat {body})"', repo) == {}
    # in a quoted heredoc the text is literal, so there is no file to read
    (repo / 'a.txt').write_text('fine\n')
    subprocess.run(['git', '-C', repo, 'add', 'a.txt'], check=True)
    assert _run_hook("git commit -F - <<'MSG'\nscan $(cat FILE) too\nMSG", repo) == {}


def test_hook_scans_decoded_base64_blob(repo):
    import base64

    blob = repo / 'blob.json'
    for content, decision in ((b'Synthetic data only.\n', None), (f'hook {REAL_URL}\n'.encode(), 'deny')):
        blob.write_text(json.dumps({'content': base64.b64encode(content).decode(), 'encoding': 'base64'}))
        out = _run_hook(f'gh api repos/o/r/git/blobs --input {blob}', repo)
        assert _decision(out) == decision
    # an image (a screenshot) whose base64 is full of key-shaped runs is not scanned
    png = b'\x89PNG\r\n\x1a\n' + bytes(range(256)) * 4
    blob.write_text(json.dumps({'content': base64.b64encode(png).decode(), 'encoding': 'base64'}))
    assert _run_hook(f'gh api repos/o/r/git/blobs --input {blob}', repo) == {}
    # text that is not valid UTF-8 is still text: one Latin-1 byte does not hide it
    latin1 = f'caf\xe9 {REAL_URL}\n'.encode('latin-1')
    blob.write_text(json.dumps({'content': base64.b64encode(latin1).decode(), 'encoding': 'base64'}))
    assert _decision(_run_hook(f'gh api repos/o/r/git/blobs --input {blob}', repo)) == 'deny'


def test_hook_blocks_when_body_file_unreadable(repo):
    out = _run_hook(f'gh pr edit 1 --body-file {repo / "missing.md"}', repo)
    assert _decision(out) == 'deny'
    assert 'could not run' in out['hookSpecificOutput']['permissionDecisionReason']


def test_hook_blocks_gh_api_writes_only(repo):
    assert _run_hook('gh api repos/o/r/issues/1/comments', repo) == {}
    out = _run_hook(f'gh api repos/o/r/issues/1/comments -f body="{FAKE_EMAIL}"', repo)
    assert _decision(out) == 'deny'


def test_hook_blocks_commit_with_planted_key_and_webhook_url(repo):
    (repo / 'x.py').write_text(f"webhook_url = '{REAL_URL}'\napi_key = '{FAKE_KEY}'\n")
    subprocess.run(['git', '-C', repo, 'add', 'x.py'], check=True)
    out = _run_hook('git commit -m "add endpoint"', repo)
    assert _decision(out) == 'deny'
    reason = out['hookSpecificOutput']['permissionDecisionReason']
    assert 'x.py:1: url' in reason
    assert 'x.py:2: api_key' in reason
    assert FAKE_KEY not in reason
    assert 'acme' not in reason


def test_hook_allows_pr_body_with_footer_and_screenshots(repo):
    body = repo / 'body.md'
    body.write_text(
        '## Summary\nAdds a fix.\n\n'
        '<img src="https://github.com/tutorcruncher/chronos/raw/pr-screenshots/pr-1/case-1.png" width="700">\n\n'
        '🤖 Generated with [Claude Code](https://claude.com/claude-code)\n'
    )
    assert _run_hook(f'gh pr create --title t --body-file {body}', repo) == {}


def test_hook_scans_commits_being_pushed(repo):
    (repo / 'a.txt').write_text(f'{FAKE_PHONE}\n')
    subprocess.run(['git', '-C', repo, 'commit', '-qam', 'bad'], check=True)
    out = _run_hook('git push', repo)
    assert _decision(out) == 'deny'
    assert 'a.txt:1: phone' in out['hookSpecificOutput']['permissionDecisionReason']


def test_hook_blocks_push_when_range_cannot_be_resolved(repo):
    # No remote-tracking ref: the scanner has nothing to compare against, so it must refuse rather than
    # wave the push through.
    subprocess.run(['git', '-C', repo, 'remote', 'remove', 'origin'], check=True)
    out = _run_hook('git push origin HEAD', repo)
    assert _decision(out) == 'deny'
    assert 'could not run' in out['hookSpecificOutput']['permissionDecisionReason']


def test_hook_scans_commit_message_from_heredoc(repo):
    (repo / 'a.txt').write_text('fine\n')
    subprocess.run(['git', '-C', repo, 'add', 'a.txt'], check=True)
    assert _run_hook("git commit -F - <<'MSG'\nclean message\nMSG", repo) == {}
    assert _decision(_run_hook(f"git commit -F - <<'MSG'\nreported by {FAKE_EMAIL}\nMSG", repo)) == 'deny'


def test_hook_blocks_body_from_stdin_it_cannot_read(repo):
    for cmd in ('cat notes.txt | git commit -F -', 'cat notes.txt | gh pr comment 1 --body-file -'):
        out = _run_hook(cmd, repo)
        assert _decision(out) == 'deny'
        assert 'stdin' in out['hookSpecificOutput']['permissionDecisionReason']


def test_hook_does_not_treat_heredoc_text_as_commands(repo):
    assert _run_hook("cat > notes.txt <<'EOF'\ngit commit -F missing.txt\nEOF", repo) == {}


def test_hook_scans_new_file_added_in_the_same_command(repo):
    (repo / 'new.py').write_text(f'to = "{FAKE_EMAIL}"\n')
    for cmd in ("git add new.py && git commit -m 'msg'", "git add -A && git commit -m 'msg'"):
        out = _run_hook(cmd, repo)
        assert _decision(out) == 'deny'
        assert 'new.py:1: email' in out['hookSpecificOutput']['permissionDecisionReason']


def test_hook_scans_tracked_change_added_in_the_same_command(repo):
    (repo / 'a.txt').write_text(f'contact {FAKE_EMAIL}\n')
    out = _run_hook("git add a.txt && git commit -m 'msg'", repo)
    assert _decision(out) == 'deny'
    assert 'a.txt:1: email' in out['hookSpecificOutput']['permissionDecisionReason']


def test_hook_ignores_files_not_being_added(repo):
    (repo / 'other.py').write_text(f'to = "{FAKE_EMAIL}"\n')
    (repo / 'clean.py').write_text('x = 1\n')
    assert _run_hook("git add clean.py && git commit -m 'msg'", repo) == {}


def test_hook_leaves_add_alone_without_a_commit(repo):
    (repo / 'new.py').write_text(f'to = "{FAKE_EMAIL}"\n')
    assert _run_hook('git add new.py', repo) == {}


def test_hook_handles_git_dash_c(repo):
    (repo / 'a.txt').write_text(f'contact {FAKE_EMAIL}\n')
    subprocess.run(['git', '-C', repo, 'add', 'a.txt'], check=True)
    out = _run_hook(f"git -C {repo} commit -m 'msg'", repo.parent)
    assert _decision(out) == 'deny'


def _git(repo: Path, *args: str) -> str:
    return subprocess.run(['git', '-C', repo, *args], capture_output=True, text=True, check=True).stdout


def _commit(repo: Path, name: str, text: str, message: str = 'change') -> None:
    (repo / name).write_text(text)
    _git(repo, 'add', name)
    _git(repo, 'commit', '-qm', message)


def test_hook_scan_ignores_git_colour_config(repo):
    # with color.ui=always every added line starts with an escape code, not "+"
    _git(repo, 'config', 'color.ui', 'always')
    (repo / 'a.txt').write_text(f'contact {FAKE_EMAIL}\n')
    _git(repo, 'add', 'a.txt')
    assert 'a.txt:1: email' in _run_hook('git commit -m msg', repo)['hookSpecificOutput']['permissionDecisionReason']
    _git(repo, 'commit', '-qm', 'msg')
    assert _decision(_run_hook('git push', repo)) == 'deny'


def test_hook_scans_every_ref_a_push_sends(repo):
    _git(repo, 'checkout', '-qb', 'other')
    _commit(repo, 'b.txt', f'{FAKE_PHONE}\n')
    _git(repo, 'tag', 'v1')
    _git(repo, 'checkout', '-q', 'master')
    for cmd in ('git push origin other', 'git push origin other:main', 'git push --all', 'git push --tags',
                'git push origin "$BRANCH"', 'git push origin +refs/heads/*:refs/heads/*'):  # fmt: skip
        out = _run_hook(cmd, repo)
        assert _decision(out) == 'deny', cmd
        assert 'b.txt:1: phone' in out['hookSpecificOutput']['permissionDecisionReason'], cmd
    assert _run_hook('git push origin master', repo) == {}
    assert _run_hook('git push origin --delete other', repo) == {}


def test_hook_scans_each_pushed_commit_not_only_the_end_state(repo):
    _commit(repo, 'a.txt', f'{FAKE_EMAIL}\n')
    _commit(repo, 'a.txt', 'clean again\n')
    assert 'a.txt:1: email' in _run_hook('git push', repo)['hookSpecificOutput']['permissionDecisionReason']


def test_hook_push_of_a_merge_skips_content_the_remote_has(repo):
    # master already holds the phone number on the remote; merging it into a branch publishes nothing new
    _git(repo, 'checkout', '-qb', 'feature')
    _commit(repo, 'f.txt', 'feature\n')
    _git(repo, 'checkout', '-q', 'master')
    _commit(repo, 'm.txt', f'{FAKE_PHONE}\n')
    subprocess.run(['git', '-C', repo, 'push', '-q', 'origin', 'master'], check=True)
    _git(repo, 'checkout', '-q', 'feature')
    _git(repo, 'merge', '-q', '--no-edit', 'master')
    assert _run_hook('git push origin feature', repo) == {}


def test_hook_scans_multi_line_and_heredoc_commit_messages(repo):
    (repo / 'a.txt').write_text('fine\n')
    _git(repo, 'add', 'a.txt')
    for cmd in (
        f'git commit -m "$(cat <<\'EOF\'\nfix (a; b) | c\n\nreported by {FAKE_EMAIL}\nEOF\n)"',
        f'git commit -m "first line\nreported by {FAKE_EMAIL}"',
        f'git commit -m "a; b && c | d {FAKE_EMAIL}"',
    ):
        assert _decision(_run_hook(cmd, repo)) == 'deny', cmd
    assert _run_hook('git commit -m "$(cat <<\'EOF\'\nfix (a; b) | c\nEOF\n)"', repo) == {}


def test_hook_sees_through_wrappers_options_and_aliases(repo):
    (repo / 'a.txt').write_text(f'contact {FAKE_EMAIL}\n')
    _git(repo, 'add', 'a.txt')
    (repo / 'sub').mkdir()
    _git(repo, 'config', 'alias.ci', 'commit -q')
    for cmd in (
        'git -c user.name=x commit -m msg',
        'git --no-pager commit -m msg',
        "bash -c 'git commit -m msg'",
        'env GIT_EDITOR=true git commit -m msg',
        'cd sub && git commit -m msg',
        'git ci -m msg',
    ):
        assert 'a.txt:1: email' in _run_hook(cmd, repo)['hookSpecificOutput']['permissionDecisionReason'], cmd
    for cmd in ('git --git-dir=.git commit -m msg', 'cd "$DIR" && git commit -m msg'):
        assert 'could not run' in _run_hook(cmd, repo)['hookSpecificOutput']['permissionDecisionReason'], cmd


def test_hook_scans_every_gh_write(repo):
    notes = repo / 'notes.md'
    notes.write_text(f'{FAKE_EMAIL}\n')
    for cmd in (
        f'gh release create v1 --notes "{FAKE_EMAIL}"',
        f'gh pr merge 1 --squash --body "{FAKE_EMAIL}"',
        f'gh issue close 1 --comment "{FAKE_EMAIL}"',
        f'gh gist create {notes}',
        f'gh release create v1 --notes-file {notes}',
        f'gh label create x --description "{FAKE_EMAIL}"',
    ):
        assert _decision(_run_hook(cmd, repo)) == 'deny', cmd
    for cmd in ('gh pr view 1', 'gh pr diff 1', 'gh run list', 'gh search prs x', 'gh api repos/o/r/pulls/1'):
        assert _run_hook(cmd, repo) == {}, cmd


def test_hook_refuses_text_it_cannot_see(repo):
    (repo / 'body.md').write_text('fine\n')
    for cmd in (
        'gh pr comment 1 --body "$BODY"',
        'gh pr comment 1 --body "$(git log -1 --format=%B)"',
        'gh pr comment 1 --body "$(head -5 body.md)"',
        'gh api repos/o/r/issues/1/comments -f body="$X"',
        'gh pr comment 1 --body-file - <<EOF\n$(cat notes)\nEOF',
        'cat body.md | gh pr comment 1 --body-file /dev/stdin',
    ):
        out = _run_hook(cmd, repo)
        assert _decision(out) == 'deny', cmd
        assert 'could not run' in out['hookSpecificOutput']['permissionDecisionReason'], cmd
    # what it can see through is scanned, not refused
    for cmd in (
        'gh pr comment 1 --body "`cat body.md`"',
        'gh pr comment 1 --body-file /dev/stdin < body.md',
        "gh pr comment 1 --body-file - <<'EOF'\n$(cat notes) stays literal\nEOF",
        'gh api "repos/$REPO/pulls/1" --jq .body',
        'gh pr comment "$PR" --body fine',
    ):
        assert _run_hook(cmd, repo) == {}, cmd


def test_hook_scans_commits_gh_pr_create_may_push(repo):
    _commit(repo, 'a.txt', f'{FAKE_PHONE}\n')
    assert _decision(_run_hook('gh pr create --title t --body ok', repo)) == 'deny'


def test_hook_fails_closed(repo, tmp_path):
    r = subprocess.run([HOOK_PYTHON, HOOK], input='not json', capture_output=True, text=True, check=False)
    assert json.loads(r.stdout)['hookSpecificOutput']['permissionDecision'] == 'deny'
    lone = tmp_path / 'lone'
    lone.mkdir()
    (lone / 'pii_guard_hook.py').write_text(HOOK.read_text())  # no pii_scan.py next to it
    payload = json.dumps({'tool_name': 'Bash', 'tool_input': {'command': 'git push'}, 'cwd': str(repo)})
    r = subprocess.run(
        [HOOK_PYTHON, lone / 'pii_guard_hook.py'], input=payload, capture_output=True, text=True, check=False
    )
    assert json.loads(r.stdout)['hookSpecificOutput']['permissionDecision'] == 'deny'


def test_hook_leaves_read_only_shell_alone(repo):
    for cmd in (
        'git log --oneline -5 | head -3 && git status --short',
        'for f in *.txt; do git diff -- "$f"; done',
        'git show HEAD:a.txt > /tmp/x 2>&1 || echo "no (file)"',
        "echo 'unterminated",
        'cat <<EOF\nno end',
    ):
        assert _run_hook(cmd, repo) == {}, cmd


def _reason(out: dict) -> str:
    return out.get('hookSpecificOutput', {}).get('permissionDecisionReason', '')


@pytest.fixture
def staged_pii(repo):
    (repo / 'a.txt').write_text(f'contact {FAKE_EMAIL}\n')
    _git(repo, 'add', 'a.txt')
    return repo


def test_hook_finds_git_and_gh_anywhere_in_a_command(staged_pii):
    repo = staged_pii
    for cmd in (
        'timeout 60 git commit -m msg',
        'nice -n 5 git commit -m msg',
        'sudo -u ci git commit -m msg',
        'time -p git commit -m msg',
        'command -p git commit -m msg',
        'exec -a x git commit -m msg',
        'env -S "A=1" git commit -m msg',
        'caffeinate -i git commit -m msg',
        '/usr/bin/git commit -m msg',
        'if true; then git commit -m msg; fi',
        '{ git commit -m msg; }',
        '! git commit -m msg',
        'while false; do :; done; until git commit -m msg; do break; done',
        'echo "$(git commit -m msg)"',
        'echo `git commit -m msg`',
        'cat <(git commit -m msg)',
        'X=$(git commit -m msg)',
        'eval git commit -m msg',
        'eval "git commit -m msg"',
        "bash <<'EOF'\ngit commit -m msg\nEOF",
        "sh <<< 'git commit -m msg'",
    ):
        assert 'a.txt:1: email' in _reason(_run_hook(cmd, repo)), cmd


def test_hook_refuses_commands_it_cannot_see(staged_pii):
    repo = staged_pii
    for cmd in (
        'ls | xargs git commit -m msg',
        'echo a.txt | xargs git add && git commit -m msg',
        'printf "%s" a.txt | xargs gh gist create',
        'CMD=$(git config --get alias.x); eval "$CMD"',
        'CMD=$(git config --get alias.x); bash -c "$CMD"',
        "echo 'git commit -m msg' | bash",
        'GIT_DIR=/tmp/other.git git commit -m msg',
        'GIT_INDEX_FILE=/tmp/idx git commit -m msg',
        'export GIT_WORK_TREE=/tmp/x; git commit -m msg',
        'GIT_DIR=/tmp/other.git; git push',
        'git -C "$(mktemp -d)" commit -m msg',
    ):
        assert 'could not run' in _reason(_run_hook(cmd, repo)), cmd


def test_hook_scans_what_a_commit_pathspec_or_all_commits(repo):
    (repo / 'a.txt').write_text(f'contact {FAKE_EMAIL}\n')  # changed, not staged
    for cmd in (
        'git commit -m msg a.txt',
        'git commit -m msg -- a.txt',
        'git commit -o a.txt -m msg',
        'git commit -i a.txt -m msg',
        'git commit --only -m msg a.txt',
        'git commit -am msg',
        'git commit -qa -m msg',
        'git commit --all -m msg',
        'git commit --pathspec-from-file=list.txt -m msg',
    ):
        assert 'a.txt:1: email' in _reason(_run_hook(cmd, repo)), cmd
    # a flag value is not a pathspec, so a clean commit with only flags stays clean
    assert _run_hook('git commit -m "a.txt" --author "ci <ci@example.org>"', repo) == {}


def test_hook_resolves_variables_set_in_the_line_and_known_directories(staged_pii):
    repo = staged_pii
    (repo / 'sub').mkdir()
    (repo / 'body.md').write_text(f'{FAKE_PHONE}\n')
    for cmd in (
        'WT=$(git rev-parse --show-toplevel) && cd "$WT" && git commit -m msg',
        'cd sub && git -C "$(git rev-parse --show-toplevel)" commit -m msg',
        'git -C "$(pwd)" commit -m msg',
        f'WT={repo}; cd "$WT"; git commit -m msg',
        'A=1 B=sub; cd "$B" && git commit -m msg',
        'pushd sub && git commit -m msg',
        'pushd sub && popd && git commit -m msg',
    ):
        assert 'a.txt:1: email' in _reason(_run_hook(cmd, repo)), cmd
    # a variable set to known text is scanned as that text
    assert 'phone' in _reason(_run_hook(f'B="call {FAKE_PHONE}"; gh pr comment 1 --body "$B"', repo))
    assert _run_hook('B=fine; gh pr comment 1 --body "$B"', repo) == {}


def test_hook_keeps_a_subshell_cd_inside_the_subshell(staged_pii):
    out = _run_hook('(cd "$UNKNOWN_DIR" && ls) && git commit -m msg', staged_pii)
    assert 'a.txt:1: email' in _reason(out)
    assert 'could not run' in _reason(_run_hook('(cd "$UNKNOWN_DIR" && git commit -m msg)', staged_pii))


def test_hook_handles_ansi_c_quotes(repo):
    # $'it\'s' is one word; the escaped quote must not swallow the rest of the line
    assert 'could not run' in _reason(_run_hook("echo $'it\\'s' && gh pr comment 1 --body \"$X\"", repo))
    assert _decision(_run_hook(f"gh pr comment 1 --body $'line\\nby {FAKE_EMAIL}'", repo)) == 'deny'


def test_hook_tracks_files_written_earlier_in_the_line(repo):
    cmd = "cat > {f} <<'EOF'\n{text}\nEOF\ngh pr comment 1 --body-file {f}"
    assert _run_hook(cmd.format(f='new-body.md', text='all placeholders'), repo) == {}
    assert _decision(_run_hook(cmd.format(f='new-body.md', text=FAKE_EMAIL), repo)) == 'deny'
    assert _run_hook('echo fine > b.md && gh pr comment 1 --body-file b.md', repo) == {}
    for cmd in ('curl -s localhost > b.md && gh pr comment 1 --body-file b.md',
                'git log -1 --format=%B > m.txt && git commit -F m.txt'):  # fmt: skip
        assert 'could not run' in _reason(_run_hook(cmd, repo)), cmd


def test_hook_scans_a_repository_with_no_commits_yet(tmp_path):
    subprocess.run(['git', 'init', '-q', tmp_path], check=True)
    (tmp_path / 'new.py').write_text(f'to = "{FAKE_EMAIL}"\n')
    assert 'new.py:1: email' in _reason(_run_hook('git add . && git commit -m init', tmp_path))
    _git(tmp_path, 'add', 'new.py')
    assert 'new.py:1: email' in _reason(_run_hook('git commit -m init new.py', tmp_path))


def test_hook_allows_a_repository_the_line_creates(repo):
    assert _run_hook('mkdir fresh && cd fresh && git init -q && git add . && git commit -qm init', repo) == {}
    assert 'could not run' in _reason(_run_hook('mkdir fresh && cd fresh && git push', repo))


def test_hook_scans_binary_looking_text_and_skips_images(repo):
    (repo / 'nul.txt').write_bytes(b'\x00' + f'contact {FAKE_EMAIL}\n'.encode())
    (repo / 'shot.png').write_bytes(b'\x89PNG\r\n\x1a\n\x00\x00\x00\rIHDR' + f'{FAKE_EMAIL}\n'.encode())
    (repo / 'notes.png').write_text(f'{FAKE_EMAIL}\n')  # text named as an image is still text
    (repo / 'wide.txt').write_bytes(f'contact {FAKE_EMAIL}\n'.encode('utf-16'))
    _git(repo, 'add', 'nul.txt', 'shot.png', 'notes.png', 'wide.txt')
    reason = _reason(_run_hook('git commit -m msg', repo))
    assert 'nul.txt:1: email' in reason
    assert 'notes.png:1: email' in reason
    assert 'wide.txt:1: email' in reason
    assert 'shot.png' not in reason


def test_hook_push_scan_ignores_log_and_encoding_config(repo):
    _git(repo, 'config', 'log.showRoot', 'false')
    _git(repo, 'checkout', '-q', '--orphan', 'lone')
    _git(repo, 'rm', '-q', '--cached', 'a.txt')
    (repo / 'a.txt').write_bytes(f'caf\xe9 {FAKE_EMAIL}\n'.encode('latin-1'))
    _git(repo, 'add', 'a.txt')
    _git(repo, 'commit', '-qm', 'root')
    assert 'a.txt:1: email' in _reason(_run_hook('git push origin lone', repo))


def test_hook_scans_annotated_tag_messages(repo):
    _git(repo, 'tag', '-a', 'v2', '-m', f'released for {FAKE_EMAIL}')
    _git(repo, 'tag', 'v3')
    for cmd in ('git push origin v2', 'git push --tags', 'git push origin refs/tags/v2'):
        assert '<tag v2 message>' in _reason(_run_hook(cmd, repo)), cmd
    assert _run_hook('git push origin v3', repo) == {}


def test_hook_scans_files_gist_and_release_send(repo):
    (repo / 'notes.md').write_text(f'{FAKE_EMAIL}\n')
    (repo / 'clean.md').write_text('fine\n')
    for cmd in (
        'gh release create v1 notes.md',
        'gh release create v1 clean.md "notes.md#Notes"',
        'gh release upload v1 notes.md',
        'gh gist create clean.md notes.md',
        'gh gist edit 1 -a notes.md',
        'gh gist create < notes.md',
    ):
        assert 'notes.md:1: email' in _reason(_run_hook(cmd, repo)), cmd
    for cmd in ('cat notes.md | gh gist create', 'gh release upload v1 "$F"', 'gh gist create ~"$X"'):
        assert 'could not run' in _reason(_run_hook(cmd, repo)), cmd
    assert _run_hook('gh release create v1 clean.md --notes fine', repo) == {}


def test_hook_scans_what_gh_pushes(repo):
    _commit(repo, 'a.txt', f'{FAKE_PHONE}\n')
    for cmd in ('gh repo create o/r --source . --push --public', 'gh -R o/r pr create --title t --body ok',
                'gh --repo=o/r pr create --title t --body ok'):  # fmt: skip
        assert 'a.txt:1: phone' in _reason(_run_hook(cmd, repo)), cmd
    assert _run_hook('gh repo create o/r --source . --public', repo) == {}


def test_hook_reads_gh_flags_by_their_real_shape(repo):
    for cmd in (
        'gh api repos/o/r/issues/1/comments -fbody="$X"',
        'gh api repos/o/r/issues/1/comments --raw-field=body="$X"',
        'gh api graphql -f query=\'mutation { x }\' -f body="$X"',
    ):
        assert 'could not run' in _reason(_run_hook(cmd, repo)), cmd
    for cmd in (
        'gh pr merge --squash "$PR"',
        'gh pr comment --edit-last "$PR" --body fine',
        'gh api -X GET repos/o/r/issues -f state="$STATE"',
        'gh api --method=GET search/issues -f q="$Q"',
        'gh api graphql -f query=\'query { viewer { login } }\' -F owner="$OWNER"',
    ):
        assert _run_hook(cmd, repo) == {}, cmd


def test_hook_caps_nesting(repo):
    deep = 'x'
    for _ in range(12):
        deep = f'$(echo {deep})'
    assert 'could not run' in _reason(_run_hook(f'gh pr comment 1 --body "{deep}"', repo))


def test_hook_refuses_bad_tool_input(repo):
    for tool_input in ('git push', {'command': ['git', 'push']}):
        payload = json.dumps({'tool_name': 'Bash', 'tool_input': tool_input, 'cwd': str(repo)})
        r = subprocess.run([HOOK_PYTHON, HOOK], input=payload, capture_output=True, text=True, check=False)
        assert json.loads(r.stdout)['hookSpecificOutput']['permissionDecision'] == 'deny', tool_input


def test_hook_leaves_unterminated_git_text_alone(repo):
    for cmd in ("echo 'unterminated git push", 'cat <<EOF\ngit push\n', 'echo "git commit -m x'):
        assert _run_hook(cmd, repo) == {}, cmd


def test_hook_skips_the_import_for_other_commands(tmp_path):
    lone = tmp_path / 'lone'
    lone.mkdir()
    (lone / 'pii_guard_hook.py').write_text(HOOK.read_text())  # no pii_scan.py next to it
    payload = json.dumps({'tool_name': 'Bash', 'tool_input': {'command': 'ls -la'}, 'cwd': str(tmp_path)})
    r = subprocess.run(
        [HOOK_PYTHON, lone / 'pii_guard_hook.py'], input=payload, capture_output=True, text=True, check=False
    )
    assert r.stdout == ''


# --- round 3: state changes, gh tables, writes, recognition ----------------------------------------------------


@pytest.fixture
def leak(repo):
    (repo / 'leak.md').write_text(f'contact {FAKE_EMAIL}\n')
    _git(repo, 'checkout', '-qb', 'leaky')
    _commit(repo, 'l.txt', f'{FAKE_PHONE}\n')
    _git(repo, 'checkout', '-q', 'master')
    return repo


def test_hook_refuses_a_write_after_a_command_that_changes_its_input(leak):
    for cmd in (
        'git checkout leaky && git push',
        'git switch leaky && git push',
        'git merge -q leaky && git push',
        'git cherry-pick leaky && git push',
        'git rebase leaky && git push',
        'git reset --hard leaky && git push',
        'git branch -f master leaky && git push origin master',
        'git pull && git push',
        'cat leak.md > a.txt && git add a.txt && git commit -m x',
        'make format && git commit -am x',
        'bash scripts/bump.sh && git push',
        'gh pr checkout 1 && git push',
        'git update-index --add a.txt && git commit -m x',
        'sed -i "" s/a/b/ a.txt && git commit -am x',
    ):
        out = _run_hook(cmd, leak)
        assert 'could not run' in _reason(out), cmd
        assert 'separate Bash calls' in _reason(out), cmd


def test_hook_allows_reads_and_branches_at_head_before_a_write(leak):
    for cmd in (
        'git status && git diff && git log -1 && git push',
        'git checkout -b feat && git push -u origin feat',
        'git switch -c feat && git push -u origin feat',
        'git branch feat && git push origin feat',
        'git tag v9 && git push origin v9',
        'cd . && pwd && ls && git push -u origin master',
        "cat > /tmp/msg-hook-test.txt <<'EOF'\nclean message\nEOF\ngit commit --allow-empty -F /tmp/msg-hook-test.txt",
        'git commit --allow-empty -m x 2>/dev/null && git push',
        'git push --repo=origin',
    ):
        assert _run_hook(cmd, leak) == {}, cmd


def test_hook_reads_each_gh_subcommand_by_its_own_flags(leak):
    for cmd in (
        'gh pr review 150 --comment --body-file leak.md',
        'gh pr review 150 -c -F leak.md',
        'gh pr review 150 -r -b "$(cat leak.md)"',
        'gh pr merge 150 -m -F leak.md',
        'gh pr comment 1 --attach leak.md',
        'gh pr create --title t --body ok --template leak.md',
        'gh issue create --title t --recover leak.md',
        'gh gist edit 1 leak.md',
        'gh api -X GET -X POST repos/o/r/issues/1/comments -F body=@leak.md',
        'gh api graphql -F query=@leak.md',
        'gh api graphql --input leak.md',
        'gh api graphql -f query="$(cat leak.md)"',
        'gh pc 150 --body-file leak.md',  # not a command this gh knows: every existing file is sent
    ):
        assert 'leak.md:1: email' in _reason(_run_hook(cmd, leak)), cmd
    for cmd in (
        'gh pr create --help',
        'gh pr review --help',
        'gh api graphql -f query="query { viewer { login } }" -F owner="$OWNER"',
        'gh pr create --title t --body ok --head "$BRANCH" --base master --label "$LABEL" --repo o/r',
    ):
        assert _run_hook(cmd, leak) == {}, cmd
    assert _run_hook('gh pr review 150 --approve --body ok', leak) == {}
    shot = leak / 'rec.mp4'
    shot.write_bytes(b'\x00\x00\x00\x18ftypmp42' + f'{FAKE_EMAIL}'.encode())
    assert _run_hook(f'gh pr comment 1 --attach {shot}', leak) == {}


def test_hook_expands_gh_aliases(leak, tmp_path):
    config = tmp_path / 'gh-config'
    config.mkdir()
    env = {'GH_CONFIG_DIR': str(config)}
    subprocess.run(
        ['gh', 'alias', 'set', 'pc', 'pr comment'], env={**os.environ, **env}, check=True, capture_output=True
    )
    subprocess.run(
        ['gh', 'alias', 'set', '--shell', 'sp', 'git push'], env={**os.environ, **env}, check=True, capture_output=True
    )
    assert 'leak.md:1: email' in _reason(_run_hook('gh pc 1 --body "$(cat leak.md)"', leak, env))
    _git(leak, 'checkout', '-q', 'leaky')
    assert 'l.txt:1: phone' in _reason(_run_hook('gh sp', leak, env))


def test_hook_refuses_files_written_out_of_sight(leak):
    for cmd in (
        'cat <<< "$(cat leak.md)" > nb.md && gh pr comment 1 --body-file nb.md',
        "cat <<'EOF' < leak.md > nb.md\nEOF\ngh pr comment 1 --body-file nb.md",
        'printf "%s" "$X" > nb.md && gh pr comment 1 --body-file nb.md',
        'echo -e "a\\x40b" > nb.md && gh pr comment 1 --body-file nb.md',
        'cp leak.md nb.md && gh pr comment 1 --body-file nb.md',
        'mv leak.md nb.md && gh pr comment 1 --body-file nb.md',
        'cat leak.md | tee nb.md && gh pr comment 1 --body-file nb.md',
        '{ cat leak.md; } > nb.md && gh pr comment 1 --body-file nb.md',
        '( cat leak.md ) > nb.md && gh pr comment 1 --body-file nb.md',
        "cat <<'EOF' >> leak.md\nmore\nEOF\ngh pr comment 1 --body-file leak.md",
    ):
        assert _decision(_run_hook(cmd, leak)) == 'deny', cmd
    for cmd in (
        "cat > nb.md <<'EOF'\nfine\nEOF\ngh pr comment 1 --body-file nb.md",
        'echo fine > nb.md && gh pr comment 1 -F nb.md',
    ):
        assert _run_hook(cmd, leak) == {}, cmd


def test_hook_resolves_names_and_directories_like_the_shell(staged_pii, tmp_path):
    repo = staged_pii
    for cmd in (
        'GIT=git; $GIT commit -m x',
        '$(which git) commit -m x',
        '"$(command -v git)" commit -m x',
        'env -S "git commit -m x"',
        'g\\it commit -m x',
        "'g'it commit -m x",
        "gi''t commit -m x",
        'g\\\nit commit -m x',
        "$'\\x67it' commit -m x",
        "$'\\147it' commit -m x",
        'echo "$(case a in a) :;; esac; git commit -m x)"',
        'timeout 60 bash -c "git commit -m x"',
        'env sh -c "git commit -m x"',
        'nohup bash -c "git commit -m x"',
        'sudo -u me sh -c "git commit -m x"',
        'command bash -c "git commit -m x"',
        "timeout 60 bash <<'EOF'\ngit commit -m x\nEOF",
        'fish -c "git commit -m x"',
        'git stage a.txt && git commit -m x',
        'bash -c "cd /" && git commit -m x',
        'cd / | cat && git commit -m x',
    ):
        assert 'a.txt:1: email' in _reason(_run_hook(cmd, repo)), cmd
    other = tmp_path / 'other'
    subprocess.run(['git', 'init', '-q', other], check=True)
    (other / 'o.txt').write_text(f'{FAKE_PHONE}\n')
    _git(other, 'add', 'o.txt')
    assert 'o.txt:1: phone' in _reason(_run_hook(f'cd {other} && git -C "$PWD" commit -m x', repo))
    for cmd in (
        '$NOT_SET commit -m x && git status',
        'echo a.txt | /usr/bin/xargs git add && git commit -m x',
        'xargs sh -c "git commit -m x"',
        'find . -name a.txt -exec git add {} + && git commit -m x',
        'git -c alias.p=commit p -m x',
        'git -c remote.origin.push=refs/heads/x push',
        'GIT_CONFIG_COUNT=1 git commit -m x',
        'for TERM in x; do gh pr comment 1 --body "$TERM"; done',
        'B=fine; B+="$(cat a.txt)"; gh pr comment 1 --body "$B"',
        'read B < a.txt; gh pr comment 1 --body "$B"',
        'printf -v B x; gh pr comment 1 --body "$B"',
    ):
        assert 'could not run' in _reason(_run_hook(cmd, repo)), cmd


def test_hook_push_refspecs_and_tags(leak):
    _git(leak, 'checkout', '-q', 'leaky')
    _git(leak, 'branch', '-q', '-f', 'master', 'leaky')
    _git(leak, 'checkout', '-q', 'master')
    for cmd in ('git push origin :', 'git push origin +:', 'git push --mirror', 'git push -u origin master'):
        assert 'l.txt:1: phone' in _reason(_run_hook(cmd, leak)), cmd
    assert 'does not exist yet' in _reason(_run_hook('git push origin nothing-here', leak))


def test_hook_skips_tag_messages_the_remote_already_has(repo):
    _git(repo, 'tag', '-a', 'v1', '-m', f'old note {FAKE_EMAIL}')
    subprocess.run(['git', '-C', repo, 'push', '-q', 'origin', 'v1'], check=True)
    assert _run_hook('git push --tags', repo) == {}
    _git(repo, 'tag', '-a', 'v2', '-m', f'new note {FAKE_EMAIL}')
    assert '<tag v2 message>' in _reason(_run_hook('git push --tags', repo))


def test_hook_scans_gh_repo_and_pr_with_repo_flag_anywhere(leak):
    _git(leak, 'checkout', '-q', 'leaky')
    for cmd in ('gh pr -R o/r create --title t --body ok', 'gh pr create -R o/r --title t --body ok'):
        assert 'l.txt:1: phone' in _reason(_run_hook(cmd, leak)), cmd


def test_hook_caps_subshell_depth_quickly(repo):
    import time

    start = time.monotonic()
    out = _run_hook('(' * 4000 + 'git status' + ')' * 4000, repo)
    assert 'could not run' in _reason(out)
    assert time.monotonic() - start < 5


def test_hook_ignores_other_tools_and_blocks_a_crash(repo, tmp_path):
    payload = json.dumps({'tool_name': 'Read', 'tool_input': {'file_path': 'x'}, 'cwd': str(repo)})
    r = subprocess.run([HOOK_PYTHON, HOOK], input=payload, capture_output=True, text=True, check=False)
    assert r.stdout == ''
    payload = json.dumps({'tool_name': 'Bash', 'tool_input': {'command': 'git push'}, 'cwd': str(tmp_path / 'gone')})
    r = subprocess.run([HOOK_PYTHON, HOOK], input=payload, capture_output=True, text=True, check=False)
    assert json.loads(r.stdout)['hookSpecificOutput']['permissionDecision'] == 'deny'


def test_gh_flag_tables_match_the_installed_gh():
    if shutil.which('gh') is None:
        pytest.skip('gh is not installed')
    r = subprocess.run(
        [sys.executable, Path(__file__).parent / 'gh_flags.py', '--check'], capture_output=True, text=True, check=False
    )
    assert r.returncode == 0, r.stdout + r.stderr


def test_hook_settings_block_on_a_timeout_or_crash():
    settings = json.loads((Path(__file__).parents[1] / 'settings.json').read_text())
    (hook,) = settings['hooks']['PreToolUse'][0]['hooks']
    assert hook['onFailure'] == 'block'


def test_hook_follows_an_alias_chain_and_shell_aliases(staged_pii):
    _git(staged_pii, 'config', 'alias.c1', 'c2 -q')
    _git(staged_pii, 'config', 'alias.c2', 'commit')
    _git(staged_pii, 'config', 'alias.sc', '!git commit')
    for cmd in ('git c1 -m x', 'git sc -m x'):
        assert 'a.txt:1: email' in _reason(_run_hook(cmd, staged_pii)), cmd


# --- round 4 -----------------------------------------------------------------------------------------------------


def test_hook_refuses_writes_that_copy_a_file_before_a_publish(leak):
    for cmd in (
        'cat leak.md >& nb.md && gh pr comment 1 --body-file nb.md',
        'sort -o nb.md leak.md && gh pr comment 1 --body-file nb.md',
        'uniq leak.md nb.md && gh pr comment 1 --body-file nb.md',
        "sed -n 'w nb.md' leak.md && gh pr comment 1 --body-file nb.md",
        'git diff --output=nb.md && gh pr comment 1 --body-file nb.md',
        'sort leak.md -o a.txt && git commit -qam x',
    ):
        assert 'could not run' in _reason(_run_hook(cmd, leak)), cmd
    assert _run_hook('git status 2>&1 && git push -u origin master', leak) == {}


def test_hook_refuses_a_git_command_given_as_text(leak):
    for cmd in (
        "trap 'git push origin leaky' EXIT",
        "watch -n 1 'git push origin leaky'",
        "flock f -c 'git push origin leaky'",
        'python3 -c "import os; os.system(\'git push origin leaky\')"',
        "git rebase -x 'git push origin leaky' master",
        "git submodule foreach 'git push'",
        'git submodule foreach git push',
        'trap "$CMD" EXIT && git status',
        "python3 -c \"import subprocess; subprocess.run(['git', 'push', 'origin', 'leaky'])\"",
        "python3 -c \"import subprocess; subprocess.run(['gh', 'pr', 'comment', '1', '--body-file', 'leak.md'])\"",
        "node -e \"require('child_process').execFileSync('git', ['push', 'origin', 'leaky'])\"",
        "python3 - <<'EOF'\nimport os\nos.system('git push origin leaky')\nEOF",
        'python3 <<< "import os; os.system(\'git push origin leaky\')"',
        "uv run python -c \"import subprocess; subprocess.run(['git', 'push'])\"",
        'git -c core.pager="git push origin leaky" log',
    ):
        assert 'could not run' in _reason(_run_hook(cmd, leak)), cmd
    for cmd in (
        'grep -n "git push" leak.md',
        "sed -n '/git push/p' leak.md",
        "awk '/git push/' leak.md",
        'echo leak.md | xargs grep "git push"',
        'uv run pytest -k "gh pr"',
        'python3 -c "print(\'git is a tool\')" && git status',
        'echo "run git push next"',
        'make install-git-hooks',
    ):
        assert _run_hook(cmd, leak) == {}, cmd


def test_hook_reads_help_only_when_it_is_the_whole_argument_list(leak):
    assert 'leak.md:1: email' in _reason(_run_hook('gh issue create --title -h --body-file leak.md', leak))
    assert 'l.txt:1: phone' in _reason(_run_hook('git push -o -h origin leaky', leak))
    for cmd in ('git push -h', 'git commit --help', 'gh pr create -h', 'gh pr --help', 'gh --help'):
        assert _run_hook(cmd, leak) == {}, cmd


def test_hook_refuses_git_commands_it_cannot_follow(leak):
    for i in range(10):
        _git(leak, 'config', f'alias.a{i}', f'a{i + 1}')
    for cmd in (
        'GIT_CONFIG_COUNT=1 GIT_CONFIG_KEY_0=alias.p GIT_CONFIG_VALUE_0=push git p origin leaky',
        'X=push git --config-env=alias.p=X p origin leaky',
        'git -c core.hooksPath=/tmp commit -m x',
        'git send-pack ../r.git leaky',
        'git a0 origin leaky',
        'git "$(echo push)" origin leaky',
        '/usr/bin/gi[t] push origin leaky',
        'g?t push origin leaky',
    ):
        assert 'could not run' in _reason(_run_hook(cmd, leak)), cmd
    assert 'l.txt:1: phone' in _reason(_run_hook('git-push origin leaky', leak))


def test_hook_resolves_the_words_that_pick_the_command(leak):
    for cmd in ('P=push; git $P origin leaky', 'OPTS=; git $OPTS push origin leaky', 'S="push origin"; git $S leaky'):
        assert 'l.txt:1: phone' in _reason(_run_hook(cmd, leak)), cmd
    assert 'leak.md:1: email' in _reason(_run_hook('G=pr; gh $G comment 1 --body-file leak.md', leak))


def test_hook_aliases_only_refs_the_line_creates(leak):
    for cmd in ('git checkout -b leaky; git push origin leaky', 'git branch leaky; git push origin leaky'):
        assert _decision(_run_hook(cmd, leak)) == 'deny', cmd
    assert 'leak.md:1: email' in _reason(_run_hook('git tag -a v9 -m "$(cat leak.md)" && git push origin v9', leak))
    assert 'leak.md:1: email' in _reason(_run_hook('git tag -a v9 -F leak.md && git push origin v9', leak))
    assert 'could not run' in _reason(_run_hook('git tag -a v9 -m "$M" && git push origin v9', leak))
    assert _run_hook('git tag -a v9 -m "Release 9" && git push origin v9', leak) == {}


def test_hook_scans_every_git_add_a_commit_follows(leak):
    _git(leak, 'config', 'alias.ci', 'commit')
    for cmd in ('git add leak.md && git ci -m x', "git add leak.md && git c''ommit -m x"):
        assert 'leak.md:1: email' in _reason(_run_hook(cmd, leak)), cmd
    (leak / '.gitignore').write_text('notes/\n')
    (leak / 'notes').mkdir()
    (leak / 'notes' / 'n.md').write_text(f'{FAKE_EMAIL}\n')
    assert 'n.md:1: email' in _reason(_run_hook('git add -f notes/n.md && git commit -m x', leak))
    assert _run_hook('git add leak.md', leak) == {}  # staging alone publishes nothing


def test_hook_resolves_gh_built_in_aliases(leak):
    _git(leak, 'checkout', '-q', 'leaky')
    assert 'l.txt:1: phone' in _reason(_run_hook('gh pr new --fill', leak))
    assert 'leak.md:1: email' in _reason(_run_hook('gh issue new --title t --body-file leak.md', leak))


def test_hook_scans_text_as_the_shell_builds_it(leak):
    a, b = FAKE_EMAIL[:4], FAKE_EMAIL[4:]
    escaped = ''.join(f'\\x{ord(c):02x}' for c in b)
    for cmd in (
        f"gh pr comment 1 --body '{a}''{b}'",
        f"gh pr comment 1 --body $'{a}{escaped}'",
        f'echo {a}{{{b},}} > nb.md && gh pr comment 1 --body-file nb.md',
        f'cat > nb.md <<EOF\n{a}\\\n{b}\nEOF\ngh pr comment 1 --body-file nb.md',
        f"git commit --allow-empty -m '{a}''{b}'",
    ):
        assert 'as the shell reads it' in _reason(_run_hook(cmd, leak)), cmd


def test_hook_tracks_variables_the_shell_sets_on_the_side(leak):
    (leak / 's.sh').write_text('B=x\n')
    for cmd in (
        'B=; : ${B:=$(cat leak.md)}; gh pr comment 1 --body "$B"',
        'B=x; print -v B y; gh pr comment 1 --body "$B"',
        'B=x; source ./s.sh; gh pr comment 1 --body "$B"',
        'true | cd /tmp; git push',
    ):
        assert 'could not run' in _reason(_run_hook(cmd, leak)), cmd


def test_hook_scans_authors_and_gh_positionals(leak, tmp_path):
    out = _run_hook('git commit --allow-empty -m x --author="$(cat leak.md) <t@example.org>"', leak)
    assert 'leak.md:1: email' in _reason(out)
    assert 'leak.md:1: email' in _reason(_run_hook('gh label create "$(cat leak.md)"', leak))
    assert _run_hook('gh pr comment "$PR" --body fine', leak) == {}
    hook = _hook_with_denylist(tmp_path, 'acmeco')
    _git(leak, '-c', 'user.name=Acmeco Ltd', '-c', 'user.email=ops@acmeco.example.org', 'commit', '-q',
         '--allow-empty', '-m', 'x')  # fmt: skip
    reason = _reason(_run_hook('git push origin master', leak, hook=hook))
    assert '<commit messages>' in reason
    assert '<commit authors>' in reason


def _hook_with_denylist(tmp_path: Path, term: str) -> Path:
    """A copy of the hook whose .claude/ holds a denylist, as the hook reads it from beside itself."""
    tools = tmp_path / 'hookcopy' / '.claude' / 'tools'
    tools.mkdir(parents=True)
    for name in ('pii_guard_hook.py', 'pii_guard.py', 'pii_scan.py', 'gh_flags.json'):
        (tools / name).write_text((HOOK.parent / name).read_text())
    (tools.parent / 'pii-denylist.txt').write_text(term + '\n')
    return tools / 'pii_guard_hook.py'


def test_hook_reads_the_denylist_beside_it_from_a_subdirectory(leak, tmp_path):
    hook = _hook_with_denylist(tmp_path, 'acmeco')
    (leak / 'sub').mkdir()
    assert 'denylist' in _reason(_run_hook('gh pr comment 1 --body "Acmeco notes"', leak / 'sub', hook=hook))


def test_hook_allows_writes_that_publish_nothing(leak):
    for cmd in (
        'git diff > "$TMPDIR/x.patch"',
        'for f in a.txt; do git show HEAD:$f > "$TMPDIR/out-$f"; done',
        'git mv a.txt b.txt && git commit -m "Rename a to b"',
    ):
        assert _run_hook(cmd, leak) == {}, cmd


def test_scan_skips_only_real_images(repo):
    (repo / 'nul.png').write_bytes(f'{FAKE_EMAIL}\n\x00\n'.encode())
    (repo / 'wide.png').write_bytes(f'{FAKE_EMAIL}\n'.encode('utf-16'))
    (repo / 'real.png').write_bytes(b'\x89PNG\r\n\x1a\n\x00\x00\x00\rIHDR' + FAKE_EMAIL.encode())
    _git(repo, 'add', '.')
    reason = _reason(_run_hook('git commit -m x', repo))
    assert 'nul.png:1: email' in reason
    assert 'wide.png:1: email' in reason
    assert 'real.png' not in reason


def test_hostname_rule_is_linear_on_long_lines():
    import time

    start = time.monotonic()
    pii_scan.scan_line('a-' * 40000)
    pii_scan.scan_line('a.' * 40000)
    assert time.monotonic() - start < 1
    assert pii_scan.scan_line('db at foo' + '.onrender.com') == [('hostname', '')]


def test_hook_branches_that_deny_with_a_hit(leak):
    (leak / 'wide.md').write_bytes(f'{FAKE_EMAIL}\n'.encode('utf-16'))
    cases = {
        'gh pr comment 1 --body-file wide.md': 'wide.md',
        'gh pr comment 1 --body "$(< leak.md)"': 'leak.md:1: email',
        'F=leak.md; git add $F && git commit -m x': 'leak.md:1: email',
        'git push origin "$B"': 'l.txt:1: phone',
        "git push origin 'refs/heads/*'": 'l.txt:1: phone',
        'case a in a) gh pr comment 1 --body-file leak.md;; esac': 'leak.md:1: email',
    }
    for cmd, expected in cases.items():
        assert expected in _reason(_run_hook(cmd, leak)), cmd


def test_hook_branches_that_cannot_run(leak):
    (leak / 'bad.json').write_text('{"encoding": "base64", "content": "!!!"}')
    for cmd in (
        'gh pr comment 1 --body "$1"',
        'echo ' + '"$(' * 20 + 'x' + ')"' * 20 + ' && git status',
        'cat leak.md 1<> nb.md && gh pr comment 1 --body-file nb.md',
        'cat leak.md >| nb.md && gh pr comment 1 --body-file nb.md',
        'cat leak.md &> nb.md && gh pr comment 1 --body-file nb.md',
        'cat leak.md > nb.md; echo more >> nb.md; gh pr comment 1 --body-file nb.md',
        'gh api repos/o/r/git/blobs --input bad.json',
        'cd "$X" && gh pr comment 1 --body-file leak.md',
        'cd "$X" && gh pr comment 1 --body hi',
        'B=x; unset B; gh pr comment 1 --body "$B"',
        'echo a | xargs ls && git push',
        'mycmd git status && git push',
        'env -S "$X" && git status',
        'bash <<< "$X" && git status',
        'bash < s.sh && git push',
        'git --git-dir=x push',
    ):
        assert 'could not run' in _reason(_run_hook(cmd, leak)), cmd


def test_hook_branches_that_allow(leak):
    for cmd in (
        'cat > nb.md <<-EOF\n\tfine\n\tEOF\ngh pr comment 1 --body-file nb.md',
        'cat leak.md > nb.md; echo fine > nb.md; gh pr comment 1 --body-file nb.md',
        'git status <&0 && git push -u origin master',
        'echo $ && git push -u origin master',
        'git push -u origin master # a comment',
        'E=; $E && git push -u origin master',
        'git status && bash -c',
        'git config --get user.name && git remote -v && git stash list && git push -u origin master',
        'git worktree list && git branch && git branch --show-current && git push -u origin master',
        'git push origin :old-branch',
    ):
        assert _run_hook(cmd, leak) == {}, cmd


def test_hook_scans_every_tag_when_the_remote_does_not_answer(repo):
    _git(repo, 'tag', '-a', 'v1', '-m', f'note {FAKE_EMAIL}')
    _git(repo, 'config', 'protocol.ext.allow', 'always')
    _git(repo, 'remote', 'add', 'slow', 'ext::sh -c sleep% 30')
    assert '<tag v1 message>' in _reason(_run_hook('git push slow --tags', repo))


def test_hook_denies_input_that_is_not_an_object(repo):
    r = subprocess.run([HOOK_PYTHON, HOOK], input='[]', capture_output=True, text=True, check=False)
    assert json.loads(r.stdout)['hookSpecificOutput']['permissionDecision'] == 'deny'


# --- round 5 -----------------------------------------------------------------------------------------------------


def test_hook_scans_tags_made_in_the_line_and_sent_by_pattern(leak):
    for cmd in (
        'git tag -a v9 -F leak.md && git push --follow-tags origin master',
        'git tag -a v9 -m "$(cat leak.md)" && git push --tags origin',
    ):
        assert 'leak.md:1: email' in _reason(_run_hook(cmd, leak)), cmd
    assert 'could not run' in _reason(_run_hook('git tag -a v9 -m "$NOTES" && git push --tags origin', leak))


def test_hook_refuses_a_seen_file_changed_later_in_the_line(leak):
    head = "cat > nb.md <<'EOF'\nPLACEHOLDER\nEOF\n"
    for tail in (
        'cat leak.md | tee -a nb.md && gh pr comment 1 --body-file nb.md',
        'sed -i "" "s|PLACEHOLDER|x|" nb.md && gh pr comment 1 --body-file nb.md',
        'cp leak.md nb.md && gh pr comment 1 --body-file nb.md',
    ):
        assert 'could not run' in _reason(_run_hook(head + tail, leak)), tail


def test_hook_does_not_trust_a_cd_that_may_not_run(leak):
    for cmd in (
        'cd /nowhere 2>/dev/null || cd .; git push origin master',
        'if true; then cd /tmp; fi; git push origin master',
        'cd /nowhere; git push origin master',
    ):
        assert 'could not run' in _reason(_run_hook(cmd, leak)), cmd
    assert _run_hook('cd . && git push -u origin master', leak) == {}


def test_hook_reads_push_config_and_release_notes_from_tags(leak):
    _git(leak, 'tag', '-a', 'v1', '-m', f'note {FAKE_EMAIL}')
    assert '<tag v1 message>' in _reason(_run_hook('gh release create v1 --notes-from-tag', leak))
    _git(leak, 'config', 'push.followTags', 'true')
    assert '<tag v1 message>' in _reason(_run_hook('git push origin master', leak))


def test_hook_scans_text_joined_from_a_variable(leak):
    domain = FAKE_EMAIL.split(AT)[1]
    out = _run_hook(f'D={domain}; gh pr comment 1 --body "person{AT}$D"', leak)
    assert 'as the shell reads it' in _reason(out)


def test_hook_allows_deletes_reads_and_flag_values(leak):
    _git(leak, 'branch', 'gone')
    _git(leak, 'tag', 'old')
    for cmd in (
        'git branch -D gone && git push origin --delete gone',
        'git tag -d old && git push origin :refs/tags/old',
        'git -C "$WT" status',
        'gh -R "$REPO" pr view 1',
        'git merge-tree --write-tree master master && git show-index < /dev/null; git status',
    ):
        assert _run_hook(cmd, leak) == {}, cmd
    assert 'could not run' in _reason(_run_hook('git mv -f a.txt b.txt && gh pr comment 1 --body-file b.txt', leak))


def test_hook_stays_fast_on_json_bodies_braces_and_globs(leak):
    import time

    finding = '{' + ', '.join(f'"k{i}": "v{i}"' for i in range(12)) + '}'
    body = '[' + ', '.join([finding] * 5) + ']'
    cases = (
        f'gh pr comment 1 --body "$(cat <<\'EOF\'\n{body}\nEOF\n)"',
        f"gh api repos/o/r/issues/1/comments -f body='{body}'",
        "git commit --allow-empty -m \"$(cat <<'EOF'\n{" + 'word, ' * 40000 + '\nEOF\n)"',
        "cat > f.txt <<'EOF'\n" + '[' * 40000 + '\nEOF',
    )
    for cmd in cases:
        start = time.monotonic()
        assert _decision(_run_hook(cmd, leak)) != 'deny', cmd[:60]
        assert time.monotonic() - start < 5, cmd[:60]


def test_scan_skips_a_changed_image(repo):
    png = b'\x89PNG\r\n\x1a\n\x00\x00\x00\rIHDR\n'
    pixels = bytes(range(128, 256)) * 2 + b'\n'  # image data: bytes that are not UTF-8
    (repo / 'shot.png').write_bytes(png + pixels * 3)
    _git(repo, 'add', 'shot.png')
    _git(repo, 'commit', '-qm', 'shot')
    (repo / 'shot.png').write_bytes(png + pixels * 3 + bytes(range(128, 256)) + FAKE_EMAIL.encode() + b'\n')
    _git(repo, 'add', 'shot.png')
    assert 'shot.png' not in _reason(_run_hook('git commit -m x', repo))
    # a UTF-16 text file named .png, changed past its first line, is still scanned
    (repo / 'notes.png').write_bytes('line one\n'.encode('utf-16'))
    _git(repo, 'add', 'notes.png')
    _git(repo, 'commit', '-qm', 'notes')
    (repo / 'notes.png').write_bytes(f'line one\nmail {FAKE_EMAIL}\n'.encode('utf-16'))
    _git(repo, 'add', 'notes.png')
    assert 'notes.png' in _reason(_run_hook('git commit -m x', repo))


def test_hook_scans_what_push_config_and_refspec_patterns_send(leak):
    _git(leak, 'tag', '-a', 'v1', '-m', f'note {FAKE_EMAIL}')
    assert '<tag v1 message>' in _reason(_run_hook("git push origin 'refs/tags/*'", leak))
    assert 'l.txt:1: phone' in _reason(_run_hook('git push origin :', leak))
    _git(leak, 'config', 'remote.origin.mirror', 'true')
    assert 'l.txt:1: phone' in _reason(_run_hook('git push origin', leak))
    _git(leak, 'config', '--unset', 'remote.origin.mirror')
    _git(leak, 'config', 'remote.origin.push', 'refs/heads/leaky')
    assert 'l.txt:1: phone' in _reason(_run_hook('git push origin', leak))
    _git(leak, 'config', '--unset', 'remote.origin.push')
    _git(leak, 'config', 'push.default', 'matching')
    assert 'l.txt:1: phone' in _reason(_run_hook('git push origin', leak))


def test_hook_scans_a_release_from_a_tag_made_in_the_line(leak):
    reason = _reason(_run_hook('git tag -a v9 -F leak.md && gh release create v9 --notes-from-tag', leak))
    assert 'leak.md:1: email' in reason
    assert 'could not run' in _reason(_run_hook('git tag -a v9 -m "$N" && gh release create v9 --notes-from-tag', leak))


def test_hook_parser_and_scanner_edges(leak, tmp_path):
    (leak / 'list.json').write_text('["not a blob"]')
    for cmd in (
        'git commit --allow-empty -m "say \\"hi\\" \\$5 \\\\ \\\nnext"',
        'case "$x" in a) git status;; b|c) git status;; esac',
        'gh api repos/o/r/git/blobs --input list.json',
        'echo a | xargs git log && git status',
    ):
        assert _run_hook(cmd, leak) == {}, cmd
    assert 'leak.md:1: email' in _reason(_run_hook('gh pr comment 1 --body "$(cat < leak.md)"', leak))
    for cmd in (
        'echo /tmp | cd; gh pr comment 1 --body-file leak.md',
        'echo ' + '$(echo ' * 20 + 'x' + ')' * 20 + ' && git status',
    ):
        assert 'could not run' in _reason(_run_hook(cmd, leak)), cmd[:40]
    hook = _hook_with_denylist(tmp_path, 'acmeco')
    (hook.parent / 'gh_flags.json').write_text('{')
    assert 'gh_flags.json' in _reason(_run_hook('gh pr comment 1 --body fine', leak, hook=hook))


# --- round 6 -----------------------------------------------------------------------------------------------------


def test_hook_refuses_interpreter_programs_that_start_git(leak):
    for cmd in (
        "cat <<'EOF' | python3 -\nimport subprocess\nsubprocess.run(['git', 'push', 'origin', 'leaky'])\nEOF",
        'echo "import os; os.system(\'git push origin leaky\')" | python3',
        'perl -e \'system "git push origin leaky"\'',
        "ruby -e '`git push origin leaky`'",
        'php -r \'shell_exec("git push origin leaky");\'',
        'bun -e \'Bun.spawn(["git", "push"])\'',
        'deno eval \'new Deno.Command("git", {args: ["push"]}).outputSync()\'',
        "python3 -c \"import subprocess; subprocess.run(['/usr/bin/git', 'push'])\"",
        'awk \'BEGIN { system("git push origin leaky") }\'',
        "man -P 'git push origin leaky' git",
        'watch -n 1 echo "x; git push origin leaky"',
        "flock f -c 'gh -R o/r pr comment 1 --body-file leak.md'",
        "trap 'gh --repo o/r issue create -F leak.md' EXIT",
        "GIT_PAGER='git push origin leaky' git log",
    ):
        assert 'could not run' in _reason(_run_hook(cmd, leak)), cmd
    for cmd in (
        'gh issue create --label node --title t --body "use subprocess to call git"',
        'T=/tmp/x; trap "rm -rf $T" EXIT; git status',
        'GIT_EDITOR=true git status',
        'git worktree add ../git leaky',
    ):
        assert _run_hook(cmd, leak) == {}, cmd


def test_hook_resolves_git_config_values_from_variables(leak):
    for cmd in (
        'X=remote.origin.push=refs/heads/leaky; git -c "$X" push origin',
        'git -c "$X" push origin',
        'git --config-env "$X" push origin',
        'git -c "$(cat cfg)" push origin',
    ):
        assert 'could not run' in _reason(_run_hook(cmd, leak)), cmd
    assert _run_hook('X=user.name=Sarah; git -c "$X" status', leak) == {}


def test_hook_scans_the_commits_a_tag_made_in_the_line_points_at(leak):
    _git(leak, 'checkout', '-q', 'leaky')
    assert 'l.txt:1: phone' in _reason(_run_hook('git tag v9 && git push origin --tags', leak))
    _git(leak, 'checkout', '-q', 'master')
    assert 'leak.md:1: email' in _reason(_run_hook("git tag -a v9 -F leak.md && git push origin 'refs/tags/*'", leak))


def test_hook_does_not_trust_a_cd_in_a_branch_or_an_and_chain(leak):
    for cmd in (
        'if false; then echo a; cd ..; fi; git push origin leaky',
        'false && cd ..; git push origin leaky',
        'case "$X" in y) cd ..;; esac; git push origin leaky',
        '[ -n "$X" ] && cd ..; git push origin leaky',
        'for d in a; do echo "$d"; cd ..; done; git push origin leaky',
    ):
        assert 'could not run' in _reason(_run_hook(cmd, leak)), cmd
    assert _run_hook('git status && cd . && git push origin master', leak) == {}


def test_hook_matches_tags_and_config_across_directories(leak):
    (leak / 'sub').mkdir()
    cmd = 'git tag -a v9 -F ../leak.md && git -C .. push --follow-tags origin master'
    assert 'leak.md:1: email' in _reason(_run_hook(cmd, leak / 'sub'))
    cmd = 'git tag -a v9 -F leak.md && cd sub && gh release create v9 --notes-from-tag'
    assert 'leak.md:1: email' in _reason(_run_hook(cmd, leak))
    cmd = 'T=v9; git tag -a v9 -F leak.md && gh release create "$T" --notes-from-tag'
    assert 'leak.md:1: email' in _reason(_run_hook(cmd, leak))
    assert 'could not run' in _reason(_run_hook('gh release create "$TAG" --notes-from-tag', leak))
    _git(leak, 'tag', '-a', 'v1', '-m', f'note {FAKE_EMAIL}')
    _git(leak, 'config', 'push.followTags', 'yes')
    assert '<tag v1 message>' in _reason(_run_hook('git push origin master', leak))


def test_scan_reads_the_denylist_beside_it_from_any_directory(tmp_path):
    hook = _hook_with_denylist(tmp_path, 'acmeco')
    note = tmp_path / 'note.md'
    note.write_text('Acmeco notes\n')
    for cwd in (tmp_path, hook.parent):
        r = subprocess.run(
            [sys.executable, hook.parent / 'pii_scan.py', '--text', note],
            cwd=cwd, capture_output=True, text=True, check=False,
        )  # fmt: skip
        assert r.returncode == 1, (cwd, r.stdout, r.stderr)


def test_hook_stays_fast_on_many_globs_and_brace_messages(leak):
    import time

    for cmd in (
        "cat > f.py <<'EOF'\n" + 'row[i]\n' * 100000 + 'EOF',
        "git commit --allow-empty -m \"$(cat <<'EOF'\n" + 'pick {a, b} here\n' * 10000 + 'EOF\n)"',
    ):
        start = time.monotonic()
        assert _decision(_run_hook(cmd, leak)) != 'deny', cmd[:40]
        assert time.monotonic() - start < 3, cmd[:40]


def test_hook_blocks_when_the_scanner_is_missing_or_crashes(leak, tmp_path):
    hook = _hook_with_denylist(tmp_path, 'acmeco')
    (hook.parent / 'pii_guard.py').write_text("def check(*args):\n    raise RuntimeError('boom')\n")
    assert 'the scan crashed (RuntimeError: boom)' in _reason(_run_hook('git status', leak, hook=hook))
    (hook.parent / 'pii_guard.py').unlink()
    assert 'the scanner did not load' in _reason(_run_hook('git status', leak, hook=hook))


def test_hook_parses_a_command_with_a_long_glob(leak):
    assert _run_hook('ls ' + 'a*' * 40 + ' || true', leak) == {}


def test_hook_allows_interpreter_programs_that_only_name_git(leak):
    for cmd in (
        "python3 - <<'PY'\nnote = 'Run `git push` after the system check; exec and spawn are words here'\nPY",
        "python3 - <<'PY'\ns = '| \"git push\" | refused |'\nPY",
        'node -e "console.log(\'git push is a command\')"',
    ):
        assert _run_hook(cmd + '\ngit status', leak) == {}, cmd
    assert 'could not run' in _reason(_run_hook("perl -e 'print qx(git push origin leaky)'", leak))


# --- round 7 -----------------------------------------------------------------------------------------------------


def test_hook_allows_searches_past_wrappers_and_find_exec(leak):
    for cmd in (
        'find . -name \'*.md\' -exec grep -l "git push" {} +',
        'timeout 10 grep -rn "git push" .',
        'nice grep -rn "gh pr create" .',
        'env LC_ALL=C grep -rn "git push" .',
        'case y in y) echo y;; esac; cd . && git push origin master',
    ):
        assert _run_hook(cmd, leak) == {}, cmd


def test_hook_refuses_more_ways_an_interpreter_or_variable_starts_git(leak):
    for cmd in (
        "perl -e 'print qx{git push origin leaky}'",
        "ruby -e 'puts %x{git push origin leaky}'",
        "ruby -e 'puts %x(git push origin leaky)'",
        'perl -e \'open(F, "git push origin leaky |"); print <F>\'',
        'awk \'BEGIN { "git push origin leaky" | getline x }\'',
        "python3 -c \"__import__('subprocess').run(['git', 'push'])\"",
        "python3 -c \"import os; os.posix_spawnp('git', ['git', 'push'], {})\"",
        'printf \'%s\' "import os; os.sys" "tem(\'git push origin leaky\')" | python3',
        "export GIT_EDITOR='git push origin leaky; true'; git commit --amend",
        "env GIT_EDITOR='git push origin leaky; true' git commit --amend",
        'GIT_EDITOR="$E" git commit --amend',
        "X='git push origin leaky'; trap 'eval \"$X\"' EXIT; git status",
    ):
        assert 'could not run' in _reason(_run_hook(cmd, leak)), cmd


def test_hook_scans_a_branch_made_from_a_detached_head_and_pushed_by_all(leak):
    _git(leak, 'checkout', '-q', '--detach', 'leaky')
    _git(leak, 'branch', '-qD', 'leaky')
    assert 'l.txt:1: phone' in _reason(_run_hook('git branch newb && git push origin --all', leak))


def test_hook_reads_an_upper_case_git(leak):
    assert 'l.txt:1: phone' in _reason(_run_hook('GIT push origin leaky', leak))


def test_hook_uses_an_absolute_dash_c_and_a_cd_guarded_by_exit(leak):
    (leak / 'sub').mkdir()
    for cmd in (
        f'ls sub && cd sub && pwd; git -C {leak} push origin master',
        'test -d sub && cd sub || exit 1; git push origin master',
    ):
        assert _run_hook(cmd, leak) == {}, cmd


def test_hook_refuses_the_top_of_a_repository_it_cannot_find(tmp_path):
    outside = tmp_path / 'outside'
    outside.mkdir()
    assert 'could not run' in _reason(_run_hook('cd "$(git rev-parse --show-toplevel)" && git push', outside))


# --- round 8 -----------------------------------------------------------------------------------------------------


def test_hook_allows_pipes_into_awk_and_python_c(leak):
    for cmd in (
        """git log --oneline master | awk '{print "| " $1 " |"}'""",
        """git diff --stat | awk '{print "| " $1 " | " $3 " |"}'""",
        """gh pr checks 150 | awk -F'\\t' '{print $1 "|" $2}'""",
        'git diff --name-only | grep \'\\.py$\' | python3 -c "import subprocess, sys; print(sys.stdin.read())"',
        'git grep -n "os.system(" | python3 -c "import sys; print(1)"',
        'python3 -c "import subprocess, sys; print(sys.argv)" "$(git rev-parse HEAD)"',
        "awk '/git|gh/ {print}' leak.md",
        "trap 'rm -rf .' EXIT; git status",
        "trap -- 'rm -f notes.txt' EXIT; git status",
        'timeout -s KILL 10 grep -rn "git push" .',
        'sudo -u nobody grep -rn "git push" .',
        "python3 - <<'PY'\nnote = 'On the operating system (macOS), run `git push` by hand'\nPY\ngit status",
        'X+=a; git status',
        'nice && git status',
    ):
        assert _run_hook(cmd, leak) == {}, cmd


def test_hook_refuses_round_8_forms(leak):
    for cmd in (
        'false && cd .. || echo missing && git push origin leaky',
        'false && cd .. || git push origin leaky',
        'false && cd .. || (exit 1); git push origin leaky',
        'false && cd .. && (true); git push origin leaky',
        "timeout 5 man -P 'git push origin leaky' ls",
        "env MANPAGER='git push origin leaky' man ls",
        "find . -name x -exec man -P 'git push origin leaky' {} +",
        "find . -exec touch {} + -name 'git push origin leaky'",
        'perl -e \'open(F, "|git push origin leaky")\'',
        "X=git; trap '$X push origin leaky' EXIT; git status",
        "trap -- 'git push origin leaky' EXIT; git status",
        '{ echo "import os"; echo "os.system(\'git push origin leaky\')"; } | python3',
        "cat <<'EOF' |\nimport os\nos.system('git push origin leaky')\nEOF\npython3 -",
        'echo "import os; os.system(\'git push origin leaky\')" | (python3 -)',
        "echo \"import os; os.system('git push origin leaky')\" | bash -c 'python3 -'",
        'cd "$U"; git -C sub push origin master',
    ):
        assert 'could not run' in _reason(_run_hook(cmd, leak)), cmd
    assert _run_hook('test -d . && cd . || return; git push origin master', leak) == {}


def test_hook_scans_a_branch_made_from_a_detached_head_and_pushed_by_pattern(leak):
    _git(leak, 'checkout', '-q', '--detach', 'leaky')
    _git(leak, 'branch', '-qD', 'leaky')
    assert 'l.txt:1: phone' in _reason(_run_hook("git branch newb && git push origin 'refs/heads/*'", leak))


# --- round 9 -----------------------------------------------------------------------------------------------------

PLANTED_PUSH = 'git push origin leaky'


def test_hook_refuses_interpreters_that_run_git_from_bundled_flags_or_data(leak):
    for cmd in (
        f'perl -le \'system("{PLANTED_PUSH}")\'',
        f'perl -ne \'system "{PLANTED_PUSH}"\'',
        f'ruby -we \'system "{PLANTED_PUSH}"\'',
        f'python3 -uc "import os; os.system(\'{PLANTED_PUSH}\')"',
        f"node -pe \"require('child_process').execSync('{PLANTED_PUSH}')\"",
        f'php -R \'shell_exec("{PLANTED_PUSH}");\'',
        f'perl -e \'system ("{PLANTED_PUSH}")\'',
        f'perl -e \'open(F, " |{PLANTED_PUSH}")\'',
        f'echo "import os; os.system(\'{PLANTED_PUSH}\')" | python3 /dev/stdin',
        f'python3 <(echo "import os; os.system(\'{PLANTED_PUSH}\')")',
        f"awk '{{system($0)}}' <<< '{PLANTED_PUSH}'",
        f"echo '{PLANTED_PUSH}' | python3 -c 'import os, sys; os.system(sys.stdin.read())'",
        f"echo '{PLANTED_PUSH}' | python3 -c 'import sys; exec(sys.stdin.read())'",
        f"python3 -c 'import subprocess, sys; subprocess.run(sys.argv[1].split())' '{PLANTED_PUSH}'",
        f"command -p sqlite3 notes.db '.system {PLANTED_PUSH}'",
        f"sqlite3 notes.db <<'EOF'\n.system {PLANTED_PUSH}\nEOF",
        f"make -f - <<'EOF'\nall:\n\t{PLANTED_PUSH}\nEOF",
        f"echo 'all:; {PLANTED_PUSH}' | make -f -",
        "X=git; trap 'command $X push origin leaky' EXIT; git status",
        "trap 'command $Y push origin leaky' EXIT; git status",
    ):
        assert 'could not run' in _reason(_run_hook(cmd, leak)), cmd


def test_hook_allows_round_9_commands(leak):
    for cmd in (
        'man git-push',
        'man git-commit | col -b | head -40',
        "cd \"$(git rev-parse --show-toplevel)\" && python3 - <<'EOF'\nimport subprocess\nprint(subprocess.check_output(['ls']))\nEOF",
        "git diff --stat; python3 - <<'EOF'\nimport subprocess\nsubprocess.run(['ruff', 'check'])\nEOF",
        'git commit --allow-empty -m "GIT_EDITOR=git is not used"',
        'git grep -P -e man',
        'git status && cd . && echo "$(date)" && git push origin master',
        'test -d . && cd . || exit 1; git push origin master',
        'gh pr view 150 --json body | python3 -c "import json, subprocess, sys; print(1)"',
        "perl -e'print 1' && git status",
        'python3 -m json.tool notes.json && git status',
        'python3 scripts/report.py && git status',
        "awk -F, -v n=1 '{print $1}' notes.csv && git status",
        'trap -p; trap - EXIT; trap \'rm -f "$T"\' EXIT; git status',
        'timeout -s KILL 10 grep -rn "git push" .',
        "trap 'DONE=1' EXIT; git status",
        "make -f - <<'EOF'\nall:\n\techo built\nEOF\ngit status",
    ):
        assert _run_hook(cmd, leak) == {}, cmd


# --- round 10 ----------------------------------------------------------------------------------------------------

PLANTED_PROGRAM = f"import os; os.system('{PLANTED_PUSH}')"


def test_hook_refuses_text_a_pipeline_writes_into_an_interpreter(leak):
    for cmd in (
        f'git log -1 --format=\'format:import os; os.system("{PLANTED_PUSH}")\' | python3',
        f"git stripspace <<'EOF' | python3\n{PLANTED_PROGRAM}\nEOF",
        f'python3 < <(echo "{PLANTED_PROGRAM}")',
        f'python3 -c "$(echo "{PLANTED_PROGRAM}")" < /dev/null',
        f'python3 -c "$(cat <<\'EOF\'\n{PLANTED_PROGRAM}\nEOF\n)" < /dev/null',
        'python3 -c "import os; os.system(\'$(printf git) push origin leaky\')"',
        f"{{ echo 'import os'; echo 'os.system(\"{PLANTED_PUSH}\")' 2>/dev/null; }} | python3",
        f"(echo 'import os'; echo 'os.system(\"{PLANTED_PUSH}\")') | python3",
        f'for line in \'import os\' \'os.system("{PLANTED_PUSH}")\'; do echo "$line"; done | python3',
        f'if true; then echo "{PLANTED_PROGRAM}"; fi | python3',
        f'echo "{PLANTED_PROGRAM}" | eval \'python3 -\'',
        f"sqlite3 :memory: '.output |{PLANTED_PUSH}' 'select 1;'",
        f"sqlite3 :memory: '.sh {PLANTED_PUSH}'",
        f"echo '.system {PLANTED_PUSH}' | sqlite3 notes.db",
        f"make -f- <<'EOF'\nall:\n\t{PLANTED_PUSH}\nEOF",
        f"timeout 60 make --file=- <<'EOF'\nall:\n\t{PLANTED_PUSH}\nEOF",
        f"echo 'all:; {PLANTED_PUSH}' | gmake -f /dev/fd/0",
        f"perl -e 'system qw({PLANTED_PUSH})'",
        'perl -e \'system {"git"} "git", "push", "origin", "leaky"\'',
        f"env -P /usr/bin MANPAGER='{PLANTED_PUSH}' man ls | cat",
        "X=git; trap 'env -P /usr/bin $X push origin leaky' EXIT; git status",
        f"printf 'true\\n{PLANTED_PUSH}\\n' | bash",
    ):
        assert 'could not run' in _reason(_run_hook(cmd, leak)), cmd


def test_hook_allows_round_10_commands(leak):
    for cmd in (
        'git diff --name-only | python3 -c "import subprocess, sys; print(sys.stdin.read())"',
        'gh pr view 150 --json body | python3 -c "import json, subprocess, sys; print(1)"',
        'git diff --stat | uv run python -c "import subprocess, sys; print(sys.stdin.read())"',
        'trap "kill $PID" EXIT; git status',
        'git status && cd . && (git status) && git push origin master',
        'timeout 1.5 grep -rn "git push" .',
        'timeout 10s grep -rn "git push" .',
        'echo all: | make -f - && git status',
        'sqlite3 notes.db "select count(*) from notes;" && git status',
    ):
        assert _run_hook(cmd, leak) == {}, cmd


# --- round 11: the whole-line rule ----------------------------------------------------------------------------


def test_hook_refuses_a_line_that_runs_an_interpreter_and_names_a_process_and_git(leak):
    # text reaches an interpreter through a pipe, a group, a variable, a function or a redirect; the hook does
    # not follow it, so the whole line counts
    for cmd in (
        f'echo "{PLANTED_PROGRAM}" | {{ true; python3; }}',
        f'echo "{PLANTED_PROGRAM}" | (cd . && python3)',
        f'echo "{PLANTED_PROGRAM}" | case x in x) python3;; esac',
        f'echo "{PLANTED_PROGRAM}" | sh -c \'true; python3\'',
        f'echo "{PLANTED_PROGRAM}" | env -S python3',
        f"bash -c 'python3' <<'EOF'\n{PLANTED_PROGRAM}\nEOF",
        f'eval python3 <<< "{PLANTED_PROGRAM}"',
        f'C="{PLANTED_PROGRAM}"; python3 -c "$C"',
        f'read -r P <<< "{PLANTED_PROGRAM}"; echo "$P" | python3',
        f'f() {{ echo "{PLANTED_PROGRAM}"; }}; f | python3',
        f'exec 3<<<"{PLANTED_PROGRAM}"; python3 <&3',
        f'echo "{PLANTED_PROGRAM}" | python3 < /dev/stdin',
        f'echo "{PLANTED_PROGRAM}" > >(python3)',
        f'echo "{PLANTED_PROGRAM}" | while read -r line; do python3 -c "$line"; done',
        f'git commit --allow-empty -m "{PLANTED_PROGRAM}" && git log -1 --format=%B | python3',
        f"printf 'all:\\n\\t{PLANTED_PUSH}\\n' | make --file=-",
        "echo 'all: ; $(G) push origin leaky' | make -f - all G=git",
        f"printf '.shell\\t{PLANTED_PUSH}' | sqlite3",
        "printf 'g\\151t push origin leaky' | bash",
        f"printf 'all:\\n\\t{PLANTED_PUSH}\\n' | make --makefile=-",
        # the accepted cost: text that names a process and git, in a line that runs an interpreter
        'git commit --allow-empty -m "Stop using subprocess.run for git calls" && git log -1 | python3 -c "print(1)"',
        "echo 'checking git hooks'; python3 -c 'import subprocess; subprocess.run([\"ls\"])'",
        'rg -l "gh pr" .claude | python3 -c "import subprocess; subprocess.run([\'ls\'])"',
    ):
        assert 'could not run' in _reason(_run_hook(cmd, leak)), cmd


def test_hook_allows_interpreters_when_the_line_names_no_process_and_git(leak):
    for cmd in (
        'git log --grep \'fix\' --oneline | python3 -c "import subprocess; print(1)"',
        'sqlite3 :memory: "select \'run git push later\'" && git status',
        'git status && git log -1 --oneline && python3 -m pytest --version',
        "uv run python - <<'EOF'\nimport json\nprint(json.dumps({'a': 1}))\nEOF\ngit status",
        'gh pr view 150 --json body -q .body | jq -r .',
    ):
        assert _run_hook(cmd, leak) == {}, cmd


# --- round 12 ----------------------------------------------------------------------------------------------------


def test_hook_refuses_git_spelled_after_a_separator_or_an_escape(leak):
    for cmd in (
        'python3 -c \'import os; os.system("true;git push -q origin leaky")\'',
        'python3 -c \'import os; os.system("true&&git push -q origin leaky")\'',
        'perl -e \'system("\\\\git push origin leaky")\'',
        "node -e \"require('child_process').execSync('/usr/libexec/git-core/git-push origin leaky')\"",
        "printf 'all:\\n\\t@git push origin leaky\\n' | make -f -",
        "printf 'all:\\n\\t-git push origin leaky\\n' | make -f /dev/stdin",
        'printf \'import os; os.system("g\\151t push origin leaky")\' | python3',
        'printf \'import os; os.system("g\\x69t push origin leaky")\' | python3',
        f"sqlite3 :memory: '.sy {PLANTED_PUSH}'",
        f"sqlite3 :memory: '.she {PLANTED_PUSH}'",
        f'sqlite3 :memory: ".rea \'|{PLANTED_PUSH}\'"',
        f"sqlite3 :memory: \".o '|{PLANTED_PUSH}'\" 'select 1;'",
    ):
        assert 'could not run' in _reason(_run_hook(cmd, leak)), cmd


def test_hook_refuses_a_push_after_a_backgrounded_cd(leak):
    # bash runs the whole list in the background and zsh all but its last pipeline, so the push may run in
    # either directory
    for cmd in (
        'cd .. & git push origin leaky',
        'cd .. && true & git push origin leaky',
        'cd .. && git status & git push origin leaky',
        'cd .. || true & git push origin leaky',
        'cd .. && true &\nwait\ngit push origin leaky',
        '{ cd .. & }; git push origin leaky',
        '{ cd .. && true & }; git push origin leaky',
        'cd .. && while false; do :; done & git push origin leaky',
        'cd .. && for f in a; do :; done & git push origin leaky',
        'cd .. && if true; then :; fi & git push origin leaky',
        'cd .. && case x in x) :;; esac & git push origin leaky',
        'cd .. && (cd .; true) & git push origin leaky',
        '{ { cd ..; } & }; git push origin leaky',
        '{ cd ..; } & git push origin leaky',
    ):
        assert 'cannot tell which directory' in _reason(_run_hook(cmd, leak)), cmd


def test_hook_refuses_process_starts_and_interpreters_the_review_found(leak):
    for cmd in (
        """python3 -c 'from os import system as s; s("git push origin leaky")'""",
        """python3 -c 'import os; f = os.system; f("git push origin leaky")'""",
        """python3 -c 'import os; getattr(os, "system")("git push origin leaky")'""",
        """python3 -c 'import importlib; importlib.import_module("os").system("git push origin leaky")'""",
        """python3 -c 'import os; os.system("g\\it push origin leaky")'""",
        """python3 -c 'import os; os.system("git${IFS}push origin leaky")'""",
        """python3 -c 'import os; os.system("\\u0067it push origin leaky")'""",
        """perl -e 'readpipe("git push origin leaky")'""",
        """perl5.34 -e 'system("git push origin leaky")'""",
        """ruby -e 'Kernel.send(:system, "git push origin leaky")'""",
        """awk 'BEGIN { c = "git push origin leaky"; print "" | c }'""",
        """osascript -l JavaScript -e 'app.doShellScript("git push origin leaky")'""",
        "tclsh <<'EOF'\nexec git push origin leaky\nEOF",
        "ed <<'EOF'\n!git push origin leaky\nq\nEOF",
        "irb <<'EOF'\nsystem('git push origin leaky')\nEOF",
        "make -f <(printf 'all:\\n\\tgit push origin leaky\\n')",
        "make -f /dev/fd/3 3<<'EOF'\nall:\n\tgit push origin leaky\nEOF",
        'perl -MIPC::Open2 -e \'open2(my $o, my $i, "git push origin leaky")\'',
        'ruby -e \'open("|git push origin leaky")\'',
        'lua -e \'os.execute("git push origin leaky")\'',
        "python3 - <<'EOF'\nimport os; os.system(\"g''it push origin leaky\")\nEOF",
        "sqlite3 :memory: <<'EOF'\n.out |git push origin leaky\nselect 1;\nEOF",
        "sqlite3 :memory: <<'EOF'\n.imp '|git push origin leaky' t\nEOF",
        # the accepted cost: an awk search for git that also pipes its output to a command
        """awk '/git|gh/ {print | "sort"}' leak.md""",
    ):
        assert 'could not run' in _reason(_run_hook(cmd, leak)), cmd


# --- round 13 ----------------------------------------------------------------------------------------------------


def test_hook_reads_the_shells_spellings_of_git_in_an_interpreter_line(leak):
    for cmd in (
        """python3 -c 'import os; os.system("g\"i\"t push origin leaky")'""",
        """python3 -c 'import os; os.system("g$(true)it push origin leaky")'""",
        """python3 -c 'import os; os.system("g`true`it push origin leaky")'""",
        """python3 -c 'import os; os.system("g$1it push origin leaky")'""",
        """P=gi; python3 -c "import os; os.system('${P}t push origin leaky')\"""",
        """echo -e 'import os; os.system("g\\0151t push origin leaky")' | python3""",
    ):
        assert 'could not run' in _reason(_run_hook(cmd, leak)), cmd


def test_hook_refuses_the_process_starts_and_programs_round_13_found(leak):
    for cmd in (
        """python3 -c 'import asyncio; asyncio.run(asyncio.create_subprocess_shell("git push origin leaky"))'""",
        """perl -e 'print `true;git push origin leaky`'""",
        """awk 'BEGIN { print "git push origin leaky; true" | "sh" }'""",
        "expect -c 'system git push origin leaky'",
        "tclsh <<'EOF'\nset c exec; $c git push origin leaky\nEOF",
        "psql <<'EOF'\n\\! git push origin leaky\nEOF",
        "m4 <<'EOF'\nsyscmd(git push origin leaky)\nEOF",
        "vim -es <<'EOF'\n!git push origin leaky\nEOF",
        "lldb --batch -o 'platform shell git push origin leaky'",
        "xcrun make -f - <<'EOF'\nall:\n\tgit push origin leaky\nEOF",
        "MAKEFILES=/dev/stdin make all <<'EOF'\nall:\n\tgit push origin leaky\nEOF",
        'ex -c \'call systemlist("git push origin leaky")\'',
        "lldb -b -O 'platform shell git push origin leaky' -- R",
        "sqlite3 :memory: \"select edit('x', 'git push origin leaky')\"",
        """perl -e 'open(my $f, "|-", "git push origin leaky")'""",
        """GIT_EDITOR='g\\it push origin leaky' git commit --allow-empty""",
    ):
        assert 'could not run' in _reason(_run_hook(cmd, leak)), cmd
    # the reason names the program, not its kind
    assert 'the line runs ed ' in _reason(_run_hook("ed <<'EOF'\n!git push origin leaky\nEOF", leak))


def test_hook_allows_make_and_searches_that_name_no_runner(leak):
    for cmd in (
        'make -s lint; echo "=== git status ==="; git status',
        'make -C . test; git log --grep "git hook" --oneline',
        'grep -rn expect .claude && git status',
    ):
        assert _run_hook(cmd, leak) == {}, cmd
