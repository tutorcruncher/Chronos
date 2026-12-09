"""Tests for pii_scan.py and the PreToolUse guard hook. Synthetic samples only.

Run with `uv run pytest .claude/tools` (add `HOOK_PYTHON=/usr/bin/python3` to run the hook under the system
python3, as Claude Code does). CI does not run this file (it runs `tests/` only), so run it by hand after changing
the scanner or the hook.

Every sample that must trip the scanner is assembled at runtime (string concatenation) so that
the scanner's own diff never contains a literal that looks like customer data.
"""

import json
import os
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
    assert [h.rule for h in pii_scan.scan_text('person' + AT + 'mail.co.uk', 'x.py')] == ['email']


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
        'HTTPS://' + 'acme-tutors.co.uk/hook',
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


def _run_hook(command: str, cwd: Path) -> dict:
    payload = json.dumps({'tool_name': 'Bash', 'tool_input': {'command': command}, 'cwd': str(cwd)})
    r = subprocess.run([HOOK_PYTHON, HOOK], input=payload, capture_output=True, text=True, check=False)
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
