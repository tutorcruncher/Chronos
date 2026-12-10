#!/usr/bin/env python3
"""Scan text, files or a diff's added lines for customer data before it reaches a public place.

Chronos is a public repository. It handles customer data: webhook payloads, customer endpoint URLs
(`WebhookEndpoint.webhook_url`), signing keys (`WebhookEndpoint.api_key`) and `WebhookLog` request and
response headers and bodies. Nothing read from Logfire, Sentry, Postgres or Redis may be written into
code, tests, fixtures, commit messages, PR bodies or comments. This scanner is the deterministic safety
net behind that rule; it is run by the PreToolUse guard hook (pii_guard_hook.py), by post_pr_review.py
and by the review skills.

  pii_scan.py --text [FILE ...]        scan whole files (or stdin) line by line
  pii_scan.py --diff [FILE]            scan the ADDED lines of a unified diff (stdin by default)
  pii_scan.py --staged                 scan `git diff --cached`
  pii_scan.py --range <rev-range>      scan `git diff <rev-range>`, e.g. origin/master...HEAD
  pii_scan.py ... --denylist PATH      literal terms to flag (default: the .claude/pii-denylist.txt beside these tools)

Exit 0 when clean, 1 on a hit, 2 when the scan could not run. Hits print as `path:line: rule`
WITHOUT the matched value, so the output itself is safe to paste anywhere.

Rules:
  email     addresses outside the allowlist
  phone     phone-number shapes outside ALLOWED_NUMBERS
  secret    cloud/API key shapes, DSNs and URLs carrying a password, non-placeholder secret assignments
  hostname  hosts under hosting-provider domains
  url       any URL whose host is not a placeholder, local or allowlisted host (customer endpoint URLs)
  api_key   a value assigned to an api_key / shared_key / signing_key field or sent as a Bearer token,
            or a bare 32+ character mixed-case token shaped like a generated key
  denylist  case-insensitive literal terms from the gitignored `.claude/pii-denylist.txt`, one per
            line, `#` comments allowed; the file is optional

Known limits: a regex cannot recognise a customer name or a realistic payload. Those are caught only
by the denylist (which nobody commits) and by the reviewer reading the diff. A bare signing key that is
lower-case hex is caught only when it sits next to its field name, because git SHAs, HMAC signatures,
trace ids and UUIDs have the same shape. The written rule in CLAUDE.md still applies in full; a clean
scan is not a clearance. Standard library only, Python 3.9+.
"""

from __future__ import annotations

import argparse
import ipaddress
import re
import subprocess
import sys
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import urlsplit

# Domains that are placeholder or code-owned, so an address there never counts as a hit.
# `anthropic.com` and the GitHub domains appear in commit trailers and bot messages.
ALLOWED_EMAIL_DOMAINS = frozenset(
    {
        'example.com',
        'example.org',
        'example.net',
        'anthropic.com',
        'github.com',
        'users.noreply.github.com',
    }
)
# RFC 2606 reserves these for documentation, with every name under them: nobody can register
# `reply.example.com` or `evil.example`, so an address there is never a real person's. `.test` is reserved
# too but stays a hit: this tool's own tests use it as the address that must be caught.
RESERVED_EMAIL_DOMAIN_SUFFIXES = ('.example.com', '.example.org', '.example.net', '.example')
# Digits-only forms of synthetic phone numbers. Chronos has none today; add one here when a test needs it.
ALLOWED_NUMBERS: frozenset[str] = frozenset()

# Hosts that may appear in a URL. Placeholder (`example.*`), local and single-label hosts pass without
# being listed. Everything else is a hit, because a customer's `webhook_url` is the commonest leak.
# Extend this list one host at a time, with the reason.
ALLOWED_URL_HOSTS = frozenset(
    {
        'github.com',  # PR, issue and screenshot links
        'api.github.com',
        'docs.github.com',
        'claude.com',  # the PR description footer
        'codecov.io',  # .github/workflows/main.yml
        'cdn.jsdelivr.net',  # /pr-uat terminal page loads xterm from here
        'pypi.org',  # uv.lock
        'files.pythonhosted.org',  # uv.lock
        # TutorCruncher's own public hosts: the CORS origins in chronos/main.py and the auto-disable
        # exemption tests. Listed exactly, so a customer subdomain is still a hit.
        'tutorcruncher.com',
        'secure.tutorcruncher.com',
        'app.tutorcruncher.com',
        'beta.tutorcruncher.com',
        'hooks.tutorcruncher.com',
    }
)
PLACEHOLDER_URL_DOMAINS = ('example.com', 'example.org', 'example.net')
RESERVED_URL_SUFFIXES = ('.example', '.localhost')
# Characters that mean the host is a template, not a real name: `{i}`, `<host>`, `$HOST`, `%s`.
TEMPLATE_HOST_CHARS = frozenset('{}<>$%')

# `user:password@host` inside a connection URL is a credential, not an address: the `secret` rule owns it.
URL_CREDENTIAL_RE = re.compile(r'://[^\s/@]+:[^@\s/]+@')
EMAIL_RE = re.compile(r'(?<![\w.+-])([\w.+-]+)@([\w-]+(?:\.[\w-]+)*\.[A-Za-z]{2,})(?![\w-])')
# Candidate phone shapes: an optional +, then 10-15 digits with optional spaces, dots, dashes or
# brackets between groups. Pure digit runs without a + or a separator are only treated as a phone
# when they start with a trunk 0 (UK local form), so ids and epoch timestamps do not trip it.
PHONE_RE = re.compile(r'(?<![\w+])(\+?\(?\d[\d\s().-]{8,18}\d)(?![\w])')
ISO_DATETIME_RE = re.compile(r'\d{4}-\d{2}-\d{2}([T ]\d{2}:\d{2}(:\d{2}(\.\d+)?)?(Z|[+-]\d{2}:?\d{2})?)?')
SECRET_RES = (
    re.compile(r'AKIA[0-9A-Z]{16}'),  # AWS access key id
    re.compile(r'\bgh[pousr]_[A-Za-z0-9]{30,}'),  # GitHub token
    re.compile(r'\bpylf_v\d_[A-Za-z0-9_-]{20,}'),  # Logfire token
    re.compile(r'https?://[0-9a-f]{20,}@[\w.-]*sentry\.io'),  # Sentry DSN with a real key
    # A connection URL carrying a password to anything other than a local host.
    re.compile(
        r'\b(?:postgres(?:ql)?|redis|rediss|amqp|mysql)://[^:\s/@]+:[^@\s/]+@(?!(?:localhost|127\.0\.0\.1|db|redis)(?:[:/\s]|$))[\w.-]+'
    ),
)
ASSIGNMENT_RE = re.compile(
    r'(?i)\b(?:tc2_shared_key|bobbin_shared_key|logfire_token|codecov_token|'
    r'secret[_-]?key|client[_-]?secret|access[_-]?token|auth[_-]?token|password|passwd|token)\b'
    r"\s*[:=]\s*(?:b?['\"])([^'\"\s]{16,})['\"]"
)
PLACEHOLDER_RE = re.compile(
    r'(?i)test|insecure|dummy|fake|example|placeholder|changeme|xxx|secret|<[^>]+>|\{[^}]+\}|\$\{?\w'
)
# Anchored on the suffix: a `\b[\w-]+(?:\.[\w-]+)*` prefix backtracks quadratically on one long line.
HOSTNAME_RE = re.compile(
    r'(?i)[\w-]\.(?:onrender\.com|herokuapp\.com|herokudns\.com|amazonaws\.com|redis-cloud\.com|'
    r'redislabs\.com|rlrcp\.com)\b'
)
# `]` stays in: it closes an IPv6 host (`http://[::1]:8000/`).
URL_RE = re.compile(r"""(?i)\b(?:https?|ftps?|wss?|postgres(?:ql)?|rediss?|amqps?)://[^\s'"<>`)]*""")
# A value given to a key field: `api_key='…'`, `"api_key": "…"`, `TC2_SHARED_KEY=…`, `signing_key: …`.
# The name may carry a prefix (`tc2_shared_key`, `bobbin_shared_key`), and the quotes may be JSON-escaped
# (`{\"api_key\": \"…\"}`), as in a PR body built with `jq -Rs`.
KEY_FIELD_RE = re.compile(
    r"""(?i)(?<![\w-])(?:\w+_)?(?:api[_-]?key|apikey|shared[_-]?key|signing[_-]?key)\b\\?['"]?\s*[:=]\s*"""
    r"""(b?\\?['"])?([^\s'",;)}\]\\]+)"""
)
BEARER_RE = re.compile(r"""(?i)\bBearer\s+([^\s'",;)}\]]+)""")
BARE_TOKEN_RE = re.compile(r'(?<![\w-])[A-Za-z0-9_-]{32,}(?![\w-])')
KEY_VALUE_RE = re.compile(r'[A-Za-z0-9_+/=-]{16,}')
HEX_RE = re.compile(r'[0-9a-fA-F]+')
DIFF_FILE_RE = re.compile(r'^\+\+\+ (?:b/)?(.*)$')
# `@@ -1,2 +1,3 @@` for a plain diff, `@@@ -1,2 -1,2 +1,3 @@@` for a merge commit's combined diff (one range per parent)
HUNK_RE = re.compile(r'^(@@+) ((?:-\d+(?:,\d+)? )+)\+(\d+)(?:,(\d+))? @@+')
ANSI_RE = re.compile(r'\x1b\[[0-9;]*[A-Za-z]')  # colour codes in a diff piped in from `git diff --color`
# Every git call that feeds the scanner: no colour codes, no external diff or textconv driver, no
# diff.relative, root commits shown, fixed a/ b/ prefixes, and content git would call binary (a NUL byte,
# UTF-16, a `-diff` attribute) shown as text, whatever the user's git config says.
GIT_PLAIN = ['git', '-c', 'color.ui=never', '-c', 'core.quotePath=false', '-c', 'log.showRoot=true']
DIFF_PLAIN = [
    '--no-color',
    '--no-ext-diff',
    '--no-textconv',
    '--no-relative',
    '--text',
    '--src-prefix=a/',
    '--dst-prefix=b/',
]
# Images are read by a person before they are published (/pr-uat); as text they are noise. A file is
# skipped only when it is named as an image and starts with an image's magic bytes, as git --text shows them
# (a byte that is not UTF-8 reads as U+FFFD), so a text file named notes.png is still scanned.
IMAGE_TEXT_MAGIC = re.compile('^(?:\ufffdPNG|GIF8[79]a|\ufffd{4}.{0,4}(?:JFIF|Exif)|RIFF.{4}WEBP)', re.DOTALL)
IMAGE_PATH_RE = re.compile(r'(?i)\.(?:png|jpe?g|gif|webp|ico)$')
# beside the tools, so a scan run from any directory (the review poster, the hook) reads the same file
DEFAULT_DENYLIST = Path(__file__).resolve().parents[1] / 'pii-denylist.txt'


class ScanError(Exception):
    """The scan could not run; callers must treat this as a failure, never as a clean result."""


@dataclass(frozen=True)
class Hit:
    path: str
    line: int
    rule: str
    detail: str = ''

    def __str__(self) -> str:
        return f'{self.path}:{self.line}: {self.rule}' + (f' ({self.detail})' if self.detail else '')


def load_denylist(path: Path | None = None) -> list[str]:
    """Literal terms to flag. A missing file is not an error: most clones will not have one."""
    path = path or DEFAULT_DENYLIST
    try:
        raw = path.read_text()
    except FileNotFoundError:
        return []
    except OSError as e:
        raise ScanError(f'cannot read denylist {path}: {e}') from e
    return [line.strip().lower() for line in raw.splitlines() if line.strip() and not line.lstrip().startswith('#')]


def _email_hit(line: str) -> bool:
    line = URL_CREDENTIAL_RE.sub('://', line)
    for m in EMAIL_RE.finditer(line):
        domain = m.group(2).lower()
        # a reserved name with more of a domain after it (`shop.example.` and then a real ending) is not under it
        is_whole_domain = not re.match(r'\.[\w-]', line[m.end() :])
        if domain in ALLOWED_EMAIL_DOMAINS or (is_whole_domain and domain.endswith(RESERVED_EMAIL_DOMAIN_SUFFIXES)):
            continue
        return True
    return False


def _phone_hit(line: str) -> bool:
    stripped = ISO_DATETIME_RE.sub(' ', line)
    for m in PHONE_RE.finditer(stripped):
        raw = m.group(1)
        digits = re.sub(r'\D', '', raw)
        if not 10 <= len(digits) <= 15 or digits in ALLOWED_NUMBERS:
            continue
        has_plus = raw.startswith('+')
        has_separator = bool(re.search(r'[\s().-]', raw.strip()))
        trunk_zero = digits.startswith('0') and len(digits) in (10, 11)
        if has_plus or has_separator or trunk_zero:
            return True
    return False


def _secret_hit(line: str) -> bool:
    if any(r.search(line) for r in SECRET_RES):
        return True
    return any(not PLACEHOLDER_RE.search(m.group(1)) for m in ASSIGNMENT_RE.finditer(line))


def _allowed_host(host: str) -> bool:
    host = host.rstrip('.')
    if TEMPLATE_HOST_CHARS & set(host) or '.' not in host and ':' not in host:
        return True  # a template, or a single-label host (`localhost`, `redis`, `db`) that is never public
    try:
        ip = ipaddress.ip_address(host)
    except ValueError:
        pass
    else:
        # loopback is the local stack; a private or public address reveals real infrastructure
        return ip.is_loopback or ip.is_unspecified
    return (
        host in ALLOWED_URL_HOSTS
        or any(host == d or host.endswith('.' + d) for d in PLACEHOLDER_URL_DOMAINS)
        or host.endswith(RESERVED_URL_SUFFIXES)
    )


def _url_hit(line: str) -> bool:
    for m in URL_RE.finditer(line):
        url = m.group(0).rstrip('.,;:!?')
        try:
            host = urlsplit(url).hostname
        except ValueError:
            return True  # malformed (e.g. an unclosed IPv6 bracket): cannot prove it is safe
        if host is None:
            # the regex stops at `<`, `{` is kept, `$` is kept: a host-less match is a template like `https://<host>/`
            continue
        if not _allowed_host(host):
            return True
    return False


def _key_shaped(value: str) -> bool:
    """A value that could be a real key: long, one key-like token, and not a placeholder."""
    return bool(KEY_VALUE_RE.fullmatch(value)) and not PLACEHOLDER_RE.search(value)


def _api_key_hit(line: str) -> bool:
    for m in KEY_FIELD_RE.finditer(line):
        quoted, value = m.group(1), m.group(2)
        if not _key_shaped(value):
            continue
        # unquoted, the value may be a variable name (`api_key=endpoint_api_key_value`): only count it when
        # it has a digit or mixed case, as a generated key does
        if quoted or re.search(r'\d', value) or (re.search(r'[a-z]', value) and re.search(r'[A-Z]', value)):
            return True
    if any(_key_shaped(m.group(1)) for m in BEARER_RE.finditer(line)):
        return True
    for m in BARE_TOKEN_RE.finditer(line):
        token = m.group(0)
        if HEX_RE.fullmatch(token.replace('-', '')) or PLACEHOLDER_RE.search(token):
            continue  # git SHAs, HMAC signatures, trace ids and UUIDs are hex
        if re.search(r'[a-z]', token) and re.search(r'[A-Z]', token) and re.search(r'\d', token):
            return True
    return False


def _looks_binary(texts) -> bool:
    """Image bytes as git --text shows them: many bytes that are not UTF-8 (U+FFFD) or are control
    characters. UTF-16 text is NUL between printable characters, so it is not binary once NUL is dropped."""
    text = ''.join(texts).replace('\x00', '')
    odd = sum(1 for c in text if c == '\ufffd' or (c < ' ' and c not in '\t\r\n'))
    return bool(text) and odd > len(text) // 10


def _denylist_hit(line: str, denylist: list[str]) -> str | None:
    lowered = line.lower()
    for i, term in enumerate(denylist, start=1):
        if term in lowered:
            return f'entry {i}'
    return None


def scan_line(line: str, denylist: list[str] | None = None) -> list[tuple[str, str]]:
    """(rule, detail) pairs for one line of text. Never includes the matched value."""
    found: list[tuple[str, str]] = []
    if _email_hit(line):
        found.append(('email', ''))
    if _phone_hit(line):
        found.append(('phone', ''))
    if _secret_hit(line):
        found.append(('secret', ''))
    if HOSTNAME_RE.search(line):
        found.append(('hostname', ''))
    if _url_hit(line):
        found.append(('url', ''))
    if _api_key_hit(line):
        found.append(('api_key', ''))
    if denylist and (detail := _denylist_hit(line, denylist)):
        found.append(('denylist', detail))
    return found


def scan_text(text: str, path: str = '<stdin>', denylist: list[str] | None = None) -> list[Hit]:
    hits = []
    for n, line in enumerate(text.splitlines(), start=1):
        hits.extend(Hit(path, n, rule, detail) for rule, detail in scan_line(line, denylist))
    return hits


def diff_lines(diff: str) -> Iterator[tuple[str, int, str, str]]:
    """Each content line of a unified or combined diff as (path, new-file line, kind, text).

    kind is '+' for a line the diff adds (in a combined diff: added relative to any parent), ' ' for
    context. Removed lines are skipped. A hunk's line counts say where it ends, so an added line whose
    text starts with `++ ` or `@@` is content, never a file or hunk header.
    """
    path, new_no, old_left, new_left, width = '<diff>', 0, [0], 0, 1
    for raw in ANSI_RE.sub('', diff).splitlines():
        if new_left > 0 or any(old_left):
            prefix, text = raw[:width], raw[width:]
            if prefix.startswith('\\'):  # "\ No newline at end of file"
                continue
            for i, c in enumerate(prefix.ljust(width)):
                if c in ' -' and old_left[i]:
                    old_left[i] -= 1
            if '-' in prefix:
                continue
            new_left -= 1
            yield path, new_no, '+' if '+' in prefix else ' ', text
            new_no += 1
        elif m := DIFF_FILE_RE.match(raw):
            path = m.group(1)
        elif m := HUNK_RE.match(raw):
            width = len(m.group(1)) - 1
            old_left = [int(r.split(',')[1]) if ',' in r else 1 for r in m.group(2).split()]
            new_no, new_left = int(m.group(3)), int(m.group(4)) if m.group(4) is not None else 1


def scan_diff(diff: str, denylist: list[str] | None = None) -> list[Hit]:
    """Scan only the added lines of a diff, reporting new-file line numbers."""
    added: dict[str, list[tuple[int, str]]] = {}
    for path, n, kind, text in diff_lines(diff):
        if kind == '+':
            added.setdefault(path, []).append((n, text))
    hits = []
    for path, lines in added.items():
        if IMAGE_PATH_RE.search(path):
            first_line, first_text = lines[0]
            # a new file shows its magic bytes; a changed one starts mid-file, so binary content has to do
            if IMAGE_TEXT_MAGIC.match(first_text) or (first_line > 1 and _looks_binary(t for _, t in lines)):
                continue
        for n, text in lines:
            # UTF-16 text shows NUL between its characters; without them it reads as ASCII
            hits.extend(Hit(path, n, rule, detail) for rule, detail in scan_line(text.replace('\x00', ''), denylist))
    return hits


def git(args: list[str], cwd: Path | None = None) -> str:
    """Run git with the scanner's fixed config; a failure is a ScanError, never an empty result."""
    r = subprocess.run([*GIT_PLAIN, *args], capture_output=True, text=True, errors='replace', check=False, cwd=cwd)
    if r.returncode != 0:
        raise ScanError(f'git {" ".join(args)} failed: {r.stderr.strip() or r.stdout.strip()}')
    return r.stdout


def git_diff(args: list[str], cwd: Path | None = None) -> str:
    return git(['diff', *DIFF_PLAIN, *args], cwd)


def format_hits(hits: list[Hit]) -> str:
    return '\n'.join(str(h) for h in hits)


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__.split('\n\n')[0])
    mode = p.add_mutually_exclusive_group(required=True)
    mode.add_argument('--text', action='store_true', help='scan FILE(s) or stdin as plain text')
    mode.add_argument('--diff', action='store_true', help='scan the added lines of a unified diff (FILE or stdin)')
    mode.add_argument('--staged', action='store_true', help='scan git diff --cached')
    mode.add_argument('--range', metavar='REV_RANGE', help='scan git diff REV_RANGE')
    p.add_argument('files', nargs='*')
    p.add_argument('--denylist', type=Path, default=None)
    args = p.parse_args(argv)

    try:
        denylist = load_denylist(args.denylist)
        hits: list[Hit] = []
        if args.text:
            if args.files:
                for f in args.files:
                    try:
                        hits.extend(scan_text(Path(f).read_text(errors='replace'), f, denylist))
                    except OSError as e:
                        raise ScanError(f'cannot read {f}: {e}') from e
            else:
                hits = scan_text(sys.stdin.read(), '<stdin>', denylist)
        elif args.diff:
            if args.files:
                try:
                    diff = Path(args.files[0]).read_text(errors='replace')
                except OSError as e:
                    raise ScanError(f'cannot read {args.files[0]}: {e}') from e
            else:
                diff = sys.stdin.read()
            hits = scan_diff(diff, denylist)
        elif args.staged:
            hits = scan_diff(git_diff(['--cached']), denylist)
        else:
            hits = scan_diff(git_diff([args.range]), denylist)
    except ScanError as e:
        print(f'pii_scan: could not run: {e}', file=sys.stderr)
        return 2

    if hits:
        print(format_hits(hits))
        print(
            f'pii_scan: {len(hits)} hit(s). Replace the value with a placeholder (https://example.com/hook, '
            'foobar@example.org, <endpoint_id>, <branch_id>) or, for a genuinely code-owned value, extend the '
            'allowlist in .claude/tools/pii_scan.py.',
            file=sys.stderr,
        )
        return 1
    return 0


if __name__ == '__main__':
    sys.exit(main())
