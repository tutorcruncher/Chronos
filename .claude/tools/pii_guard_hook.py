#!/usr/bin/env python3
"""Claude Code PreToolUse hook: refuse git/gh commands that would publish customer data.

Wired up in .claude/settings.json for the Bash tool. Reads the hook JSON on stdin, parses the command
the way the shell will (quotes, heredocs, `$(...)`, `&&`, `;`, pipes, `cd`, `bash -c`, `env` and other
wrappers, git global options and aliases) and runs pii_scan.py over what each git or gh command is about
to publish:

  git commit         the staged diff (plus the working tree with -a), anything a `git add` earlier in the
                     same command will stage, the command text (which holds any -m message or heredoc)
                     and any message or template file
  git push           the patch and message of every commit the push sends: the commits reachable from
                     each pushed ref (HEAD with no refspec, every branch with --all, every tag with
                     --tags) that no remote-tracking ref already has. A merge commit is scanned as its
                     combined diff, so only what the merge itself changed counts.
  gh writes          the command text, every --body-file / --input / --notes-file / -F file, the files a
                     `gist create` or `release create|upload` sends, and the commits `gh pr create` may
                     push. A base64 `git/blobs` payload is decoded first; PNG, JPEG, GIF and WebP images
                     are skipped (a person reads every /pr-uat image before upload). Read-only gh
                     commands (view, list, diff, checks, status, a GET `gh api`) are not scanned.

Text the hook cannot see is refused instead of trusted: stdin that is not a heredoc, a here-string or a
`< file` redirect, and a flag value or heredoc body that takes its text from a shell variable or a command
substitution other than `$(cat <<'EOF' ...)`, `$(cat FILE)` or `$(< FILE)`.

A hit, or a scan that cannot run (unreadable file, no remote-tracking ref, git failure, a crash, bad
hook input), returns a `deny` decision with the `path:line: rule` list. Values are never printed.
Standard library only, Python 3.9+; the scanner is imported from the same directory.
"""

from __future__ import annotations

import base64
import binascii
import json
import os
import re
import shlex
import subprocess
import sys
from dataclasses import dataclass, field
from pathlib import Path


def _deny(reason: str) -> None:
    decision = {'hookEventName': 'PreToolUse', 'permissionDecision': 'deny', 'permissionDecisionReason': reason}
    print(json.dumps({'hookSpecificOutput': decision}))


sys.path.insert(0, str(Path(__file__).resolve().parent))
try:
    import pii_scan
except Exception as e:  # noqa: BLE001 - without the scanner nothing can be checked, so block
    _deny(f'PII guard: the scanner did not load ({type(e).__name__}: {e}), so the command is blocked.')
    sys.exit(0)

MENTIONS_GIT_OR_GH = re.compile(r'\b(?:git|gh)\b')
ENV_PREFIX = re.compile(r'^[A-Za-z_][A-Za-z0-9_]*=')
WRAPPERS = {'env', 'command', 'builtin', 'exec', 'time', 'nohup', 'nice', 'sudo'}
SHELLS = {'bash', 'sh', 'zsh', 'dash', 'ksh'}
# git options that come before the subcommand and take the next word as their value
GIT_GLOBAL_VALUE = {'-C', '-c', '--config-env', '--namespace', '--super-prefix', '--exec-path'}
# git refuses to alias a builtin, so a word in this set is never looked up as an alias
GIT_BUILTINS = {
    'add', 'am', 'apply', 'bisect', 'blame', 'branch', 'checkout', 'cherry-pick', 'clean', 'clone', 'commit',
    'config', 'describe', 'diff', 'fetch', 'grep', 'init', 'log', 'ls-files', 'ls-remote', 'merge', 'merge-base',
    'mv', 'pull', 'push', 'rebase', 'reflog', 'remote', 'reset', 'restore', 'rev-list', 'rev-parse', 'revert',
    'rm', 'show', 'stash', 'status', 'switch', 'tag', 'worktree', 'cat-file', 'for-each-ref', 'symbolic-ref',
    'update-ref', 'shortlog', 'format-patch', 'notes', 'submodule', 'sparse-checkout', 'gc', 'fsck', 'help',
}  # fmt: skip
GIT_PUSH_VALUE = {'-o', '--push-option', '--receive-pack', '--exec', '--repo'}
# gh commands that publish nothing; every other gh command is scanned
GH_READ = {
    'pr': {'view', 'list', 'status', 'diff', 'checks', 'checkout'},
    'issue': {'view', 'list', 'status'},
    'run': {'view', 'list', 'watch', 'download'},
    'workflow': {'view', 'list'},
    'release': {'view', 'list', 'download'},
    'repo': {'view', 'list', 'clone'},
    'gist': {'view', 'list', 'clone'},
    'label': {'list'},
    'cache': {'list'},
    'secret': {'list'},
    'variable': {'list', 'get'},
    'ruleset': {'view', 'list', 'check'},
    'auth': {'status'},
}
GH_READ_GROUPS = {'search', 'status', 'browse', 'help', 'version', 'completion', '--version', '--help'}
GH_API_WRITE_FLAGS = {'-f', '-F', '--field', '--raw-field', '--input'}
GH_FILE_FLAGS = {'--body-file', '--input', '--notes-file'}
# file arguments that read the command's stdin
STDIN_PATHS = {'-', '/dev/stdin', '/dev/fd/0', '/proc/self/fd/0'}
IMAGE_MAGIC = (b'\x89PNG\r\n\x1a\n', b'\xff\xd8\xff', b'GIF87a', b'GIF89a')


# --- a small shell lexer -------------------------------------------------------------------------------------


@dataclass
class Word:
    text: str  # quotes removed; expansions kept as written
    expansions: list[str] = field(default_factory=list)  # each $(...), `...`, $VAR or ${...} outside '...'
    quoted: bool = False


@dataclass
class Heredoc:
    body: str
    expansions: list[str]  # empty for a quoted delimiter (<<'EOF'), whose body the shell leaves alone


@dataclass
class Command:
    words: list[Word] = field(default_factory=list)
    heredocs: list[Heredoc] = field(default_factory=list)
    herestrings: list[Word] = field(default_factory=list)
    stdin_files: list[Word] = field(default_factory=list)

    def empty(self) -> bool:
        return not (self.words or self.heredocs or self.herestrings or self.stdin_files)


def _expansion_end(s: str, i: int) -> int | None:
    """End (exclusive) of the expansion that starts at s[i] ('$' or '`'), or None for a literal '$'."""
    n = len(s)
    if s[i] == '`':
        j = i + 1
        while j < n and s[j] != '`':
            j += 2 if s[j] == '\\' else 1
        return min(j + 1, n)
    nxt = s[i + 1] if i + 1 < n else ''
    if nxt == '(':
        return _parse(s, i + 2, in_subst=True)[1]
    if nxt == '{':
        j = s.find('}', i + 2)
        return n if j < 0 else j + 1
    if nxt.isalpha() or nxt == '_':
        j = i + 1
        while j < n and (s[j].isalnum() or s[j] == '_'):
            j += 1
        return j
    if nxt and (nxt in '@*#?$!-' or nxt.isdigit()):
        return i + 2
    return None


def _body_expansions(body: str) -> list[str]:
    found, i = [], 0
    while i < len(body):
        if body[i] == '\\':
            i += 2
            continue
        if body[i] in '$`' and (j := _expansion_end(body, i)) is not None:
            found.append(body[i:j])
            i = j
            continue
        i += 1
    return found


class _Parser:
    def __init__(self, s: str, i: int, in_subst: bool):
        self.s, self.i, self.in_subst = s, i, in_subst
        self.commands: list[Command] = []
        self.cmd = Command()
        self.buf: list[str] = []
        self.exps: list[str] = []
        self.quoted = False
        self.in_word = False
        self.redirect: str | None = None
        self.pending: list[tuple[Word, Command, bool]] = []
        self.depth = 0

    def end_word(self) -> None:
        if self.in_word:
            w = Word(''.join(self.buf), self.exps, self.quoted)
            if self.redirect in ('<<', '<<-'):
                self.pending.append((w, self.cmd, self.redirect == '<<-'))
            elif self.redirect == '<<<':
                self.cmd.herestrings.append(w)
            elif self.redirect == '<':
                self.cmd.stdin_files.append(w)
            elif self.redirect is None:
                self.cmd.words.append(w)
            self.redirect = None
        self.buf, self.exps, self.quoted, self.in_word = [], [], False, False

    def end_cmd(self) -> None:
        self.end_word()
        if not self.cmd.empty():
            self.commands.append(self.cmd)
        self.cmd = Command()

    def add(self, text: str, expansion: bool = False) -> None:
        self.buf.append(text)
        self.in_word = True
        if expansion:
            self.exps.append(text)

    def read_heredocs(self) -> None:
        s, n = self.s, len(self.s)
        for delim, owner, strip_tabs in self.pending:
            lines = []
            while self.i < n:
                e = s.find('\n', self.i)
                e = n if e < 0 else e
                line = s[self.i : e]
                self.i = e + 1
                if (line.lstrip('\t') if strip_tabs else line) == delim.text:
                    break
                lines.append(line)
            body = '\n'.join(lines)
            owner.heredocs.append(Heredoc(body, [] if delim.quoted else _body_expansions(body)))
        self.pending = []

    def double_quote(self) -> None:
        s, n = self.s, len(self.s)
        self.i += 1
        self.quoted = self.in_word = True
        while self.i < n and s[self.i] != '"':
            c = s[self.i]
            if c == '\\' and self.i + 1 < n and s[self.i + 1] in '$`"\\\n':
                if s[self.i + 1] != '\n':
                    self.add(s[self.i + 1])
                self.i += 2
            elif c in '$`' and (j := _expansion_end(s, self.i)) is not None:
                self.add(s[self.i : j], expansion=True)
                self.i = j
            else:
                self.add(c)
                self.i += 1
        self.i += 1

    def redirection(self) -> None:
        s = self.s
        if self.buf and ''.join(self.buf).isdigit() and not self.exps:  # 2>&1: the fd is not a word
            self.buf, self.in_word = [], False
        self.end_word()
        if s.startswith('<<<', self.i):
            self.redirect, self.i = '<<<', self.i + 3
        elif s.startswith('<<-', self.i):
            self.redirect, self.i = '<<-', self.i + 3
        elif s.startswith('<<', self.i):
            self.redirect, self.i = '<<', self.i + 2
        else:
            self.redirect = '<' if s[self.i] == '<' and not s.startswith('<&', self.i) else '>'
            self.i += 1
            while self.i < len(s) and s[self.i] in '>&|':
                self.i += 1

    def run(self) -> int:
        s, n = self.s, len(self.s)
        while self.i < n:
            c = s[self.i]
            two = s[self.i : self.i + 2]
            if c == '\\':
                if two != '\\\n':
                    self.add(s[self.i + 1 : self.i + 2])
                    self.quoted = True
                self.i += 2
            elif c == "'":
                j = s.find("'", self.i + 1)
                j = n if j < 0 else j
                self.add(s[self.i + 1 : j])
                self.quoted = True
                self.i = j + 1
            elif c == '"':
                self.double_quote()
            elif c in '$`' or two in ('<(', '>('):
                j = _parse(s, self.i + 2, in_subst=True)[1] if two in ('<(', '>(') else _expansion_end(s, self.i)
                if j is None:
                    self.add(c)
                    self.i += 1
                else:
                    self.add(s[self.i : j], expansion=True)
                    self.i = j
            elif c in ' \t':
                self.end_word()
                self.i += 1
            elif c == '\n':
                self.end_cmd()
                self.i += 1
                self.read_heredocs()
            elif c == '#' and not self.in_word:
                e = s.find('\n', self.i)
                self.i = n if e < 0 else e
            elif two in ('&&', '||', '|&', ';;'):
                self.end_cmd()
                self.i += 2
            elif two == '&>':
                self.end_word()
                self.redirect = '>'
                self.i += 2
            elif c in ';&|':
                self.end_cmd()
                self.i += 1
            elif c in '<>':
                self.redirection()
            elif c == '(' and not self.in_word:
                self.end_cmd()
                self.depth += 1
                self.i += 1
            elif c == ')':
                self.end_cmd()
                self.i += 1
                if self.depth:
                    self.depth -= 1
                elif self.in_subst:
                    return self.i
            else:
                self.add(c)
                self.i += 1
        self.end_cmd()
        self.read_heredocs()
        for delim, owner, _ in self.pending:  # unterminated heredoc
            owner.heredocs.append(Heredoc('', []))
        return n


def _parse(s: str, i: int = 0, in_subst: bool = False) -> tuple[list[Command], int]:
    p = _Parser(s, i, in_subst)
    end = p.run()
    return p.commands, end


def parse(command: str) -> list[Command]:
    return _parse(command)[0]


# --- what each expansion hands the command ---------------------------------------------------------------------


def _visible(raw: str, cwd: Path, denylist: list[str]) -> list[pii_scan.Hit]:
    """Hits for an expansion the hook can see through, or a ScanError for one it cannot.

    `$(cat <<'EOF' ...)` is text in the command itself (scanned with it); `$(cat FILE)` and `$(< FILE)` read a
    file, which is scanned. Anything else (a variable, any other command) produces text nobody can check.
    """
    inner = raw[2:-1] if raw.startswith(('$(', '<(')) else raw[1:-1] if raw.startswith('`') else None
    if inner is not None:
        cmds = parse(inner)
        if len(cmds) == 1:
            c, words = cmds[0], [w.text for w in cmds[0].words]
            if words == ['cat'] and c.heredocs and not c.stdin_files:
                return _expansion_hits([x for h in c.heredocs for x in h.expansions], cwd, denylist)
            if words == ['cat'] and len(c.stdin_files) == 1 and not c.stdin_files[0].expansions:
                return _scan_file(_path(c.stdin_files[0], cwd), denylist)
            if len(words) == 2 and words[0] == 'cat' and not c.words[1].expansions and not c.stdin_files:
                return _scan_file(_path(c.words[1], cwd), denylist)
            if not words and len(c.stdin_files) == 1 and not c.stdin_files[0].expansions:
                return _scan_file(_path(c.stdin_files[0], cwd), denylist)
    shown = raw if len(raw) <= 40 else raw[:37] + '...'
    raise pii_scan.ScanError(
        f'`{shown}` puts text into a git or gh write that the hook cannot see; put the text in the command, a '
        "quoted heredoc (<<'EOF') or a file passed with --body-file / -F"
    )


def _expansion_hits(expansions: list[str], cwd: Path, denylist: list[str]) -> list[pii_scan.Hit]:
    hits = []
    for raw in expansions:
        hits += _visible(raw, cwd, denylist)
    return hits


def _flag_values(args: list[Word]) -> list[Word]:
    """Words that are a flag's value: `--body=X`, `-mX`, or the word after a flag."""
    values = []
    for i, w in enumerate(args):
        if not w.text.startswith('-') or w.text == '-':
            continue
        if '=' in w.text or (len(w.text) > 2 and not w.text.startswith('--')):
            values.append(w)  # --body=X, or -mX (or a bundle such as -am, harmless to include)
        if '=' not in w.text and i + 1 < len(args) and not args[i + 1].text.startswith('-'):
            values.append(args[i + 1])
    return values


def _flag_files(args: list[Word], flags: set[str]) -> list[Word]:
    files = []
    for i, w in enumerate(args):
        for flag in flags:
            if w.text == flag and i + 1 < len(args):
                files.append(args[i + 1])
            elif w.text.startswith(flag + '='):
                files.append(Word(w.text[len(flag) + 1 :], w.expansions, w.quoted))
    return files


def _path(w: Word, cwd: Path) -> Path:
    if w.expansions:
        raise pii_scan.ScanError(f'the file path `{w.text}` uses a shell variable or substitution; use a literal path')
    return cwd / os.path.expanduser(w.text)


def _stdin_hits(cmd: Command, cwd: Path, denylist: list[str]) -> list[pii_scan.Hit]:
    """The text a `-` file argument reads. Heredocs and here-strings are part of the scanned command text."""
    if cmd.heredocs or cmd.herestrings:
        hits = _expansion_hits([x for h in cmd.heredocs for x in h.expansions], cwd, denylist)
        return hits + _expansion_hits([x for w in cmd.herestrings for x in w.expansions], cwd, denylist)
    if cmd.stdin_files:
        return _scan_file(_path(cmd.stdin_files[0], cwd), denylist)
    raise pii_scan.ScanError('the text comes from stdin, which the hook cannot read; use a file or a heredoc')


def _base64_blob(text: str) -> bytes | None:
    """The decoded `content` of a `git/blobs` payload (`{"content": ..., "encoding": "base64"}`), else None."""
    try:
        payload = json.loads(text)
    except ValueError:
        return None
    if not isinstance(payload, dict) or payload.get('encoding') != 'base64':
        return None
    try:
        return base64.b64decode(payload.get('content') or '', validate=True)
    except (binascii.Error, ValueError) as e:
        raise pii_scan.ScanError(f'cannot decode the base64 content: {e}') from e


def _scan_file(path: Path, denylist: list[str]) -> list[pii_scan.Hit]:
    try:
        data = path.read_bytes()
    except OSError as e:
        raise pii_scan.ScanError(f'cannot read {path}: {e}') from e
    if data.startswith(IMAGE_MAGIC) or (data[:4] == b'RIFF' and data[8:12] == b'WEBP'):
        return []
    text = data.decode(errors='replace')
    blob = _base64_blob(text)
    if blob is None:
        return pii_scan.scan_text(text, str(path), denylist)
    # base64 text looks like key-shaped tokens, so scan what it encodes
    if blob.startswith(IMAGE_MAGIC) or (blob[:4] == b'RIFF' and blob[8:12] == b'WEBP'):
        return []
    return pii_scan.scan_text(blob.decode(errors='replace'), f'{path} (decoded)', denylist)


# --- git -------------------------------------------------------------------------------------------------------


def _git_config(key: str, cwd: Path, all_values: bool = False) -> list[str]:
    args = ['git', 'config', '--get-all' if all_values else '--get', key]
    r = subprocess.run(args, capture_output=True, text=True, check=False, cwd=cwd)
    return r.stdout.splitlines() if r.returncode == 0 else []


def _scan_git_add(args: list[Word], cwd: Path, denylist: list[str]) -> list[pii_scan.Hit]:
    """What `git add` will stage: this hook runs before the command, so the index does not show it yet."""
    paths = [w.text for w in args if not w.text.startswith('-')]
    if any(w.expansions for w in args):
        paths = []  # cannot tell which paths: scan every change
    hits = pii_scan.scan_diff(pii_scan.git_diff(['HEAD', '--', *paths], cwd), denylist)
    for f in pii_scan.git(['ls-files', '-o', '--exclude-standard', '--', *paths], cwd).splitlines():
        hits += _scan_file(cwd / f, denylist)
    return hits


def _scan_git_commit(cmd: Command, args: list[Word], cwd: Path, denylist: list[str]) -> list[pii_scan.Hit]:
    hits = pii_scan.scan_diff(pii_scan.git_diff(['--cached'], cwd), denylist)
    if any(w.text in ('-a', '--all') or re.fullmatch(r'-[A-Za-z]*a[A-Za-z]*', w.text) for w in args):
        hits += pii_scan.scan_diff(pii_scan.git_diff(['HEAD'], cwd), denylist)
    for w in _flag_values(args):
        hits += _expansion_hits(w.expansions, cwd, denylist)
    for w in _flag_files(args, {'-F', '--file', '-t', '--template'}):
        hits += _stdin_hits(cmd, cwd, denylist) if w.text in STDIN_PATHS else _scan_file(_path(w, cwd), denylist)
    return hits


def _push_sources(refspecs: list[str]) -> list[str]:
    sources = []
    for spec in refspecs:
        src = spec.lstrip('+').split(':', 1)[0]
        if not src:
            continue  # `:branch` deletes a remote branch
        if '*' in src:
            sources.append('--glob=' + (src if src.startswith('refs/') else 'refs/heads/' + src))
        else:
            sources.append(src)
    return sources


def _scan_git_push(args: list[Word], cwd: Path, denylist: list[str]) -> list[pii_scan.Hit]:
    remote, refspecs, sources, delete = None, [], [], False
    i = 0
    while i < len(args):
        t = args[i].text
        if t in GIT_PUSH_VALUE:
            if t == '--repo' and i + 1 < len(args):
                remote = args[i + 1].text
            i += 2
            continue
        if t.startswith('--repo='):
            remote = t.split('=', 1)[1]
        elif t in ('--all', '--branches'):
            sources.append('--branches')
        elif t == '--mirror':
            sources.append('--all')
        elif t == '--tags':
            sources.append('--tags')
        elif t in ('-d', '--delete'):
            delete = True
        elif t.startswith('-'):
            pass
        elif remote is None:
            remote = t
        elif args[i].expansions:
            sources += ['--branches', '--tags']  # cannot see which ref: scan every local branch and tag
        else:
            refspecs.append(t)
        i += 1
    if delete and not sources:
        return []
    sources += _push_sources(refspecs)
    if not sources:
        configured = _git_config(f'remote.{remote or "origin"}.push', cwd, all_values=True)
        sources = _push_sources(configured) or ['HEAD']
        if not configured and _git_config('push.default', cwd) == ['matching']:
            sources.append('--branches')
    return _scan_unpushed(sources, cwd, denylist)


def _scan_unpushed(sources: list[str], cwd: Path, denylist: list[str]) -> list[pii_scan.Hit]:
    """Every commit reachable from `sources` that no remote-tracking ref has: its patch and its message."""
    if not pii_scan.git(['for-each-ref', '--count=1', 'refs/remotes'], cwd).strip():
        raise pii_scan.ScanError('no remote-tracking refs to compare the pushed commits against; run `git fetch`')
    revs = [*sources, '--not', '--remotes', '--']
    patches = pii_scan.git(['log', '-p', '--cc', *pii_scan.DIFF_PLAIN, '--format=commit %H', *revs], cwd)
    hits = pii_scan.scan_diff(patches, denylist)
    messages = pii_scan.git(['log', '--no-color', '--format=%H%n%B', *revs], cwd)
    return hits + pii_scan.scan_text(messages, '<commit messages>', denylist)


def _git_subcommand(words: list[Word], cwd: Path | None) -> tuple[str, list[Word], Path | None]:
    i = 1
    while i < len(words) and words[i].text.startswith('-'):
        t = words[i].text
        if t.startswith(('--git-dir', '--work-tree')):
            raise pii_scan.ScanError(
                'git --git-dir / --work-tree: use `git -C <dir>` so the hook scans that repository'
            )
        if t == '-C' and i + 1 < len(words):
            cwd = None if cwd is None or words[i + 1].expansions else cwd / os.path.expanduser(words[i + 1].text)
        i += 2 if t in GIT_GLOBAL_VALUE else 1
    if i >= len(words):
        return '', [], cwd
    sub, args = words[i].text, words[i + 1 :]
    if sub not in GIT_BUILTINS and cwd is not None and re.fullmatch(r'[\w.-]+', sub):
        alias = _git_config(f'alias.{sub}', cwd)
        if alias and alias[0].startswith('!'):
            if re.search(r'\b(?:commit|push)\b', alias[0]):
                raise pii_scan.ScanError(f'the git alias `{sub}` runs a shell command; run the git command directly')
        elif alias:
            expanded = shlex.split(alias[0])
            sub, args = expanded[0], [Word(t) for t in expanded[1:]] + args
    return sub, args, cwd


# --- gh --------------------------------------------------------------------------------------------------------


def _is_gh_write(words: list[str]) -> bool:
    group, sub = (words[1:2] or [''])[0], (words[2:3] or [''])[0]
    if group == 'api':
        methods = []
        for i, t in enumerate(words):
            if t in ('-X', '--method') and i + 1 < len(words):
                methods.append(words[i + 1].upper())
            elif t.startswith('--method='):
                methods.append(t.split('=', 1)[1].upper())
        return bool(methods and methods[0] != 'GET') or any(
            t in GH_API_WRITE_FLAGS or t.startswith(('--input=', '--field=', '--raw-field=')) for t in words
        )
    if not group or group in GH_READ_GROUPS:
        return False
    return sub not in GH_READ.get(group, set())


def _scan_gh(cmd: Command, words: list[Word], cwd: Path, denylist: list[str]) -> list[pii_scan.Hit]:
    texts = [w.text for w in words]
    group, sub, args = texts[1], (texts[2:3] or [''])[0], words[2:]
    hits = []
    for w in _flag_values(args):
        hits += _expansion_hits(w.expansions, cwd, denylist)
    files = _flag_files(args, GH_FILE_FLAGS)
    if group == 'api':
        for w in _flag_files(args, {'-F', '--field'}):
            if '@' in w.text and not w.expansions:
                files.append(Word(w.text.split('@', 1)[1]))
    else:
        files += _flag_files(args, {'-F'})
    if (group, sub) in (('gist', 'create'), ('gist', 'edit'), ('release', 'create'), ('release', 'upload')):
        # positional arguments are files to upload (after the tag for a release)
        positional = [w for w in words[3:] if not w.text.startswith('-') and w not in _flag_values(args)]
        files += [
            w
            for w in positional[1 if group == 'release' else 0 :]
            if w.text in STDIN_PATHS or Path(cwd, w.text).is_file()
        ]
    for w in files:
        hits += _stdin_hits(cmd, cwd, denylist) if w.text in STDIN_PATHS else _scan_file(_path(w, cwd), denylist)
    if (group, sub) == ('pr', 'create'):
        hits += _scan_unpushed(['HEAD'], cwd, denylist)  # gh pushes the branch itself when it is not pushed yet
    return hits


# --- the command line ------------------------------------------------------------------------------------------


def _scan_commands(commands: list[Command], cwd: Path | None, denylist: list[str], scanned: list[str]) -> list:
    hits: list[pii_scan.Hit] = []
    commits = any(c.words and 'commit' in [w.text for w in c.words] for c in commands)
    for cmd in commands:
        words = list(cmd.words)
        while words and (ENV_PREFIX.match(words[0].text) or os.path.basename(words[0].text) in WRAPPERS):
            if os.path.basename(words.pop(0).text) == 'env':
                while words and words[0].text.startswith('-'):
                    if words.pop(0).text in ('-u', '--unset', '-C', '--chdir') and words:
                        words.pop(0)
        if not words:
            continue
        name = os.path.basename(words[0].text)
        if name == 'cd':
            target = words[1] if len(words) > 1 else Word('~')
            cwd = (
                None
                if cwd is None or target.expansions or target.text == '-'
                else cwd / os.path.expanduser(target.text)
            )
            continue
        if name in SHELLS:
            for i, w in enumerate(words[1:-1], start=1):
                if re.fullmatch(r'-[a-z]*c[a-z]*', w.text):
                    hits += _scan_commands(parse(words[i + 1].text), cwd, denylist, scanned)
                    break
            continue
        if name == 'git':
            sub, args, git_cwd = _git_subcommand(words, cwd)
            if sub not in ('add', 'commit', 'push') or (sub == 'add' and not commits):
                continue
            if git_cwd is None:
                raise pii_scan.ScanError(f'cannot tell which directory `git {sub}` runs in; use a literal path')
            if sub == 'add':
                hits += _scan_git_add(args, git_cwd, denylist)
            elif sub == 'commit':
                hits += _scan_git_commit(cmd, args, git_cwd, denylist)
            else:
                hits += _scan_git_push(args, git_cwd, denylist)
            scanned.append(f'git {sub}')
        elif name == 'gh' and _is_gh_write([w.text for w in words]):
            if cwd is None:
                raise pii_scan.ScanError('cannot tell which directory the gh command runs in; use a literal path')
            hits += _scan_gh(cmd, words, cwd, denylist)
            scanned.append(' '.join(w.text for w in words[:3]))
    return hits


def main() -> int:
    try:
        payload = json.loads(sys.stdin.read())
        if not isinstance(payload, dict):
            raise TypeError('not an object')
    except (ValueError, TypeError) as e:
        _deny(f'PII guard: the hook input is not valid JSON ({e}), so the command is blocked.')
        return 0
    if payload.get('tool_name') != 'Bash':
        return 0
    command = (payload.get('tool_input') or {}).get('command') or ''
    if not MENTIONS_GIT_OR_GH.search(command):
        return 0
    cwd = Path(payload.get('cwd') or os.environ.get('CLAUDE_PROJECT_DIR') or os.getcwd())

    try:
        denylist = pii_scan.load_denylist(cwd / pii_scan.DEFAULT_DENYLIST)
        scanned: list[str] = []
        hits = _scan_commands(parse(command), cwd, denylist, scanned)
        if scanned:
            # the command text holds every -m message, --body, --title and heredoc
            hits = pii_scan.scan_text(command, '<command>', denylist) + hits
    except pii_scan.ScanError as e:
        _deny(f'PII guard: the scan could not run, so the command is blocked ({e}). Fix that and retry.')
        return 0
    except Exception as e:  # noqa: BLE001 - a scanner bug must never silently let the command through
        _deny(f'PII guard: the scan crashed ({type(e).__name__}: {e}), so the command is blocked.')
        return 0

    if hits:
        unique = list(dict.fromkeys(str(h) for h in hits))
        _deny(
            f'PII guard: {", ".join(dict.fromkeys(scanned))} would publish text that looks like customer data '
            f'({len(unique)} hit(s), value not shown):\n'
            + '\n'.join(unique)
            + '\n\nThis repository is public. Replace each value with a placeholder (https://example.com/hook, '
            'foobar@example.org, <endpoint_id>, <branch_id>), use an id instead of a name, URL or key, and retry. '
            'If the value is genuinely code-owned, extend the allowlist in .claude/tools/pii_scan.py. Reproduce with '
            '`python3 .claude/tools/pii_scan.py --staged` (or `--range origin/master...HEAD`).'
        )
    return 0


if __name__ == '__main__':
    sys.exit(main())
