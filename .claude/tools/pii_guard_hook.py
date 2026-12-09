#!/usr/bin/env python3
"""Claude Code PreToolUse hook: refuse git/gh commands that would publish customer data.

Wired up in .claude/settings.json for the Bash tool. Reads the hook JSON on stdin and parses the command the
way the shell will: quotes (including $'...'), heredocs, `$(...)` and backticks (whose commands are scanned
too), `&&`, `;`, pipes, `if`/`for`/`{ }` and other reserved words, subshells, `cd`/`pushd` (scoped to their
subshell), variables set earlier in the line or in the environment, `bash -c`, a shell reading a heredoc
script, `eval`, `env`/`timeout`/`nice` and other wrappers, git global options and git aliases. Then it runs
pii_scan.py over what each git or gh command is about to publish:

  git commit         the staged diff, the working tree with -a or a pathspec, anything a `git add` in the
                     same line will stage, the command text (which holds any -m message or heredoc) and any
                     message or template file
  git push           the patch and message of every commit the push sends: the commits reachable from each
                     pushed ref (HEAD with no refspec, every branch with --all, every tag with --tags) that no
                     remote-tracking ref already has, root commits included; a merge commit as its combined
                     diff, so only what the merge itself changed counts; and annotated tag messages
  gh writes          the command text, every body, notes, input or -F file, the files a `gist create|edit` or
                     `release create|upload` sends, and the commits `gh pr create` or `gh repo create --push`
                     may push. A base64 `git/blobs` payload is decoded first. PNG, JPEG, GIF and WebP images
                     are skipped (a person reads every /pr-uat image before upload). Read-only gh commands
                     (view, list, diff, checks, status, a GET or graphql query `gh api`) are not scanned.

Text the hook cannot see is refused instead of trusted: stdin that is not a heredoc, a here-string or a
`< file` redirect; a text flag, file path or `cd` target filled from a variable it cannot resolve or from a
command other than `cat`, `pwd` or `git rev-parse --show-toplevel`; a file written earlier in the same line
by a command whose output it cannot see; `xargs` into a git or gh write; a shell reading its script from a
pipe; and GIT_DIR, GIT_WORK_TREE or GIT_INDEX_FILE pointing git elsewhere.

A hit, or a scan that cannot run (unreadable file, no remote-tracking ref, git failure, a crash, bad hook
input), returns a `deny` decision with the `path:line: rule` list. Values are never printed. A script file
run by the command (`bash script.sh`) is not read: the /pr-uat scripts that publish scan their own output.
A command whose text never names git or gh is not parsed at all: the Bash tool keeps no variables between
calls, so such a command can only reach git through a script file.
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

pii_scan = None  # imported by main() only when the command mentions git or gh, so other commands stay fast

MENTIONS_GIT_OR_GH = re.compile(r'\b(?:git|gh)\b')
ASSIGNMENT = re.compile(r'^([A-Za-z_][A-Za-z0-9_]*)=')
SIMPLE_VAR = re.compile(r'^\$(?:([A-Za-z_][A-Za-z0-9_]*)|\{([A-Za-z_][A-Za-z0-9_]*)\})$')
RESERVED = {'if', 'then', 'else', 'elif', 'fi', 'do', 'done', 'while', 'until', 'case', 'esac', '{', '}', '!'}
SHELLS = {'bash', 'sh', 'zsh', 'dash', 'ksh'}
# Point git at another repository or index than the one the hook scans
GIT_REDIRECT_ENV = {'GIT_DIR', 'GIT_WORK_TREE', 'GIT_INDEX_FILE', 'GIT_OBJECT_DIRECTORY', 'GIT_NAMESPACE'}
# git options that come before the subcommand and take the next word as their value
GIT_GLOBAL_VALUE = {'-C', '-c', '--config-env', '--namespace', '--super-prefix', '--exec-path'}
# git refuses to alias a builtin, so a word in this set is never looked up as an alias
# fmt: off
GIT_BUILTINS = {
    'add', 'am', 'apply', 'bisect', 'blame', 'branch', 'cat-file', 'checkout', 'cherry-pick', 'clean', 'clone',
    'commit', 'config', 'describe', 'diff', 'fetch', 'for-each-ref', 'format-patch', 'fsck', 'gc', 'grep', 'help',
    'init', 'log', 'ls-files', 'ls-remote', 'merge', 'merge-base', 'mv', 'notes', 'pull', 'push', 'rebase',
    'reflog', 'remote', 'reset', 'restore', 'rev-list', 'rev-parse', 'revert', 'rm', 'shortlog', 'show',
    'sparse-checkout', 'stash', 'status', 'submodule', 'switch', 'symbolic-ref', 'tag', 'update-ref', 'worktree',
}
GIT_COMMIT_VALUE = {
    '--author', '--cleanup', '--date', '--file', '--fixup', '--message', '--pathspec-from-file', '--reedit-message',
    '--reuse-message', '--squash', '--template', '--trailer', '-C', '-F', '-c', '-m', '-t',
}
# fmt: on
GIT_COMMIT_TEXT = {'-m', '--message', '--trailer'}
GIT_COMMIT_FILES = {'-F', '--file', '-t', '--template'}
GIT_PUSH_VALUE = {'-o', '--push-option', '--receive-pack', '--exec', '--repo'}
EMPTY_TREE = '4b825dc642cb6eb9a060e54bf8d69288fbee4904'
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
# Per gh group: flags that take a value, flags whose value is published text, flags whose value is a file
_GH_TEXT = {'-b', '--body', '-t', '--title', '-n', '--notes', '--subject', '-c', '--comment', '-d', '--desc'}
_GH_TEXT |= {'--description', '-f', '--raw-field', '-F', '--field'}
# fmt: off
GH_VALUE = {
    'pr': {
        '--add-assignee', '--add-label', '--add-project', '--add-reviewer', '--assignee', '--author-email',
        '--base', '--body', '--body-file', '--comment', '--head', '--label', '--match-head-commit',
        '--milestone', '--project', '--remove-assignee', '--remove-label', '--remove-project',
        '--remove-reviewer', '--reviewer', '--subject', '--template', '--title', '-B', '-F', '-H', '-T', '-a',
        '-b', '-c', '-l', '-m', '-p', '-r', '-t',
    },
    'issue': {
        '--add-assignee', '--add-label', '--assignee', '--body', '--body-file', '--comment', '--label',
        '--milestone', '--project', '--reason', '--remove-assignee', '--remove-label', '--template', '--title',
        '-F', '-T', '-a', '-b', '-c', '-l', '-m', '-p', '-r', '-t',
    },
    'release': {
        '--discussion-category', '--notes', '--notes-file', '--notes-start-tag', '--target', '--title', '-F',
        '-n', '-t',
    },
    'gist': {
        '--add', '--desc', '--filename', '--remove', '-a', '-d', '-f', '-r',
    },
    'api': {
        '--cache', '--field', '--header', '--hostname', '--input', '--jq', '--method', '--preview',
        '--raw-field', '--template', '-F', '-H', '-X', '-f', '-p', '-q', '-t',
    },
    'label': {
        '--color', '--description', '-c', '-d',
    },
    'repo': {
        '--description', '--gitignore', '--homepage', '--license', '--remote', '--source', '--team',
        '--template', '-d', '-g', '-h', '-l', '-p', '-t',
    },
}
# fmt: on
GH_FILES = {
    'pr': {'-F', '--body-file'},
    'issue': {'-F', '--body-file'},
    'release': {'-F', '--notes-file'},
    'gist': {'-a', '--add'},
    'api': {'--input'},
}
GH_API_WRITE_FLAGS = re.compile(r'^(?:-[fF].*|--field(?:=.*)?|--raw-field(?:=.*)?|--input(?:=.*)?)$')
# file arguments that read the command's stdin
STDIN_PATHS = {'-', '/dev/stdin', '/dev/fd/0', '/proc/self/fd/0'}
IMAGE_MAGIC = (b'\x89PNG\r\n\x1a\n', b'\xff\xd8\xff', b'GIF87a', b'GIF89a')
MAX_NESTING = 8


def _deny(reason: str) -> None:
    decision = {'hookEventName': 'PreToolUse', 'permissionDecision': 'deny', 'permissionDecisionReason': reason}
    print(json.dumps({'hookSpecificOutput': decision}))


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
    stdout_files: list[Word] = field(default_factory=list)
    scope: tuple[int, ...] = ()  # the subshells, `( ... )`, this command runs in

    def empty(self) -> bool:
        return not (self.words or self.heredocs or self.herestrings or self.stdin_files or self.stdout_files)

    def all_words(self) -> list[Word]:
        return self.words + self.herestrings + self.stdin_files + self.stdout_files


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


ANSI_C_ESCAPES = {'n': '\n', 't': '\t', 'r': '\r', '\\': '\\', "'": "'", '"': '"', 'a': '\a', 'e': '\x1b', '0': '\0'}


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
        self.scope: list[int] = []
        self.next_scope = 1

    def end_word(self) -> None:
        if self.in_word:
            w = Word(''.join(self.buf), self.exps, self.quoted)
            if self.redirect in ('<<', '<<-'):
                self.pending.append((w, self.cmd, self.redirect == '<<-'))
            elif self.redirect == '<<<':
                self.cmd.herestrings.append(w)
            elif self.redirect == '<':
                self.cmd.stdin_files.append(w)
            elif self.redirect == '>':
                self.cmd.stdout_files.append(w)
            elif self.redirect is None:
                self.cmd.words.append(w)
            self.redirect = None
        self.buf, self.exps, self.quoted, self.in_word = [], [], False, False

    def end_cmd(self) -> None:
        self.end_word()
        if not self.cmd.empty():
            self.cmd.scope = tuple(self.scope)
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

    def ansi_c_quote(self) -> None:
        """$'...': backslash escapes are decoded, nothing is expanded."""
        s, n = self.s, len(self.s)
        self.i += 2
        self.quoted = self.in_word = True
        while self.i < n and s[self.i] != "'":
            if s[self.i] == '\\' and self.i + 1 < n:
                self.add(ANSI_C_ESCAPES.get(s[self.i + 1], s[self.i + 1]))
                self.i += 2
            else:
                self.add(s[self.i])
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
        elif s.startswith(('>&', '<&'), self.i):
            self.redirect, self.i = 'dup', self.i + 2  # 2>&1, <&3: another descriptor, not a file
        else:
            self.redirect = '<' if s[self.i] == '<' else '>'
            self.i += 1
            while self.i < len(s) and s[self.i] in '>|':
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
            elif two == "$'":
                self.ansi_c_quote()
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
                self.scope.append(self.next_scope)
                self.next_scope += 1
                self.i += 1
            elif c == ')':
                self.end_cmd()
                self.i += 1
                if self.scope:
                    self.scope.pop()
                elif self.in_subst:
                    return self.i
            else:
                self.add(c)
                self.i += 1
        self.end_cmd()
        self.read_heredocs()
        for _, owner, _ in self.pending:  # unterminated heredoc
            owner.heredocs.append(Heredoc('', []))
        return n


def _parse(s: str, i: int = 0, in_subst: bool = False) -> tuple[list[Command], int]:
    p = _Parser(s, i, in_subst)
    end = p.run()
    return p.commands, end


def parse(command: str) -> list[Command]:
    return _parse(command)[0]


def _substitution_body(raw: str) -> str | None:
    """The command text inside $(...), `...`, <(...) or >(...), else None."""
    if raw.startswith(('$(', '<(', '>(')):
        return raw[2:-1] if raw.endswith(')') else raw[2:]
    if raw.startswith('`'):
        return raw[1:-1] if len(raw) > 1 and raw.endswith('`') else raw[1:]
    return None


def _options(args: list[Word], value_flags: set[str]) -> tuple[list[tuple[str, Word]], list[Word]]:
    """Split arguments into (flag, value) pairs and positionals. A flag outside value_flags takes no value."""
    opts: list[tuple[str, Word]] = []
    positional: list[Word] = []
    i = 0
    while i < len(args):
        w, t = args[i], args[i].text
        i += 1
        if t == '--':
            positional += args[i:]
            break
        if t.startswith('--') and len(t) > 2:
            name, eq, value = t.partition('=')
            if eq:
                opts.append((name, Word(value, w.expansions, w.quoted)))
            elif name in value_flags and i < len(args):
                opts.append((name, args[i]))
                i += 1
            else:
                opts.append((name, Word('')))
        elif t.startswith('-') and len(t) > 1 and t not in STDIN_PATHS:
            for k in range(1, len(t)):  # a bundle such as -am: each letter is a flag until one takes a value
                flag = '-' + t[k]
                if flag in value_flags:
                    if k + 1 < len(t):
                        opts.append((flag, Word(t[k + 1 :], w.expansions, w.quoted)))
                    elif i < len(args):
                        opts.append((flag, args[i]))
                        i += 1
                    break
                opts.append((flag, Word('')))
        else:
            positional.append(w)
    return opts, positional


# --- the scan --------------------------------------------------------------------------------------------------


def _git_config(key: str, cwd: Path, all_values: bool = False) -> list[str]:
    args = ['git', 'config', '--get-all' if all_values else '--get', key]
    r = subprocess.run(args, capture_output=True, text=True, errors='replace', check=False, cwd=cwd)
    return r.stdout.splitlines() if r.returncode == 0 else []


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


def _is_image(data: bytes) -> bool:
    return data.startswith(IMAGE_MAGIC) or (data[:4] == b'RIFF' and data[8:12] == b'WEBP')


def _scan_file(path: Path, denylist: list[str]) -> list:
    try:
        data = path.read_bytes()
    except OSError as e:
        raise pii_scan.ScanError(f'cannot read {path}: {e}') from e
    if _is_image(data):
        return []
    text = data.decode(errors='replace')
    blob = _base64_blob(text)
    if blob is None:
        return pii_scan.scan_text(text, str(path), denylist)
    if _is_image(blob):  # base64 text looks like key-shaped tokens, so scan what it encodes
        return []
    return pii_scan.scan_text(blob.decode(errors='replace'), f'{path} (decoded)', denylist)


def _has_head(cwd: Path) -> bool:
    r = subprocess.run(['git', 'rev-parse', '--verify', '-q', 'HEAD'], capture_output=True, check=False, cwd=cwd)
    return r.returncode == 0


class _Scanner:
    def __init__(self, command: str, cwd: Path, denylist: list[str]):
        self.command = command
        self.denylist = denylist
        self.hits: list = []
        self.scanned: list[str] = []
        self.vars: dict[str, str | None] = dict(os.environ)  # None: set in this line to something unknown
        self.cwd_by_scope: dict[tuple, Path | None] = {(): cwd}
        self.dir_stack: list[Path | None] = []
        # files written earlier in this line: True when their text is in the command (scanned with it)
        self.written: dict[Path, bool] = {}
        self.git_env_redirect = False
        self.commits = bool(re.search(r'\bcommit\b', command))

    # --- context ---

    def cwd(self, scope: tuple) -> Path | None:
        for k in range(len(scope), -1, -1):
            if scope[:k] in self.cwd_by_scope:
                return self.cwd_by_scope[scope[:k]]
        return None

    def resolve(self, w: Word, cwd: Path | None) -> str | None:
        """The word's text with each `$NAME`, `$(pwd)` or `$(git rev-parse --show-toplevel)` filled in."""
        text = w.text
        for raw in w.expansions:
            m = SIMPLE_VAR.match(raw)
            if m:
                value = self.vars.get(m.group(1) or m.group(2))
            elif _substitution_body(raw) is not None and _substitution_body(raw).split() == ['pwd'] and cwd:
                value = str(cwd)
            elif (
                _substitution_body(raw) is not None
                and _substitution_body(raw).split() == ['git', 'rev-parse', '--show-toplevel']
                and cwd
                and cwd.is_dir()
            ):
                r = subprocess.run(
                    ['git', 'rev-parse', '--show-toplevel'], capture_output=True, text=True, check=False, cwd=cwd
                )
                value = r.stdout.strip() if r.returncode == 0 else None
            else:
                value = None
            if value is None:
                return None
            text = text.replace(raw, value, 1)
        return text

    def path(self, w: Word, cwd: Path | None) -> Path:
        text = self.resolve(w, cwd)
        if text is None:
            raise pii_scan.ScanError(
                f'the path `{w.text}` uses a shell variable or substitution the hook cannot resolve'
            )
        if cwd is None:
            raise pii_scan.ScanError('cannot tell which directory the command runs in')
        return cwd / os.path.expanduser(text)

    # --- what the command reads ---

    def visible(self, raw: str, cwd: Path | None, depth: int = 0) -> list:
        """Hits for an expansion the hook can see through, or a ScanError for one it cannot."""
        if depth > MAX_NESTING:
            raise pii_scan.ScanError('substitutions nested too deeply to check')
        m = SIMPLE_VAR.match(raw)
        if m and self.vars.get(m.group(1) or m.group(2)) is not None:
            return pii_scan.scan_text(
                self.vars[m.group(1) or m.group(2)], f'<${m.group(1) or m.group(2)}>', self.denylist
            )
        inner = _substitution_body(raw)
        if inner is not None:
            cmds = parse(inner)
            if len(cmds) == 1:
                c, words = cmds[0], [w.text for w in cmds[0].words]
                if words == ['cat'] and c.heredocs and not c.stdin_files:
                    return self.expansion_hits([x for h in c.heredocs for x in h.expansions], cwd, depth + 1)
                if words == ['cat'] and len(c.stdin_files) == 1:
                    return self.file_hits(c.stdin_files[0], c, cwd)
                if len(words) == 2 and words[0] == 'cat' and not c.stdin_files:
                    return self.file_hits(c.words[1], c, cwd)
                if not words and len(c.stdin_files) == 1:
                    return self.file_hits(c.stdin_files[0], c, cwd)
        shown = raw if len(raw) <= 40 else raw[:37] + '...'
        raise pii_scan.ScanError(
            f'`{shown}` puts text into a git or gh write that the hook cannot see; put the text in the command, a '
            "quoted heredoc (<<'EOF') or a file passed with --body-file / -F"
        )

    def expansion_hits(self, expansions: list[str], cwd: Path | None, depth: int = 0) -> list:
        hits = []
        for raw in expansions:
            hits += self.visible(raw, cwd, depth)
        return hits

    def stdin_hits(self, cmd: Command, cwd: Path | None) -> list:
        """The text a `-` file argument reads. Heredocs and here-strings are part of the scanned command text."""
        if cmd.heredocs or cmd.herestrings:
            hits = self.expansion_hits([x for h in cmd.heredocs for x in h.expansions], cwd)
            return hits + self.expansion_hits([x for w in cmd.herestrings for x in w.expansions], cwd)
        if cmd.stdin_files:
            return self.file_hits(cmd.stdin_files[0], cmd, cwd)
        raise pii_scan.ScanError('the text comes from stdin, which the hook cannot read; use a file or a heredoc')

    def file_hits(self, w: Word, cmd: Command, cwd: Path | None) -> list:
        if w.text in STDIN_PATHS and not w.expansions:
            return self.stdin_hits(cmd, cwd)
        p = self.path(w, cwd)
        if p in self.written:
            if self.written[p]:
                return []  # its text is in the command, which is scanned
            raise pii_scan.ScanError(f'{p} is written earlier in this command by something the hook cannot see')
        return _scan_file(p, self.denylist)

    def note_writes(self, cmd: Command, words: list[Word], cwd: Path | None) -> None:
        if not cmd.stdout_files:
            return
        name = os.path.basename(words[0].text) if words else ''
        literal_words = all(not w.expansions for w in words)
        literal_heredocs = all(not h.expansions for h in cmd.heredocs)
        visible = (name == 'cat' and len(words) == 1 and (cmd.heredocs or cmd.herestrings) and literal_heredocs) or (
            name in ('echo', 'printf') and literal_words and not cmd.heredocs
        )
        for w in cmd.stdout_files:
            text = self.resolve(w, cwd)
            if text is not None and cwd is not None:
                self.written[cwd / os.path.expanduser(text)] = bool(visible)

    # --- commands ---

    def scan(self, commands: list[Command], scope: tuple = (), depth: int = 0) -> None:
        if depth > MAX_NESTING:
            raise pii_scan.ScanError('commands nested too deeply to check')
        for cmd in commands:
            self.scan_command(cmd, scope + cmd.scope, depth)

    def scan_command(self, cmd: Command, scope: tuple, depth: int) -> None:
        cwd = self.cwd(scope)
        # commands inside $(...), `...` and <(...) run too, in a subshell of this one
        sub_scope = (*scope, -(depth + 1))
        self.cwd_by_scope[sub_scope] = cwd
        expansions = [x for w in cmd.all_words() for x in w.expansions] + [
            x for h in cmd.heredocs for x in h.expansions
        ]
        for raw in expansions:
            if (inner := _substitution_body(raw)) is not None:
                self.scan(parse(inner), sub_scope, depth + 1)

        words = list(cmd.words)
        assignments = []
        while words and (words[0].text in RESERVED or ASSIGNMENT.match(words[0].text)):
            w = words.pop(0)
            if m := ASSIGNMENT.match(w.text):
                assignments.append((m.group(1), w))
        local_git_env = any(name in GIT_REDIRECT_ENV for name, _ in assignments)
        if not words:  # bare assignments set shell variables for the rest of the line
            self.git_env_redirect |= local_git_env  # an exported one points every later git elsewhere
            for name, w in assignments:
                self.set_var(name, w, cwd)
            return
        name = os.path.basename(words[0].text)
        if name in ('export', 'declare', 'typeset', 'readonly'):
            for w in words[1:]:
                if m := ASSIGNMENT.match(w.text):
                    self.git_env_redirect |= m.group(1) in GIT_REDIRECT_ENV
                    self.set_var(m.group(1), w, cwd)
            return
        if name == 'unset':
            for w in words[1:]:
                self.vars.pop(w.text, None)
            return
        if name in ('cd', 'pushd', 'popd'):
            self.change_dir(name, words, scope, cwd)
            return
        self.note_writes(cmd, words, cwd)
        if name in SHELLS:
            self.scan_shell(cmd, words, scope, cwd, depth)
            return
        if name == 'eval':
            text = [self.resolve(w, cwd) for w in words[1:]]
            if any(t is None for t in text):
                raise pii_scan.ScanError('eval of a variable or substitution the hook cannot resolve')
            self.scan(parse(' '.join(text)), scope, depth + 1)
            return
        k = next((i for i, w in enumerate(words) if os.path.basename(w.text) in ('git', 'gh')), None)
        if k is None:
            return
        before = [w.text for w in words[:k]]
        local_git_env |= any(m.group(1) in GIT_REDIRECT_ENV for t in before if (m := ASSIGNMENT.match(t)))
        if os.path.basename(words[k].text) == 'git':
            self.scan_git(cmd, words[k:], cwd, local_git_env, 'xargs' in before)
        else:
            self.scan_gh(cmd, words[k:], cwd, 'xargs' in before)

    def set_var(self, name: str, w: Word, cwd: Path | None) -> None:
        value = Word(w.text.split('=', 1)[1], w.expansions, w.quoted)
        self.vars[name] = self.resolve(value, cwd)

    def change_dir(self, name: str, words: list[Word], scope: tuple, cwd: Path | None) -> None:
        if name == 'popd':
            self.cwd_by_scope[scope] = self.dir_stack.pop() if self.dir_stack else None
            return
        args = [w for w in words[1:] if not w.text.startswith('-') or w.text == '-']
        target = args[0] if args else Word('~')
        text = self.resolve(target, cwd)
        new = None if text is None or cwd is None or text == '-' else cwd / os.path.expanduser(text)
        if name == 'pushd':
            self.dir_stack.append(cwd)
        self.cwd_by_scope[scope] = new

    def scan_shell(self, cmd: Command, words: list[Word], scope: tuple, cwd: Path | None, depth: int) -> None:
        for i, w in enumerate(words[1:], start=1):
            if re.fullmatch(r'-[a-zA-Z]*c[a-zA-Z]*', w.text):
                if i + 1 >= len(words):
                    return
                script = self.resolve(words[i + 1], cwd)
                if script is None:
                    raise pii_scan.ScanError(f'`{words[0].text} -c` runs a script the hook cannot resolve')
                self.scan(parse(script), scope, depth + 1)
                return
        if any(not w.text.startswith('-') for w in words[1:]):
            return  # runs a script file, which the hook does not read
        if cmd.heredocs or cmd.herestrings:
            for h in cmd.heredocs:
                self.scan(parse(h.body), scope, depth + 1)
            for w in cmd.herestrings:
                text = self.resolve(w, cwd)
                if text is None:
                    raise pii_scan.ScanError('a shell script from a here-string the hook cannot resolve')
                self.scan(parse(text), scope, depth + 1)
            return
        raise pii_scan.ScanError(f'`{words[0].text}` reads its script from stdin, which the hook cannot see')

    # --- git ---

    def scan_git(self, cmd: Command, words: list[Word], cwd: Path | None, local_env: bool, xargs: bool) -> None:
        sub, args, git_cwd = self.git_subcommand(words, cwd)
        if sub not in ('add', 'commit', 'push') or (sub == 'add' and not self.commits):
            return
        if xargs:
            raise pii_scan.ScanError(f'xargs adds arguments to `git {sub}` that the hook cannot see')
        if local_env or self.git_env_redirect:
            raise pii_scan.ScanError('GIT_DIR, GIT_WORK_TREE or GIT_INDEX_FILE point git elsewhere; use `git -C <dir>`')
        if git_cwd is None:
            raise pii_scan.ScanError(f'cannot tell which directory `git {sub}` runs in; use a literal path')
        if not git_cwd.is_dir():
            if sub == 'push':
                raise pii_scan.ScanError(f'{git_cwd} does not exist yet, so the push cannot be checked')
            return  # a repository this line creates: nothing to publish until it is pushed, which is scanned
        if sub == 'add':
            self.hits += self.scan_git_add(args, git_cwd)
        elif sub == 'commit':
            self.hits += self.scan_git_commit(cmd, args, git_cwd)
        else:
            self.hits += self.scan_git_push(args, git_cwd)
        self.scanned.append(f'git {sub}')

    def git_subcommand(self, words: list[Word], cwd: Path | None) -> tuple[str, list[Word], Path | None]:
        i = 1
        while i < len(words) and words[i].text.startswith('-'):
            t = words[i].text
            if t.startswith(('--git-dir', '--work-tree')):
                raise pii_scan.ScanError(
                    'git --git-dir / --work-tree: use `git -C <dir>` so the hook scans that repository'
                )
            if t == '-C' and i + 1 < len(words):
                text = self.resolve(words[i + 1], cwd)
                cwd = None if cwd is None or text is None else cwd / os.path.expanduser(text)
            i += 2 if t in GIT_GLOBAL_VALUE else 1
        if i >= len(words):
            return '', [], cwd
        sub, args = words[i].text, words[i + 1 :]
        if sub not in GIT_BUILTINS and cwd is not None and cwd.is_dir() and re.fullmatch(r'[\w.-]+', sub):
            alias = _git_config(f'alias.{sub}', cwd)
            if alias and alias[0].startswith('!'):
                if re.search(r'\b(?:commit|push)\b', alias[0]):
                    raise pii_scan.ScanError(
                        f'the git alias `{sub}` runs a shell command; run the git command directly'
                    )
            elif alias:
                expanded = shlex.split(alias[0])
                sub, args = expanded[0], [Word(t) for t in expanded[1:]] + args
        return sub, args, cwd

    def base(self, cwd: Path) -> str:
        return 'HEAD' if _has_head(cwd) else EMPTY_TREE

    def scan_git_add(self, args: list[Word], cwd: Path) -> list:
        """What `git add` will stage: this hook runs before the command, so the index does not show it yet."""
        paths = [w.text for w in args if not w.text.startswith('-')]
        if any(w.expansions for w in args):
            paths = []  # cannot tell which paths: scan every change
        hits = pii_scan.scan_diff(pii_scan.git_diff([self.base(cwd), '--', *paths], cwd), self.denylist)
        for f in pii_scan.git(['ls-files', '-o', '--exclude-standard', '--', *paths], cwd).splitlines():
            hits += _scan_file(cwd / f, self.denylist)
        return hits

    def scan_git_commit(self, cmd: Command, args: list[Word], cwd: Path) -> list:
        opts, paths = _options(args, GIT_COMMIT_VALUE)
        flags = {f for f, _ in opts}
        hits = pii_scan.scan_diff(pii_scan.git_diff(['--cached'], cwd), self.denylist)
        if paths or flags & {'-a', '--all', '--pathspec-from-file'}:
            # these commit working-tree content the index does not hold yet
            pathspec = (
                [] if flags & {'-a', '--all', '--pathspec-from-file'} or any(w.expansions for w in paths) else paths
            )
            diff = pii_scan.git_diff([self.base(cwd), '--', *[w.text for w in pathspec]], cwd)
            hits += pii_scan.scan_diff(diff, self.denylist)
        for flag, value in opts:
            if flag in GIT_COMMIT_TEXT:
                hits += self.expansion_hits(value.expansions, cwd)
            elif flag in GIT_COMMIT_FILES:
                hits += self.file_hits(value, cmd, cwd)
        return hits

    def scan_git_push(self, args: list[Word], cwd: Path) -> list:
        remote, refspecs, sources, delete, tags = None, [], [], False, set()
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
                sources += ['--all']
                tags.add('*')
            elif t in ('--tags', '--follow-tags'):
                sources.append('--tags')
                tags.add('*')
            elif t in ('-d', '--delete'):
                delete = True
            elif t.startswith('-'):
                pass
            elif remote is None:
                remote = t
            elif (text := self.resolve(args[i], cwd)) is None:
                sources += ['--branches', '--tags']  # cannot see which ref: scan every local branch and tag
                tags.add('*')
            else:
                refspecs.append(text)
            i += 1
        if delete and not sources:
            return []
        if not refspecs and not sources:
            refspecs = _git_config(f'remote.{remote or "origin"}.push', cwd, all_values=True)
            if not refspecs:
                sources = ['HEAD']
                if _git_config('push.default', cwd) == ['matching']:
                    sources.append('--branches')
        for spec in refspecs:
            src = spec.lstrip('+').split(':', 1)[0]
            if not src:
                continue  # `:branch` deletes a remote branch
            if '*' in src:
                sources.append('--glob=' + (src if src.startswith('refs/') else 'refs/heads/' + src))
                if src.startswith('refs/tags/'):
                    tags.add('*')
            else:
                sources.append(src)
                tags.add(src.removeprefix('refs/tags/'))
        return self.scan_unpushed(sources, cwd) + self.scan_tag_messages(tags, cwd)

    def scan_unpushed(self, sources: list[str], cwd: Path) -> list:
        """Every commit reachable from `sources` that no remote-tracking ref has: its patch and its message."""
        if not pii_scan.git(['for-each-ref', '--count=1', 'refs/remotes'], cwd).strip():
            raise pii_scan.ScanError('no remote-tracking refs to compare the pushed commits against; run `git fetch`')
        revs = [*sources, '--not', '--remotes', '--']
        patches = pii_scan.git(['log', '-p', '--cc', *pii_scan.DIFF_PLAIN, '--format=commit %H', *revs], cwd)
        hits = pii_scan.scan_diff(patches, self.denylist)
        messages = pii_scan.git(['log', '--no-color', '--format=%H%n%B', *revs], cwd)
        return hits + pii_scan.scan_text(messages, '<commit messages>', self.denylist)

    def scan_tag_messages(self, tags: set[str], cwd: Path) -> list:
        """Annotated tag messages: `*` for every tag, else the tags named in the push."""
        if not tags:
            return []
        listing = pii_scan.git(['for-each-ref', '--format=%(objecttype) %(refname:short)', 'refs/tags'], cwd)
        hits = []
        for line in listing.splitlines():
            kind, _, name = line.partition(' ')
            if kind == 'tag' and ('*' in tags or name in tags):
                text = pii_scan.git(['for-each-ref', '--format=%(contents)', f'refs/tags/{name}'], cwd)
                hits += pii_scan.scan_text(text, f'<tag {name} message>', self.denylist)
        return hits

    # --- gh ---

    def scan_gh(self, cmd: Command, words: list[Word], cwd: Path | None, xargs: bool) -> None:
        words = list(words)
        while len(words) > 2 and words[1].text in ('-R', '--repo'):  # gh -R owner/repo pr create ...
            del words[1:3]
        if len(words) > 1 and words[1].text.startswith('--repo='):
            del words[1]
        if not self.is_gh_write(words, cwd):
            return
        if xargs:
            raise pii_scan.ScanError('xargs adds arguments to a gh write that the hook cannot see')
        if cwd is None:
            raise pii_scan.ScanError('cannot tell which directory the gh command runs in; use a literal path')
        group = words[1].text
        sub = words[2].text if len(words) > 2 else ''
        args = words[2:] if group == 'api' else words[3:]
        opts, positional = _options(args, GH_VALUE.get(group, set()))
        if group not in GH_VALUE:  # unknown command: every flag value counts as text
            opts = [(t.text, args[i + 1]) for i, t in enumerate(args[:-1]) if t.text.startswith('-')]
        hits = []
        files: list[Word] = []
        for flag, value in opts:
            if flag in GH_FILES.get(group, set()):
                files.append(value)
            elif group == 'api' and flag in ('-F', '--field') and '=@' in value.text:
                files.append(Word(value.text.split('=@', 1)[1], value.expansions, value.quoted))
            elif flag in _GH_TEXT or group not in GH_VALUE:
                hits += self.text_value_hits(value, cwd)
        if (group, sub) == ('gist', 'create'):
            files += positional or [Word('-')]  # no file: gist reads stdin
        elif (group, sub) in (('release', 'create'), ('release', 'upload')):
            files += [Word(w.text.split('#', 1)[0], w.expansions, w.quoted) for w in positional[1:]]
        for w in files:
            hits += self.file_hits(w, cmd, cwd)
        pushes = (group, sub) == ('pr', 'create') or (
            (group, sub) == ('repo', 'create') and ('--push', Word('')) in opts
        )
        if pushes and cwd.is_dir():
            hits += self.scan_unpushed(['HEAD'], cwd)  # gh pushes the branch itself when it is not pushed yet
        self.hits += hits
        self.scanned.append(' '.join(w.text for w in words[:3]))

    def text_value_hits(self, value: Word, cwd: Path | None) -> list:
        hits = []
        for raw in value.expansions:
            hits += self.visible(raw, cwd)
        return hits

    def is_gh_write(self, words: list[Word], cwd: Path | None) -> bool:
        texts = [w.text for w in words]
        group, sub = (texts[1:2] or [''])[0], (texts[2:3] or [''])[0]
        if group == 'api':
            opts, positional = _options(words[2:], GH_VALUE['api'])
            methods = [v.text.upper() for f, v in opts if f in ('-X', '--method')]
            if methods:
                return methods[0] != 'GET'  # with GET, -f/-F become query parameters
            if positional and positional[0].text == 'graphql':
                return bool(re.search(r'\bmutation\b', self.command))
            return any(GH_API_WRITE_FLAGS.match(t) for t in texts[2:])
        if not group or group in GH_READ_GROUPS:
            return False
        return sub not in GH_READ.get(group, set())


def main() -> int:
    global pii_scan  # imported lazily, so a command without git or gh costs no import
    try:
        payload = json.loads(sys.stdin.read())
        if not isinstance(payload, dict):
            raise TypeError('not an object')
        if payload.get('tool_name') != 'Bash':
            return 0
        tool_input = payload.get('tool_input') or {}
        if not isinstance(tool_input, dict):
            raise TypeError('tool_input is not an object')
        command = tool_input.get('command') or ''
        if not isinstance(command, str):
            raise TypeError('command is not a string')
    except (ValueError, TypeError) as e:
        _deny(f'PII guard: the hook input is not valid ({e}), so the command is blocked.')
        return 0
    if not MENTIONS_GIT_OR_GH.search(command):
        return 0
    cwd = Path(payload.get('cwd') or os.environ.get('CLAUDE_PROJECT_DIR') or os.getcwd())

    sys.path.insert(0, str(Path(__file__).resolve().parent))
    try:
        import pii_scan as scanner
    except Exception as e:  # noqa: BLE001 - without the scanner nothing can be checked, so block
        _deny(f'PII guard: the scanner did not load ({type(e).__name__}: {e}), so the command is blocked.')
        return 0
    pii_scan = scanner

    try:
        denylist = pii_scan.load_denylist(cwd / pii_scan.DEFAULT_DENYLIST)
        s = _Scanner(command, cwd, denylist)
        s.scan(parse(command))
        hits = s.hits
        if s.scanned:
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
            f'PII guard: {", ".join(dict.fromkeys(s.scanned))} would publish text that looks like customer data '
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
