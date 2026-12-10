"""The shell parser and the scan behind pii_guard_hook.py.

`check(command, cwd, denylist)` parses a Bash command the way the shell will and returns what it would
publish as pii_scan hits, plus the names of the writes it scanned. It raises pii_scan.ScanError for a
command it cannot check. Standard library only, Python 3.9+. See pii_guard_hook.py for what it covers.

Two rules keep it sound without modelling every command:

- Everything the hook reads (the index, the working tree, refs, files) is read before the command runs. So
  a git add, commit or push, or a gh write that reads a file or pushes, must not come after a command that
  can change those: anything outside a short list of read-only commands. Such a line is refused with a
  request to split it, unless the earlier command is a file write whose text is in the command itself.
  That file is trusted only until a later command that may change files runs.
- Text, paths, directories and command names that come from something the hook cannot see are refused.
"""

from __future__ import annotations

import base64
import binascii
import fnmatch
import json
import os
import re
import shlex
import subprocess
from dataclasses import dataclass, field
from functools import lru_cache
from pathlib import Path

import pii_scan
from pii_guard_hook import spellings

ScanError = pii_scan.ScanError
GH_FLAGS = Path(__file__).with_name('gh_flags.json')
MAX_DEPTH = 16  # nested subshells, substitutions and scripts

NAME_RE = re.compile(r'^[A-Za-z_][A-Za-z0-9_]*$')
ASSIGNMENT = re.compile(r'^([A-Za-z_][A-Za-z0-9_]*)(\+?)=')
SIMPLE_VAR = re.compile(r'^\$(?:([A-Za-z_][A-Za-z0-9_]*)|\{([A-Za-z_][A-Za-z0-9_]*)\})$')
RESERVED = {'if', 'then', 'else', 'elif', 'fi', 'do', 'done', 'while', 'until', 'esac', '{', '}', '!', 'time'}
SHELLS = {'bash', 'sh', 'zsh', 'dash', 'ksh', 'fish'}
# a git or gh command written as text, for another program to run: `trap 'git push' EXIT`, `python3 -c "..."`
GIT_TEXT = re.compile(
    r'(?<![\w.-])(?:git\s+-{0,2}\w|gh\s+(?:(?:-R|--repo)[=\s]+\S+\s+)?(?:api\b|\w+\s+(?:create|new|comment|edit|review|merge|upload|close|reopen|'
    r'delete|set|ready|lock)\b)|git-(?:push|send-pack|http-push|commit|subtree)\b)'
    r"|['\"](?:git|gh)['\"]\s*,"  # a program run in list form: ['git', 'push']
)
# Interpreters whose inline program (-c, -e, a heredoc) may run git: refused when it starts a process and names git
INTERPRETER = re.compile(r'^(?:(?:python|node|nodejs|ruby|irb|perl|php)[\d.]*|deno|bun|osascript|g?awk|mawk|nawk)$')
# Programs that may run any command their code names (`exec git`, `!git`, `\\! git`, `syscmd(git)`): any git or
# gh in the line counts. Only the command that runs counts, so `grep -rn expect` is a search.
ANY_RUNNER = re.compile(
    r'^(?:(?:lua|luajit|julia|tclsh|wish)[\d.]*|expect|Rscript|R|pwsh|powershell|ed|ex|dc|psql|mysql|m4|gm4|vim|vi'
    r'|nvim|lldb|gdb)$'
)
MAKES = {'make', 'gmake', 'gnumake'}
# make reads its makefile from stdin or the line: `-f -`, `--file=-`, `-f /dev/fd/3`, `-f <(printf ...)`
MAKEFILE_FROM_STDIN = re.compile(r'^(?:-f|--file=|--makefile=)?(?:(?:-|/dev/stdin|/dev/fd/\d+|/proc/self/fd/\d+)$|<\()')
# a call that starts a process, so prose that only names `system` or `exec` is not one
RUNS_PROCESS = re.compile(
    r'\b(?:subprocess\b|os\.(?:system|popen|exec\w*|spawn\w*|posix_spawn\w*)\b|pty\.spawn|pexpect\b|'
    r'from\s+(?:os|posix|pty)\s+import\b|import_module|__import__|child_process|'
    r'(?:exec|execFile|spawn)(?:Sync)?\(|execa\s*\(|Popen\s*\(|spawn_?[sS]ync|IO\.popen|Open3\.|Kernel\.|'
    r'(?:Process|PTY)\.spawn|(?:shell_exec|passthru|proc_open|popen)\s*\(|Bun\.(?:spawn|\$)|create_subprocess_|'
    r'webbrowser\.|pipepager|NSTask|'
    r'Deno\.(?:Command|run)\b|do shell script|doShellScript|readpipe|os\.execute|io\.popen|system2\s*\()'
    r"|\b(?:system|exec)(?:\(|\s*\{|\s+[\"'$@]|\s+\(\s*[\"'$@]|\s+q[qwx]?\b)"
    r'|IPC::|\bopen[23]\s*\('  # perl -MIPC::Open2
    # a process start named as data: `getattr(os, "system")`, ruby `send(:system, ...)`
    r'|[\'\":](?:system|popen|spawn\w*|exec[lv]?\w*|Popen|check_output|check_call|getoutput)\b[\'\"]?'
)
# perl, ruby and php also run a command in backticks, qx() or %x(); awk pipes to one
RUNS_PROCESS_BY = {
    'perl': re.compile(r'`|\bqx\b' r"|\bopen\b(?:(?!\bopen\b)[^;]){0,500}?(?:\|\s*[\"']|[\"']\s*-?\|)"),
    'ruby': re.compile(r'`|%x|\bopen\s*(?:\(\s*)?["\']\|'),
    'php': re.compile(r'`'),
    # `print x | "sort"`, `print x | cmd`, one `print` at a time so the scan stays linear
    'awk': re.compile(r'\bprintf?\b(?:(?!\bprintf?\b)[^\n|])*\||\|&?\s*getline|\|&'),
    'sqlite': re.compile(r"(?:^|[\s'\"])\.(?:s[hy]|o|i|re|ex)[a-z]*\b|\bedit\s*\("),
    'any': re.compile(r'[\s\S]'),  # make recipes and ANY_RUNNER programs run what they name
}
# git or gh as any shell or make recipe may run it: `true;git`, `@git`, `\\git`, `/usr/libexec/git-core/git-push`
RUNNER_GIT = re.compile(r'(?<![\w.])(?:git|gh)(?!\w)')
# Run the program named in a variable: PAGER='git push' git log
PROGRAM_ENV = {
    'PAGER', 'GIT_PAGER', 'MANPAGER', 'EDITOR', 'VISUAL', 'GIT_EDITOR', 'GIT_SEQUENCE_EDITOR', 'GIT_SSH_COMMAND',
    'GIT_SSH', 'GIT_EXTERNAL_DIFF', 'GIT_ASKPASS', 'SSH_ASKPASS', 'GH_PAGER', 'GH_EDITOR', 'BROWSER', 'GH_BROWSER',
}  # fmt: skip
# Run their arguments as a command, with arguments the hook cannot see
ARG_RUNNERS = {'xargs', 'find', 'parallel', 'watch'}
# Take a command and run it: the command after them is what runs
WRAPPERS = {
    'env', 'command', 'builtin', 'exec', 'nohup', 'nice', 'sudo', 'timeout', 'caffeinate', 'stdbuf', 'ionice',
    'chronic', 'unbuffer', 'doas', 'gtimeout',
}  # fmt: skip
# Change nothing the hook reads (with no output redirect into a file)
INERT = {
    'cd', 'pushd', 'popd', 'echo', 'printf', 'ls', 'pwd', 'true', 'false', ':', 'test', '[', '[[', 'sleep', 'date',
    'whoami', 'which', 'type', 'command', 'export', 'unset', 'set', 'shopt', 'local', 'declare', 'typeset',
    'readonly', 'read', 'mkdir', 'cat', 'head', 'tail', 'wc', 'grep', 'egrep', 'fgrep',
    'cut', 'tr', 'jq', 'diff', 'cmp', 'stat', 'basename', 'dirname', 'realpath', 'readlink', 'printenv',
    'du', 'df', 'column', 'nl', 'tac', 'rev', 'shasum', 'sha256sum', 'md5', 'md5sum',
    'od', 'hexdump', 'for', 'select', 'case', 'in', 'wait', 'exit', 'return', 'break', 'continue', 'trap', 'mapfile',
    'readarray', 'let', 'expr', 'seq', 'yes',
}  # fmt: skip
# Their arguments are data: a git or gh word among them is not run
ARG_COMMANDS = {
    'echo', 'printf', 'grep', 'egrep', 'fgrep', 'rg', 'ag', 'which', 'type', 'man', 'ls', 'cat', 'head', 'tail',
    'wc', 'sed', 'awk', 'jq', 'test', '[', '[[', 'file', 'stat', 'basename', 'dirname',
}  # fmt: skip
GIT_REDIRECT_ENV = {'GIT_DIR', 'GIT_WORK_TREE', 'GIT_INDEX_FILE', 'GIT_OBJECT_DIRECTORY', 'GIT_NAMESPACE'}
GIT_GLOBAL_VALUE = {'-C', '-c', '--config-env', '--namespace', '--super-prefix', '--exec-path'}
# `git -c` keys that change which commits a push sends, what a subcommand means, or run a program
GIT_CONFIG_REFUSED = (
    'alias.', 'remote.', 'push.', 'branch.', 'include.', 'includeif.', 'core.hookspath', 'core.sshcommand',
    'core.fsmonitor', 'core.pager', 'pager.', 'core.editor', 'sequence.editor', 'filter.', 'credential.',
)  # fmt: skip
# fmt: off
GIT_BUILTINS = {
    'add', 'am', 'apply', 'bisect', 'blame', 'branch', 'cat-file', 'checkout', 'cherry-pick', 'clean', 'clone',
    'commit', 'config', 'describe', 'diff', 'fetch', 'for-each-ref', 'format-patch', 'fsck', 'gc', 'grep', 'help',
    'init', 'log', 'ls-files', 'ls-remote', 'ls-tree', 'merge', 'merge-base', 'mv', 'notes', 'pull', 'push',
    'rebase', 'reflog', 'remote', 'reset', 'restore', 'rev-list', 'rev-parse', 'revert', 'rm', 'shortlog', 'show',
    'sparse-checkout', 'stage', 'stash', 'status', 'submodule', 'switch', 'symbolic-ref', 'tag', 'update-index',
    'update-ref', 'worktree', 'maintenance', 'prune', 'repack', 'pack-refs', 'archive', 'bundle', 'commit-tree',
    'hash-object', 'write-tree', 'read-tree', 'mktree', 'replace', 'interpret-trailers', 'stripspace',
    'check-ref-format', 'show-branch', 'annotate', 'verify-pack', 'mergetool', 'difftool', 'gui', 'citool',
    'rerere',
}
# subcommands whose arguments may hold a command to run: `git rebase -x 'git push'`
GIT_RUNS_TEXT = {'submodule', 'bisect', 'rebase', 'mergetool', 'difftool', 'worktree'}
GIT_READ = {
    'status', 'diff', 'log', 'show', 'rev-parse', 'ls-files', 'ls-tree', 'ls-remote', 'cat-file', 'for-each-ref',
    'rev-list', 'merge-base', 'shortlog', 'describe', 'blame', 'grep', 'count-objects', 'var', 'help', 'version',
    'check-ignore', 'check-attr', 'name-rev', 'whatchanged', 'show-ref', 'diff-tree', 'diff-index', 'diff-files',
    'cherry', 'range-diff', 'fsck', 'verify-commit', 'verify-tag', 'merge-tree', 'show-index',
}
GIT_COMMIT_FLAGS = {
    '--author', '--cleanup', '--date', '--file', '--fixup', '--message', '--pathspec-from-file', '--reedit-message',
    '--reuse-message', '--squash', '--template', '--trailer', '-C', '-F', '-c', '-m', '-t',
}
# fmt: on
GIT_COMMIT_TEXT = {'-m', '--message', '--trailer', '--author'}
GIT_COMMIT_FILES = {'-F', '--file', '-t', '--template'}
GIT_PUSH_VALUE = {'-o', '--push-option', '--receive-pack', '--exec', '--repo'}
EMPTY_TREE = '4b825dc642cb6eb9a060e54bf8d69288fbee4904'
# gh commands that publish nothing; every other gh command is scanned
GH_READ = {
    'pr': {'view', 'list', 'status', 'diff', 'checks', 'checkout'},
    'issue': {'view', 'list', 'status'},
    'run': {'view', 'list', 'watch', 'download'},
    'workflow': {'view', 'list'},
    'release': {'view', 'list', 'download', 'verify', 'verify-asset'},
    'repo': {'view', 'list', 'clone', 'read-file', 'read-dir'},
    'gist': {'view', 'list', 'clone'},
    'label': {'list'},
    'cache': {'list'},
    'secret': {'list'},
    'variable': {'list', 'get'},
    'ruleset': {'view', 'list', 'check'},
    'auth': {'status', 'token'},
    'discussion': {'view', 'list'},
    'alias': {'list'},
    'extension': {'list', 'search'},
}
GH_READ_GROUPS = {
    'search',
    'status',
    'browse',
    'help',
    'version',
    'completion',
    '--version',
    '--help',
    'licenses',
    'co',
}
# gh commands that change local files or branches, so a later add, commit or push cannot trust its scan
GH_STATEFUL = {
    'pr checkout', 'pr merge', 'repo clone', 'repo sync', 'repo fork', 'repo create', 'repo read-file',
    'release download', 'run download', 'issue develop', 'gist clone', 'co',
}  # fmt: skip
# gh value types that carry no free text, so a variable there publishes nothing worth scanning
GH_PLAIN_TYPES = {
    '[HOST/]OWNER/REPO', 'OWNER/REPO', 'branch', 'int', 'number', 'numbers', 'uint', 'float', 'N', 'login', 'user',
    'username', 'date', 'duration', 'SHA', 'expression', 'fields', 'environment', 'organization', 'format', 'name',
    'owner/number', 'repository', 'repositories', 'handle', 'event', 'strings',
}  # fmt: skip
# gh flags whose value is a file to send, beyond those gh's help types as `file`
GH_FILE_FLAGS = {('gist edit', '--add'), ('pr create', '--recover'), ('issue create', '--recover')}
STDIN_PATHS = {'-', '/dev/stdin', '/dev/fd/0', '/proc/self/fd/0'}
IMAGE_MAGIC = (b'\x89PNG\r\n\x1a\n', b'\xff\xd8\xff', b'GIF87a', b'GIF89a')
ANSI_C_ESCAPES = {'n': '\n', 't': '\t', 'r': '\r', '\\': '\\', "'": "'", '"': '"', 'a': '\a', 'e': '\x1b', 'E': '\x1b'}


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
class Write:
    target: Word
    append: bool


@dataclass
class Command:
    words: list[Word] = field(default_factory=list)
    heredocs: list[Heredoc] = field(default_factory=list)
    herestrings: list[Word] = field(default_factory=list)
    stdin_files: list[Word] = field(default_factory=list)
    writes: list[Write] = field(default_factory=list)
    scope: tuple = ()  # the subshells, `( ... )`, this command runs in
    piped: bool = False  # part of a pipeline, so it runs in a subshell
    pipe_last: bool = False  # the last part of a pipeline: zsh runs it in the current shell
    before: str = ''  # the operator before it: '&&', '||', ';' or ''
    after: str = ''  # the operator after it

    def empty(self) -> bool:
        return not (self.words or self.heredocs or self.herestrings or self.stdin_files or self.writes)

    def expansions(self) -> list[str]:
        words = self.words + self.herestrings + self.stdin_files + [w.target for w in self.writes]
        return [x for w in words for x in w.expansions] + [x for h in self.heredocs for x in h.expansions]


def _expansion_end(s: str, i: int, depth: int) -> int | None:
    """End (exclusive) of the expansion that starts at s[i] ('$' or '`'), or None for a literal '$'."""
    n = len(s)
    if s[i] == '`':
        j = i + 1
        while j < n and s[j] != '`':
            j += 2 if s[j] == '\\' else 1
        return min(j + 1, n)
    nxt = s[i + 1] if i + 1 < n else ''
    if nxt == '(':
        return _subparse(s, i + 2, depth + 1)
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


# the commands of each $(...) body, kept from the parse that found its end, so the scan does not parse it again
_SUBSTITUTIONS: dict[tuple[str, int], list[Command]] = {}


def _subparse(s: str, start: int, depth: int) -> int:
    p = _Parser(s, start, True, depth)
    end = p.run()
    if s[end - 1 : end] == ')':
        _SUBSTITUTIONS[(s[start : end - 1], depth)] = p.commands
    return end


def _body_expansions(body: str, depth: int) -> list[str]:
    found, i = [], 0
    while i < len(body):
        if body[i] == '\\':
            i += 2
            continue
        if body[i] in '$`' and (j := _expansion_end(body, i, depth)) is not None:
            found.append(body[i:j])
            i = j
            continue
        i += 1
    return found


def _ansi_c(s: str, i: int) -> tuple[str, int]:
    """Decode one backslash escape of $'...' at s[i] == '\\'; return the text and the next index."""
    c = s[i + 1] if i + 1 < len(s) else '\\'
    if c in 'xuU':
        width = {'x': 2, 'u': 4, 'U': 8}[c]
        m = re.match(f'[0-9a-fA-F]{{1,{width}}}', s[i + 2 :])
        if m:
            return chr(int(m.group(0), 16)), i + 2 + len(m.group(0))
    m = re.match(r'[0-7]{1,3}', s[i + 1 :])
    if m:
        return chr(int(m.group(0), 8)), i + 1 + len(m.group(0))
    return ANSI_C_ESCAPES.get(c, c), i + 2


class _Parser:
    def __init__(self, s: str, i: int, in_subst: bool, depth: int = 0):
        if depth > MAX_DEPTH:
            raise ScanError('substitutions nested too deeply to check')
        self.s, self.i, self.in_subst, self.depth = s, i, in_subst, depth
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
        self.cases: list[int] = []  # the subshell depth of each open `case`
        self.pipe_in = False

    def end_word(self) -> None:
        if self.in_word:
            w = Word(''.join(self.buf), self.exps, self.quoted)
            if self.redirect in ('<<', '<<-'):
                self.pending.append((w, self.cmd, self.redirect == '<<-'))
            elif self.redirect == '<<<':
                self.cmd.herestrings.append(w)
            elif self.redirect == '<':
                self.cmd.stdin_files.append(w)
            elif self.redirect in ('>', '>>') or (
                self.redirect == '>&' and (w.expansions or not (w.text.isdigit() or w.text == '-'))
            ):
                self.cmd.writes.append(Write(w, self.redirect == '>>'))
            elif self.redirect is None:
                if not self.cmd.words and not w.quoted and not w.expansions:
                    if w.text == 'case':
                        self.cases.append(len(self.scope))
                    elif w.text == 'esac' and self.cases:
                        self.cases.pop()
                self.cmd.words.append(w)
            self.redirect = None
        self.buf, self.exps, self.quoted, self.in_word = [], [], False, False

    def end_cmd(self, op: str = ';') -> None:
        self.end_word()
        if not self.cmd.empty():
            self.cmd.scope = tuple(self.scope)
            self.cmd.pipe_last = self.pipe_in and not self.cmd.piped
            self.cmd.piped = self.cmd.piped or self.pipe_in
            self.cmd.after = op
            self.commands.append(self.cmd)
            self.pipe_in = False
            self.cmd = Command(before=op)
            return
        # nothing between: `a |` then a newline or `(`, or the operator after `( ... )`
        if op != ';' and self.commands and len(self.commands[-1].scope) > len(self.scope):
            self.commands[-1].after = op  # `(a) && b`, `(a; b) | c`
        self.cmd = Command(before=op if op != ';' else self.cmd.before)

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
            owner.heredocs.append(Heredoc(body, [] if delim.quoted else _body_expansions(body, self.depth)))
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
            elif c in '$`' and (j := _expansion_end(s, self.i, self.depth)) is not None:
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
            if s[self.i] == '\\':
                text, self.i = _ansi_c(s, self.i)
                self.add(text)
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
        elif s.startswith('<&', self.i):
            self.redirect, self.i = 'dup', self.i + 2  # <&3: another descriptor, not a file
        elif s.startswith('>&', self.i) and not s.startswith('>&>', self.i):
            self.redirect, self.i = '>&', self.i + 2  # 2>&1 copies a descriptor; >&file writes a file
        elif s.startswith('>>', self.i):
            self.redirect, self.i = '>>', self.i + 2
        elif s.startswith('<>', self.i):
            self.redirect, self.i = '>', self.i + 2
        else:
            self.redirect = '<' if s[self.i] == '<' else '>'
            self.i += 1
            if self.i < len(s) and s[self.i] == '|':  # >| clobber
                self.i += 1

    def case_pattern_end(self) -> None:
        """`a|b)` in a case: the words so far are a pattern, not a command."""
        self.end_word()
        words = self.cmd.words
        if words and words[0].text == 'case':
            ins = [k for k, w in enumerate(words) if w.text == 'in']
            self.cmd.words = words[: ins[0] + 1] if ins else words
        else:
            self.cmd.words = []
        self.end_cmd()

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
                if two in ('<(', '>('):
                    j = _subparse(s, self.i + 2, self.depth + 1)
                else:
                    j = _expansion_end(s, self.i, self.depth)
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
            elif two in ('&&', '||', ';;', ';&'):
                self.end_cmd(two if two in ('&&', '||') else ';')
                self.i += 2
            elif two == '|&' or (c == '|' and two != '||'):
                self.cmd.piped = True
                self.end_cmd('|')
                self.pipe_in = True
                self.i += 2 if two == '|&' else 1
            elif two == '&>':
                self.end_word()
                self.redirect = '>'
                self.i += 2
            elif c in ';&':
                self.end_cmd('&' if c == '&' else ';')  # `cd x & git push`: the cd runs in the background
                self.i += 1
            elif c in '<>':
                self.redirection()
            elif c == '(' and not self.in_word:
                self.end_cmd()
                self.scope.append(self.next_scope)
                self.next_scope += 1
                if len(self.scope) > MAX_DEPTH:
                    raise ScanError('subshells nested too deeply to check')
                self.i += 1
            elif c == ')':
                self.i += 1
                if self.cases and self.cases[-1] == len(self.scope):
                    self.case_pattern_end()
                    continue
                self.end_cmd()
                if self.scope:
                    self.scope.pop()
                elif self.in_subst:
                    return self.i
            else:
                self.add(c)
                self.i += 1
        self.end_cmd()
        self.read_heredocs()
        return n


def parse(command: str, depth: int = 0) -> list[Command]:
    if (command, depth) in _SUBSTITUTIONS:
        return _SUBSTITUTIONS[(command, depth)]
    p = _Parser(command, 0, False, depth)
    p.run()
    return p.commands


def _substitution_body(raw: str) -> str | None:
    """The command text inside $(...), `...`, <(...) or >(...), else None."""
    if raw.startswith(('$(', '<(', '>(')):
        return raw[2:-1] if raw.endswith(')') else raw[2:]
    if raw.startswith('`'):
        return raw[1:-1] if len(raw) > 1 and raw.endswith('`') else raw[1:]
    return None


def _options(args: list[Word], spellings: dict[str, tuple[str, str]]) -> tuple[list[tuple[str, Word, str]], list[Word]]:
    """Split arguments into (flag, value, type) and positionals.

    `spellings` maps each spelling of a flag that takes a value (`-b`, `--body`) to (canonical name, value
    type). Any other flag is a boolean, returned with type ''.
    """
    opts: list[tuple[str, Word, str]] = []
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
            canonical, kind = spellings.get(name, (name, ''))
            if eq:
                opts.append((canonical, Word(value, w.expansions, w.quoted), kind or 'string'))
            elif kind and i < len(args):
                opts.append((canonical, args[i], kind))
                i += 1
            else:
                opts.append((canonical, Word(''), ''))
        elif t.startswith('-') and len(t) > 1 and t not in STDIN_PATHS:
            for k in range(1, len(t)):  # a bundle such as -am: each letter is a flag until one takes a value
                canonical, kind = spellings.get('-' + t[k], ('-' + t[k], ''))
                if kind:
                    rest = t[k + 1 :].removeprefix('=')
                    if rest:
                        opts.append((canonical, Word(rest, w.expansions, w.quoted), kind))
                    elif i < len(args):
                        opts.append((canonical, args[i], kind))
                        i += 1
                    break
                opts.append((canonical, Word(''), ''))
        else:
            positional.append(w)
    return opts, positional


def _same_spellings(flags: set[str], kind: str = 'string') -> dict[str, tuple[str, str]]:
    return {f: (f, kind) for f in flags}


@lru_cache(maxsize=1)
def _gh_tables() -> tuple[set[str], dict[str, dict[str, tuple[str, str]]], dict[str, str]]:
    """Known gh groups; for each `group sub` the spellings of its value flags; and gh's built-in aliases
    (`pr new` -> `pr create`). From gh_flags.json."""
    try:
        data = json.loads(GH_FLAGS.read_text())
    except (OSError, ValueError) as e:
        raise ScanError(f'cannot read {GH_FLAGS.name}: {e}') from e
    tables = {}
    for command, flags in data['flags'].items():
        spellings = {}
        for long, (short, kind) in flags.items():
            spellings[long] = (long, kind)
            if short:
                spellings[short] = (long, kind)
        tables[command] = spellings
    return set(data['groups']), tables, data['aliases']


# --- files -----------------------------------------------------------------------------------------------------


def _is_media(data: bytes) -> bool:
    """An image or a video: read by a person before it is published (/pr-uat), and noise as text."""
    return (
        data.startswith(IMAGE_MAGIC)
        or (data[:4] == b'RIFF' and data[8:12] == b'WEBP')
        or data[4:8] == b'ftyp'  # mp4, mov
        or data.startswith(b'\x1a\x45\xdf\xa3')  # webm, mkv
    )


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
        raise ScanError(f'cannot decode the base64 content: {e}') from e


BRACE = re.compile(r'\{([^{},]*,[^{}]*)\}')  # linear: a stray `{` before many commas does not backtrack


def _brace_variants(text: str, limit: int = 32) -> list[str]:
    """`a{b,c}d` -> ['abd', 'acd']: the words a shell's brace expansion makes, so the scan sees joined text.
    At most `limit` words: a JSON body is one brace group split at every comma, and would make millions."""
    todo, out = [text], []
    while todo:
        t = todo.pop()
        m = BRACE.search(t)
        parts = m.group(1).split(',') if m else []
        if not m or len(out) + len(todo) + len(parts) > limit:
            out.append(t)
            continue
        todo += [t[: m.start()] + part + t[m.end() :] for part in parts]
    return out


def _decode(data: bytes) -> str:
    if data.startswith((b'\xff\xfe', b'\xfe\xff')):
        return data.decode('utf-16', errors='replace')
    return data.decode(errors='replace').replace('\x00', '')


def scan_file(path: Path, denylist: list[str]) -> list:
    try:
        data = path.read_bytes()
    except OSError as e:
        raise ScanError(f'cannot read {path}: {e}') from e
    if _is_media(data):
        return []
    text = _decode(data)
    blob = _base64_blob(text)
    if blob is None:
        return pii_scan.scan_text(text, str(path), denylist)
    if _is_media(blob):  # base64 text looks like key-shaped tokens, so scan what it encodes
        return []
    return pii_scan.scan_text(_decode(blob), f'{path} (decoded)', denylist)


# each wrapper's options whose value is the next word: `sudo -u nobody grep`, `timeout -s KILL 10 grep`
WRAPPER_VALUE_OPTIONS = {
    'sudo': {'-u', '-g', '-U', '-C', '-D', '-h', '-p', '-r', '-t', '-T'}, 'doas': {'-u', '-C'},
    'timeout': {'-s', '--signal', '-k', '--kill-after'}, 'gtimeout': {'-s', '--signal', '-k', '--kill-after'},
    'nice': {'-n', '--adjustment'}, 'ionice': {'-c', '-n', '-p', '-P', '-u'}, 'stdbuf': {'-i', '-o', '-e'},
    'env': {'-u', '--unset', '-C', '--chdir', '-P'},
}  # fmt: skip


def _run_index(words: list[Word]) -> int:
    """The index of the word that runs, past wrappers, their options and values, and assignments:
    `sudo -u nobody grep` -> 3, `env A=1 man ls` -> 2. len(words) when only wrappers are given."""
    names = [os.path.basename(w.text) for w in words]
    i, wrapper = 0, ''
    while i < len(names) and (
        names[i] in WRAPPERS
        or names[i].startswith('-')
        or re.fullmatch(r'\d+(?:\.\d+)?[smhd]?', names[i])
        or ASSIGNMENT.match(names[i])
    ):
        if names[i] in WRAPPERS:
            wrapper = names[i]
        i += 2 if names[i] in WRAPPER_VALUE_OPTIONS.get(wrapper, ()) else 1
    return i


def _as_written(w: Word, depth: int) -> str:
    """The word with each $(...) and `...` replaced by the text its commands write, as far as the hook sees it:
    `$(echo 'x')` -> `echo x`, `$(cat <<'EOF' ...)` -> the heredoc, `$(git rev-parse HEAD)` -> `HEAD`."""
    parts, pos = [], 0
    for e in w.expansions:
        k = w.text.find(e, pos)
        if not e.startswith(('$(', '`')) or k < 0:
            continue
        # scan_command parsed this body first, so it parses here too
        inner = parse(_substitution_body(e) or '', depth + 1) if depth < MAX_DEPTH else []
        parts += [w.text[pos:k], ' ', ' '.join(t for c in inner for t in _written(c, depth + 1)), ' ']
        pos = k + len(e)
    return ''.join(parts) + w.text[pos:] if parts else w.text


def _written(cmd: Command, depth: int) -> list[str]:
    """The text a command may write: its words, here-strings and heredocs. For git and gh, not the
    `git log` or `gh pr view` that names the command, but the rest: `--format=...` and `--jq` print text the
    line wrote."""
    words = cmd.words
    i = _run_index(words)
    if i < len(words) and _command_name(words[i].text) in ('git', 'gh'):
        j = i + 1
        while j < len(words) and j <= i + 2 and re.fullmatch(r'[a-z][a-z-]*', words[j].text):
            j += 1
        words = words[j:]
    return [_as_written(w, depth) for w in words + cmd.herestrings] + [h.body for h in cmd.heredocs]


def _command_name(text: str) -> str:
    """The command a word runs: `/usr/bin/git` -> `git`; `GIT` -> `git`, as macOS finds it on a disk that
    ignores case. `eval` is a builtin, so only an exact `eval` runs it."""
    name = os.path.basename(text)
    return name.lower() if name.lower() in {'git', 'gh'} | SHELLS else name


def _runs_a_search(words: list[Word]) -> bool:
    """Whether the command searches text: `grep "git push"`, also past wrappers (`timeout 10 grep`, `env LC_ALL=C
    grep`) and as what `xargs` or `find -exec` runs."""
    names = [os.path.basename(w.text) for w in words]
    i = _run_index(words)
    if i >= len(names):
        return False
    if names[i] in ARG_COMMANDS:  # `man -P` is refused before this
        return True
    if names[i] == 'xargs':
        return next((n for n in names[i + 1 :] if not n.startswith('-')), '') in ARG_COMMANDS
    if names[i] == 'find':
        runs = [names[j + 1] for j in range(i, len(names) - 1) if names[j] in ('-exec', '-execdir', '-ok', '-okdir')]
        return bool(runs) and all(n in ARG_COMMANDS for n in runs)
    return False


def _new_lines(texts: list[str], command: str) -> str:
    """The lines of `texts` that are not lines of the command, once each: the scan works line by line, and
    brace variants repeat every line but one."""
    seen = set(command.splitlines())
    return '\n'.join(line for line in dict.fromkeys(x for t in texts for x in t.splitlines()) if line not in seen)


def _deletes_only(args: list[Word]) -> bool:
    """`git push origin --delete x` or `git push origin :x`: a push that only deletes, so it sends nothing."""
    opts, positional = _options(args, _same_spellings(GIT_PUSH_VALUE))
    flags = {f for f, _, _ in opts}
    refs = positional[1:]
    if not refs or flags & {'--all', '--branches', '--mirror', '--tags', '--follow-tags'}:
        return False
    return bool(flags & {'-d', '--delete'}) or all(w.text.startswith(':') and w.text != ':' for w in refs)


def _run_git(args: list[str], cwd: Path) -> subprocess.CompletedProcess:
    return subprocess.run(['git', *args], capture_output=True, text=True, errors='replace', check=False, cwd=cwd)


# --- the scan --------------------------------------------------------------------------------------------------


class Scanner:
    def __init__(self, cwd: Path, denylist: list[str]):
        self.denylist = denylist
        self.hits: list = []
        self.scanned: list[str] = []
        # only HOME is taken from the environment: the Bash tool keeps no variables between calls
        self.vars: dict[str, str | None] = {'HOME': os.path.expanduser('~')}
        self.cwd_by_scope: dict[tuple, Path | None] = {(): cwd}
        self.dir_stack: list[Path | None] = []
        # path -> ('visible' (text in the command), 'append' or 'unseen', the number of marks when it was written)
        self.written: dict[Path, tuple[str, int]] = {}
        self.changed: str | None = None  # the first command that may change what a later write publishes
        self.marks = 0  # how many commands so far may change files or refs
        # (repository, name) -> (branch or tag, the error or hits of its message) for a ref this line makes at HEAD
        self.ref_alias: dict[tuple[Path, str], tuple[str, ScanError | None, list]] = {}
        self.git_env_redirect = False
        self.adds: list[tuple[list[Word], Path]] = []  # each `git add`, scanned by a later commit
        self.branch = False  # the current command is in a conditional branch or a loop
        self.cond_depth = 0  # how many if, while, until, for, select or case bodies the command is inside
        self.cd_in_chain: set[tuple] = set()  # scopes whose `a && cd x` holds only until the && chain ends
        self.line: list[str] = []  # the text the line writes: every command's words, heredocs and here-strings
        self.runners: dict[str, str] = {}  # each program the line runs that reads code, and its kind
        self.decoded: list[str] = []  # the words as the shell reads them: quotes joined, $'..' decoded, braces
        self.next_scope = 0
        self.cache: dict[tuple, object] = {}

    # --- context ---

    def cwd(self, scope: tuple) -> Path | None:
        for k in range(len(scope), 0, -1):
            if scope[:k] in self.cwd_by_scope:
                return self.cwd_by_scope[scope[:k]]
        return self.cwd_by_scope[()]

    def child_scope(self, scope: tuple) -> tuple:
        """A scope for a child shell or a substitution: it starts in the parent's directory, and its cd stays."""
        self.next_scope += 1
        child = (*scope, f's{self.next_scope}')
        self.cwd_by_scope[child] = self.cwd(scope)
        return child

    def resolve(self, w: Word, cwd: Path | None) -> str | None:
        """The word's text with each variable or simple substitution filled in, else None."""
        text, parts, pos = w.text, [], 0
        for raw in w.expansions:
            value = self.value(raw, cwd)
            if value is None:
                return None
            j = text.index(raw, pos)  # expansions are listed in the order they appear
            parts += [text[pos:j], value]
            pos = j + len(raw)
        return ''.join(parts) + text[pos:]

    def value(self, raw: str, cwd: Path | None) -> str | None:
        m = SIMPLE_VAR.match(raw)
        if m:
            name = m.group(1) or m.group(2)
            if name == 'PWD':
                return str(cwd) if cwd else None
            return self.vars.get(name)
        body = _substitution_body(raw)
        words = body.split() if body is not None else []
        if words == ['pwd'] and cwd:
            return str(cwd)
        if len(words) == 2 and words[0] == 'which' or words[:2] == ['command', '-v'] and len(words) == 3:
            return words[-1]
        if words == ['git', 'rev-parse', '--show-toplevel'] and cwd and cwd.is_dir():
            top = self.repo(cwd)
            return str(top) if top != cwd or (cwd / '.git').exists() else None
        return None

    def path(self, w: Word, cwd: Path | None) -> Path:
        text = self.resolve(w, cwd)
        if text is None:
            raise ScanError(f'the path `{w.text}` uses a shell variable or substitution the hook cannot resolve')
        if cwd is None:
            raise ScanError('cannot tell which directory the command runs in')
        return cwd / os.path.expanduser(text)

    def mark(self, what: str) -> None:
        self.marks += 1
        if self.changed is None:
            self.changed = what

    def require_unchanged(self, what: str) -> None:
        if self.changed is not None:
            raise ScanError(
                f'`{what}` runs after `{self.changed}` in the same command, which may change what it publishes '
                'after the hook has checked it; run them as separate Bash calls'
            )

    # --- what the command reads ---

    def visible(self, raw: str, cwd: Path | None) -> list:
        """Hits for text an expansion hands a write, or a ScanError when the hook cannot see it."""
        m = SIMPLE_VAR.match(raw)
        if m and (value := self.value(raw, cwd)) is not None:
            return pii_scan.scan_text(value, f'<${m.group(1) or m.group(2)}>', self.denylist)
        inner = _substitution_body(raw)
        if inner is not None:
            cmds = parse(inner, 1)
            if len(cmds) == 1:
                c, words = cmds[0], [w.text for w in cmds[0].words]
                if words == ['cat'] and c.heredocs and not c.stdin_files:
                    return self.expansion_hits([x for h in c.heredocs for x in h.expansions], cwd)
                if words == ['cat'] and len(c.stdin_files) == 1:
                    return self.file_hits(c.stdin_files[0], c, cwd)
                if len(words) == 2 and words[0] == 'cat' and not c.stdin_files:
                    return self.file_hits(c.words[1], c, cwd)
                if not words and len(c.stdin_files) == 1:
                    return self.file_hits(c.stdin_files[0], c, cwd)
        shown = raw if len(raw) <= 40 else raw[:37] + '...'
        raise ScanError(
            f'`{shown}` puts text into a git or gh write that the hook cannot see; put the text in the command, a '
            "quoted heredoc (<<'EOF') or a file passed with --body-file / -F"
        )

    def expansion_hits(self, expansions: list[str], cwd: Path | None) -> list:
        hits = []
        for raw in expansions:
            hits += self.visible(raw, cwd)
        return hits

    def stdin_hits(self, cmd: Command, cwd: Path | None) -> list:
        """The text a `-` file argument reads. Heredocs and here-strings are part of the scanned command text."""
        if cmd.heredocs or cmd.herestrings:
            hits = self.expansion_hits([x for h in cmd.heredocs for x in h.expansions], cwd)
            return hits + self.expansion_hits([x for w in cmd.herestrings for x in w.expansions], cwd)
        if cmd.stdin_files:
            return self.file_hits(cmd.stdin_files[0], cmd, cwd)
        raise ScanError('the text comes from stdin, which the hook cannot read; use a file or a heredoc')

    def file_hits(self, w: Word, cmd: Command, cwd: Path | None) -> list:
        if w.text in STDIN_PATHS and not w.expansions:
            return self.stdin_hits(cmd, cwd)
        p = self.path(w, cwd)
        how, marks = self.written.get(p, (None, 0))
        if how is not None and marks < self.marks:
            raise ScanError(f'{p} may change after it is written, by `{self.changed}` in the same command')
        if how == 'unseen':
            raise ScanError(f'{p} is written earlier in this command by something the hook cannot see')
        if how == 'visible':
            return []  # its text is in the command, which is scanned
        if how is None:
            self.require_unchanged(f'reading {w.text}')
        return scan_file(p, self.denylist) if p.exists() or how is None else []

    def note_writes(self, cmd: Command, name: str, args: list[Word], cwd: Path | None) -> None:
        """Record each `> file` of a command: its text is visible only when the command holds it literally."""
        writes = [x for x in cmd.writes if x.target.text != '/dev/null']
        if not writes:
            return
        literal = all(not w.expansions for w in args)
        if name == 'cat':
            visible = (not args and cmd.heredocs and not cmd.herestrings and not cmd.stdin_files) and all(
                not h.expansions for h in cmd.heredocs
            )
        elif name == 'echo':
            visible = literal and not cmd.heredocs and all('\\' not in w.text for w in args)
            visible = visible and all(w.text in ('-n',) or not w.text.startswith('-') for w in args)
        elif name == 'printf':
            fmt = args[0].text if len(args) == 1 else ''
            visible = literal and len(args) == 1 and '%' not in fmt and not re.search(r'\\[^nt\\]', fmt)
        else:
            visible = False
        for x in writes:
            text = self.resolve(x.target, cwd)
            if text is None or cwd is None:
                self.mark(f'{name or "a redirect"} > {x.target.text}')  # a later read or publish is refused
                continue
            p = cwd / os.path.expanduser(text)
            if not visible:
                self.mark(f'{name or "a redirect"} > {x.target.text}')
                self.written[p] = ('unseen', self.marks)
            elif x.append and self.written.get(p, ('',))[0] == 'unseen':
                pass  # appended to text the hook cannot see
            elif x.append and (p.exists() or p in self.written):
                self.written[p] = ('append', self.marks)
            else:
                self.written[p] = ('visible', self.marks)

    # --- commands ---

    def scan(self, commands: list[Command], scope: tuple, depth: int) -> None:
        if depth > MAX_DEPTH:
            raise ScanError('commands nested too deeply to check')
        braces = 0  # open groups, loops, `if` and `case`: `&` after the closing word sends all of it
        starts: dict[tuple, Path | None] = {}  # where each list started (scope, group depth), and its directory
        for i, cmd in enumerate(commands):
            full = scope + cmd.scope
            if i == 0 or commands[i - 1].after in (';', '&'):  # a new list starts here
                starts[(full, braces)] = self.cwd(full)
            for w in cmd.words:  # its leading reserved words
                opens = w.text in ('{', 'if', 'case', 'while', 'until', 'for', 'select')
                closes = w.text in ('}', 'fi', 'esac', 'done')
                if not (opens or closes or w.text in RESERVED):
                    break
                braces = max(0, braces + opens - closes)
                if opens:
                    starts[(full, braces)] = self.cwd(full)
            self.scan_command(cmd, full, depth)
            self.line += _written(cmd, depth)
            if cmd.after == '&':
                # bash runs the whole list in the background and zsh all but its last pipeline, so after
                # `cd x && true & git push` the push runs in x or where the list started; the `&` after
                # `(cd .; true)` or `{ cd x; }` sends the lists around it too
                for at, was in starts.items():
                    if full[: len(at[0])] == at[0] and self.cwd(at[0]) != was:
                        self.cwd_by_scope[at[0]] = None
                        self.cd_in_chain.discard(at[0])
            after = commands[i + 1] if i + 1 < len(commands) else None
            # `a && cd x || exit 1` stops the line when the cd did not run; `|| (exit 1)` only ends a subshell
            stops = (
                cmd.after == '||'
                and after is not None
                and after.scope == cmd.scope
                and [w.text for w in after.words[:1]] in (['exit'], ['return'])
            )
            if cmd.after != '&&' and not stops:
                # `a && cd x; git push`, `a && cd x || echo; git push`, `a && cd x && (true); git push`: when a
                # fails, the push runs where the shell was
                # only scopes this list runs in: `$(date)` inside `a && cd x && echo "$(date)"` ends nothing
                for chain in [full[:n] for n in range(len(scope), len(full) + 1) if full[:n] in self.cd_in_chain]:
                    self.cd_in_chain.discard(chain)
                    self.cwd_by_scope[chain] = None

    def scan_command(self, cmd: Command, scope: tuple, depth: int) -> None:
        cwd = self.cwd(scope)
        # the commands inside $(...), `...` and <(...) run first, in a subshell
        for raw in cmd.expansions():
            if (inner := _substitution_body(raw)) is not None:
                self.scan(parse(inner, depth + 1), self.child_scope(scope), depth + 1)

        for raw in cmd.expansions():
            if m := re.match(r'\$\{(\w+):{0,2}=', raw):  # ${B:=...} assigns B
                self.vars[m.group(1)] = None
        for w in cmd.words + cmd.herestrings:
            self.decoded += _brace_variants(w.text)
        self.decoded += [h.body.replace('\\\n', '') for h in cmd.heredocs]
        for w in cmd.words:  # "a@$D": the text the shell joins from a variable
            if w.expansions and (text := self.resolve(w, cwd)) is not None:
                self.decoded.append(text)

        words = list(cmd.words)
        assignments = []
        while words and (words[0].text in RESERVED or ASSIGNMENT.match(words[0].text)):
            w = words.pop(0)
            if w.text not in RESERVED:
                assignments.append(w)
            elif w.text in ('if', 'while', 'until'):
                self.cond_depth += 1
            elif w.text in ('fi', 'done', 'esac'):
                self.cond_depth = max(0, self.cond_depth - 1)
        if words and words[0].text in ('for', 'select', 'case'):
            self.cond_depth += 1
        # inside an if, a loop or a case, or after `!`: the command may not run
        self.branch = self.cond_depth > 0 or any(w.text == '!' for w in cmd.words[: len(cmd.words) - len(words)])
        for w in assignments:
            self.check_program_env(w, cwd)
        if not words:  # bare assignments, or a redirect on a group: `{ ...; } > file`
            for w in assignments:
                self.set_var(w, cwd, exported=False)
            self.note_writes(cmd, '', [], cwd)
            return
        if words[0].expansions:
            text = self.resolve(words[0], cwd)
            if text is None:
                raise ScanError(f'the command name `{words[0].text}` comes from something the hook cannot resolve')
            words = [Word(t) for t in shlex.split(text)] + words[1:]
            if not words:
                return
        name = os.path.basename(words[0].text)
        globbed = not words[0].quoted and re.search(r'[*?[]', name)
        if globbed and any(fnmatch.fnmatchcase(c, name) for c in ('git', 'gh', 'git-push', 'git-send-pack')):
            raise ScanError(f'the command name `{words[0].text}` is a pattern that may run git or gh')
        if name.startswith('git-'):  # git-push: the dashed form of `git push`
            words = [Word('git'), Word(name[4:]), *words[1:]]
            name = 'git'
        args = words[1:]
        self.run(cmd, words, name, args, assignments, scope, cwd, depth)
        if name not in ('cd', 'pushd', 'popd'):
            self.note_writes(cmd, name, args, cwd)  # after: a command's own redirect does not change what it reads

    def run(
        self, cmd: Command, words: list[Word], name: str, args: list[Word], assignments: list[Word], scope: tuple,
        cwd: Path | None, depth: int,
    ) -> None:  # fmt: skip
        local_env = any(self.redirects_git(w) for w in assignments)
        if name in ('export', 'declare', 'typeset', 'readonly', 'local'):
            for w in args:
                if ASSIGNMENT.match(w.text):
                    self.set_var(w, cwd, exported=True)
            return
        if name == 'unset':
            for w in args:
                self.vars.pop(w.text, None)
            return
        if name in ('for', 'select') and args:
            self.vars[args[0].text] = None
            return
        if name in ('read', 'mapfile', 'readarray'):
            for w in args:
                if NAME_RE.match(w.text):
                    self.vars[w.text] = None
            return
        if name in ('printf', 'print') and len(args) > 1 and args[0].text == '-v':
            self.vars[args[1].text] = None
        if name in ('source', '.'):
            self.vars = dict.fromkeys(self.vars)  # the script may set any variable
        if name in ('exit', 'return') and cmd.before == '||':
            self.cd_in_chain.discard(scope)  # `a && cd x || exit 1`: what runs next runs in x
        if name in ('cd', 'pushd', 'popd'):
            if cmd.pipe_last or cmd.before == '||' or cmd.after == '&' or self.branch:
                # bash runs a piped cd in a subshell and zsh in this shell; `cd a || cd b` and a cd in a
                # branch may or may not run; `cd x &` may run in the background
                self.cwd_by_scope[scope] = None
            elif not cmd.piped:  # a pipeline runs each command in a subshell
                self.change_dir(name, args, scope, cwd)
                new = self.cwd_by_scope.get(scope)
                if new is not None and not new.is_dir() and cmd.after != '&&':
                    self.cwd_by_scope[scope] = None  # it fails, and the next command runs where the shell was
                elif cmd.before == '&&':
                    self.cd_in_chain.add(scope)
            return

        if name == 'env' and any(w.text.startswith(('-S', '--split-string')) for w in args):
            self.scan_env_split(args, scope, cwd, depth)
            return
        # the command that actually runs: past wrappers such as `timeout 60` or `sudo -u x`
        k = next((i for i, w in enumerate(words) if _command_name(w.text) in {'git', 'gh', 'eval'} | SHELLS), None)
        if k is not None:  # macOS finds /usr/bin/git for `GIT`
            words[k] = Word(_command_name(words[k].text), words[k].expansions, words[k].quoted)
        head = words if k is None else words[:k]  # `gh pr create --title node` names no interpreter
        run_at = _run_index(words)
        run = os.path.basename(words[run_at].text) if run_at < len(words) else ''
        interpreter = next((i for i, w in enumerate(head) if INTERPRETER.match(os.path.basename(w.text))), None)
        if interpreter is not None:
            program = os.path.basename(words[interpreter].text)
            kind = re.sub(r'^[gmn](?=awk)|[\d.]+$', '', program)
            self.runners[program] = {'nodejs': 'node', 'irb': 'ruby'}.get(kind, kind)
        elif run_at < len(head) and ANY_RUNNER.match(run):
            interpreter = run_at
            self.runners[run] = 'any'
        man = next((i for i, w in enumerate(head) if os.path.basename(w.text) == 'man'), None)
        if any(os.path.basename(w.text) in MAKES for w in head) and any(
            MAKEFILE_FROM_STDIN.match(w.text) or w.text.startswith('MAKEFILES=') for w in cmd.words
        ):
            self.runners['make'] = 'any'  # a makefile from stdin or the line (`xcrun make -f -`): its recipes run
        if run == 'sqlite3':
            self.runners['sqlite3'] = 'sqlite'
        if man is not None and any(w.text.startswith(('-P', '--pager')) for w in head[man + 1 :]):
            raise ScanError('`man -P` runs a pager command the hook cannot check')
        for w in words[1 : _run_index(words)]:
            if ASSIGNMENT.match(w.text):  # env MANPAGER=... man ls
                self.check_program_env(w, cwd)
        if k is None:
            # `grep "git push"` and `xargs grep "git push"` search for text; an interpreter was checked above
            searches = _runs_a_search(words)
            texts = [w.text for w in args]
            if name == 'trap':
                texts = [t if (t := self.resolve(w, cwd)) is not None else w.text for w in args]
                action = texts[1:2] if texts[:1] == ['--'] else texts[:1]
                if action and not action[0].startswith('-'):  # `trap -p`, `trap - EXIT` run nothing
                    self.check_trap(action[0], cwd, depth)
            # sqlite3 is checked with the line: `select 'git push'` is only text
            if interpreter is None and run != 'sqlite3' and not searches and any(GIT_TEXT.search(t) for t in texts):
                raise ScanError(
                    f'`{name}` is given a git or gh command as text, which the hook cannot check; run it directly'
                )
            self.inert_or_mark(name)
            return
        if k > 0 and name in ARG_COMMANDS:
            self.inert_or_mark(name)  # `grep git`: the word is an argument
            return
        prefix = [os.path.basename(w.text) for w in words[:k]]
        runner = next((p for p in prefix if p in ARG_RUNNERS), None)
        inner = words[k:]
        if runner:
            if self.is_write(inner, cwd):
                raise ScanError(f'`{runner}` adds arguments to `{inner[0].text} ...` that the hook cannot see')
            self.mark(runner)
            return
        if k > 0 and prefix[0] not in WRAPPERS and not prefix[0].startswith('-'):
            self.mark(prefix[0])  # an unknown command takes git or gh as an argument: assume it runs it
        for w in words[:k]:
            if ASSIGNMENT.match(w.text):  # env GIT_EDITOR=... git commit
                self.check_program_env(w, cwd)
        local_env |= any(self.redirects_git(w) for w in words[:k] if ASSIGNMENT.match(w.text))
        iname = os.path.basename(inner[0].text)
        if iname in SHELLS:
            self.scan_shell(cmd, inner, scope, cwd, depth)
        elif iname == 'eval':
            text = [self.resolve(w, cwd) for w in inner[1:]]
            if any(t is None for t in text):
                raise ScanError('eval of a variable or substitution the hook cannot resolve')
            self.scan(parse(' '.join(text), depth + 1), scope, depth + 1)
        elif iname == 'git':
            self.scan_git(cmd, inner, scope, cwd, local_env, depth)
        else:
            self.scan_gh(cmd, inner, scope, cwd, depth)

    def inert_or_mark(self, name: str) -> None:
        if name not in INERT:
            self.mark(name)

    def redirects_git(self, w: Word) -> bool:
        m = ASSIGNMENT.match(w.text)
        return bool(m) and (m.group(1) in GIT_REDIRECT_ENV or m.group(1).startswith('GIT_CONFIG'))

    def check_runners(self) -> None:
        """A line that runs an interpreter (python, node, ruby, perl, php, deno, bun, osascript, awk, sqlite3) is
        refused when its text, anywhere, both starts a process and names git or gh; one that runs a program which
        may run any command it names (make with a makefile from stdin or the line, lua, tcl, expect, R, julia,
        PowerShell, ed, vim, psql, m4, lldb, gdb) when its text names git or gh. The text
        may reach the interpreter as its code, its stdin or its arguments, through a pipe, a variable, a
        function or a redirect, so the hook does not follow it: the whole line counts. Text the line does not
        contain is not seen: a file, a git object (`git show x:p.py | python3`), an environment variable set
        outside the line, or text the program decodes itself (base64, rot13)."""
        if not self.runners:
            return
        # `os.sys` `tem(` split across words; the shell's and printf's spellings of git (`g"i"t`, `g\\151t`)
        texts = list(dict.fromkeys([*spellings(' '.join(self.line)), ''.join(self.line)]))
        extras = [RUNS_PROCESS_BY[k] for k in set(self.runners.values()) if k in RUNS_PROCESS_BY]
        if any(RUNNER_GIT.search(t) for t in texts) and any(
            RUNS_PROCESS.search(t) or any(x.search(t) for x in extras) for t in texts
        ):
            names = ', '.join(sorted(self.runners))
            raise ScanError(
                f'the line runs {names} and its text starts a process and names git or gh, which the hook '
                'cannot check; run git or gh in a separate command'
            )

    def check_trap(self, text: str, cwd: Path | None, depth: int) -> None:
        """`trap 'rm -rf "$T"' EXIT` is fine; a trap that runs git, gh, eval, a shell, `source`, or a command
        whose name the hook cannot resolve runs after everything the hook checked, so it is refused."""
        for c in parse(text, depth + 1):
            words = [w for w in c.words if w.text not in RESERVED and not ASSIGNMENT.match(w.text)]
            if not words:
                continue
            names = [self.resolve(w, cwd) for w in words]
            if None in names[: _run_index(words) + 1]:
                raise ScanError('`trap` runs a command the hook cannot resolve')
            name = (names + [''])[_run_index([Word(n or '') for n in names])]
            if _command_name(name) in {'git', 'gh', 'eval', 'source', '.'} | SHELLS:
                raise ScanError('`trap` runs git, gh, a shell or eval at exit, which the hook cannot check')

    def check_program_env(self, w: Word, cwd: Path | None) -> None:
        """`GIT_EDITOR='git push; true'`: git or gh would run the program the variable names."""
        name = w.text.split('=', 1)[0].rstrip('+')
        if name in PROGRAM_ENV:
            value = self.resolve(Word(w.text.split('=', 1)[1], w.expansions, w.quoted), cwd)
            if value is None or any(GIT_TEXT.search(v) or RUNNER_GIT.search(v) for v in spellings(value)):
                raise ScanError(f'`{name}` names a program the hook cannot check')

    def set_var(self, w: Word, cwd: Path | None, exported: bool) -> None:
        self.check_program_env(w, cwd)
        m = ASSIGNMENT.match(w.text)
        name = m.group(1)
        if name in GIT_REDIRECT_ENV or name.startswith('GIT_CONFIG'):
            self.git_env_redirect = True  # exported now or later, it points every later git elsewhere
        if m.group(2):  # NAME+=value
            self.vars[name] = None
            return
        value = Word(w.text.split('=', 1)[1], w.expansions, w.quoted)
        self.vars[name] = self.resolve(value, cwd)

    def change_dir(self, name: str, args: list[Word], scope: tuple, cwd: Path | None) -> None:
        if name == 'popd':
            self.cwd_by_scope[scope] = self.dir_stack.pop() if self.dir_stack else None
            return
        targets = [w for w in args if not w.text.startswith('-') or w.text == '-']
        target = targets[0] if targets else Word('~')
        text = self.resolve(target, cwd)
        new = None if text is None or cwd is None or text == '-' else cwd / os.path.expanduser(text)
        if name == 'pushd':
            self.dir_stack.append(cwd)
        self.cwd_by_scope[scope] = new

    def scan_env_split(self, args: list[Word], scope: tuple, cwd: Path | None, depth: int) -> None:
        """`env -S 'git push origin x'`: the -S value is split into the command."""
        for i, w in enumerate(args):
            if w.text.startswith(('-S', '--split-string')):
                value = w.text.split('=', 1)[1] if '=' in w.text else w.text[2:] if w.text.startswith('-S') else ''
                rest = args[i + 1 :] if value else args[i + 2 :]
                if not value and i + 1 < len(args):
                    value = self.resolve(args[i + 1], cwd)
                if value is None or any(self.resolve(r, cwd) is None for r in rest):
                    raise ScanError('env -S runs a command the hook cannot resolve')
                text = ' '.join([value] + [shlex.quote(self.resolve(r, cwd)) for r in rest])
                self.scan(parse(text, depth + 1), scope, depth + 1)
                return

    def scan_shell(self, cmd: Command, words: list[Word], scope: tuple, cwd: Path | None, depth: int) -> None:
        child = self.child_scope(scope)
        for i, w in enumerate(words[1:], start=1):
            if re.fullmatch(r'-[a-zA-Z]*c[a-zA-Z]*', w.text):
                if i + 1 >= len(words):
                    return
                script = self.resolve(words[i + 1], cwd)
                if script is None:
                    raise ScanError(f'`{words[0].text} -c` runs a script the hook cannot resolve')
                self.scan(parse(script, depth + 1), child, depth + 1)
                return
        if any(not w.text.startswith('-') for w in words[1:]):
            self.mark(' '.join(w.text for w in words[:2]))  # a script file: the hook does not read it
            return
        if cmd.heredocs or cmd.herestrings:
            for h in cmd.heredocs:
                self.scan(parse(h.body, depth + 1), child, depth + 1)
            for w in cmd.herestrings:
                text = self.resolve(w, cwd)
                if text is None:
                    raise ScanError('a shell script from a here-string the hook cannot resolve')
                self.scan(parse(text, depth + 1), child, depth + 1)
            return
        if cmd.stdin_files:
            self.mark(f'{words[0].text} < {cmd.stdin_files[0].text}')
            return
        raise ScanError(f'`{words[0].text}` reads its script from stdin, which the hook cannot see')

    def is_write(self, words: list[Word], cwd: Path | None) -> bool:
        """Whether a command, as written, is something the hook scans (used for `xargs` and `find -exec`)."""
        name = os.path.basename(words[0].text)
        if name in SHELLS or name == 'eval':
            return True
        if name == 'git':
            rest = [w.text for w in words[1:] if not w.text.startswith('-')]
            return not rest or rest[0] not in GIT_READ
        return name == 'gh' and self.gh_command(words)[2]

    def expand_head(self, words: list[Word], cwd: Path | None, positionals: int, value_flags: set[str]) -> list[Word]:
        """Resolve the words up to the subcommand (`git $P`, `gh $G create`): an unquoted empty value vanishes
        and one with spaces splits, as in the shell."""
        out, i, seen, takes_value = [words[0]], 1, 0, False
        while i < len(words) and seen < positionals:
            w = words[i]
            i += 1
            if takes_value:  # `git -C "$WT"`, `gh -R "$REPO"`: the caller resolves the value it needs
                out.append(w)
                takes_value = False
                continue
            if w.expansions:
                text = self.resolve(w, cwd)
                if text is None:
                    raise ScanError(f'`{w.text}` picks the git or gh command from something the hook cannot resolve')
                new = [Word(text, [], True)] if w.quoted else [Word(t) for t in text.split()]
            else:
                new = [w]
            for x in new:
                out.append(x)
                if x.text in value_flags:
                    takes_value = True
                elif not x.text.startswith('-'):
                    seen += 1
        return out + words[i:]

    # --- git ---

    def scan_git(
        self, cmd: Command, words: list[Word], scope: tuple, cwd: Path | None, local_env: bool, depth: int
    ) -> None:
        sub, args, git_cwd = self.git_subcommand(self.expand_head(words, cwd, 1, GIT_GLOBAL_VALUE), scope, cwd, depth)
        texts = [w.text for w in args]
        if not sub or texts in (['--help'], ['-h']):
            return
        if sub == 'stage':
            sub = 'add'
        if sub not in GIT_READ | GIT_BUILTINS:
            raise ScanError(f'`git {sub}` is not a git command the hook knows, so it cannot tell what it publishes')
        joined = sub == 'submodule' and GIT_TEXT.search(' '.join(texts))  # `submodule foreach git push`
        if sub in GIT_RUNS_TEXT and (joined or any(GIT_TEXT.search(t) for t in texts)):
            raise ScanError(f'`git {sub}` is given a git or gh command to run, which the hook cannot check')
        if (local_env or self.git_env_redirect) and sub not in GIT_READ:
            raise ScanError(
                'GIT_DIR, GIT_WORK_TREE, GIT_INDEX_FILE or GIT_CONFIG_* point git elsewhere; use `git -C <dir>`'
            )
        if sub not in ('add', 'commit', 'push'):
            self.git_state(sub, args, git_cwd)
            return
        if git_cwd is None:
            raise ScanError(f'cannot tell which directory `git {sub}` runs in; use a literal path')
        if not git_cwd.is_dir():
            if sub == 'push':
                raise ScanError(f'{git_cwd} does not exist yet, so the push cannot be checked')
            return  # a repository this line creates: nothing to publish until it is pushed, which is scanned
        if sub == 'add':
            self.adds.append((args, git_cwd))  # scanned by a later commit in this line
            return
        if sub == 'push' and _deletes_only(args):
            return  # deleting a remote branch or tag sends nothing
        self.require_unchanged(f'git {sub}')
        if sub == 'commit':
            for add_args, add_cwd in self.adds:
                self.hits += self.scan_git_add(add_args, add_cwd)
                self.scanned.append('git add')
            self.adds = []
            self.hits += self.scan_git_commit(cmd, args, git_cwd)
        else:
            self.hits += self.scan_git_push(args, git_cwd)
        self.scanned.append(f'git {sub}')

    def git_state(self, sub: str, args: list[Word], cwd: Path | None) -> None:
        """Mark a git command that may change refs or files; record a new branch or tag at HEAD."""
        opts, positional = _options(args, _same_spellings({'-m', '--message', '-F', '--file', '-u'}))
        flags = {f for f, _, _ in opts}
        names = [w.text for w in positional]
        outputs = [w for w in args if w.text.startswith('--output')]
        if outputs:  # `git diff --output=f` writes a file
            self.mark(f'git {sub} --output')
            return
        if sub == 'mv' and any(w.text == '--force' or re.fullmatch(r'-[a-zA-Z]*f[a-zA-Z]*', w.text) for w in args):
            self.mark('git mv -f')  # it overwrites a file a later command may read
            return
        if sub in GIT_READ or sub in ('rm', 'mv'):  # rm and mv stage only what HEAD or the index has
            return
        if sub == 'config' and flags & {'--get', '--get-all', '--get-regexp', '--list', '-l', '--show-origin'}:
            return
        if sub == 'remote' and (not names or names[0] in ('show', 'get-url') or flags == {'-v'}):
            return
        if sub == 'stash' and names[:1] in (['list'], ['show']):
            return
        if sub == 'worktree' and names[:1] == ['list']:
            return
        if sub in ('branch', 'tag') and not names and not flags & {'-d', '-D', '-m', '-M', '-c', '-C', '-f'}:
            return  # listing
        new = None
        if sub in ('checkout', 'switch'):
            made, rest = _options(args, _same_spellings({'-b', '-B', '-c', '-C'}))
            created = [v.text for _, v, _ in made if v.text]
            new = created[0] if len(created) == 1 and not rest else None
        elif (sub == 'branch' and len(names) == 1 and not flags) or (
            sub == 'tag' and len(names) == 1 and flags <= {'-a', '--annotate', '-m', '--message', '-F', '--file', '-s'}
        ):
            new = names[0]
        prefix = 'refs/tags/' if sub == 'tag' else 'refs/heads/'
        if new and cwd is not None and cwd.is_dir() and not self.ref_exists(prefix + new, cwd):
            # a new branch or tag at HEAD: pushing it sends what HEAD has, plus an annotated tag's message
            error, hits = None, []
            try:
                for flag, value, _ in opts if sub == 'tag' else []:
                    if flag in ('-m', '--message'):
                        hits += self.expansion_hits(value.expansions, cwd)
                    elif flag in ('-F', '--file'):
                        hits += self.file_hits(value, Command(), cwd)
            except ScanError as e:
                error = e
            self.ref_alias[(self.repo(cwd), new)] = ('tag' if sub == 'tag' else 'branch', error, hits)
            return
        self.mark(f'git {sub}')

    def ref_exists(self, ref: str, cwd: Path) -> bool:
        return _run_git(['rev-parse', '--verify', '-q', ref], cwd).returncode == 0

    def git_subcommand(
        self, words: list[Word], scope: tuple, cwd: Path | None, depth: int
    ) -> tuple[str, list[Word], Path | None]:
        i = 1
        while i < len(words) and words[i].text.startswith('-'):
            t = words[i].text
            if t.startswith(('--git-dir', '--work-tree')):
                raise ScanError('git --git-dir / --work-tree: use `git -C <dir>` so the hook scans that repository')
            value_word = words[i + 1] if i + 1 < len(words) else Word('')
            if t.startswith('--config-env='):
                t, value_word = '--config-env', Word(t.split('=', 1)[1], words[i].expansions, words[i].quoted)
                i -= 1  # the value was in the same word
            value = ''
            if t in ('-c', '--config-env'):
                resolved = self.resolve(value_word, cwd)
                if resolved is None:
                    raise ScanError(f'`git {t} {value_word.text}` sets config the hook cannot resolve')
                value = resolved.lower()
            if t in ('-c', '--config-env') and value.startswith(GIT_CONFIG_REFUSED):
                raise ScanError(
                    f'`git {t} {value.split("=")[0]}` changes what git runs or pushes; set it in git config'
                )
            if t == '-C' and i + 1 < len(words):
                text = self.resolve(words[i + 1], cwd)
                path = None if text is None else Path(os.path.expanduser(text))
                if path is None or (cwd is None and not path.is_absolute()):
                    cwd = None
                else:
                    cwd = path if path.is_absolute() else cwd / path
            i += 2 if t in GIT_GLOBAL_VALUE else 1
        if i >= len(words):
            return '', [], cwd
        sub, args = words[i].text, words[i + 1 :]
        for step in range(9):  # an alias may name another alias
            if sub in GIT_BUILTINS or sub in GIT_READ or cwd is None or not cwd.is_dir():
                break
            if step == 8 or not re.fullmatch(r'[\w.-]+', sub):
                raise ScanError(f'`git {sub}` is an alias chain or a name the hook cannot follow')
            alias = self.git_alias(sub, cwd)
            if alias is None:
                break
            if alias.startswith('!'):  # a shell command: scan it as one
                script = alias[1:] + ' ' + ' '.join(shlex.quote(w.text) for w in args)
                self.scan(parse(script, depth + 1), self.child_scope(scope), depth + 1)
                return '', [], cwd
            expanded = shlex.split(alias)
            sub, args = expanded[0], [Word(t) for t in expanded[1:]] + args
        return sub, args, cwd

    def git_alias(self, sub: str, cwd: Path) -> str | None:
        key = ('alias', sub, cwd)
        if key not in self.cache:
            r = _run_git(['config', '--get', f'alias.{sub}'], cwd)
            self.cache[key] = r.stdout.strip() if r.returncode == 0 else None
        return self.cache[key]

    def has_head(self, cwd: Path) -> bool:
        key = ('head', cwd)
        if key not in self.cache:
            self.cache[key] = _run_git(['rev-parse', '--verify', '-q', 'HEAD'], cwd).returncode == 0
        return self.cache[key]

    def base(self, cwd: Path) -> str:
        return 'HEAD' if self.has_head(cwd) else EMPTY_TREE

    def scan_git_add(self, args: list[Word], cwd: Path) -> list:
        """What `git add` will stage: this hook runs before the command, so the index does not show it yet."""
        paths = [w.text for w in args if not w.text.startswith('-')]
        if any(w.expansions for w in args):
            paths = []  # cannot tell which paths: scan every change
        force = any(w.text in ('-f', '--force') or re.fullmatch(r'-[a-zA-Z]*f[a-zA-Z]*', w.text) for w in args)
        untracked = ['ls-files', '-o'] + ([] if force else ['--exclude-standard'])  # -f adds ignored files too
        hits = pii_scan.scan_diff(pii_scan.git_diff([self.base(cwd), '--', *paths], cwd), self.denylist)
        for f in pii_scan.git([*untracked, '--', *paths], cwd).splitlines():
            hits += scan_file(cwd / f, self.denylist)
        return hits

    def scan_git_commit(self, cmd: Command, args: list[Word], cwd: Path) -> list:
        opts, paths = _options(args, _same_spellings(GIT_COMMIT_FLAGS))
        flags = {f for f, _, _ in opts}
        hits = pii_scan.scan_diff(pii_scan.git_diff(['--cached'], cwd), self.denylist)
        whole_tree = flags & {'-a', '--all', '--pathspec-from-file'} or any(w.expansions for w in paths)
        if paths or whole_tree:
            # these commit working-tree content the index does not hold yet
            pathspec = [] if whole_tree else [w.text for w in paths]
            hits += pii_scan.scan_diff(pii_scan.git_diff([self.base(cwd), '--', *pathspec], cwd), self.denylist)
        for flag, value, _ in opts:
            if flag in GIT_COMMIT_TEXT:
                hits += self.expansion_hits(value.expansions, cwd)
            elif flag in GIT_COMMIT_FILES:
                hits += self.file_hits(value, cmd, cwd)
        return hits

    def scan_git_push(self, args: list[Word], cwd: Path) -> list:
        opts, positional = _options(args, _same_spellings(GIT_PUSH_VALUE))
        flags = {f for f, _, _ in opts}
        remote = next((v.text for f, v, _ in opts if f == '--repo'), None)
        if positional and remote is None:
            remote = positional.pop(0).text
        config = self.push_config(cwd)
        if 'push.followtags true' in config:
            flags.add('--follow-tags')
        if f'remote.{(remote or "origin").lower()}.mirror true' in config:
            flags.add('--mirror')
        sources: list[str] = []
        tags: set[str] = set()
        if flags & {'--all', '--branches'}:
            sources.append('--branches')
            if any(r == self.repo(cwd) and kind == 'branch' for (r, _), (kind, _, _) in self.ref_alias.items()):
                sources.append('HEAD')  # a branch this line made from a detached HEAD
        if '--mirror' in flags:
            sources.append('--all')
            tags.add('*')
        if flags & {'--tags', '--follow-tags'}:
            sources.append('--tags')
            tags.add('*')
        refspecs, hits = [], []
        for w in positional:
            text = self.resolve(w, cwd)
            if text is None:
                sources += ['--branches', '--tags']  # cannot see which ref: scan every local branch and tag
                tags.add('*')
            else:
                refspecs.append(text)
        if not refspecs and not sources:
            refspecs = _run_git(['config', '--get-all', f'remote.{remote or "origin"}.push'], cwd).stdout.split()
            if not refspecs:
                sources = ['HEAD']
                if _run_git(['config', '--get', 'push.default'], cwd).stdout.strip() == 'matching':
                    sources.append('--branches')
        for spec in refspecs:
            src = spec.lstrip('+').split(':', 1)[0]
            if spec.lstrip('+') == ':':
                sources.append('--branches')  # `:` pushes every branch that matches one on the remote
            elif not src:
                continue  # `:branch` deletes a remote branch
            elif '*' in src:
                sources.append('--glob=' + (src if src.startswith('refs/') else 'refs/heads/' + src))
                if src.startswith('refs/tags/'):
                    tags.add('*')
                elif 'HEAD' not in sources and any(
                    r == self.repo(cwd) and k == 'branch' for (r, _), (k, _, _) in self.ref_alias.items()
                ):
                    sources.append('HEAD')  # a branch this line made from a detached HEAD
            else:
                if (self.repo(cwd), src) in self.ref_alias:
                    _, error, tag_hits = self.ref_alias[(self.repo(cwd), src)]
                    if error is not None:
                        raise error
                    hits += tag_hits
                    src = 'HEAD'
                if _run_git(['rev-parse', '--verify', '-q', src], cwd).returncode != 0:
                    raise ScanError(f'`{src}` does not exist yet, so the push cannot be checked')
                sources.append(src)
                tags.add(src.removeprefix('refs/tags/'))
        if '*' in tags:  # --tags or --follow-tags also send the tags this line makes, and the commits at HEAD
            for (repo, _), (kind, error, tag_hits) in self.ref_alias.items():
                if repo == self.repo(cwd) and kind == 'tag':
                    if error is not None:
                        raise error
                    hits += tag_hits
                    sources.append('HEAD')
        return hits + self.scan_unpushed(sources, cwd) + self.scan_tag_messages(tags, remote or 'origin', cwd)

    def scan_unpushed(self, sources: list[str], cwd: Path) -> list:
        """Every commit reachable from `sources` that no remote-tracking ref has: its patch and its message."""
        if not pii_scan.git(['for-each-ref', '--count=1', 'refs/remotes'], cwd).strip():
            raise ScanError('no remote-tracking refs to compare the pushed commits against; run `git fetch`')
        revs = [*sources, '--not', '--remotes', '--']
        patches = pii_scan.git(['log', '-p', '--cc', *pii_scan.DIFF_PLAIN, '--format=commit %H', *revs], cwd)
        hits = pii_scan.scan_diff(patches, self.denylist)
        messages = pii_scan.git(['log', '--no-color', '--format=%H%n%an%n%cn%n%B', *revs], cwd)
        hits += pii_scan.scan_text(messages, '<commit messages>', self.denylist)
        # an author's own address is public by design: check it only against the denylist
        emails = pii_scan.git(['log', '--format=%ae%n%ce', *revs], cwd).splitlines()
        return hits + [
            pii_scan.Hit('<commit authors>', n, 'denylist', d)
            for n, line in enumerate(emails, start=1)
            if (d := pii_scan._denylist_hit(line, self.denylist))
        ]

    def scan_tag_messages(self, tags: set[str], remote: str, cwd: Path) -> list:
        """Annotated tag messages: `*` for every tag the remote does not have yet, else the tags named."""
        if not tags:
            return []
        listing = pii_scan.git(
            ['for-each-ref', '--format=%(objecttype) %(refname:short)%00%(contents)%00', 'refs/tags'], cwd
        )
        on_remote: set[str] = set()
        if '*' in tags:
            try:
                r = subprocess.run(
                    ['git', 'ls-remote', '--tags', remote], capture_output=True, text=True, errors='replace',
                    check=False, cwd=cwd, timeout=10, env={**os.environ, 'GIT_TERMINAL_PROMPT': '0'},
                )  # fmt: skip
            except subprocess.TimeoutExpired:
                r = None  # scan every annotated tag
            if r is not None and r.returncode == 0:
                on_remote = {
                    ln.split('refs/tags/', 1)[1].removesuffix('^{}')
                    for ln in r.stdout.splitlines()
                    if 'refs/tags/' in ln
                }
        hits = []
        parts = listing.split('\x00')
        for head, text in zip(parts[0::2], parts[1::2]):
            kind, _, name = head.strip('\n').partition(' ')
            if kind == 'tag' and (name in tags or ('*' in tags and name not in on_remote)):
                hits += pii_scan.scan_text(text, f'<tag {name} message>', self.denylist)
        return hits

    # --- gh ---

    def gh_command(self, words: list[Word]) -> tuple[list[Word], str, bool]:
        """(words without -R/--repo, the `group sub` key, whether it is a write)."""
        kept, i = [words[0]], 1
        while i < len(words):
            t = words[i].text
            if t in ('-R', '--repo'):
                i += 2
                continue
            if not t.startswith('--repo='):
                kept.append(words[i])
            i += 1
        texts = [w.text for w in kept]
        _, tables, aliases = _gh_tables()
        if len(texts) > 2 and f'{texts[1]} {texts[2]}' in aliases:  # `gh pr new` is `gh pr create`
            canonical = aliases[f'{texts[1]} {texts[2]}'].split(' ')
            kept[1:3] = [Word(t) for t in canonical]
            texts[1:3] = canonical
        group = texts[1] if len(texts) > 1 else ''
        sub = texts[2] if len(texts) > 2 and f'{group} {texts[2]}' in tables else ''
        key = f'{group} {sub}'.strip()
        if texts[1 + len(key.split()) if key else 1 :] in (['--help'], ['-h']):
            return kept, '', False
        if group == 'api':
            return kept, key, self.gh_api_is_write(kept[2:])
        if not group or group in GH_READ_GROUPS:
            return kept, key, False
        return kept, key, sub not in GH_READ.get(group, set())

    def gh_api_is_write(self, args: list[Word]) -> bool:
        opts, positional = _options(args, _gh_tables()[1]['api'])
        methods = [v.text.upper() for f, v, _ in opts if f == '--method']
        if methods:
            return methods[-1] != 'GET'  # gh uses the last -X; with GET, -f/-F become query parameters
        fields = [v for f, v, _ in opts if f in ('--field', '--raw-field')]
        reads_input = any(f == '--input' for f, _, _ in opts) or any('=@' in v.text for v in fields)
        if positional and positional[0].text == 'graphql':
            # a read when the query is literal and not a mutation: the variables then fill a query, not a write
            queries = [v for v in fields if v.text.startswith('query=')]
            literal = queries and all(not v.expansions and not re.search(r'\bmutation\b', v.text) for v in queries)
            return reads_input or not literal
        return bool(fields) or reads_input

    def scan_gh(self, cmd: Command, words: list[Word], scope: tuple, cwd: Path | None, depth: int) -> None:
        groups, tables, _ = _gh_tables()
        words = self.expand_head(words, cwd, 1, {'-R', '--repo'})
        group = next((w.text for w in words[1:] if not w.text.startswith('-')), '')
        if any(k.startswith(group + ' ') for k in tables):  # the next word picks a subcommand, not an argument
            words = self.expand_head(words, cwd, 2, {'-R', '--repo'})
        words, key, write = self.gh_command(words)
        group = words[1].text if len(words) > 1 else ''
        unknown = group and group not in groups and not group.startswith('-')
        if unknown and self.scan_gh_alias(words, scope, depth):
            return
        if not write:
            if key in GH_STATEFUL or group in GH_STATEFUL:
                self.mark(f'gh {key}')
            return
        if cwd is None:
            raise ScanError('cannot tell which directory the gh command runs in; use a literal path')
        sub = key.split(' ', 1)[1] if ' ' in key else ''
        args = words[(3 if sub else 2) :]
        hits: list = []
        files: list[Word] = []
        if key in tables:
            opts, positional = _options(args, tables[key])
            for flag, value, kind in opts:
                if kind == 'file' or (key, flag) in GH_FILE_FLAGS:
                    files.append(value)
                elif group == 'api' and flag in ('--field',) and '=@' in value.text:
                    files.append(Word(value.text.split('=@', 1)[1], value.expansions, value.quoted))
                elif kind and kind not in GH_PLAIN_TYPES:
                    hits += self.expansion_hits(value.expansions, cwd)
            if key == 'release create' and positional and any(f == '--notes-from-tag' for f, _, _ in opts):
                tag = self.resolve(positional[0], cwd)
                if tag is None:
                    raise ScanError(f'the tag `{positional[0].text}` comes from something the hook cannot resolve')
                hits += self.tag_message_hits(tag, cwd)
            sent = []
            if key in ('gist create', 'gist edit'):
                sent = positional[1:] if sub == 'edit' else positional
                files += sent or ([] if sub == 'edit' else [Word('-')])
            elif key in ('release create', 'release upload'):
                sent = positional[1:]
                files += [Word(w.text.split('#', 1)[0], w.expansions, w.quoted) for w in sent]
            for w in positional:
                if not any(w is x for x in sent):
                    # `gh label create "$(cat f)"`. A variable this line never set (a PR number from the
                    # environment) is not text the line built, so only those set here or substitutions count.
                    raws = [r for r in w.expansions if not (m := SIMPLE_VAR.match(r)) or (m[1] or m[2]) in self.vars]
                    hits += self.expansion_hits(raws, cwd)
        else:
            # an extension or a command this gh does not list: every expansion is text, every existing file is sent
            for w in args:
                hits += self.expansion_hits(w.expansions, cwd)
                if not w.expansions and not w.text.startswith('-') and (cwd / os.path.expanduser(w.text)).is_file():
                    files.append(w)
        for w in files:
            hits += self.file_hits(w, cmd, cwd)
        opts_flags = {t.text.split('=')[0] for t in args}
        if key == 'pr create' or (key == 'repo create' and '--push' in opts_flags):
            self.require_unchanged(f'gh {key}')
            if cwd.is_dir():
                hits += self.scan_unpushed(['HEAD'], cwd)  # gh pushes the branch itself when it is not pushed yet
        if key in GH_STATEFUL:
            self.mark(f'gh {key}')
        self.hits += hits
        self.scanned.append(f'gh {key}')

    def repo(self, cwd: Path) -> Path:
        """The repository's top directory, so a ref made from a subdirectory matches one pushed from the top."""
        key = ('toplevel', cwd)
        if key not in self.cache:
            r = _run_git(['rev-parse', '--show-toplevel'], cwd)
            self.cache[key] = Path(r.stdout.strip()) if r.returncode == 0 else cwd
        return self.cache[key]

    def push_config(self, cwd: Path) -> str:
        """push.followTags and remote.*.mirror, with booleans as git reads them (`yes`, `1` -> `true`)."""
        key = ('push config', self.repo(cwd))
        if key not in self.cache:
            r = _run_git(['config', '--type=bool', '--get-regexp', r'^(push\.followtags|remote\..*\.mirror)$'], cwd)
            self.cache[key] = r.stdout.lower()
        return self.cache[key]

    def tag_message_hits(self, tag: str, cwd: Path) -> list:
        if (self.repo(cwd), tag) in self.ref_alias:
            _, error, hits = self.ref_alias[(self.repo(cwd), tag)]
            if error is not None:
                raise error
            return hits
        message = _run_git(['for-each-ref', '--format=%(contents)', f'refs/tags/{tag}'], cwd).stdout
        return pii_scan.scan_text(message, f'<tag {tag} message>', self.denylist)

    def scan_gh_alias(self, words: list[Word], scope: tuple, depth: int) -> bool:
        """Expand a gh alias and scan what it runs. False when the word is not an alias."""
        key = ('gh-alias',)
        if key not in self.cache:
            r = subprocess.run(['gh', 'alias', 'list'], capture_output=True, text=True, errors='replace', check=False)
            aliases = {}
            for line in r.stdout.splitlines():
                name, sep, expansion = line.partition(':')
                if sep:
                    aliases[name.strip()] = expansion.strip().strip('\'"')
            self.cache[key] = aliases
        expansion = self.cache[key].get(words[1].text)
        if expansion is None:
            return False
        rest = ' '.join(shlex.quote(w.text) if not w.expansions else w.text for w in words[2:])
        script = expansion[1:] + ' ' + rest if expansion.startswith('!') else f'gh {expansion} {rest}'
        self.scan(parse(script, depth + 1), self.child_scope(scope) if expansion.startswith('!') else scope, depth + 1)
        return True


def check(command: str, cwd: Path, denylist: list[str]) -> tuple[list, list[str]]:
    """(hits, the writes scanned). Raises ScanError when the command cannot be checked."""
    _SUBSTITUTIONS.clear()
    s = Scanner(cwd, denylist)
    s.scan(parse(command), (), 0)
    s.check_runners()
    hits = s.hits
    if s.scanned:
        # the command text holds every -m message, --body, --title and heredoc; the decoded words hold the text
        # the shell builds from it ('a''b', $'\x40', a{b,}, a backslash-newline in a heredoc)
        hits = (
            pii_scan.scan_text(command, '<command>', denylist)
            + pii_scan.scan_text(_new_lines(s.decoded, command), '<command, as the shell reads it>', denylist)
            + hits
        )
    return hits, list(dict.fromkeys(s.scanned))
