#!/usr/bin/env python3
"""Claude Code PreToolUse hook: refuse git/gh commands that would publish customer data.

Wired up in .claude/settings.json for the Bash tool, with `onFailure: block`, so a crash or a timeout blocks
the command too. Reads the hook JSON on stdin. A command that names git or gh goes to pii_guard.py, which
parses it the way the shell will: quotes (including $'...'), heredocs, `$(...)`, backticks and `<(...)`
(whose commands run first, and are checked too), `&&`, `;`, pipes, `case`, `if`/`for`/`{ }`, subshells,
`cd`/`pushd` (scoped to their subshell), variables set earlier in the line, `bash -c`, a shell reading a
heredoc script, `eval`, `env -S`, wrappers (`timeout 60`, `sudo -u x`, `nice -n 5`), git global options,
the dashed `git-push` form, git and gh aliases (gh's built-in ones too), and gh option tables per
subcommand (gh_flags.json). It also scans the words as the shell builds them ('a''b', $'\x40', a{b,}, "a@$D"
with D set earlier in the line). Then pii_scan.py scans what each git or gh command is about to publish:

  git commit         the staged diff, the working tree with -a or a pathspec, anything a `git add` in the
                     same line will stage, the command text (which holds any -m message or heredoc) and any
                     message or template file
  git push           the patch, message, and author and committer names of every commit the push sends:
                     the commits reachable from each pushed ref (HEAD with no refspec, every branch with
                     --all, --mirror or `:`, every tag with --tags or --follow-tags, push.followTags,
                     remote.<name>.mirror, remote.<name>.push and push.default=matching are read too)
                     that no remote-tracking ref already has, root commits included; a merge commit as
                     its combined diff, so only what the merge itself changed counts; and annotated tag
                     messages the remote does not have, or that a tag made in the line carries (with the
                     commits at HEAD it points at). Author and committer addresses are checked against the
                     denylist only. A push that only deletes sends nothing and is not scanned
  gh writes          the command text, every body, notes, input, attach, template or -F file, the files a
                     `gist create|edit` or `release create|upload` sends, the tag message a `release
                     create --notes-from-tag` uses, and the commits `gh pr create` or
                     `gh repo create --push` may push. A base64 `git/blobs` payload is decoded first. Images
                     and videos are skipped (a person reads every /pr-uat image before upload). Read-only gh
                     commands (view, list, diff, checks, status, --help, a GET or graphql query `gh api`) are
                     not scanned.

The hook reads the index, the working tree and refs before the command runs. So an add, commit, push or
file-reading gh write that comes after a command which may change them (anything outside a short list of
read-only commands, or a file write whose text is not in the command) is refused: run them as separate calls.
A file whose text the command wrote is trusted only until such a command runs. A branch or tag the line
makes counts as HEAD only when it does not exist yet; an annotated tag's message is scanned. After a `cd`
that may not run (after `||`; inside `if`, a loop or `case` until its end; in `a && cd x` once the `&&`
chain ends, unless `|| exit` or `|| return` follows in the same shell; or to a directory that does not
exist without `&&`; or ahead of `&`, as bash runs the whole list in the background and zsh all but its last
pipeline), the directory counts as unknown. `GIT` counts as git, as macOS runs it.

Text the hook cannot see is refused instead of trusted: stdin that is not a heredoc, a here-string or a
`< file` redirect; a text flag, file path, `cd` target or command name filled from a variable or command it
cannot resolve; `xargs` or `find -exec` into a write; a shell reading its script from a pipe; a git or gh
command handed as text to another program (`trap '...' EXIT`, `git rebase -x`) except to a search
(`grep`, `sed`, `awk '/git push/'`, also behind `timeout`, `env` or `find -exec`); a line that runs an
interpreter (python, node, ruby, perl, php, deno, bun, osascript, awk or sqlite3) when its text, anywhere,
both starts a process and names git or gh, and a line that runs a program which may run any command it names
(make with a makefile from stdin or the line, lua, tcl, expect, R, julia, PowerShell, ed, vim, psql, m4, lldb,
gdb) when its text names git or gh: text reaches a program through its code, its stdin, a pipe, a group, a
variable, a function or a redirect, so the whole line counts (a `$(...)` counts as the text its commands
write, git and gh count by their arguments such as `--format`, and git counts as the shell, printf or echo -e
may spell it: `g"i"t`, `g$(true)it`, `P=gi; ${P}t`, `\\tgit`, `g\\0151t`; text the line does not contain, such
as a file, a git object or an environment variable, is not seen); `man -P`, also behind a wrapper; a pager,
editor or ssh program variable that names git or gh, set before the command, with `export` or with `env`; a
`trap` whose command, past wrappers, is git, gh, `eval`, `source`, a shell or a name it cannot resolve; a git
subcommand or alias chain it does not know (`git send-pack`); a command name that is a pattern (`gi[t]`); and
GIT_DIR, GIT_WORK_TREE, GIT_INDEX_FILE, GIT_CONFIG_*, `--config-env` or `git -c alias.*|remote.*|push.*` (and
other keys that run a program, such as core.pager or core.editor) changing what git does. The denylist is read from
.claude/pii-denylist.txt next to this hook, wherever the command runs.

A hit, or a scan that cannot run (unreadable file, no remote-tracking ref, git failure, a crash, bad hook
input), returns a `deny` decision with the `path:line: rule` list. Values are never printed. A script file
run by the command (`bash script.sh`) is not read, and blocks a later write in the same line: the /pr-uat
scripts that publish scan their own output. A command whose text, with quotes and backslashes removed or
with printf escapes read, never names git or gh is not parsed: a name built at run time (a variable from the
shell profile, `$(printf ...)`) is not caught.
Standard library only, Python 3.9+; pii_guard.py and pii_scan.py are imported from the same directory.
"""

import json
import re
import sys

MENTIONS_GIT_OR_GH = re.compile(r'(?i)\b(?:git|gh)\b')  # macOS runs git for `GIT`: its disk ignores case
NAMES = ('git', 'gh', 'git-push', 'git-send-pack')  # what a glob in a command name may spell
NAME_CHARS = set(''.join(NAMES))
# $'\x67it' and $'\147it' spell git with escapes
ANSI_C_ESCAPE = re.compile(r"\$'[^']*\\[0-7xuU]")
# printf reads `\NNN` and echo -e `\0NNN` as octal (`g\151t`, `g\0151t`); both read `\xHH` and `\uHHHH`
PRINTF_ESCAPE = re.compile(r'\\(?:(?P<o>[0-7]{1,3})|x(?P<x>[0-9a-fA-F]{1,2})|u(?P<u>[0-9a-fA-F]{4})|[a-zA-Z])')
ECHO_ESCAPE = re.compile(r'\\(?:0(?P<o>[0-7]{1,3})|x(?P<x>[0-9a-fA-F]{1,2})|u(?P<u>[0-9a-fA-F]{4})|[a-zA-Z])')
# a variable the text sets: `P=gi`, `P='gi'`
ASSIGNED = re.compile(r'(?<![\w$])([A-Za-z_]\w*)=(\'[^\']*\'|"[^"]*"|[^\s;&|<>()]*)')
# what the shell removes: quotes, backslashes, and an expansion that may write nothing (bounded, so linear)
REMOVED = re.compile(r'[\'"\\]|\$\{[^}]{0,64}\}|\$\([^()]{0,64}\)|`[^`]{0,64}`|\$[\d@*#?!$-]')


def _read_escapes(pattern: re.Pattern, text: str) -> str:
    def read(m: re.Match) -> str:
        if m.group('o'):
            return chr(int(m.group('o'), 8))
        digits = m.group('x') or m.group('u')
        return chr(int(digits, 16)) if digits else ' '  # `\ngit`: an escape before the name is also a break

    return pattern.sub(read, text)


def spellings(text: str) -> list[str]:
    """The text as the shell, printf or echo -e may spell it: escapes read (`\\tgit`, `g\\151t`, `g\\0151t`), a
    variable the text sets filled in (`P=gi; ${P}t`), and quotes, backslashes and expansions that may write
    nothing removed (`g"i"t`, `g$(true)it`, `g$1it`)."""
    text = text.replace('\\\n', '')
    values = {m.group(1): m.group(2).strip('\'"') for m in ASSIGNED.finditer(text)}
    filled = re.sub(r'\$\{(\w+)\}|\$([A-Za-z_]\w*)', lambda m: values.get(m.group(1) or m.group(2), m.group(0)), text)
    read = [text, filled, _read_escapes(PRINTF_ESCAPE, text), _read_escapes(ECHO_ESCAPE, text)]
    return list(dict.fromkeys(read + [REMOVED.sub('', r) for r in read]))


def _deny(reason: str) -> None:
    decision = {'hookEventName': 'PreToolUse', 'permissionDecision': 'deny', 'permissionDecisionReason': reason}
    print(json.dumps({'hookSpecificOutput': decision}))


def mentions_git_or_gh(command: str) -> bool:
    """Whether the command may run git or gh: `g\\it`, `'g'it`, `g$(true)it`, `P=gi; ${P}t`, a line continuation,
    an escape such as `\\ngit`, `g\\151t` or `\\u0067it`, and a glob such as `gi[t]` still spell it."""
    plain = re.sub(r'[\'"\\]', '', command.replace('\\\n', ''))  # `$('g'it status)`: inside an expansion too
    if any(MENTIONS_GIT_OR_GH.search(x) for x in [plain, *spellings(command)]) or ANSI_C_ESCAPE.search(command):
        return True
    globs = {t.rsplit('/', 1)[-1].lower() for t in re.findall(r'[^\s;&|()<>`]+', plain) if re.search(r'[*?[]', t)}
    # a glob with a plain letter that none of the names has cannot match them: `row[i]`
    globs = {g for g in globs if set(re.sub(r'\[[^]]*\]|[*?]', '', g)) <= NAME_CHARS}
    if not globs:
        return False
    if any(len(g) > 64 for g in globs):
        return True  # fnmatch is slow on a long pattern; parsing the command is not
    import fnmatch

    return any(fnmatch.fnmatchcase(name, g) for g in globs for name in NAMES)


def main() -> int:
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
    if not mentions_git_or_gh(command):
        return 0

    # loaded only for commands that name git or gh, so every other Bash call stays fast
    import os
    from pathlib import Path

    cwd = Path(payload.get('cwd') or os.environ.get('CLAUDE_PROJECT_DIR') or os.getcwd())
    sys.path.insert(0, str(Path(__file__).resolve().parent))
    try:
        import pii_guard
        import pii_scan
    except Exception as e:  # noqa: BLE001 - without the scanner nothing can be checked, so block
        _deny(f'PII guard: the scanner did not load ({type(e).__name__}: {e}), so the command is blocked.')
        return 0

    try:
        denylist = pii_scan.load_denylist()  # .claude/pii-denylist.txt beside the tools, wherever the call runs
        hits, scanned = pii_guard.check(command, cwd, denylist)
    except pii_scan.ScanError as e:
        _deny(f'PII guard: the scan could not run, so the command is blocked ({e}). Fix that and retry.')
        return 0
    except Exception as e:  # noqa: BLE001 - a scanner bug must never silently let the command through
        _deny(f'PII guard: the scan crashed ({type(e).__name__}: {e}), so the command is blocked.')
        return 0

    if hits:
        unique = list(dict.fromkeys(str(h) for h in hits))
        _deny(
            f'PII guard: {", ".join(scanned)} would publish text that looks like customer data '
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
