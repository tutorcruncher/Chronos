#!/usr/bin/env python3
"""Build gh_flags.json, the gh option tables the PII guard reads, from the installed gh's --help.

  gh_flags.py            rewrite gh_flags.json next to this file
  gh_flags.py --check    exit 1 when gh_flags.json differs from what the installed gh prints

The guard has to know, for each gh command, which flags take a value: `-c` is a boolean in `gh pr review`
and takes a comment in `gh issue close`. A boolean read as taking a value swallows the next flag, and a
`--body-file` behind it goes unscanned. Run this after upgrading gh. Standard library only, Python 3.9+.
"""

from __future__ import annotations

import json
import re
import subprocess
import sys
from pathlib import Path

OUT = Path(__file__).with_name('gh_flags.json')
# `  -b, --body string   Text` or `      --body-file file   Text`; a boolean has no type word
FLAG = re.compile(r'^\s+(?:(-\w), )?(--[\w-]+)(?: (\S+))?\s{2,}')
COMMANDS = re.compile(r'^[A-Z ]*COMMANDS$')
NAME = re.compile(r'^\s+([\w-]+):')


def _help(args: list[str]) -> str:
    r = subprocess.run(['gh', *args, '--help'], capture_output=True, text=True, check=False)
    return r.stdout


def _commands(text: str) -> list[str]:
    names, on = [], False
    for line in text.splitlines():
        if COMMANDS.match(line):
            on = True
        elif on and not line.strip():
            on = False
        elif on and (m := NAME.match(line)):
            names.append(m.group(1))
    return names


def _value_flags(text: str) -> dict[str, list[str]]:
    """--long -> [short, value type] for every flag that takes a value."""
    flags, on = {}, False
    for line in text.splitlines():
        if line.strip() in ('FLAGS', 'INHERITED FLAGS'):
            on = True
        elif on and re.match(r'^[A-Z]', line):
            on = False
        elif on and (m := FLAG.match(line)):
            kind = m.group(3)
            # no type word: a boolean. `string[="last"]`: the value is optional, so only `--flag=value` takes it.
            # A word starting with `-` is the description, not a type.
            if kind and not kind.startswith('-') and '[=' not in kind:
                flags[m.group(2)] = [m.group(1) or '', kind]
    return flags


def _aliases(text: str) -> list[str]:
    """`gh pr new` under ALIASES in `gh pr create --help` -> ['pr new']."""
    names, on = [], False
    for line in text.splitlines():
        if line.strip() == 'ALIASES':
            on = True
        elif on and re.match(r'^\S', line):
            on = False
        elif on and line.strip().startswith('gh '):
            names += [n.strip().removeprefix('gh ') for n in line.split(',')]  # `gh ext ls, gh extension ls`
    return names


def generate() -> dict:
    top = _help([])
    groups = _commands(top)
    table, aliases = {}, {}
    for group in groups:
        text = _help([group])
        subs = _commands(text)
        if not subs:
            table[group] = _value_flags(text)
        for sub in subs:
            sub_text = _help([group, sub])
            table[f'{group} {sub}'] = _value_flags(sub_text)
            for alias in _aliases(sub_text):  # `gh pr new` is `gh pr create`
                aliases[alias] = f'{group} {sub}'
    version = subprocess.run(['gh', '--version'], capture_output=True, text=True, check=False).stdout.split('\n')[0]
    return {'gh': version, 'groups': groups, 'flags': table, 'aliases': aliases}


def main(argv: list[str]) -> int:
    new = generate()
    if argv[:1] == ['--check']:
        old = json.loads(OUT.read_text())
        same = all(old.get(k) == new[k] for k in ('groups', 'flags', 'aliases'))
        print('gh_flags.json matches ' + new['gh'] if same else 'gh_flags.json is stale: run gh_flags.py')
        return 0 if same else 1
    OUT.write_text(json.dumps(new, indent=1, sort_keys=True) + '\n')
    print(f'wrote {OUT} for {new["gh"]}: {len(new["flags"])} commands')
    return 0


if __name__ == '__main__':
    sys.exit(main(sys.argv[1:]))
