#!/usr/bin/env python3
"""/full-review gate 2: will work queued by the old code still run on the new code?

  celery_compat.py [BASE_REV] [HEAD_REV]     defaults: origin/master HEAD

Compares, between the two revisions:
- every Celery task under `chronos/` (functions decorated with `@<app>.task`), by task name: an explicit
  `name=` or Celery's default `<module>.<function>`;
- the fields of `JobPayload` in `chronos/tasks/queue.py`, which the dispatcher reads back from Redis.

Fails (exit 1) when a task name disappears (removed, renamed or moved module), when a task loses a
parameter, when a task gains a parameter with no default, when a positional parameter moves (queued calls
such as the retries pass `args=[...]` by position), or when `JobPayload` loses a field or gains one with
no default. Exit 2 when git cannot read a revision. Standard library only.
"""

from __future__ import annotations

import ast
import subprocess
import sys

QUEUE_PATH = 'chronos/tasks/queue.py'


def _git(*args: str) -> str:
    r = subprocess.run(['git', *args], capture_output=True, text=True, check=False)
    if r.returncode != 0:
        print(f'celery_compat: git {" ".join(args)} failed: {r.stderr.strip()}', file=sys.stderr)
        raise SystemExit(2)
    return r.stdout


def _sources(rev: str) -> dict[str, str]:
    paths = [p for p in _git('ls-tree', '-r', '--name-only', rev, 'chronos').splitlines() if p.endswith('.py')]
    return {p: _git('show', f'{rev}:{p}') for p in paths}


def _module(path: str) -> str:
    return path[: -len('.py')].replace('/', '.').removesuffix('.__init__')


def _task_name(node: ast.FunctionDef, module: str) -> str | None:
    for dec in node.decorator_list:
        call = dec if isinstance(dec, ast.Call) else None
        func = call.func if call else dec
        if isinstance(func, ast.Attribute) and func.attr == 'task':
            for kw in call.keywords if call else []:
                if kw.arg == 'name' and isinstance(kw.value, ast.Constant):
                    return kw.value.value
            return f'{module}.{node.name}'
    return None


def _signature(node: ast.FunctionDef) -> tuple[list[str], list[str], set[str]]:
    """(all parameters, positional parameters in order, required parameters)."""
    a = node.args
    positional = a.posonlyargs + a.args
    required = {x.arg for x in positional[: len(positional) - len(a.defaults)]}
    required |= {x.arg for x, d in zip(a.kwonlyargs, a.kw_defaults) if d is None}
    return [x.arg for x in positional + a.kwonlyargs], [x.arg for x in positional], required


def tasks(sources: dict[str, str]) -> dict[str, tuple[list[str], list[str], set[str]]]:
    found = {}
    for path, src in sources.items():
        for node in ast.walk(ast.parse(src)):
            if isinstance(node, ast.FunctionDef) and (name := _task_name(node, _module(path))):
                found[name] = _signature(node)
    return found


def job_payload_fields(sources: dict[str, str]) -> dict[str, bool]:
    """Field name -> has a default, for `class JobPayload`."""
    for node in ast.walk(ast.parse(sources.get(QUEUE_PATH, ''))):
        if isinstance(node, ast.ClassDef) and node.name == 'JobPayload':
            return {
                s.target.id: s.value is not None
                for s in node.body
                if isinstance(s, ast.AnnAssign) and isinstance(s.target, ast.Name)
            }
    return {}


def compare(old: dict[str, str], new: dict[str, str]) -> list[str]:
    problems = []
    old_tasks, new_tasks = tasks(old), tasks(new)
    for name, (old_params, old_positional, _) in sorted(old_tasks.items()):
        if name not in new_tasks:
            problems.append(f'task {name} is gone: queued messages will fail with NotRegistered')
            continue
        new_params, new_positional, new_required = new_tasks[name]
        for p in old_params:
            if p not in new_params:
                problems.append(f'task {name} lost parameter {p!r}: queued calls still pass it')
        for i, p in enumerate(old_positional):
            if p in new_positional and new_positional.index(p) != i:
                problems.append(f'task {name} moved positional parameter {p!r}: queued calls pass it by position')
        for p in sorted(new_required - set(old_params)):
            problems.append(f'task {name} gained parameter {p!r} with no default: queued calls do not pass it')
    old_fields, new_fields = job_payload_fields(old), job_payload_fields(new)
    for f in old_fields:
        if f not in new_fields:
            problems.append(f'JobPayload lost field {f!r}: jobs already in Redis still carry it')
    for f, has_default in new_fields.items():
        if f not in old_fields and not has_default:
            problems.append(f'JobPayload gained field {f!r} with no default: jobs already in Redis fail validation')
    return problems


def main(argv: list[str]) -> int:
    base, head = (argv + ['origin/master', 'HEAD'][len(argv) :])[:2]
    problems = compare(_sources(base), _sources(head))
    for p in problems:
        print(f'FAIL: {p}')
    if not problems:
        print(f'celery_compat: no incompatible task or JobPayload change between {base} and {head}')
    return 1 if problems else 0


if __name__ == '__main__':
    sys.exit(main(sys.argv[1:]))
