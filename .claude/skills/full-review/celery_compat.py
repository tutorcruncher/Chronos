#!/usr/bin/env python3
"""/full-review gate 2: will work queued by the old code still run on the new code?

  celery_compat.py [BASE_REV] [HEAD_REV]     defaults: the merge base of origin/master and HEAD, and HEAD

The merge base, not the tip of origin/master: a task added on master after the branch point is not a task
this branch removed.

Compares, between the two revisions:
- every Celery task under `chronos/` (functions decorated with `@<app>.task`), by task name: an explicit
  `name=` or Celery's default `<module>.<function>`;
- the fields of `JobPayload` in `chronos/tasks/queue.py`, which the dispatcher reads back from Redis;
- the Redis key constants in `chronos/tasks/queue.py` (`*_KEY`, `*_TEMPLATE`), under which queued jobs sit;
- `task_routes` in `chronos/worker.py`, which names the queue each task is sent to.

Fails (exit 1) when a task name disappears (removed, renamed or moved module), when a task loses a
parameter, when a task gains a parameter with no default or a parameter loses its default, when a
positional parameter moves (queued calls such as the retries pass `args=[...]` by position), when
`JobPayload` loses a field or gains one with no default (`Field(...)` counts as no default), or when a
Redis key or a task route changes. Exit 2 when git cannot read a revision. Standard library only.

It checks old work reaching new code. New work reaching old code (a new task, or a new optional parameter
an old worker does not know) is the deploy question the architect answers; this gate cannot see it.
"""

from __future__ import annotations

import ast
import subprocess
import sys

QUEUE_PATH = 'chronos/tasks/queue.py'
WORKER_PATH = 'chronos/worker.py'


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


def _has_default(value: ast.expr | None) -> bool:
    """A pydantic field default: anything but nothing, `Field()` or `Field(...)` without default/default_factory."""
    if value is None:
        return False
    if isinstance(value, ast.Call) and getattr(value.func, 'id', getattr(value.func, 'attr', None)) == 'Field':
        if any(k.arg in ('default', 'default_factory') for k in value.keywords):
            return True
        return bool(value.args) and not (isinstance(value.args[0], ast.Constant) and value.args[0].value is ...)
    return True


def job_payload_fields(sources: dict[str, str]) -> dict[str, bool]:
    """Field name -> has a default, for `class JobPayload`."""
    for node in ast.walk(ast.parse(sources.get(QUEUE_PATH, ''))):
        if isinstance(node, ast.ClassDef) and node.name == 'JobPayload':
            return {
                s.target.id: _has_default(s.value)
                for s in node.body
                if isinstance(s, ast.AnnAssign) and isinstance(s.target, ast.Name)
            }
    return {}


def redis_keys(sources: dict[str, str]) -> dict[str, str]:
    """Module-level `*_KEY` / `*_TEMPLATE` string constants in chronos/tasks/queue.py."""
    keys = {}
    for node in ast.parse(sources.get(QUEUE_PATH, '')).body:
        if isinstance(node, ast.Assign) and isinstance(node.value, ast.Constant) and isinstance(node.value.value, str):
            for t in node.targets:
                if isinstance(t, ast.Name) and t.id.endswith(('_KEY', '_TEMPLATE')):
                    keys[t.id] = node.value.value
    return keys


def task_routes(sources: dict[str, str]) -> str:
    """The `task_routes=` literal in chronos/worker.py, as source text ('' when there is none)."""
    for node in ast.walk(ast.parse(sources.get(WORKER_PATH, ''))):
        if isinstance(node, ast.keyword) and node.arg == 'task_routes':
            return ast.dump(node.value)
    return ''


def compare(old: dict[str, str], new: dict[str, str]) -> list[str]:
    problems = []
    old_tasks, new_tasks = tasks(old), tasks(new)
    for name, (old_params, old_positional, old_required) in sorted(old_tasks.items()):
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
        for p in sorted((new_required & set(old_params)) - old_required):
            problems.append(f'task {name} parameter {p!r} lost its default: queued calls that omit it fail')
    old_fields, new_fields = job_payload_fields(old), job_payload_fields(new)
    for f in old_fields:
        if f not in new_fields:
            problems.append(f'JobPayload lost field {f!r}: jobs already in Redis still carry it')
    for f, has_default in new_fields.items():
        if f not in old_fields and not has_default:
            problems.append(f'JobPayload gained field {f!r} with no default: jobs already in Redis fail validation')
    old_keys, new_keys = redis_keys(old), redis_keys(new)
    for k, v in sorted(old_keys.items()):
        if new_keys.get(k) != v:
            problems.append(f'Redis key {k} changed or is gone: jobs already queued under {v!r} are stranded')
    if task_routes(old) != task_routes(new):
        problems.append('task_routes changed: queued tasks sit on the old queue, which no worker may consume')
    return problems


def main(argv: list[str]) -> int:
    head = argv[1] if len(argv) > 1 else 'HEAD'
    base = argv[0] if argv else _git('merge-base', 'origin/master', head).strip()
    problems = compare(_sources(base), _sources(head))
    for p in problems:
        print(f'FAIL: {p}')
    if not problems:
        print(f'celery_compat: no incompatible task or JobPayload change between {base} and {head}')
    return 1 if problems else 0


if __name__ == '__main__':
    sys.exit(main(sys.argv[1:]))
