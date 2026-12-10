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
- the rest of `class JobPayload`: its bases, `model_config`, validators and methods, which pydantic applies
  to the jobs already in Redis;
- the queue and format settings (`task_routes`, `task_default_queue`, `task_queues`, `task_serializer`,
  `accept_content`, `broker_transport_options`, `task_default_exchange_type`, `task_default_priority`,
  `broker`, `broker_url`, `broker_read_url`, `broker_write_url`, and the `Redis.from_url(...)` cache client) where
  `chronos/` sets them as a keyword, an attribute (`conf.x = ...`, `conf.x |= ...`, `del conf.x[...]`), a
  subscript (`conf['x'] = ...`, `conf.task_routes['t'] = ...`), a dict key (`**{'queue': ...}` too),
  `setattr(conf, 'x', ...)` or a method call on it (`conf.task_routes.update(...)`); every `queue=`,
  `exchange=`, `routing_key=` and `priority=` keyword (on a `.task(...)` decorator or an `apply_async` call);
  and the queue names `chronos/tasks/queue.py` reads with `llen` (`celery` is Celery's default queue).

Fails (exit 1) when a task name disappears (removed, renamed or moved module), when a task loses a
parameter, when a task gains a parameter with no default or a parameter loses its default, when a
positional parameter moves or becomes keyword-only (queued calls such as the retries pass `args=[...]` by
position), when a parameter becomes positional-only (the dispatcher passes `kwargs`), when
`JobPayload` loses a field, gains one with no default (`...`, `Field(...)` and `Field(default=...)` count as
no default), changes a field's type or its `Field(...)` (jobs in Redis carry every field, so a value the old
model allowed may fail), or changes anything else in the class (`model_config`, a `ClassVar`, a validator,
a base), when a Redis key changes or a new one appears (code may move to it and strand the jobs under the
old one), or when a queue or format setting, one of those keywords or a measured queue name changes. Exit 2
when git cannot read a revision. Standard library only.

It checks old work reaching new code. New work reaching old code (a new task, or a new optional parameter
an old worker does not know) is the deploy question the architect answers; this gate cannot see it. Nor can
it see a Redis key built inline (`f'jobs:{x}'`) while the constants stay the same, a value held in a name
(`queue=SEND_QUEUE` with the constant changed), a module-level setting read through `config_from_object`,
a `-Q` or `-b` change in `Procfile` or `Makefile`, or a `CELERY_BROKER_URL`, `CELERY_BROKER_READ_URL`,
`CELERY_BROKER_WRITE_URL` or `BROKER_URL` variable: the architect checks those.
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


def _signature(node: ast.FunctionDef) -> tuple[list[str], list[str], set[str], set[str]]:
    """(all parameters, positional parameters in order, required parameters, positional-only parameters)."""
    a = node.args
    positional = a.posonlyargs + a.args
    required = {x.arg for x in positional[: len(positional) - len(a.defaults)]}
    required |= {x.arg for x, d in zip(a.kwonlyargs, a.kw_defaults) if d is None}
    posonly = {x.arg for x in a.posonlyargs}
    return [x.arg for x in positional + a.kwonlyargs], [x.arg for x in positional], required, posonly


def tasks(sources: dict[str, str]) -> dict[str, tuple[list[str], list[str], set[str], set[str]]]:
    found = {}
    for path, src in sources.items():
        for node in ast.walk(ast.parse(src)):
            if isinstance(node, ast.FunctionDef) and (name := _task_name(node, _module(path))):
                found[name] = _signature(node)
    return found


def _has_default(value: ast.expr | None) -> bool:
    """A pydantic field default: anything but nothing, `Field()` or `Field(...)` without default/default_factory."""
    if value is None or (isinstance(value, ast.Constant) and value.value is ...):
        return False
    if _is_field_call(value):
        given = [k.value for k in value.keywords if k.arg in ('default', 'default_factory')] + value.args[:1]
        return any(not (isinstance(v, ast.Constant) and v.value is ...) for v in given)
    return True


def _job_payload(sources: dict[str, str]) -> ast.ClassDef | None:
    for node in ast.walk(ast.parse(sources.get(QUEUE_PATH, ''))):
        if isinstance(node, ast.ClassDef) and node.name == 'JobPayload':
            return node
    return None


def _is_field_call(value: ast.expr | None) -> bool:
    return isinstance(value, ast.Call) and getattr(value.func, 'id', getattr(value.func, 'attr', None)) == 'Field'


def job_payload_fields(sources: dict[str, str]) -> dict[str, tuple[str, bool, str]]:
    """Field name -> (its type annotation, whether it has a default, its `Field(...)` call or ''), for
    `class JobPayload`. A plain default is not kept: jobs in Redis carry every field, so it never applies."""
    node = _job_payload(sources)
    return {
        s.target.id: (
            ast.dump(s.annotation),
            _has_default(s.value),
            ast.dump(s.value) if _is_field_call(s.value) else '',
        )
        for s in (node.body if node else [])
        if _is_field(s)
    }


def _is_field(s: ast.stmt) -> bool:
    """`name: type = ...` in a pydantic model, except `model_config` and a `ClassVar`, which pydantic does not
    read as fields."""
    if not (isinstance(s, ast.AnnAssign) and isinstance(s.target, ast.Name)) or s.target.id == 'model_config':
        return False
    outer = s.annotation.value if isinstance(s.annotation, ast.Subscript) else s.annotation
    return getattr(outer, 'id', getattr(outer, 'attr', None)) != 'ClassVar'


def job_payload_rest(sources: dict[str, str]) -> list[str]:
    """Everything in `class JobPayload` but its fields and docstring: bases, decorators, config, validators."""
    node = _job_payload(sources)
    if node is None:
        return []
    rest = [ast.dump(b) for b in node.bases + node.keywords + node.decorator_list]
    for s in node.body:
        docstring = isinstance(s, ast.Expr) and isinstance(s.value, ast.Constant) and isinstance(s.value.value, str)
        if not docstring and not _is_field(s):
            rest.append(ast.dump(s))
    return rest


def redis_keys(sources: dict[str, str]) -> dict[str, str]:
    """Module-level `*_KEY` / `*_TEMPLATE` string constants in chronos/tasks/queue.py."""
    keys = {}
    for node in ast.parse(sources.get(QUEUE_PATH, '')).body:
        if isinstance(node, ast.Assign) and isinstance(node.value, ast.Constant) and isinstance(node.value.value, str):
            for t in node.targets:
                if isinstance(t, ast.Name) and t.id.endswith(('_KEY', '_TEMPLATE')):
                    keys[t.id] = node.value.value
    return keys


QUEUE_SETTINGS = (
    'task_routes', 'task_default_queue', 'task_queues', 'task_serializer', 'accept_content', 'queue', 'exchange',
    'routing_key', 'priority', 'broker_transport_options', 'task_default_exchange_type', 'task_default_priority',
    'broker', 'broker_url', 'broker_read_url', 'broker_write_url',
)  # fmt: skip
BROKER_SETTINGS = ('broker', 'broker_url', 'broker_read_url', 'broker_write_url', 'cache_url')
# an exchange or routing key can send a task to no queue at all (celery/app/amqp.py)
NO_QUEUE_SETTINGS = ('exchange', 'routing_key', 'task_default_exchange_type')
# a priority moves a task to its own Redis list, which `llen('celery')` does not count
PRIORITY_SETTINGS = ('priority', 'task_default_priority')


def _setting_name(target: ast.expr) -> str | None:
    """`conf.task_routes`, `conf['task_routes']` or `conf.task_routes['t']` -> 'task_routes'."""
    if isinstance(target, ast.Attribute):
        return target.attr
    if isinstance(target, ast.Subscript):
        if isinstance(target.slice, ast.Constant) and target.slice.value in QUEUE_SETTINGS:
            return target.slice.value
        return _setting_name(target.value)
    return None


def queue_settings(sources: dict[str, str]) -> dict[str, str]:
    """Each queue or format setting under chronos/, mapped to the AST dumps of every value it is given: as a
    keyword (`task_routes=...`, `queue='x'`, `**{'queue': 'x'}`), an assignment, `|=` or `del`
    (`conf.task_default_queue = ...`, `conf['task_default_queue'] = ...`, `conf.task_routes['t'] = ...`), a dict
    key (`conf.update({'task_serializer': ...})`), `setattr` or a method call (`conf.task_routes.update(...)`).
    Plus the queue names queue.py measures."""
    found: dict[str, list[str]] = {}

    def add(name: object, value: ast.expr) -> None:
        if name in QUEUE_SETTINGS:
            found.setdefault(name, []).append(ast.dump(value))

    for path, src in sorted(sources.items()):
        for node in ast.walk(ast.parse(src)):
            if isinstance(node, ast.Call):
                func = node.func
                if getattr(func, 'id', None) == 'setattr' and len(node.args) == 3:  # setattr(conf, 'x', value)
                    if isinstance(node.args[1], ast.Constant):
                        add(node.args[1].value, node.args[2])
                elif isinstance(func, ast.Attribute) and func.attr == 'from_url':  # cache = Redis.from_url(...)
                    found.setdefault('cache_url', []).extend(ast.dump(a) for a in node.args + node.keywords)
                elif isinstance(func, ast.Attribute):  # conf.task_routes.update(...), .pop(...), ...
                    add(_setting_name(func.value), node)
            if isinstance(node, ast.keyword):
                add(node.arg, node.value)
            elif isinstance(node, ast.Assign):
                for t in node.targets:
                    add(_setting_name(t), node.value)
            elif isinstance(node, ast.AugAssign):  # conf.task_routes |= {...}
                add(_setting_name(node.target), node)
            elif isinstance(node, ast.Delete):  # del conf.task_routes['t']
                for t in node.targets:
                    add(_setting_name(t), t)
            elif isinstance(node, ast.Dict):
                for k, v in zip(node.keys, node.values):
                    if isinstance(k, ast.Constant):  # a route's 'queue', **{'queue': ...}, or **OPTIONS
                        add(k.value, v)
            elif path == QUEUE_PATH and isinstance(node, ast.Call) and getattr(node.func, 'attr', None) == 'llen':
                found.setdefault('llen', []).extend(ast.dump(a) for a in node.args)
    return {k: ''.join(sorted(v)) for k, v in found.items()}


def compare(old: dict[str, str], new: dict[str, str]) -> list[str]:
    problems = []
    old_tasks, new_tasks = tasks(old), tasks(new)
    for name, (old_params, old_positional, old_required, old_posonly) in sorted(old_tasks.items()):
        if name not in new_tasks:
            problems.append(f'task {name} is gone: queued messages will fail with NotRegistered')
            continue
        new_params, new_positional, new_required, new_posonly = new_tasks[name]
        for p in old_positional:
            if p in new_params and p not in new_positional:
                problems.append(f'task {name} made parameter {p!r} keyword-only: queued calls pass it by position')
        for p in sorted(new_posonly - old_posonly):
            if p in old_params:
                problems.append(f'task {name} made parameter {p!r} positional-only: queued calls pass it by keyword')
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
    for f, (annotation, _, field_call) in old_fields.items():
        if f not in new_fields:
            problems.append(f'JobPayload lost field {f!r}: jobs already in Redis still carry it')
        elif new_fields[f][0] != annotation:
            problems.append(f'JobPayload field {f!r} changed type: jobs already in Redis may fail validation')
        elif new_fields[f][2] != field_call:
            problems.append(f'JobPayload field {f!r} changed its Field(...): jobs already in Redis may fail validation')
    if job_payload_rest(old) != job_payload_rest(new):
        problems.append('JobPayload changed beyond its fields (bases, config, validators): queued jobs may fail')
    for f, (_, has_default, _) in new_fields.items():
        if f not in old_fields and not has_default:
            problems.append(f'JobPayload gained field {f!r} with no default: jobs already in Redis fail validation')
    old_keys, new_keys = redis_keys(old), redis_keys(new)
    for k, v in sorted(old_keys.items()):
        if new_keys.get(k) != v:
            problems.append(f'Redis key {k} changed or is gone: jobs already queued under {v!r} are stranded')
    for k in sorted(set(new_keys) - set(old_keys)):
        problems.append(f'Redis key {k} is new: jobs queued under the old keys are stranded if code moves to it')
    old_queues, new_queues = queue_settings(old), queue_settings(new)
    for k in sorted(set(old_queues) | set(new_queues)):
        if old_queues.get(k) != new_queues.get(k):
            if k == 'accept_content':
                problems.append(
                    f'{k} changed: new workers drop queued tasks whose format it no longer lists (ContentDisallowed)'
                )
            elif k == 'task_serializer':
                problems.append(f'{k} changed: old workers drop the new tasks during the deploy (ContentDisallowed)')
            elif k in NO_QUEUE_SETTINGS:
                problems.append(f'{k} changed: a task may reach no queue at all, and is lost')
            elif k in PRIORITY_SETTINGS:
                problems.append(
                    f'{k} changed: a priority of 3 or more moves tasks to a list that llen(celery) does not count'
                )
            elif k in BROKER_SETTINGS:
                if k == 'cache_url':
                    problems.append(
                        'the cache client URL changed: the per-branch job lists stay in the old Redis db, and '
                        'llen(celery) reads a db with no tasks'
                    )
                elif k in ('broker_read_url', 'broker_write_url'):
                    problems.append(
                        f'{k} changed: if the two directions name different Redis dbs, new tasks go to a db that no '
                        'worker reads; if they name one new db, queued tasks stay in the old db'
                    )
                else:
                    problems.append(
                        f'{k} changed: queued tasks stay in the old Redis db, and llen(celery) through the cache '
                        'client still reads it'
                    )
            elif k == 'broker_transport_options':
                problems.append(f'{k} changed: a key prefix moves the queues, a visibility_timeout changes restores')
            else:
                what = {'llen': 'the queue queue.py measures', 'queue': 'a queue= keyword or key'}.get(k, k)
                problems.append(f'{what} changed: queued tasks sit on the old queue, which no worker may consume')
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
