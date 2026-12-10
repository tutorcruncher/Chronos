"""Tests for post_pr_review.py, pr_review_stamp.py and full-review/celery_compat.py.

Run with `uv run pytest .claude/tools`. `gh` is replaced by a stub on PATH that records what would be
posted, so nothing reaches GitHub. Samples are built by concatenation so this file holds no real-looking value.
"""

import json
import os
import struct
import subprocess
import sys
import zlib
from pathlib import Path

import pytest

TOOLS = Path(__file__).parent
sys.path.insert(0, str(TOOLS.parent / 'skills' / 'full-review'))

import celery_compat

AT = '@'
FAKE_EMAIL = 'person' + AT + 'realdomain.test'
SHA = 'a' * 40
DIFF = 'diff --git a/x.py b/x.py\n--- a/x.py\n+++ b/x.py\n@@ -1,1 +1,2 @@\n ctx\n+new\n'

GH_STUB = """#!{python}
import json, os, sys
from pathlib import Path
d = Path(os.environ['STUB_DIR'])
args = sys.argv[1:]
if args[:2] == ['pr', 'diff']:
    print((d / 'diff').read_text(), end='')
elif args[:2] == ['pr', 'view'] and '.headRefOid' in args:
    print('{sha}')
elif args[:2] == ['pr', 'view'] and '.body' in args:
    sys.stdout.buffer.write((d / 'body').read_bytes())  # bytes as stored: CRLF stays CRLF
elif args[0] == 'api' and args[1].startswith('repos/') and '/reviews?' in args[1]:
    print(json.dumps([{{'id': 7, 'state': 'PENDING'}}] if (d / 'pending').exists() else []))
elif args[0] == 'api' and args[1:3] == ['-X', 'DELETE']:
    (d / 'pending').unlink()
    with open(d / 'deleted', 'a') as f:
        f.write(args[3] + '\\n')
elif args[0] == 'api' and args[1].endswith('/reviews') and 'POST' in args:
    payload = json.loads(sys.stdin.read())
    if payload['event'] == 'REQUEST_CHANGES' and (d / 'own').exists():
        print('{{"message":"Unprocessable Entity","errors":["Review Can not request changes on your own pull request"]}}')
        sys.exit(1)
    if (d / 'pending').exists():
        print('{{"message":"Unprocessable Entity","errors":["User can only have one pending review per pull request"]}}')
        sys.exit(1)
    if payload.get('comments') and (d / 'noinline').exists():
        print('{{"message":"Unprocessable Entity","errors":["Line could not be resolved"]}}')
        sys.exit(1)
    with open(d / 'posts', 'a') as f:
        f.write(json.dumps(payload) + '\\n')
    print('{{"html_url": "https://github.com/o/r/pull/1"}}')
elif args[0] == 'api' and '-X' in args and 'PATCH' in args:
    (d / 'body').write_text(args[args.index('-f') + 1].split('=', 1)[1])
else:
    sys.exit('unexpected gh call: ' + ' '.join(args))
"""


@pytest.fixture
def gh_stub(tmp_path, monkeypatch):
    bin_dir = tmp_path / 'bin'
    bin_dir.mkdir()
    stub = bin_dir / 'gh'
    stub.write_text(GH_STUB.format(python=sys.executable, sha=SHA))
    stub.chmod(0o755)
    (tmp_path / 'diff').write_text(DIFF)
    monkeypatch.setenv('PATH', f'{bin_dir}{os.pathsep}{os.environ["PATH"]}')
    monkeypatch.setenv('STUB_DIR', str(tmp_path))
    return tmp_path


def _post(d: Path, findings: list, *extra: str) -> subprocess.CompletedProcess:
    (d / 'findings.json').write_text(json.dumps(findings))
    (d / 'summary.md').write_text('Verdict: CHANGES_REQUESTED\n')
    return subprocess.run(
        [sys.executable, TOOLS / 'post_pr_review.py', '1', '--findings', d / 'findings.json']
        + ['--summary', d / 'summary.md', *extra],
        capture_output=True,
        text=True,
        cwd=d,
        check=False,
    )


def _posts(d: Path) -> list[dict]:
    return [json.loads(line) for line in (d / 'posts').read_text().splitlines()] if (d / 'posts').exists() else []


def test_review_inlines_diff_lines_and_folds_the_rest(gh_stub):
    findings = [
        {'path': 'x.py', 'line': 2, 'tier': 'BLOCKER', 'body': 'inline'},
        {'path': 'other.py', 'line': 5, 'tier': 'SUGGESTED', 'body': 'elsewhere'},
        {'path': None, 'line': None, 'tier': 'SUGGESTED', 'body': 'whole change'},
    ]
    r = _post(gh_stub, findings)
    assert r.returncode == 0, r.stderr
    (post,) = _posts(gh_stub)
    assert [(c['path'], c['line']) for c in post['comments']] == [('x.py', 2)]
    assert 'elsewhere' in post['body']
    assert 'whole change' in post['body']


@pytest.mark.parametrize('finding', [{'path': 'other.py', 'line': 5}, {'path': 'x.py', 'line': 99}, {}])
def test_review_refuses_pii_in_a_folded_finding(gh_stub, finding):
    findings = [{**finding, 'tier': 'SUGGESTED', 'body': f'seen at {FAKE_EMAIL}'}]
    for extra in ((), ('--dry-run',)):
        r = _post(gh_stub, findings, *extra)
        assert r.returncode != 0
        assert 'REFUSED' in r.stderr
        assert FAKE_EMAIL not in r.stdout + r.stderr
    assert _posts(gh_stub) == []


def test_review_falls_back_to_comment_on_own_pr(gh_stub):
    (gh_stub / 'own').write_text('')
    r = _post(gh_stub, [{'path': 'x.py', 'line': 2, 'tier': 'BLOCKER', 'body': 'b'}], '--event', 'REQUEST_CHANGES')
    assert r.returncode == 0, r.stderr
    assert [p['event'] for p in _posts(gh_stub)] == ['COMMENT']
    assert 'posted COMMENT review' in r.stdout


def test_review_clears_a_stale_pending_review_and_retries(gh_stub):
    (gh_stub / 'pending').write_text('')
    r = _post(gh_stub, [{'path': 'x.py', 'line': 2, 'tier': 'BLOCKER', 'body': 'b'}])
    assert r.returncode == 0, r.stderr
    assert (gh_stub / 'deleted').read_text() == 'repos/tutorcruncher/chronos/pulls/1/reviews/7\n'
    assert [len(p['comments']) for p in _posts(gh_stub)] == [1]


def test_review_folds_inline_comments_github_refuses(gh_stub):
    (gh_stub / 'noinline').write_text('')
    r = _post(gh_stub, [{'path': 'x.py', 'line': 2, 'tier': 'BLOCKER', 'body': 'inline finding'}])
    assert r.returncode == 0, r.stderr
    (post,) = _posts(gh_stub)
    assert 'comments' not in post
    assert '### Inline findings (could not attach to the diff)' in post['body']
    assert 'inline finding' in post['body']
    assert '`x.py:2`' in post['body']


def test_review_diff_parse_keeps_plus_plus_lines_as_content(gh_stub):
    # the added line `++ text` shows as `+++ text`: it is line 3 of x.py, not a header
    (gh_stub / 'diff').write_text(DIFF.replace('+1,2', '+1,3') + '+++ text\n')
    r = _post(gh_stub, [{'path': 'x.py', 'line': 3, 'tier': 'SUGGESTED', 'body': 'b'}], '--dry-run')
    assert 'INLINE   x.py:3' in r.stdout


def _stamp(d: Path, *args: str) -> subprocess.CompletedProcess:
    return subprocess.run(
        [sys.executable, TOOLS / 'pr_review_stamp.py', *args], capture_output=True, text=True, cwd=d, check=False
    )


def test_stamp_replaces_an_old_stamp_with_crlf_line_endings(gh_stub):
    # gh's output is read in text mode, which turns CRLF into LF before MARKER_RE sees it
    old = f'<!-- reviewed-up-to: {"b" * 40} | verdict: APPROVED | 2026-01-01 -->\r\n> Reviewed up to x\r\n\r\n'
    (gh_stub / 'body').write_bytes((old + '## Summary\r\nText\r\n').encode())
    assert _stamp(gh_stub, 'stamp', '1', SHA, '--verdict', 'CHANGES_REQUESTED').returncode == 0
    body = (gh_stub / 'body').read_text()
    assert body.count('reviewed-up-to') == 1
    assert SHA in body
    assert body.endswith('## Summary\nText')
    assert json.loads(_stamp(gh_stub, 'show', '1').stdout)['verdict'] == 'CHANGES_REQUESTED'
    assert _stamp(gh_stub, 'check', '1').returncode == 1  # HEAD reviewed, but not approved


def test_stamp_check_reports_none_stale_and_approved(gh_stub):
    (gh_stub / 'body').write_text('## Summary\n')
    r = _stamp(gh_stub, 'check', '1')
    assert (r.returncode, 'no review stamp' in r.stdout) == (2, True)
    assert _stamp(gh_stub, 'stamp', '1', 'b' * 40, '--verdict', 'APPROVED').returncode == 0
    r = _stamp(gh_stub, 'check', '1')
    assert (r.returncode, f'reviewed up to {"b" * 9}' in r.stdout) == (1, True)  # HEAD moved on
    assert _stamp(gh_stub, 'stamp', '1', SHA, '--verdict', 'APPROVED').returncode == 0
    r = _stamp(gh_stub, 'check', '1')
    assert (r.returncode, 'fully reviewed' in r.stdout) == (0, True)
    assert json.loads(_stamp(gh_stub, 'show', '1').stdout)['sha'] == SHA


def test_stamp_refuses_a_non_hex_sha(gh_stub):
    (gh_stub / 'body').write_text('')
    assert _stamp(gh_stub, 'stamp', '1', 'HEAD; rm -rf x', '--verdict', 'APPROVED').returncode != 0


# --- celery_compat ---------------------------------------------------------------------------------------------

WORKER = """
@celery_app.task
def task_send_webhooks(payload: str, url_extension: str = None):
    pass

@celery_app.task
def task_retry_single_webhook(endpoint_id: int, payload: str):
    pass

@celery_app.task(name='job_dispatcher')
def job_dispatcher_task(cycle_delay=1, idle_delay=1):
    pass

celery_app.conf.update(task_serializer='json', accept_content=['json'], task_routes={'job_dispatcher': {'queue': 'dispatcher'}})

def start():
    job_dispatcher_task.apply_async(countdown=60)
"""
QUEUE = """
BRANCH_KEY_TEMPLATE = 'jobs:branch:{}'
CURSOR_KEY = 'jobs:dispatcher:cursor'

class JobQueue:
    def get_celery_queue_length(self):
        return self.redis_client.llen('celery')

class JobPayload(BaseModel):
    task_name: str
    branch_id: int
    trace_context: dict[str, str] | None = None
    kwargs: dict = Field(default_factory=dict)
"""


def _compare(worker: str = WORKER, queue: str = QUEUE) -> list[str]:
    old = {'chronos/worker.py': WORKER, 'chronos/tasks/queue.py': QUEUE}
    return celery_compat.compare(old, {'chronos/worker.py': worker, 'chronos/tasks/queue.py': queue})


def test_celery_compat_passes_compatible_changes():
    assert _compare() == []
    assert _compare(WORKER.replace('url_extension: str = None', 'url_extension: str = None, attempt: int = 0')) == []
    assert _compare(queue=QUEUE + '    trace: dict = Field(default_factory=dict)\n') == []
    assert _compare(queue=QUEUE + "    source: str = Field(default='tc2', description='x')\n") == []
    assert _compare(queue=QUEUE.replace('| None = None', '| None')) == []  # jobs in Redis carry every field


@pytest.mark.parametrize(
    ('worker', 'queue', 'expected'),
    [
        (WORKER.replace('def task_send_webhooks', 'def task_send'), QUEUE, 'is gone'),
        (WORKER.replace(', url_extension: str = None', ''), QUEUE, 'lost parameter'),
        (WORKER.replace('payload: str,', 'payload: str, branch: int,'), QUEUE, 'moved positional'),
        (WORKER.replace('str = None', 'str'), QUEUE, 'lost its default'),
        (WORKER.replace('idle_delay=1', 'idle_delay=1, *, batch'), QUEUE, "gained parameter 'batch'"),
        (WORKER.replace("'queue': 'dispatcher'", "'queue': 'dispatch'"), QUEUE, 'task_routes changed'),
        (WORKER, QUEUE.replace("'jobs:branch:{}'", "'jobs:{}:{}'"), 'Redis key BRANCH_KEY_TEMPLATE'),
        (WORKER, QUEUE.replace('    task_name: str\n', ''), 'lost field'),
        (WORKER, QUEUE + '    provider: str\n', "gained field 'provider'"),
        (WORKER, QUEUE + '    provider: str = Field(...)\n', "gained field 'provider'"),
        (WORKER, QUEUE + '    provider: str = Field(description="x")\n', "gained field 'provider'"),
        (WORKER, QUEUE + '    provider: str = Field(default=...)\n', "gained field 'provider'"),
        (WORKER, QUEUE.replace('CURSOR_KEY =', "NEW_BRANCH_KEY = 'b:{}'\nCURSOR_KEY ="), 'NEW_BRANCH_KEY is new'),
        (WORKER, QUEUE.replace("llen('celery')", "llen('webhooks')"), 'the queue queue.py measures changed'),
        (WORKER.replace('update(', "update(task_default_queue='webhooks', "), QUEUE, 'task_default_queue changed'),
        (WORKER + "celery_app.conf.task_queues = (Queue('x'),)\n", QUEUE, 'task_queues changed'),
        (WORKER, QUEUE + '    provider: str = ...\n', "gained field 'provider'"),
        (WORKER, QUEUE.replace('branch_id: int', 'branch_id: str'), "field 'branch_id' changed type"),
        (WORKER, QUEUE.replace('dict[str, str] | None = None', 'dict[str, str]'), "field 'trace_context' changed type"),
        (WORKER.replace('@celery_app.task\n', "@celery_app.task(queue='webhooks')\n"), QUEUE, 'a queue= keyword'),
        (WORKER.replace('countdown=60)', "countdown=60, queue='x')"), QUEUE, 'a queue= keyword'),
        (WORKER + "celery_app.conf['task_default_queue'] = 'x'\n", QUEUE, 'task_default_queue changed'),
        (WORKER + "celery_app.conf.update({'task_default_queue': 'x'})\n", QUEUE, 'task_default_queue changed'),
        (WORKER.replace("accept_content=['json']", "accept_content=['msgpack']"), QUEUE, 'ContentDisallowed'),
        (WORKER.replace("task_serializer='json'", "task_serializer='pickle'"), QUEUE, 'task_serializer changed'),
        (WORKER.replace('endpoint_id: int, payload', 'endpoint_id: int, *, payload'), QUEUE, 'keyword-only'),
        (WORKER.replace('url_extension: str = None', '*, url_extension: str = None'), QUEUE, 'keyword-only'),
        (WORKER.replace('payload: str, url_extension', 'payload: str, /, url_extension'), QUEUE, 'positional-only'),
        (WORKER, QUEUE.replace('branch_id: int', "branch_id: int = Field(alias='org_id')"), 'changed its Field'),
        (WORKER, QUEUE.replace('branch_id: int', 'branch_id: int = Field(gt=0)'), 'changed its Field'),
        (WORKER, QUEUE + '    model_config = ConfigDict(strict=True)\n', 'beyond its fields'),
        (WORKER, QUEUE.replace('JobPayload(BaseModel)', 'JobPayload(Base)'), 'beyond its fields'),
        (WORKER + "celery_app.conf.task_routes['x'] = {'queue': 'w'}\n", QUEUE, 'task_routes changed'),
        (WORKER + "celery_app.conf.task_routes.update({'x': {'queue': 'w'}})\n", QUEUE, 'task_routes changed'),
        (WORKER + "setattr(celery_app.conf, 'task_default_queue', 'w')\n", QUEUE, 'task_default_queue changed'),
        (WORKER.replace('countdown=60)', "countdown=60, routing_key='x')"), QUEUE, 'routing_key changed: a task'),
        (
            WORKER.replace('update(', "update(broker_transport_options={'global_keyprefix': 'c:'}, "),
            QUEUE,
            'broker_transport_options changed',
        ),
        (WORKER, QUEUE + '    model_config: ConfigDict = ConfigDict(strict=True)\n', 'beyond its fields'),
        (WORKER, QUEUE + "    source: ClassVar[str] = 'tc2'\n", 'beyond its fields'),
        (WORKER + "celery_app.conf.task_routes.update(x={'queue': 'w'})\n", QUEUE, 'task_routes changed'),
        (WORKER + "celery_app.conf.task_routes |= {'x': {'queue': 'w'}}\n", QUEUE, 'task_routes changed'),
        (WORKER + "del celery_app.conf.task_routes['job_dispatcher']\n", QUEUE, 'task_routes changed'),
        (WORKER.replace('countdown=60)', "countdown=60, **{'queue': 'x'})"), QUEUE, 'a queue= keyword'),
        (WORKER.replace('countdown=60)', 'countdown=60, priority=5)'), QUEUE, '3 or more moves tasks'),
        (WORKER + 'celery_app.conf.task_default_priority = 5\n', QUEUE, '3 or more moves tasks'),
        (WORKER + "celery_app.conf.task_default_exchange_type = 'fanout'\n", QUEUE, 'reach no queue'),
        (WORKER.replace('countdown=60)', "countdown=60, exchange='x', routing_key='y')"), QUEUE, 'reach no queue'),
        (WORKER + "OPTIONS = {'queue': 'webhooks'}\n", QUEUE, 'a queue= keyword or key'),
        (WORKER + "celery_app.conf.broker_url = 'redis://localhost/1'\n", QUEUE, 'broker_url changed'),
        (WORKER + "celery_app.conf.broker_write_url = 'redis://localhost/1'\n", QUEUE, 'no worker reads'),
        (WORKER + "celery_app.conf.broker_read_url = 'redis://localhost/1'\n", QUEUE, 'broker_read_url changed: if'),
        (WORKER, QUEUE + "cache = Redis.from_url('redis://localhost/1')\n", 'the cache client URL changed'),
    ],
)
def test_celery_compat_flags_breaking_changes(worker, queue, expected):
    problems = _compare(worker, queue)
    assert any(expected in p for p in problems), problems


# --- upload-screenshots.sh -------------------------------------------------------------------------------------

UPLOAD = TOOLS.parent / 'skills' / 'pr-uat' / 'upload-screenshots.sh'


def _png() -> bytes:
    """A valid 1x1 PNG, so `file` names its type."""

    def chunk(kind: bytes, data: bytes) -> bytes:
        return struct.pack('>I', len(data)) + kind + data + struct.pack('>I', zlib.crc32(kind + data))

    ihdr = struct.pack('>IIBBBBB', 1, 1, 8, 0, 0, 0, 0)
    return (
        b'\x89PNG\r\n\x1a\n' + chunk(b'IHDR', ihdr) + chunk(b'IDAT', zlib.compress(b'\x00\x00')) + chunk(b'IEND', b'')
    )


def _upload(d: Path, *files: Path) -> subprocess.CompletedProcess:
    # the stub fails any call it does not know, so a refusal must happen before the first gh call
    return subprocess.run(
        ['bash', UPLOAD, 'o/r', 'pr-screenshots', 'pr-1', *files], capture_output=True, text=True, check=False
    )


def test_upload_refuses_anything_but_png_and_jpeg(gh_stub):
    png = gh_stub / 'case-1.png'
    png.write_bytes(_png())
    renamed = gh_stub / 'notes.png'
    renamed.write_text(f'contact {FAKE_EMAIL}\n')  # text with an image name
    for bad in (renamed, gh_stub / 'diff'):
        r = _upload(gh_stub, png, bad)
        assert r.returncode == 1, r.stderr
        assert f'refusing to upload {bad}: not a PNG or JPEG image' in r.stderr
        assert 'unexpected gh call' not in r.stderr


def test_upload_refuses_a_name_that_looks_like_customer_data(gh_stub):
    png = gh_stub / ('to-' + FAKE_EMAIL + '.png')
    png.write_bytes(_png())
    r = _upload(gh_stub, png)
    assert r.returncode == 1
    assert 'a file or directory name looks like customer data' in r.stderr


def test_celery_compat_without_a_job_payload():
    queue = QUEUE.split('class JobPayload')[0]
    assert celery_compat.job_payload_rest({'chronos/tasks/queue.py': queue}) == []
    assert celery_compat.job_payload_fields({'chronos/tasks/queue.py': queue}) == {}
