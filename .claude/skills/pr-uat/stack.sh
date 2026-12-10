#!/bin/bash
# Start, stop or show the /pr-uat stack for a checkout: the web server, one Celery worker, the dispatcher
# and a fake receiver, all on that checkout's code, with test-only keys.
#
# Usage:
#   stack.sh start <checkout> [--fresh]     (re)start everything; --fresh rebuilds the stack's own database
#                                           and Redis db
#   stack.sh stop <checkout> [web|worker|dispatcher|receiver]
#                                           stop everything, or one process (e.g. pause the dispatcher to look
#                                           at the branch queues); `start` without --fresh resumes, keeping data.
#                                           A full stop also empties and releases the stack's Redis db.
#   stack.sh status <checkout>
#
# The stack never reaches anything real, whatever .env holds:
#   - The shared keys are test values and Logfire and Sentry are off, so no real secret can appear in a
#     screenshot and nothing is reported anywhere.
#   - Every endpoint a case creates points at fake_receiver.py, and so do the auto-disable notify URLs.
#   - The web, worker and dispatcher send all HTTP through fake_receiver.py as a proxy (only local hosts
#     bypass it), and it refuses and logs any other host. A delivery to a real-looking URL never leaves.
#   - A database or Redis on a remote host is refused before anything writes.
#
# Database and Redis: the stack always gets its own database (chronos_uat_<n>, built with `alembic upgrade
# head`) and its own Redis db (1-15, never the configured one), on the local server that pg_dsn and redis_url
# name. A `uat:stack-owner` key holding the checkout path claims the db. Only an empty db, a db this checkout
# already owns, or one whose owning checkout no longer exists is claimed, so a stack never shares, flushes or
# reads another stack's or another local app's db. --fresh only ever touches the stack's own database and db.
#
# Any other setting a case needs goes on the environment of `start`, e.g.
#   WEBHOOK_RETRY_BACKOFF_BASE_SECONDS=0.1 stack.sh start <checkout>
# USE_ROUND_ROBIN is set explicitly (default true) so .env cannot change it silently.
# Journeys `source "$STACK_DIR/env.sh"` (path printed by start and status) for the URLs, keys and stores.
set -euo pipefail

USAGE='usage: stack.sh start|stop|status <checkout> [--fresh | web|worker|dispatcher|receiver]'
ACTION=${1:?$USAGE}
CHECKOUT="$(cd "${2:?$USAGE}" && pwd)"
OPTION=${3:-}
HERE="$(cd "$(dirname "$0")" && pwd)"
n=$(printf '%s' "$CHECKOUT" | cksum | awk '{print $1 % 100000}')
STACK_NAME="uat-chronos-$n"
STACK_DIR="/tmp/uat-stack-$(basename "$CHECKOUT")-$n"
PROCESSES='web worker dispatcher receiver'
mkdir -p "$STACK_DIR"
cd "$CHECKOUT"

pattern() {  # the command line that identifies one of this stack's processes
  case "$1" in
    web) echo "uvicorn chronos.main:app --port $(cat "$STACK_DIR/port" 2>/dev/null || echo none)" ;;
    worker) echo "celery -A chronos.worker worker -n $STACK_NAME-worker@" ;;
    dispatcher) echo "celery -A chronos.worker worker -n $STACK_NAME-dispatcher@" ;;
    receiver) echo "fake_receiver.py --dir $STACK_DIR --port" ;;  # --port ends the dir: one stack's dir can prefix another's
  esac
}

stop() {
  local names=${1:-$PROCESSES}
  for name in $names; do
    if [ -f "$STACK_DIR/$name.pid" ]; then
      kill "$(cat "$STACK_DIR/$name.pid")" 2>/dev/null || true
      rm -f "$STACK_DIR/$name.pid"
    fi
    # uvicorn and celery fork children; the parent pid alone can leave them running.
    pkill -f "$(pattern "$name")" 2>/dev/null || true
  done
  # Celery's warm shutdown finishes the running tasks first: wait, so a restart never runs two workers.
  for _ in $(seq 40); do
    local alive=0
    for name in $names; do pgrep -f "$(pattern "$name")" >/dev/null && alive=1; done
    [ "$alive" -eq 0 ] && return 0
    sleep 0.5
  done
  for name in $names; do pkill -9 -f "$(pattern "$name")" 2>/dev/null || true; done
}

status() {
  for name in $PROCESSES; do
    if [ -f "$STACK_DIR/$name.pid" ] && kill -0 "$(cat "$STACK_DIR/$name.pid")" 2>/dev/null; then
      echo "$name: running (pid $(cat "$STACK_DIR/$name.pid"), log $STACK_DIR/$name.log)"
    else
      echo "$name: stopped"
    fi
  done
  # The dispatcher task starts about 60 s after its worker is ready (chronos/tasks/worker_startup.py).
  if grep -q 'Job dispatcher started' "$STACK_DIR/dispatcher.log" 2>/dev/null; then
    echo "dispatcher loop: started"
  else
    echo "dispatcher loop: not started yet (it starts about 60 s after the dispatcher worker is ready)"
  fi
  [ -f "$STACK_DIR/summary" ] && cat "$STACK_DIR/summary"
  return 0
}

free_port() {
  for candidate in $(seq "$1" "$2"); do
    if ! lsof -nP -iTCP:"$candidate" -sTCP:LISTEN -t >/dev/null 2>&1; then echo "$candidate"; return 0; fi
  done
  echo "no free port in $1-$2" >&2
  return 1
}

release_redis() {  # empty the db this checkout owns and drop the claim, so another stack can take it
  UAT_OWNER="$CHECKOUT" uv run --no-sync python -c "
import os
from urllib.parse import urlsplit, urlunsplit
from redis import Redis
from chronos.settings import Settings
rd = urlsplit(Settings().redis_url)
if rd.hostname in {'localhost', '127.0.0.1', '::1'}:
    for candidate in range(1, 16):
        r = Redis.from_url(urlunsplit(rd._replace(path=f'/{candidate}')))
        if r.get('uat:stack-owner') == os.environ['UAT_OWNER'].encode():
            r.flushdb()
            print(f'released Redis db {candidate}')
"
}

case "$ACTION" in
  stop)
    if [ -n "$OPTION" ] && ! [[ " $PROCESSES " == *" $OPTION "* ]]; then echo "unknown process: $OPTION" >&2; exit 2; fi
    stop "$OPTION"
    [ -z "$OPTION" ] && release_redis
    echo "stopped ${OPTION:-all}"; exit 0 ;;
  status) status; exit 0 ;;
  start) ;;
  *) echo "unknown action: $ACTION" >&2; exit 2 ;;
esac
if [ -n "$OPTION" ] && [ "$OPTION" != "--fresh" ]; then echo "unknown option: $OPTION" >&2; exit 2; fi

stop

# Before anything writes: refuse a remote database or Redis, then derive the stack's own database and Redis db
# on the same local servers. Prints: <admin dsn> <own dsn> <own db name> <own redis url>
uv sync --frozen --quiet
read -r PG_ADMIN PG_OWN OWN_DB REDIS_OWN < <(UAT_N="$n" UAT_OWNER="$CHECKOUT" uv run --no-sync python -c "
import os, sys
from urllib.parse import urlsplit, urlunsplit
from redis import Redis
from redis.exceptions import WatchError
from chronos.settings import Settings
s = Settings()
local = {'localhost', '127.0.0.1', '::1'}
for name, url in (('database', s.pg_dsn), ('redis', s.redis_url)):
    if urlsplit(url).hostname not in local:
        sys.exit(f'refusing to start: the {name} is not on this machine; set a local URL for /pr-uat')
n = int(os.environ['UAT_N'])
pg = urlsplit(s.pg_dsn)
db = f'chronos_uat_{n}'
rd = urlsplit(s.redis_url)
configured = int(rd.path.strip('/') or 0)
# Claim a db (1-15, never the configured one), starting from this checkout's own slot: one this checkout already
# owns, an empty one, or one whose owning checkout is gone (its leftover jobs are flushed). Never a db holding
# another stack's or another local app's keys, so the worker never consumes their celery list and --fresh never
# flushes them.
owner = os.environ['UAT_OWNER']
redis_db = None
for i in range(15):
    candidate = (n + i) % 15 + 1
    if candidate == configured:
        continue
    r = Redis.from_url(urlunsplit(rd._replace(path=f'/{candidate}')))
    current = r.get('uat:stack-owner')
    if current == owner.encode():
        redis_db = candidate
    elif current is None:
        if r.dbsize() == 0 and r.set('uat:stack-owner', owner, nx=True):
            redis_db = candidate
    elif not os.path.isdir(current.decode()):
        with r.pipeline() as pipe:
            try:
                pipe.watch('uat:stack-owner')
                if pipe.get('uat:stack-owner') == current:
                    pipe.multi()
                    pipe.flushdb()
                    pipe.set('uat:stack-owner', owner)
                    pipe.execute()
                    redis_db = candidate
            except WatchError:
                pass
    if redis_db is not None:
        break
if redis_db is None:
    sys.exit('refusing to start: no free Redis db in 1-15 (each holds another stack or app); stop a stack first')
print(urlunsplit(pg._replace(path='/postgres')), urlunsplit(pg._replace(path='/' + db)), db,
      urlunsplit(rd._replace(path=f'/{redis_db}')))
")

RECEIVER_PORT=$(free_port 8400 8499)
RECEIVER_URL="http://127.0.0.1:$RECEIVER_PORT"
# Not overridable: these are what guarantee nothing real is called, reported to or leaked.
export PG_DSN="$PG_OWN"
export REDIS_URL="$REDIS_OWN"
export TESTING=false
export TC2_SHARED_KEY=uat-test-tc2-key
export BOBBIN_SHARED_KEY=uat-test-bobbin-key
export LOGFIRE_TOKEN=''
export SENTRY_DSN=''
export TC2_ENDPOINT_DISABLED_URL="$RECEIVER_URL/tc2/endpoint-disabled"
export BOBBIN_ENDPOINT_DISABLED_URL="$RECEIVER_URL/bobbin/endpoint-disabled"
# Overridable on the environment of `start`.
export USE_ROUND_ROBIN=${USE_ROUND_ROBIN:-true}
export DEV_MODE=${DEV_MODE:-false}   # true echoes every SQL statement into the logs
export LOG_LEVEL=${LOG_LEVEL:-INFO}
# macOS only, and harmless elsewhere: a forked Celery child segfaults inside CoreFoundation when libpq looks up
# Kerberos settings. Production runs on Linux and never hits it.
export PGGSSENCMODE=disable

if [ -n "$OPTION" ]; then
  PGOPTIONS=--client-min-messages=warning psql "$PG_ADMIN" -qc "DROP DATABASE IF EXISTS $OWN_DB WITH (FORCE)"
  redis-cli -u "$REDIS_OWN" FLUSHDB >/dev/null
  redis-cli -u "$REDIS_OWN" SET uat:stack-owner "$CHECKOUT" >/dev/null
  rm -f "$STACK_DIR/receiver-requests.jsonl" "$STACK_DIR/"{web,worker,dispatcher,receiver}.log
fi
psql "$PG_ADMIN" -tAc "SELECT 1 FROM pg_database WHERE datname = '$OWN_DB'" | grep -q 1 \
  || psql "$PG_ADMIN" -qc "CREATE DATABASE $OWN_DB"
# The same command `make migrate` runs before each deploy. A branch switch onto an unknown revision needs --fresh.
uv run --no-sync alembic upgrade head >"$STACK_DIR/migrate.log" 2>&1 \
  || { echo "migration FAILED: $STACK_DIR/migrate.log" >&2; tail -20 "$STACK_DIR/migrate.log" >&2; exit 1; }

PORT=$(free_port 8300 8399)
echo "$PORT" > "$STACK_DIR/port"

# Output goes to a file: a backgrounded process whose stdout pipe closes dies on its next write.
nohup python3 "$HERE/fake_receiver.py" --dir "$STACK_DIR" --port "$RECEIVER_PORT" \
  --api-key uat-test-api-key --api-key uat-test-api-key-2 >"$STACK_DIR/receiver.log" 2>&1 &
echo $! > "$STACK_DIR/receiver.pid"

# Only the app processes go through the trap; uv and the receiver itself do not.
PROXY_ENV=(
  HTTP_PROXY="$RECEIVER_URL" HTTPS_PROXY="$RECEIVER_URL" ALL_PROXY="$RECEIVER_URL"
  http_proxy="$RECEIVER_URL" https_proxy="$RECEIVER_URL" all_proxy="$RECEIVER_URL"
  NO_PROXY=localhost,127.0.0.1,::1 no_proxy=localhost,127.0.0.1,::1
)
nohup env "${PROXY_ENV[@]}" uv run --no-sync uvicorn chronos.main:app --port "$PORT" >"$STACK_DIR/web.log" 2>&1 &
echo $! > "$STACK_DIR/web.pid"
nohup env "${PROXY_ENV[@]}" uv run --no-sync celery -A chronos.worker worker -n "$STACK_NAME-worker@%h" -Q celery \
  --concurrency 2 --loglevel=info >"$STACK_DIR/worker.log" 2>&1 &
echo $! > "$STACK_DIR/worker.pid"
# The same flags as the Procfile's dispatcher: its loop never ends, so it must never time out.
nohup env "${PROXY_ENV[@]}" uv run --no-sync celery -A chronos.worker worker -n "$STACK_NAME-dispatcher@%h" \
  -Q dispatcher -c 1 --without-heartbeat --without-mingle --soft-time-limit=0 --time-limit=0 \
  --loglevel=info >"$STACK_DIR/dispatcher.log" 2>&1 &
echo $! > "$STACK_DIR/dispatcher.pid"
disown -a

{
  printf 'export UAT_URL=%q\n' "http://127.0.0.1:$PORT"
  printf 'export RECEIVER_URL=%q\n' "$RECEIVER_URL"
  printf 'export STACK_DIR=%q\n' "$STACK_DIR"
  printf 'export PG_DSN=%q\n' "$PG_DSN"
  printf 'export REDIS_URL=%q\n' "$REDIS_URL"
  printf 'export TESTING=false\n'
  printf 'export TC2_SHARED_KEY=%q\n' "$TC2_SHARED_KEY"
  printf 'export BOBBIN_SHARED_KEY=%q\n' "$BOBBIN_SHARED_KEY"
  printf 'export LOGFIRE_TOKEN=%q\n' ''
  printf 'export SENTRY_DSN=%q\n' ''
  printf 'export PAGER=cat\n'
  printf 'run() { printf %q "$*"; eval "$*"; }\n' '$ %s\n'
  # api / bobbin <METHOD> <path> [curl args]: a request as TC2 or Bobbin makes it, with the status after the body.
  cat <<'HELPER'
api() { local m=$1 p=$2; shift 2; curl -sS -w '\nHTTP %{http_code}\n' -X "$m" -H "Authorization: Bearer $TC2_SHARED_KEY" -H 'Content-Type: application/json' "$UAT_URL$p" "$@"; }
bobbin() { local m=$1 p=$2; shift 2; curl -sS -w '\nHTTP %{http_code}\n' -X "$m" -H "Authorization: Bearer $BOBBIN_SHARED_KEY" -H 'Content-Type: application/json' "$UAT_URL$p" "$@"; }
HELPER
} > "$STACK_DIR/env.sh"
{
  echo "server: http://127.0.0.1:$PORT/"
  echo "receiver: $RECEIVER_URL/ (log $STACK_DIR/receiver-requests.jsonl)"
  echo "env: source $STACK_DIR/env.sh"
  echo "use_round_robin: $USE_ROUND_ROBIN"
} > "$STACK_DIR/summary"

for _ in $(seq 40); do
  if curl -fsS --noproxy '*' "http://127.0.0.1:$PORT/" >/dev/null 2>&1; then
    # Another stack starting at the same moment can take a port between free_port and bind: then this stack's
    # process has exited and the answer came from the other one. Every process must still be running.
    sleep 1
    for name in $PROCESSES; do
      if ! kill -0 "$(cat "$STACK_DIR/$name.pid")" 2>/dev/null; then
        echo "$name FAILED to start (port taken?): $STACK_DIR/$name.log" >&2
        tail -20 "$STACK_DIR/$name.log" >&2
        stop
        exit 1
      fi
    done
    cat "$STACK_DIR/summary"
    exit 0
  fi
  sleep 0.5
done
echo "server FAILED to start: $STACK_DIR/web.log" >&2
tail -20 "$STACK_DIR/web.log" >&2
exit 1
