#!/usr/bin/env bash
# Local acceptance run for the payment-plan online migration.
#
# Starts two independent Redis instances, an independent PostgreSQL, and
# the payment-plan service; then runs the stress/acceptance driver which
# concurrently schedules, reschedules, cancels and queries plans while the
# service walks through continuous dual-write, cutover and smooth config
# reloads (including SIGHUP). Exits 0 only if every invariant holds.
#
# All paths can be overridden through environment variables.
set -euo pipefail

GO=${GO:-go}
REDIS_SERVER=${REDIS_SERVER:-/home/node/redis/usr/bin/redis-server}
REDIS_CLI=${REDIS_CLI:-/home/node/redis/usr/bin/redis-cli}
export LD_LIBRARY_PATH="${REDIS_LIB:-/home/node/redis/usr/lib/x86_64-linux-gnu}${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
PG_BIN=${PG_BIN:-/home/node/pg/bin}
PGDATA=${PGDATA:-/home/node/pgdata}
PGRUN=${PGRUN:-/home/node/pgrun}

OLD_PORT=${OLD_PORT:-56379}
NEW_PORT=${NEW_PORT:-56380}
PGPORT=${PGPORT:-55432}
API_ADDR=${API_ADDR:-127.0.0.1:18080}

DURATION=${DURATION:-75s}
WORKERS=${WORKERS:-24}

REPO=$(cd "$(dirname "$0")/../.." && pwd)
WORK=${WORK:-/home/node/paymentplan-accept}
mkdir -p "$WORK" "$WORK/redis-old" "$WORK/redis-new" "$PGRUN"

echo "== building binaries =="
(cd "$REPO/paymentplan" && "$GO" build -o "$WORK/paymentpland" ./cmd/paymentpland \
  && "$GO" build -o "$WORK/paystress" ./cmd/paystress)

echo "== starting redis-old (:$OLD_PORT) and redis-new (:$NEW_PORT) =="
if ! "$REDIS_CLI" -p "$OLD_PORT" ping >/dev/null 2>&1; then
  "$REDIS_SERVER" --port "$OLD_PORT" --dir "$WORK/redis-old" --daemonize yes \
    --logfile "$WORK/redis-old.log" --save '' --appendonly no
fi
if ! "$REDIS_CLI" -p "$NEW_PORT" ping >/dev/null 2>&1; then
  "$REDIS_SERVER" --port "$NEW_PORT" --dir "$WORK/redis-new" --daemonize yes \
    --logfile "$WORK/redis-new.log" --save '' --appendonly no
fi

echo "== starting postgresql (:$PGPORT) =="
if ! "$PG_BIN/pg_ctl" -D "$PGDATA" status >/dev/null 2>&1; then
  [ -f "$PGDATA/PG_VERSION" ] || "$PG_BIN/initdb" -D "$PGDATA" -U postgres --auth=trust -E UTF8 >/dev/null
  "$PG_BIN/pg_ctl" -D "$PGDATA" -o "-p $PGPORT -k $PGRUN -c listen_addresses=127.0.0.1" -l "$WORK/pg.log" start >/dev/null
fi

DSN="postgres://postgres@127.0.0.1:$PGPORT/postgres?sslmode=disable"

cat > "$WORK/paymentplan.json" <<EOF
{
  "http_addr": "$API_ADDR",
  "queue": "payments",
  "migration_phase": "old_only",
  "redis": {
    "old": {"addr": "127.0.0.1:$OLD_PORT"},
    "new": {"addr": "127.0.0.1:$NEW_PORT"}
  },
  "postgres_dsn": "$DSN",
  "worker_concurrency": 32,
  "reconcile_interval": "500ms",
  "enqueue_retries": 3
}
EOF

echo "== resetting state =="
"$WORK/paystress" reset -dsn "$DSN" -redis-old "127.0.0.1:$OLD_PORT" -redis-new "127.0.0.1:$NEW_PORT"

echo "== starting paymentpland =="
if [ -f "$WORK/app.pid" ] && kill -0 "$(cat "$WORK/app.pid")" 2>/dev/null; then
  kill "$(cat "$WORK/app.pid")" || true
  sleep 1
fi
(cd "$WORK" && exec ./paymentpland -config paymentplan.json > app.log 2>&1) &
echo $! > "$WORK/app.pid"
for i in $(seq 1 60); do
  curl -sf "http://$API_ADDR/healthz" >/dev/null 2>&1 && break
  sleep 0.5
done
curl -sf "http://$API_ADDR/healthz" >/dev/null

# Exercise SIGHUP-based smooth reload in the middle of the run.
(
  sleep 40
  kill -HUP "$(cat "$WORK/app.pid")" 2>/dev/null || true
) &

echo "== running acceptance (load $DURATION, $WORKERS workers) =="
set +e
"$WORK/paystress" run \
  -api "http://$API_ADDR" \
  -dsn "$DSN" \
  -duration "$DURATION" \
  -workers "$WORKERS" \
  -merchants 8 \
  -biznos 40 \
  -records "$WORK/records.jsonl"
RC=$?
set -e

echo "== stopping paymentpland =="
kill "$(cat "$WORK/app.pid")" 2>/dev/null || true

if [ $RC -eq 0 ]; then
  echo "ACCEPTANCE: PASS"
else
  echo "ACCEPTANCE: FAIL (see $WORK/app.log and $WORK/records.jsonl)"
fi
exit $RC
