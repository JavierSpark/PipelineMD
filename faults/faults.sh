#!/usr/bin/env bash
# Fault injection for the compose stack.
#
#   faults/faults.sh seed [users] [minutes]   bulk-load rollup rows (default 10000 x 300 = 3M)
#   faults/faults.sh inject <fault>           missing_index | consumer_lag | redis_eviction | connection_exhaustion
#   faults/faults.sh revert <fault|all>
#   faults/faults.sh status                   what is currently injected, plus the raw signals
#   faults/faults.sh check <fault|healthy>    confirm the primary symptom in Prometheus (faults/check.py)
#
# Everything talks to the running containers (docker exec) and the host ports;
# nothing here is used by the services themselves. Tunables (env):
#   LAG_DELAY_MS=2000      per-batch delay for consumer_lag
#   REDIS_MAXMEMORY=       maxmemory for redis_eviction; default is computed from INFO memory
#                          (overhead + an eighth of the dataset) so keys keep being evicted
#                          while writes still succeed. Below Redis's own overhead it turns
#                          into an outage instead: OOM on every SET and 503 from ingest.
#   CONN_MARGIN=3          ordinary slots left free for connection_exhaustion (0 = fill them all;
#                          the doctor still gets in through reserved_connections)
set -euo pipefail

PG_CONTAINER=${PG_CONTAINER:-pipelinemd-postgres}
REDIS_CONTAINER=${REDIS_CONTAINER:-pipelinemd-redis}
CONSUMER_URL=${CONSUMER_URL:-http://localhost:8081}
NETWORK=${NETWORK:-pipelinemd_default}
HOLDER=${HOLDER:-pipelinemd-fault-connections}
HOLDER_IMAGE=${HOLDER_IMAGE:-pgvector/pgvector:pg17}
HOLDER_APP=fault_connection_exhaustion
# The holder logs in as an ordinary role, like a real misbehaving client: the
# pipeline role is the image's superuser, and superusers may take every slot
# including the ones reserved for the doctor.
HOLDER_ROLE=fault_holder
INDEX=user_minute_rollups_user_minute_idx
LAG_DELAY_MS=${LAG_DELAY_MS:-2000}
REDIS_MAXMEMORY=${REDIS_MAXMEMORY:-}
CONN_MARGIN=${CONN_MARGIN:-3}
FAULTS="missing_index consumer_lag redis_eviction connection_exhaustion"

here=$(cd "$(dirname "$0")" && pwd)

psql() { docker exec -i "$PG_CONTAINER" psql -U pipeline -d pipeline -v ON_ERROR_STOP=1 -qAt "$@"; }
redis() { docker exec "$REDIS_CONTAINER" redis-cli "$@"; }
die() { echo "faults: $*" >&2; exit 1; }
log() { echo "faults: $*"; }

# ---------------------------------------------------------------- seed

seed() {
  local users=${1:-10000} minutes=${2:-300}
  log "seeding $users users x $minutes minutes of rollups (ON CONFLICT DO NOTHING)..."
  local started=$SECONDS
  psql -v users="$users" -v minutes="$minutes" <<'SQL'
INSERT INTO user_minute_rollups (minute, user_id, events, plays, pauses, heartbeats, stops, watch_time_ms)
SELECT date_trunc('minute', now()) - interval '7 days'
         + make_interval(mins => (u * 7919) % (10080 - :minutes) + m),
       'u-' || u,
       6, 1, 1, 3, 1, 45000
FROM generate_series(0, :users - 1) AS u,
     generate_series(0, :minutes - 1) AS m
ON CONFLICT (minute, user_id) DO NOTHING;
SQL
  psql -c "ANALYZE user_minute_rollups;"
  log "done in $((SECONDS - started))s; user_minute_rollups now has $(psql -c "SELECT count(*) FROM user_minute_rollups") rows"
}

# ---------------------------------------------------------------- faults

index_present() { [ "$(psql -c "SELECT count(*) FROM pg_indexes WHERE indexname = '$INDEX'")" = "1" ]; }

inject_missing_index() {
  index_present || { log "missing_index already injected"; return; }
  psql -c "DROP INDEX $INDEX;"
  log "dropped $INDEX (note: a consumer restart recreates it via schema.sql)"
}
revert_missing_index() {
  index_present && { log "index already present"; return; }
  log "rebuilding $INDEX concurrently (takes a while on a seeded table)..."
  psql -c "CREATE INDEX CONCURRENTLY IF NOT EXISTS $INDEX ON user_minute_rollups (user_id, minute);"
  psql -c "ANALYZE user_minute_rollups;"
  log "index rebuilt"
}

consumer_delay() { curl -fsS "$CONSUMER_URL/admin/delay" | sed -E 's/.*"delay_ms": *([0-9]+).*/\1/'; }
set_consumer_delay() {
  curl -fsS -X PUT -H 'Content-Type: application/json' -d "{\"delay_ms\": $1}" "$CONSUMER_URL/admin/delay" >/dev/null
}
inject_consumer_lag() { set_consumer_delay "$LAG_DELAY_MS"; log "consumer batch delay set to ${LAG_DELAY_MS}ms"; }
revert_consumer_lag() { set_consumer_delay 0; log "consumer batch delay cleared"; }

redis_info() { redis INFO memory | tr -d '\r' | awk -F: -v k="$1" '$1 == k {print $2}'; }
inject_redis_eviction() {
  local limit=$REDIS_MAXMEMORY
  if [ -z "$limit" ]; then
    # Keep the limit above what Redis cannot free (dict tables, buffers) or
    # every write fails with OOM; keep it well below the dataset so most dedup
    # keys go and new ones keep pushing old ones out.
    local used overhead dataset
    used=$(redis_info used_memory); overhead=$(redis_info used_memory_overhead); dataset=$(redis_info used_memory_dataset)
    limit=$(( overhead + (dataset / 8 > 2097152 ? dataset / 8 : 2097152) ))
    log "redis used=$((used / 1048576))MB overhead=$((overhead / 1048576))MB dataset=$((dataset / 1048576))MB"
  fi
  redis CONFIG SET maxmemory-policy allkeys-lru >/dev/null
  redis CONFIG SET maxmemory "$limit" >/dev/null
  log "redis maxmemory=$limit policy=allkeys-lru; now used=$(redis_info used_memory_human) evicted_keys=$(redis INFO stats | tr -d '\r' | awk -F: '/^evicted_keys/{print $2}')"
}
revert_redis_eviction() {
  redis CONFIG SET maxmemory 0 >/dev/null
  redis CONFIG SET maxmemory-policy noeviction >/dev/null
  log "redis maxmemory=0 policy=noeviction"
}

holder_running() { [ "$(docker inspect -f '{{.State.Running}}' "$HOLDER" 2>/dev/null || echo false)" = "true" ]; }
inject_connection_exhaustion() {
  holder_running && { log "connection_exhaustion already injected"; return; }
  docker rm -f "$HOLDER" >/dev/null 2>&1 || true
  psql >/dev/null <<SQL
DO \$\$ BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '$HOLDER_ROLE') THEN
    CREATE ROLE $HOLDER_ROLE LOGIN PASSWORD 'fault' NOSUPERUSER;
  END IF;
END \$\$;
GRANT CONNECT ON DATABASE pipeline TO $HOLDER_ROLE;
SQL
  # An ordinary role is refused once free slots drop to
  # superuser_reserved_connections + reserved_connections, so that is the
  # budget to fill, minus CONN_MARGIN.
  local n
  n=$(psql -c "SELECT (SELECT setting::int FROM pg_settings WHERE name = 'max_connections')
                    - (SELECT setting::int FROM pg_settings WHERE name = 'superuser_reserved_connections')
                    - (SELECT setting::int FROM pg_settings WHERE name = 'reserved_connections')
                    - (SELECT count(*) FROM pg_stat_activity WHERE backend_type = 'client backend' AND pid <> pg_backend_pid())
                    - $CONN_MARGIN")
  [ "$n" -gt 0 ] || die "no headroom to hold connections (computed $n)"
  log "holding $n idle-in-transaction connections as $HOLDER_ROLE, application_name=$HOLDER_APP..."
  # Each psql runs BEGIN and then waits on stdin forever: idle in transaction.
  docker run -d --name "$HOLDER" --network "$NETWORK" -e PGPASSWORD=fault -e N="$n" -e APP="$HOLDER_APP" -e ROLE="$HOLDER_ROLE" \
    "$HOLDER_IMAGE" bash -c '
      for i in $(seq 1 "$N"); do
        { echo "BEGIN;"; sleep 86400; } | psql "host=postgres user=$ROLE dbname=pipeline application_name=$APP" -q >/dev/null &
      done
      wait' >/dev/null
  for _ in $(seq 1 30); do
    [ "$(psql -c "SELECT count(*) FROM pg_stat_activity WHERE application_name = '$HOLDER_APP'")" -ge "$n" ] && break
    sleep 1
  done
  log "now $(psql -c "SELECT count(*) FROM pg_stat_activity WHERE application_name = '$HOLDER_APP'") held, $(psql -c "SELECT count(*) FROM pg_stat_activity WHERE backend_type = 'client backend'") of $(psql -c "SHOW max_connections") in use"
}
revert_connection_exhaustion() {
  docker rm -f "$HOLDER" >/dev/null 2>&1 || true
  psql -c "SELECT count(pg_terminate_backend(pid)) FROM pg_stat_activity WHERE application_name = '$HOLDER_APP'" >/dev/null
  log "connection holder removed"
}

# ---------------------------------------------------------------- status

status() {
  local injected=()
  index_present || injected+=(missing_index)
  local delay; delay=$(consumer_delay 2>/dev/null || echo "unreachable")
  case "$delay" in 0|unreachable) ;; *) injected+=(consumer_lag) ;; esac
  local maxmem policy evicted
  maxmem=$(redis CONFIG GET maxmemory | sed -n 2p)
  policy=$(redis CONFIG GET maxmemory-policy | sed -n 2p)
  evicted=$(redis INFO stats | tr -d '\r' | awk -F: '/^evicted_keys/{print $2}')
  [ "$maxmem" != "0" ] && injected+=(redis_eviction)
  local held total max
  held=$(psql -c "SELECT count(*) FROM pg_stat_activity WHERE application_name = '$HOLDER_APP'")
  total=$(psql -c "SELECT count(*) FROM pg_stat_activity WHERE backend_type = 'client backend'")
  max=$(psql -c "SHOW max_connections")
  { holder_running || [ "$held" != "0" ]; } && injected+=(connection_exhaustion)

  echo "injected:            ${injected[*]:-none}"
  echo "rollup rows:         $(psql -c "SELECT reltuples::bigint FROM pg_class WHERE relname = 'user_minute_rollups'") (estimate)"
  echo "rollup index:        $(index_present && echo present || echo MISSING) ($INDEX)"
  echo "consumer delay_ms:   $delay"
  echo "redis maxmemory:     $maxmem policy=$policy evicted_keys=$evicted used=$(redis INFO memory | tr -d '\r' | awk -F: '/^used_memory_human/{print $2}')"
  echo "pg connections:      $total of $max ($held held by $HOLDER_APP)"
  echo "pg by application:   $(psql -c "SELECT string_agg(coalesce(nullif(application_name,''),'-') || '=' || n, ' ' ORDER BY n DESC) FROM (SELECT application_name, count(*) n FROM pg_stat_activity WHERE backend_type = 'client backend' GROUP BY 1) t")"
}

# ---------------------------------------------------------------- main

known() { case " $FAULTS " in *" $1 "*) return 0;; *) return 1;; esac; }

cmd=${1:-}; shift || true
case "$cmd" in
  seed) seed "$@" ;;
  inject)
    f=${1:-}; known "$f" || die "inject: unknown fault '$f' (one of: $FAULTS)"
    "inject_$f" ;;
  revert)
    f=${1:-}
    if [ "$f" = all ]; then for f in $FAULTS; do "revert_$f"; done
    else known "$f" || die "revert: unknown fault '$f' (one of: $FAULTS, all)"; "revert_$f"; fi ;;
  status) status ;;
  check) exec python3 "$here/check.py" "$@" ;;
  *) sed -n '2,16p' "$0" | sed 's/^# \{0,1\}//'; exit 2 ;;
esac
