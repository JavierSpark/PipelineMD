#!/usr/bin/env python3
"""Confirm a fault's primary symptom (or the absence of all of them) from Prometheus.

    faults/check.py healthy
    faults/check.py missing_index | consumer_lag | redis_eviction | connection_exhaustion

Each check evaluates a few PromQL expressions over the last couple of minutes,
prints them with PASS/FAIL, and exits non-zero if any asserted condition fails.
Lines marked "info" are the secondary evidence that tells the fault apart from
the others; they are shown, not asserted. Thresholds can be overridden with the
environment variables named in parentheses. Needs load on the stack
(make fault-load) so the latency and lag signals exist.
"""
import json
import os
import sys
import urllib.parse
import urllib.request

PROM = os.environ.get("PROM_URL", "http://localhost:9090")


def env(name, default):
    return float(os.environ.get(name, default))


def query(expr):
    url = PROM + "/api/v1/query?" + urllib.parse.urlencode({"query": expr})
    try:
        with urllib.request.urlopen(url, timeout=10) as r:
            data = json.load(r)
    except Exception as e:  # noqa: BLE001
        sys.exit(f"check: cannot query Prometheus at {PROM}: {e}")
    if data.get("status") != "success":
        sys.exit(f"check: query failed: {expr}: {data}")
    res = data["data"]["result"]
    if not res:
        return None
    v = res[0]["value"][1]
    return None if v in ("NaN", "+Inf", "-Inf") else float(v)


def fmt(v, unit):
    if v is None:
        return "no data"
    if unit == "ms":
        return f"{v * 1000:.0f} ms"
    if unit == "%":
        return f"{v * 100:.0f}%"
    if unit == "/s":
        return f"{v:.2f}/s"
    return f"{v:.0f}{unit}"


# Each row: (label, expr, unit, op, threshold) ; op None means informational.
STATS_P99 = ('histogram_quantile(0.99, sum by (le) (rate('
             'consumer_http_request_duration_seconds_bucket{route="/stats/users/{id}"}[2m])))')
SEQ_SCANS = 'sum(rate(pg_stat_user_tables_seq_scan{relname="user_minute_rollups"}[2m]))'
LAG = 'sum(kafka_consumergroup_lag{consumergroup="consumer"})'
# The consumer commits once per batch, so lag is a sawtooth that touches zero
# whenever it keeps up. The one-minute floor ignores the teeth: a healthy
# consumer has a floor near zero, a lagging one has a floor that keeps rising.
LAG_FLOOR = f'min_over_time(({LAG})[1m:5s])'
LAG_FLOOR_GROWTH = f'{LAG_FLOOR} - min_over_time(({LAG})[1m:5s] offset 1m)'
EVICTED = 'increase(redis_evicted_keys_total[2m])'
DUPS = 'increase(consumer_duplicates_total[2m])'
CONN_RATIO = 'sum(pg_stat_activity_count) / scalar(pg_settings_max_connections)'
HELD = 'sum(pg_stat_activity_count{application_name="fault_connection_exhaustion"}) or vector(0)'
POOL_WAIT = ('rate(consumer_db_pool_acquire_wait_seconds_total[2m]) '
             '/ rate(consumer_db_pool_acquires_total[2m])')
DB_ERRORS = 'increase(consumer_db_errors_total[2m])'
DELAY = 'consumer_batch_delay_seconds'
IDLE_IN_TX = 'sum(pg_stat_activity_count{state="idle in transaction"}) or vector(0)'

CHECKS = {
    "healthy": [
        ("GET /stats p99", STATS_P99, "ms", "<", env("HEALTHY_STATS_P99", 0.15)),
        ("rollup seq scans", SEQ_SCANS, "/s", "<", env("HEALTHY_SEQ_SCANS", 0.5)),
        ("consumer lag, 1m floor", LAG_FLOOR, "", "<", env("HEALTHY_LAG", 1000)),
        ("redis evictions (2m)", EVICTED, "", "==", 0),
        ("pg connections used", CONN_RATIO, "%", "<", env("HEALTHY_CONN_RATIO", 0.5)),
        ("consumer db errors (2m)", DB_ERRORS, "", "==", 0),
    ],
    # Without the index the planner either scans the table or walks the
    # (minute, user_id) primary key filtering on user_id; both are slow, but
    # only the first shows up as seq scans, so latency is the assertion.
    "missing_index": [
        ("GET /stats p99", STATS_P99, "ms", ">=", env("FAULT_STATS_P99", 0.5)),
        ("info: rollup seq scans", SEQ_SCANS, "/s", None, None),
        ("info: pool wait per acquire", POOL_WAIT, "ms", None, None),
        ("info: consumer lag", LAG, "", None, None),
        ("info: pg connections used", CONN_RATIO, "%", None, None),
    ],
    "consumer_lag": [
        ("consumer lag, 1m floor", LAG_FLOOR, "", ">=", env("FAULT_LAG", 1000)),
        ("lag floor growth over 1m", LAG_FLOOR_GROWTH, "", ">=", env("FAULT_LAG_GROWTH", 300)),
        ("info: batch delay", DELAY, "s", None, None),
        ("info: consumer db errors (2m)", DB_ERRORS, "", None, None),
        ("info: rollup seq scans", SEQ_SCANS, "/s", None, None),
    ],
    "redis_eviction": [
        ("redis evictions (2m)", EVICTED, "", ">", 0),
        ("consumer duplicates (2m)", DUPS, "", ">", 0),
        ("info: consumer lag", LAG, "", None, None),
    ],
    "connection_exhaustion": [
        ("pg connections used", CONN_RATIO, "%", ">=", env("FAULT_CONN_RATIO", 0.8)),
        ("info: held by fault_connection_exhaustion", HELD, "", None, None),
        ("info: idle in transaction", IDLE_IN_TX, "", None, None),
        ("info: pool wait per acquire", POOL_WAIT, "ms", None, None),
        ("info: consumer db errors (2m)", DB_ERRORS, "", None, None),
        ("info: rollup seq scans", SEQ_SCANS, "/s", None, None),
    ],
}

OPS = {
    "<": lambda v, t: v < t,
    "<=": lambda v, t: v <= t,
    ">": lambda v, t: v > t,
    ">=": lambda v, t: v >= t,
    "==": lambda v, t: v == t,
}


def main():
    if len(sys.argv) != 2 or sys.argv[1] not in CHECKS:
        sys.exit(__doc__)
    target = sys.argv[1]
    failed = 0
    print(f"check {target} ({PROM})")
    for label, expr, unit, op, threshold in CHECKS[target]:
        v = query(expr)
        if op is None:
            print(f"  info  {label:<42} {fmt(v, unit)}")
            continue
        ok = v is not None and OPS[op](v, threshold)
        failed += 0 if ok else 1
        want = f"{op} {fmt(threshold, unit)}"
        print(f"  {'PASS' if ok else 'FAIL'}  {label:<42} {fmt(v, unit):<12} want {want}")
    print(f"{'PASS' if failed == 0 else 'FAIL'}: {target}" + ("" if failed == 0 else f" ({failed} condition(s) failed)"))
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
