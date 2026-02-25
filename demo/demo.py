#!/usr/bin/env python3
"""Scripted demo for recording: inject one fault, watch its metric move, run the doctor.

    demo/demo.py [missing_index | consumer_lag | redis_eviction | connection_exhaustion]

Same setup as the eval (it brings the stack up, seeds, pulls the local models and
indexes the runbooks as needed, so it works on a fresh clone), then:

    start load -> healthy check -> metric before -> inject -> metric every 10 s
    until faults/check.py confirms the symptom -> doctor collect -> revert, stop
    the load -> doctor diagnose on that bundle (the improvement plan is printed)

The model runs after the load is stopped, as in the eval, so a local model on CPU
does not compete with the stack. Interrupting reverts the fault and stops the load.
Default fault: consumer_lag, whose metric moves fastest.
"""
import datetime as dt
import signal
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "eval"))
sys.path.insert(0, str(ROOT / "faults"))
import check  # noqa: E402  faults/check.py: the same PromQL the symptom checks use
import eval as harness  # noqa: E402  eval/eval.py: stack setup, load, faults, doctor

# The one number to watch per fault, from the expression check.py asserts.
METRIC = {
    "missing_index": ("GET /stats p99", check.STATS_P99, "ms"),
    "consumer_lag": ("consumer group lag", check.LAG, " records"),
    "redis_eviction": ("redis evictions (2m)", check.EVICTED, " keys"),
    "connection_exhaustion": ("pg connections used", check.CONN_RATIO, "%"),
}


def step(n, text):
    print(f"\n=== {n}. {text}", flush=True)


def show(label, expr, unit):
    print(f"[{dt.datetime.now():%H:%M:%S}] {label}: {check.fmt(check.query(expr), unit)}", flush=True)


def main():
    fault = sys.argv[1] if len(sys.argv) > 1 else "consumer_lag"
    if fault not in METRIC:
        sys.exit(__doc__)
    label, expr, unit = METRIC[fault]
    signal.signal(signal.SIGTERM, lambda *_: (_ for _ in ()).throw(KeyboardInterrupt))
    out_dir = ROOT / "evidence" / "demo" / dt.datetime.now().strftime("%Y%m%d-%H%M%S")
    out_dir.mkdir(parents=True, exist_ok=True)
    rel = "/evidence/" + str(out_dir.relative_to(ROOT / "evidence"))
    try:
        step(1, "Stack, seed data, local models and runbook index (no-ops when present)")
        harness.prepare(harness.settings())
        harness.faults("revert", "all")

        step(2, "Playback traffic (k6) and a healthy baseline")
        warm = 120 if harness.start_load() else 0
        ok, _, out = harness.wait_for("healthy", 480, min_wait_s=warm)
        print(out.rstrip())
        if not ok:
            sys.exit("demo: the stack did not report healthy; see the check above")
        show(label, expr, unit)

        step(3, f"Inject {fault}")
        r = harness.faults("inject", fault)
        print((r.stdout + r.stderr).rstrip())
        if r.returncode != 0:
            sys.exit("demo: inject failed")

        step(4, f"Watch {label} until faults/check.py confirms the symptom")
        start = time.monotonic()
        while True:
            time.sleep(10)
            show(label, expr, unit)
            if time.monotonic() - start >= 60:
                r = harness.faults("check", fault)
                if r.returncode == 0:
                    print(r.stdout.rstrip())
                    break
            if time.monotonic() - start > 420:
                sys.exit("demo: symptom not confirmed after 7 minutes")

        step(5, "doctor collect (read-only) while the fault is live")
        harness.run(["docker", "compose", "run", "--rm", "-T", "doctor", "collect", "--out", f"{rel}/evidence.json"])

        step(6, f"Revert {fault} and stop the load, so the model has the CPU")
        harness.faults("revert", fault)
        harness.stop_load()

        step(7, "doctor diagnose: signals, runbooks, model, grounded plan")
        harness.run(["docker", "compose", "run", "--rm", "-T", "doctor", "diagnose",
                     "--bundle", f"{rel}/evidence.json", "--out-dir", rel], check=False)
        print(f"\nbundle and plan: {out_dir.relative_to(ROOT)}/")
    except KeyboardInterrupt:
        print("\ndemo: interrupted")
    finally:
        harness.faults("revert", "all")
        harness.stop_load()


if __name__ == "__main__":
    main()
