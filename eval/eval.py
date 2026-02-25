#!/usr/bin/env python3
"""Fault-driven evaluation of `doctor diagnose`; regenerates the diagnosis section of docs/eval.md.

    eval/eval.py [--repeats 3] [--cases healthy,missing_index,...]
    eval/eval.py --report evidence/eval/<stamp>/results.json       # rewrite the doc from saved results
    eval/eval.py --rediagnose evidence/eval/<stamp>/results.json   # same bundles, current model and prompt

From whatever state the stack is in (including after `make clean`) it brings
the stack up, seeds the rollup table if it is not seeded, starts the local
Ollama service and pulls the models unless EMBED_BASE_URL / LLM_BASE_URL point
elsewhere, and indexes the runbooks. Then, under one continuous k6 load (the
fault-load shape), it runs every case once per round:

    revert all -> wait for `faults.sh check healthy` -> inject -> wait for
    `faults.sh check <fault>` -> doctor diagnose -> compare fault_class -> revert

The expected label is the injected root cause; naming a secondary symptom
counts as wrong, and so does `unknown`. A healthy run is a false positive when
it names any fault. A case whose symptoms never appeared (or whose healthy
gate never passed) is recorded but kept out of the accuracy, since the doctor
was not shown the fault. Results are written after every case to
evidence/eval/<stamp>/results.json, with each case's bundle and plan beside it.
Interrupting reverts every fault and stops the load.

Model settings come from the environment, as for `make diagnose` (LLM_*,
EMBED_*, LLM_TIMEOUT_SECONDS, EVIDENCE_TOKEN_BUDGET); docker compose reads
them from the shell or .env.
"""
import argparse
import datetime as dt
import json
import os
import re
import shlex
import signal
import statistics
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
FAULTS_SH = str(ROOT / "faults" / "faults.sh")
DOC = ROOT / "docs" / "eval.md"
OUT_ROOT = ROOT / "evidence" / "eval"  # mounted in the doctor container as /evidence
BEGIN, END = "<!-- eval:diagnosis:begin -->", "<!-- eval:diagnosis:end -->"

FAULTS = ["missing_index", "consumer_lag", "redis_eviction", "connection_exhaustion"]
CASES = ["healthy"] + FAULTS
CLASSES = CASES + ["unknown"]

LOAD_CONTAINER = "pipelinemd-eval-load"
K6_IMAGE = "grafana/k6:1.1.0"
NETWORK = "pipelinemd_default"
SEED_MIN_ROWS = 2_000_000  # `faults.sh seed` loads 3M; below this missing_index is not slow enough


def log(msg):
    print(f"[{dt.datetime.now():%H:%M:%S}] eval: {msg}", flush=True)


def run(cmd, check=True, capture=False, **kw):
    if capture:
        kw.setdefault("stdout", subprocess.PIPE)
        kw.setdefault("stderr", subprocess.PIPE)
    r = subprocess.run(cmd, cwd=ROOT, text=True, **kw)
    if check and r.returncode != 0:
        detail = (r.stderr or "").strip().splitlines()[-5:] if capture else []
        sys.exit(f"eval: command failed ({r.returncode}): {shlex.join(cmd)}\n" + "\n".join(detail))
    return r


def env_or_dotenv(name):
    """A setting as docker compose would see it: the shell first, then .env."""
    if os.environ.get(name):
        return os.environ[name]
    dotenv = ROOT / ".env"
    if dotenv.exists():
        for line in dotenv.read_text().splitlines():
            m = re.match(rf"\s*(?:export\s+)?{re.escape(name)}\s*=\s*(.*)", line)
            if m:
                v = m.group(1).strip()
                if v[:1] in ("'", '"') and v[:1] in v[1:]:
                    return v[1:v.index(v[0], 1)]
                return re.sub(r"\s+#.*$", "", v)
    return ""


def settings():
    """The doctor's model configuration, with the compose defaults."""
    return {
        "llm_base_url": env_or_dotenv("LLM_BASE_URL") or "http://ollama:11434/v1",
        "llm_model": env_or_dotenv("LLM_MODEL") or "qwen2.5:3b-instruct",
        "embed_base_url": env_or_dotenv("EMBED_BASE_URL") or "http://ollama:11434/v1",
        "embed_model": env_or_dotenv("EMBED_MODEL") or "nomic-embed-text",
        "evidence_token_budget": int(env_or_dotenv("EVIDENCE_TOKEN_BUDGET") or 3000),
        "llm_timeout_seconds": int(env_or_dotenv("LLM_TIMEOUT_SECONDS") or 600),
    }


# ------------------------------------------------------------------ stack

def prepare(cfg):
    log("starting the stack (make up)")
    run(["make", "up"], capture=True)
    prepare_models(cfg)
    rows = int(run(["docker", "exec", "pipelinemd-postgres", "psql", "-U", "pipeline", "-d", "pipeline", "-qAt", "-c",
                    "SELECT count(*) FROM user_minute_rollups"], capture=True).stdout.strip() or 0)
    if rows < SEED_MIN_ROWS:
        log(f"rollup table has {rows} rows; seeding (several minutes)")
        run([FAULTS_SH, "seed"])
    log("building the doctor image and indexing the runbooks")
    run(["docker", "compose", "build", "doctor"], capture=True)
    run(["docker", "compose", "run", "--rm", "-T", "doctor", "index"], capture=True)


def prepare_models(cfg):
    """Start the local Ollama service and pull the models, unless both endpoints are elsewhere."""
    for key in ("llm_base_url", "embed_base_url"):
        if re.search(r"//(localhost|127\.0\.0\.1)[:/]", cfg[key]):
            sys.exit(f"eval: {key.upper()}={cfg[key]} points at localhost, which inside the doctor container is "
                     "the container itself; use http://ollama:11434/v1 for the compose Ollama service")
    local_llm = "//ollama:" in cfg["llm_base_url"]
    local_embed = "//ollama:" in cfg["embed_base_url"]
    if local_llm or local_embed:
        log("starting the local Ollama service")
        run(["docker", "compose", "--profile", "local-llm", "up", "-d", "--wait", "ollama"], capture=True)
        for model, used in ((cfg["embed_model"], local_embed), (cfg["llm_model"], local_llm)):
            if used:
                log(f"pulling {model} (no-op when present)")
                run(["docker", "exec", "pipelinemd-ollama", "ollama", "pull", model], capture=True)


def machine():
    """What the stack runs on, for the report."""
    info = run(["docker", "info", "--format", "{{.NCPU}} {{.MemTotal}}"], check=False, capture=True).stdout.split()
    cpu = run(["sysctl", "-n", "machdep.cpu.brand_string"], check=False, capture=True).stdout.strip()
    if len(info) != 2:
        return cpu or "unknown"
    return f"Docker VM with {info[0]} CPUs and {int(info[1]) / 2**30:.0f} GiB" + (f" on {cpu}" if cpu else "")


def load_running():
    r = run(["docker", "inspect", "-f", "{{.State.Running}}", LOAD_CONTAINER], check=False, capture=True)
    return r.stdout.strip() == "true"


def start_load():
    """Start k6 unless it is running; True when it was (re)started."""
    if load_running():
        return False
    run(["docker", "rm", "-f", LOAD_CONTAINER], check=False, capture=True)
    log("starting k6 fault load in the background")
    run(["docker", "run", "-d", "--name", LOAD_CONTAINER, "--network", NETWORK,
         "-v", f"{ROOT / 'loadtest'}:/loadtest:ro", "-w", "/loadtest", K6_IMAGE,
         "run", "--quiet", "--no-thresholds", "--no-summary",
         "-e", "DURATION=12h", "-e", "READ_WINDOW=168", "-e", "DUP_PCT=20", "steady.js"], capture=True)
    return True


def stop_load():
    run(["docker", "rm", "-f", LOAD_CONTAINER], check=False, capture=True)


KAFKA_WEDGE = "Histogram recorded value cannot be negative"
_kafka_restarted = 0.0


def heal_kafka():
    """Restart Kafka if its group coordinator has wedged (a VM clock step; see CLAUDE.md).
    It still serves the pipeline but spins several cores, which slows a local model
    severalfold. True when it restarted Kafka."""
    global _kafka_restarted
    since = max(time.time() - 120, _kafka_restarted)
    r = run(["docker", "logs", "--since", str(int(since)), "pipelinemd-kafka"], check=False, capture=True)
    if KAFKA_WEDGE not in r.stdout + r.stderr:
        return False
    log("Kafka group coordinator is wedged; restarting kafka")
    run(["docker", "compose", "restart", "kafka"], capture=True)
    _kafka_restarted = time.time()
    return True


def faults(*args):
    return run([FAULTS_SH, *args], check=False, capture=True)


def wait_for(target, timeout_s, poll_s=15, min_wait_s=0):
    """Poll `faults.sh check <target>` until it passes; returns (passed, seconds waited, last check output)."""
    start = time.monotonic()
    time.sleep(min_wait_s)
    while True:
        r = faults("check", target)
        if r.returncode == 0:
            return True, round(time.monotonic() - start), r.stdout
        if time.monotonic() - start > timeout_s:
            log(f"check {target} still failing after {timeout_s}s:\n" + r.stdout.rstrip())
            return False, round(time.monotonic() - start), r.stdout
        start_load()  # k6 should run for hours; restart it if it died
        time.sleep(poll_s)


# ------------------------------------------------------------------ cases

def doctor(*args):
    """`docker compose run doctor <args>`; returns (completed process, wall seconds)."""
    t0 = time.monotonic()
    r = run(["docker", "compose", "run", "--rm", "-T", "doctor", *args], check=False, capture=True)
    return r, round(time.monotonic() - t0, 1)


def run_case(case, rnd, run_dir, timeouts):
    """One case. Evidence is collected while the fault is live and the load runs; the
    fault is then reverted and the load stopped before the model is asked, so a local
    model on the same VM does not compete with the stack for CPU. The diagnosis reads
    the saved bundle, so it sees exactly what was collected."""
    rec = {"case": case, "round": rnd, "expected": case,
           "started_at": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")}
    faults("revert", "all")
    kafka_restarted = heal_kafka()
    # check.py's 2-minute windows pass on a few seconds of fresh samples, so after a
    # (re)start give the load two minutes before trusting the healthy gate.
    load_started = start_load()
    ok, secs, out = wait_for("healthy", timeouts["healthy"], min_wait_s=120 if load_started or kafka_restarted else 0)
    rec["healthy_gate_ok"], rec["healthy_gate_s"] = ok, secs
    if not ok:
        rec["valid"] = False
        rec["skip_reason"] = "stack did not return to healthy"
        rec["check_output"] = out
        return rec
    if case != "healthy":
        r = faults("inject", case)
        if r.returncode != 0:
            rec["valid"] = False
            rec["skip_reason"] = "inject failed: " + (r.stderr or r.stdout).strip()[-200:]
            return rec
        # check.py uses 2-minute windows; give them a minute to fill before polling.
        ok, secs, out = wait_for(case, timeouts["symptom"], min_wait_s=60)
        rec["symptom_confirmed"], rec["symptom_wait_s"] = ok, secs
    else:
        rec["symptom_confirmed"] = True
    rec["check_output"] = out
    # A symptom like slow /stats is not specific to one fault; make sure the injected
    # fault, and only it, is what faults.sh sees.
    status = faults("status").stdout
    m = re.search(r"^injected:\s*(.*)$", status, re.M)
    rec["injected"] = m.group(1).strip() if m else "?"
    rec["valid"] = rec["symptom_confirmed"] and rec["injected"] == ("none" if case == "healthy" else case)
    if not rec["symptom_confirmed"]:
        rec["skip_reason"] = "symptom not confirmed by faults/check.py"
    elif not rec["valid"]:
        rec["skip_reason"] = f"faults.sh status shows injected: {rec['injected']}"
    out_dir = run_dir / f"r{rnd}-{case}"
    out_dir.mkdir(parents=True, exist_ok=True)
    rel = "/evidence/" + str(out_dir.relative_to(ROOT / "evidence"))
    rec["out_dir"] = str(out_dir.relative_to(ROOT))

    # Collect even when the symptom check failed, so the record shows what the doctor saw.
    r, rec["collect_s"] = doctor("collect", "--out", f"{rel}/evidence.json")
    if case != "healthy":
        faults("revert", case)
    stop_load()
    rec["kafka_restarted"] = heal_kafka() or kafka_restarted
    if r.returncode != 0:
        rec["fault_class"], rec["correct"] = "unknown", False
        rec["error"] = "collect failed: " + " | ".join((r.stderr or "").strip().splitlines()[-3:])
        return rec

    diagnose_bundle(rec, rel, case)
    rec["wall_s"] = round(rec["collect_s"] + rec["diagnose_s"], 1)
    return rec


def diagnose_bundle(rec, rel, case):
    """`doctor diagnose --bundle <rel>/evidence.json`, plans written to <rel>; fills in rec."""
    r, rec["diagnose_s"] = doctor("diagnose", "--bundle", f"{rel}/evidence.json", "--json", "--out-dir", rel)
    rec["exit_code"] = r.returncode
    try:
        plan = json.loads(r.stdout)
    except ValueError:
        plan = None
    if plan is None:
        rec["fault_class"] = "unknown"
        rec["error"] = " | ".join((r.stderr or "").strip().splitlines()[-3:])
    else:
        meta = plan.get("meta", {})
        rec["fault_class"] = plan.get("fault_class", "unknown")
        rec["model"] = meta.get("model")
        rec["doctor_ms"] = meta.get("duration_ms")
        rec["llm_attempts"] = meta.get("llm_attempts")
        rec["llm_errors"] = meta.get("llm_errors", [])
        rec["anomalies"] = meta.get("anomalies", [])
        rec["runbooks"] = meta.get("runbooks", [])
        rec["evidence_tokens"] = meta.get("evidence_tokens")
        rec["findings"] = len(plan.get("findings", []))
        rec["dropped_findings"] = len(plan.get("dropped_findings", []))
        rec["summary"] = plan.get("summary", "")
    rec["correct"] = rec["fault_class"] == case


def rediagnose(source, rounds, cfg, results, run_dir, results_path):
    """Ask the configured model again about the bundles of an earlier run: no stack load, no faults."""
    src = json.loads(source.read_text())
    results["rediagnosed_from"] = str(source.relative_to(ROOT)) if source.is_relative_to(ROOT) else str(source)
    results["cases"] = src["cases"]
    results["repeats"] = min(rounds, src["repeats"])
    prepare_models(cfg)
    run(["docker", "compose", "build", "doctor"], capture=True)
    for old in src["runs"]:
        if old["round"] > rounds:
            continue
        bundle = ROOT / old["out_dir"] / "evidence.json" if old.get("out_dir") else None
        if bundle is None or not bundle.exists():
            # Excluded before collection (healthy gate, inject): nothing to ask about; keep the record.
            results["runs"].append(old)
            continue
        case = old["case"]
        rec = {k: old[k] for k in ("case", "round", "expected", "valid", "skip_reason", "collect_s", "check_output")
               if k in old}
        out_dir = run_dir / f"r{old['round']}-{case}"
        out_dir.mkdir(parents=True, exist_ok=True)
        # The new plans sit beside a copy of the bundle, so the run directory is self-contained.
        (out_dir / "evidence.json").write_bytes(bundle.read_bytes())
        rel = "/evidence/" + str(out_dir.relative_to(ROOT / "evidence"))
        rec["out_dir"] = str(out_dir.relative_to(ROOT))
        log(f"round {old['round']}: {case} (was {old.get('fault_class', '-')})")
        diagnose_bundle(rec, rel, case)
        rec["wall_s"] = round(rec.get("collect_s", 0) + rec["diagnose_s"], 1)
        results["runs"].append(rec)
        save(results, results_path)
        log(f"  -> {rec['fault_class']} ({'correct' if rec['correct'] else 'WRONG'}; {rec['diagnose_s']} s)")
    print()
    print(f"{'case':<24}{'correct / bundles':<20}answers (excluded runs included)")
    for case in results["cases"]:
        rs = [r for r in results["runs"] if r["case"] == case and "fault_class" in r]
        answers = ", ".join(sorted({f"{r['fault_class']} {sum(x['fault_class'] == r['fault_class'] for x in rs)}"
                                    for r in rs}))
        print(f"{case:<24}{sum(r['correct'] for r in rs)} / {len(rs):<16}{answers}")


# ------------------------------------------------------------------ report

def median(xs):
    xs = [x for x in xs if x is not None]
    return statistics.median(xs) if xs else None


def fmt_s(v):
    return "–" if v is None else f"{v:.0f} s"


def report(results):
    """Markdown for the diagnosis section of docs/eval.md."""
    runs = results["runs"]
    valid = [r for r in runs if r.get("valid")]
    cfg = results["config"]
    models = sorted({r["model"] for r in valid if r.get("model")}) or [cfg["llm_model"]]
    lines = [
        "## Diagnosis",
        "",
        f"Generated by `make eval` (`eval/eval.py`) on {results['started_at'][:10]} at commit "
        f"`{results['commit']}`. Do not edit this section by hand; rerun the eval.",
        "",
    ]
    if results.get("rediagnosed_from"):
        lines += [f"The model answers were re-run on the saved bundles of `{results['rediagnosed_from']}` "
                  "(`--rediagnose`): same evidence, no new fault injection.", ""]
    lines += [
        "| Setting | Value |",
        "|---|---|",
        f"| Chat model | `{'`, `'.join(models)}` at `{cfg['llm_base_url']}` |",
        f"| Embedding model | `{cfg['embed_model']}` at `{cfg['embed_base_url']}` |",
        f"| Evidence budget | {cfg['evidence_token_budget']} tokens; model timeout {cfg['llm_timeout_seconds']} s |",
        f"| Machine | {results.get('machine', '?')} |",
        f"| Rounds | {results['repeats']} (each case once per round, under continuous `make fault-load` traffic) |",
        f"| Total time | {results.get('elapsed_min', 0):.0f} min |",
        "",
        "| Case | Valid runs | Correct | Accuracy | Median diagnosis time | Median collect | Median model | Answers |",
        "|---|---|---|---|---|---|---|---|",
    ]
    for case in results["cases"]:
        rs = [r for r in valid if r["case"] == case]
        correct = sum(r["correct"] for r in rs)
        acc = f"{100 * correct / len(rs):.0f} %" if rs else "–"
        answers = {}
        for r in rs:
            answers[r["fault_class"]] = answers.get(r["fault_class"], 0) + 1
        ans = ", ".join(f"{k} {v}" for k, v in sorted(answers.items(), key=lambda kv: -kv[1])) or "–"
        doctor = median([r.get("doctor_ms") for r in rs])
        lines.append(f"| `{case}` | {len(rs)} | {correct} | {acc} | {fmt_s(median([r.get('wall_s') for r in rs]))} | "
                     f"{fmt_s(median([r.get('collect_s') for r in rs]))} | "
                     f"{fmt_s(None if doctor is None else doctor / 1000)} | {ans} |")
    faulty = [r for r in valid if r["case"] != "healthy"]
    healthy = [r for r in valid if r["case"] == "healthy"]
    fp = [r for r in healthy if r["fault_class"] in FAULTS]
    lines += [""]
    if faulty:
        lines.append(f"Fault accuracy over all four faults: **{sum(r['correct'] for r in faulty)} / {len(faulty)}**.")
    if healthy:
        lines.append(f"False positives on the healthy system: **{len(fp)} / {len(healthy)}** "
                     f"({100 * len(fp) / len(healthy):.0f} %).")
    lines.append(f"Median diagnosis time over all valid runs: **{fmt_s(median([r.get('wall_s') for r in valid]))}**.")
    lines += [
        "",
        "Diagnosis time is `doctor collect` (under load, fault live) plus `doctor diagnose --bundle` on that",
        "bundle, both as wall time of `docker compose run`. The model step runs after the fault is reverted",
        "and the load stopped, so a local model does not compete with the stack for the VM's CPUs; its column",
        "is `meta.duration_ms` (trimming, retrieval and the model calls, almost all model time).",
        "",
        "Confusion matrix (rows: injected, columns: `fault_class` returned):",
        "",
        "| injected \\ returned | " + " | ".join(f"`{c}`" for c in CLASSES) + " |",
        "|---|" + "---|" * len(CLASSES),
    ]
    for case in results["cases"]:
        row = [sum(1 for r in valid if r["case"] == case and r["fault_class"] == c) for c in CLASSES]
        lines.append(f"| `{case}` | " + " | ".join(str(n) for n in row) + " |")
    skipped = [r for r in runs if not r.get("valid")]
    lines += ["", f"Runs excluded from the accuracy: {len(skipped)}."]
    for r in skipped:
        lines.append(f"- round {r['round']} `{r['case']}`: {r.get('skip_reason', '?')}"
                     + (f" (doctor said `{r['fault_class']}`)" if "fault_class" in r else ""))
    wrong = [r for r in valid if not r["correct"]]
    if wrong:
        lines += ["", "Wrong answers:"]
        for r in wrong:
            why = r.get("summary") or r.get("error") or ""
            errs = r.get("llm_errors") or []
            if errs:
                why = (why + " Model errors: " + "; ".join(str(e) for e in errs)).strip()
            why = re.sub(r"\s+", " ", why)
            lines.append(f"- round {r['round']} `{r['case']}` → `{r['fault_class']}`: {why[:300]}")
    lines += [
        "",
        "Every run's bundle, plan and record are kept under `evidence/eval/<stamp>/` (git-ignored);",
        "`eval/eval.py --report <results.json>` rewrites this section from them.",
    ]
    return "\n".join(lines) + "\n"


def write_doc(results):
    text = DOC.read_text() if DOC.exists() else "# Evaluation\n"
    section = f"{BEGIN}\n{report(results)}{END}"
    if BEGIN in text and END in text:
        text = text[:text.index(BEGIN)] + section + text[text.index(END) + len(END):]
    else:
        text = text.rstrip("\n") + "\n\n" + section + "\n"
    DOC.write_text(text)
    log(f"wrote {DOC}")


def save(results, path):
    path.write_text(json.dumps(results, indent=2) + "\n")


# ------------------------------------------------------------------ main

def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--repeats", type=int, default=int(os.environ.get("EVAL_REPEATS", 3)))
    ap.add_argument("--cases", default=",".join(CASES), help="comma-separated subset of " + ",".join(CASES))
    ap.add_argument("--healthy-timeout", type=int, default=480, help="seconds to wait for the healthy check")
    ap.add_argument("--symptom-timeout", type=int, default=420, help="seconds to wait for a fault's check")
    ap.add_argument("--skip-prepare", action="store_true", help="assume the stack is up, seeded and indexed")
    ap.add_argument("--report", type=Path, help="only rewrite docs/eval.md from a saved results.json")
    ap.add_argument("--rediagnose", type=Path, metavar="RESULTS_JSON",
                    help="re-ask the configured model about that run's saved bundles (first --repeats rounds); "
                         "prints a summary and leaves docs/eval.md alone")
    args = ap.parse_args()

    if args.report:
        write_doc(json.loads(args.report.read_text()))
        return
    cases = [c.strip() for c in args.cases.split(",") if c.strip()]
    unknown = [c for c in cases if c not in CASES]
    if unknown or not cases:
        sys.exit(f"eval: unknown case(s) {unknown}; choose from {CASES}")

    cfg = settings()
    stamp = dt.datetime.now(dt.timezone.utc).strftime("%Y%m%d-%H%M%S")
    run_dir = OUT_ROOT / stamp
    run_dir.mkdir(parents=True, exist_ok=True)
    results_path = run_dir / "results.json"
    commit = run(["git", "rev-parse", "--short", "HEAD"], check=False, capture=True).stdout.strip() or "unknown"
    dirty = run(["git", "status", "--porcelain", "--untracked-files=no"], check=False, capture=True).stdout.strip()
    results = {"started_at": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"),
               "commit": commit + ("-dirty" if dirty else ""), "repeats": args.repeats,
               "cases": cases, "config": cfg, "machine": machine(), "runs": []}

    def terminated(_signum, _frame):
        raise KeyboardInterrupt

    signal.signal(signal.SIGTERM, terminated)

    t_start = time.monotonic()
    if args.rediagnose:
        rediagnose(args.rediagnose.resolve(), args.repeats, cfg, results, run_dir, results_path)
        results["elapsed_min"] = (time.monotonic() - t_start) / 60
        save(results, results_path)
        log(f"results in {results_path.relative_to(ROOT)} (eval/eval.py --report to put them in the doc)")
        return
    try:
        if not args.skip_prepare:
            prepare(cfg)
        faults("revert", "all")
        log(f"model {cfg['llm_model']} at {cfg['llm_base_url']}; {args.repeats} round(s) of {', '.join(cases)}")
        timeouts = {"healthy": args.healthy_timeout, "symptom": args.symptom_timeout}
        for rnd in range(1, args.repeats + 1):
            for case in cases:
                log(f"round {rnd}/{args.repeats}: {case}")
                rec = run_case(case, rnd, run_dir, timeouts)
                results["runs"].append(rec)
                results["elapsed_min"] = (time.monotonic() - t_start) / 60
                save(results, results_path)
                verdict = ("excluded: " + rec["skip_reason"]) if not rec.get("valid") else \
                    ("correct" if rec["correct"] else "WRONG")
                log(f"  -> {rec.get('fault_class', '-')} ({verdict}; {rec.get('wall_s', '-')} s)")
    except KeyboardInterrupt:
        save(results, results_path)
        sys.exit(f"eval: interrupted; partial results in {results_path.relative_to(ROOT)} "
                 f"(eval/eval.py --report to write them to the doc)")
    finally:
        log("reverting faults and stopping the load")
        faults("revert", "all")
        stop_load()
    results["elapsed_min"] = (time.monotonic() - t_start) / 60
    save(results, results_path)
    log(f"results in {results_path.relative_to(ROOT)}")
    write_doc(results)


if __name__ == "__main__":
    main()
