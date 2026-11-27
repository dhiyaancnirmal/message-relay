#!/usr/bin/env python3
"""Compare POST /messages throughput and latency for outbox and naive delivery."""

import argparse
import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path

from common import (
    RAW_DIR,
    RESULTS_DIR,
    ROOT,
    create_account,
    create_endpoint,
    free_port,
    hardware_context,
    start_app,
    start_postgres,
    start_receiver,
    stop_app,
    stop_container,
    write_result,
)


def metric_values(summary: dict, name: str) -> dict:
    metric = summary.get("metrics", {}).get(name, {})
    return metric.get("values", metric)


def run_k6(k6_bin: str, api_base: str, account_id: str, prefix: str, duration: str, vus: int, output: Path):
    env = {
        **os.environ,
        "BASE_URL": api_base,
        "ACCOUNT_ID": account_id,
        "KEY_PREFIX": prefix,
        "DURATION": duration,
        "VUS": str(vus),
    }
    command = [
        k6_bin,
        "run",
        "--summary-export",
        str(output),
        str(ROOT / "experiments" / "k6-post-messages.js"),
    ]
    completed = subprocess.run(command, cwd=ROOT, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    if completed.returncode != 0:
        raise RuntimeError(f"k6 failed with {completed.returncode}:\n{completed.stdout[-4000:]}")
    return completed.stdout


def extract_metrics(summary: dict) -> dict:
    duration = metric_values(summary, "http_req_duration")
    requests = metric_values(summary, "http_reqs")
    failed = metric_values(summary, "http_req_failed")
    checks = metric_values(summary, "checks")
    return {
        "requests": requests.get("count"),
        "throughputPerSecond": requests.get("rate"),
        "latencyMs": {
            "avg": duration.get("avg"),
            "min": duration.get("min"),
            "p50": duration.get("p(50)", duration.get("med")),
            "p90": duration.get("p(90)"),
            "p95": duration.get("p(95)"),
            "p99": duration.get("p(99)"),
            "max": duration.get("max"),
        },
        "failedRequestRate": failed.get("value", failed.get("rate")),
        "successfulCheckRate": checks.get("value"),
        "failedChecks": checks.get("fails"),
    }


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--duration", default="20s")
    parser.add_argument("--warmup", default="5s")
    parser.add_argument("--vus", type=int, default=12)
    parser.add_argument("--receiver-delay-ms", type=int, default=30)
    parser.add_argument("--k6-bin", default=str(Path.home() / ".local/opt/message-relay-tools/k6-v1.8.3/k6"))
    parser.add_argument("--java-bin", default=str(Path.home() / ".local/opt/message-relay-tools/jdk-21.0.13.1+2/bin/java"))
    parser.add_argument("--jar", default=str(ROOT / "target/message-relay-0.1.0.jar"))
    args = parser.parse_args()

    jar = Path(args.jar)
    if not jar.exists():
        raise SystemExit(f"jar does not exist: {jar}; run mvn -DskipTests package first")
    if not Path(args.k6_bin).exists():
        raise SystemExit(f"k6 does not exist: {args.k6_bin}")

    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    RAW_DIR.mkdir(parents=True, exist_ok=True)
    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    secret = "performance-experiment-secret"
    receiver_port = free_port()
    receiver_log = RAW_DIR / f"performance-receiver-{run_id}.jsonl"
    receiver = None
    started = time.monotonic()
    before = hardware_context(args.java_bin)
    scenarios = {}

    try:
        receiver = start_receiver(
            ROOT / "experiments" / "receiver.py",
            receiver_port,
            receiver_log,
            secret,
            ["--response-delay-ms", str(args.receiver_delay_ms)],
        )
        for mode in ["outbox", "naive"]:
            postgres_name, postgres_port = start_postgres()
            app = None
            try:
                app_port = free_port()
                app_log = RAW_DIR / f"performance-{mode}-{run_id}.log"
                env = {
                    "MESSAGERELAY_OUTBOX_WORKERS": "4",
                    "MESSAGERELAY_OUTBOX_BATCHSIZE": "20",
                    "MESSAGERELAY_OUTBOX_POLLDELAY": "5ms",
                    "MESSAGERELAY_OUTBOX_STALECLAIMTIMEOUT": "2s",
                    "MESSAGERELAY_OUTBOX_REQUESTTIMEOUT": "500ms",
                    "MESSAGERELAY_OUTBOX_MAXATTEMPTS": "4",
                    "MESSAGERELAY_OUTBOX_BASEBACKOFF": "20ms",
                    "MESSAGERELAY_OUTBOX_JITTERRATIO": "0.1",
                    "MESSAGERELAY_CIRCUITBREAKER_ENABLED": "true",
                }
                app = start_app(args.java_bin, jar, app_port, postgres_port, app_log, mode, env)
                api_base = f"http://127.0.0.1:{app_port}"
                account_id = create_account(api_base, f"performance {mode}")
                create_endpoint(api_base, account_id, f"http://127.0.0.1:{receiver_port}/webhook", secret)

                with tempfile.TemporaryDirectory() as temp_dir:
                    warmup_summary = Path(temp_dir) / "warmup.json"
                    run_k6(args.k6_bin, api_base, account_id, f"{mode}-warmup-{run_id}", args.warmup, args.vus, warmup_summary)
                    summary_temp = Path(temp_dir) / "summary.json"
                    stdout = run_k6(args.k6_bin, api_base, account_id, f"{mode}-measured-{run_id}", args.duration, args.vus, summary_temp)
                    summary = json.loads(summary_temp.read_text(encoding="utf-8"))
                    summary_path = RESULTS_DIR / f"performance-k6-{mode}-summary.json"
                    shutil.copyfile(summary_temp, summary_path)

                metrics = extract_metrics(summary)
                scenarios[mode] = {
                    **metrics,
                    "k6SummaryFile": f"experiments/results/{summary_path.name}",
                    "vus": args.vus,
                    "duration": args.duration,
                    "warmup": args.warmup,
                }
                (RAW_DIR / f"performance-k6-{mode}-{run_id}.out").write_text(stdout, encoding="utf-8")
            finally:
                if app is not None:
                    stop_app(app)
                stop_container(postgres_name)

        outbox = scenarios["outbox"]
        naive = scenarios["naive"]
        comparison = {
            "throughputRatioOutboxOverNaive": outbox["throughputPerSecond"] / naive["throughputPerSecond"],
            "p50LatencyRatioNaiveOverOutbox": naive["latencyMs"]["p50"] / outbox["latencyMs"]["p50"],
            "p99LatencyRatioNaiveOverOutbox": naive["latencyMs"]["p99"] / outbox["latencyMs"]["p99"],
        }
        after = hardware_context(args.java_bin)
        result = {
            "experiment": "post-throughput-outbox-vs-naive",
            "runId": run_id,
            "method": {
                "loadGenerator": f"k6 {subprocess.run([args.k6_bin, 'version'], stdout=subprocess.PIPE, text=True).stdout.strip()}",
                "vus": args.vus,
                "warmup": args.warmup,
                "measuredDuration": args.duration,
                "receiverDelayMs": args.receiver_delay_ms,
                "comparison": "transactional outbox versus synchronous webhooks in the POST request thread",
                "freshDatabasePerMode": True,
            },
            "scenarios": scenarios,
            "comparison": comparison,
            "runtimeSeconds": round(time.monotonic() - started, 3),
            "hardwareBefore": before,
            "hardwareAfter": after,
        }
        path = write_result("performance-post-messages.json", result)
        print(
            "performance: "
            f"outbox {outbox['throughputPerSecond']:.2f} rps p99 {outbox['latencyMs']['p99']:.2f} ms, "
            f"naive {naive['throughputPerSecond']:.2f} rps p99 {naive['latencyMs']['p99']:.2f} ms; "
            f"wrote {path}"
        )
        return 0
    finally:
        if receiver is not None:
            receiver.terminate()
            try:
                receiver.wait(timeout=3)
            except Exception:
                receiver.kill()


if __name__ == "__main__":
    sys.exit(main())
