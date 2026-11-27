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
    read_jsonl,
)
from delivery_metrics import (
    BacklogSampler,
    confirm_sqs_empty,
    delivery_metrics,
    wait_for_backlog_drain,
    wait_for_sqs_empty,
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
    parser.add_argument("--drain-timeout-seconds", type=float, default=180)
    parser.add_argument("--modes", default="outbox,naive", help="comma-separated subset of outbox,naive")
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
        for mode in args.modes.split(","):
            postgres_name, postgres_port = start_postgres()
            app = None
            try:
                app_port = free_port()
                app_log = RAW_DIR / f"performance-{mode}-{run_id}.log"
                env = {
                    # 8 claim workers: on the 4-vCPU AWS host, 4 left delivery short of the API's CPU share
                    # at 12 VUs; 8 kept the backlog flat (experiments/results/aws-2026-11-27-v2).
                    "MESSAGERELAY_OUTBOX_WORKERS": "8",
                    "MESSAGERELAY_OUTBOX_BATCHSIZE": "20",
                    "MESSAGERELAY_OUTBOX_POLLDELAY": "5ms",
                    "MESSAGERELAY_OUTBOX_STALECLAIMTIMEOUT": "2s",
                    "MESSAGERELAY_OUTBOX_REQUESTTIMEOUT": "500ms",
                    "MESSAGERELAY_OUTBOX_MAXATTEMPTS": "4",
                    "MESSAGERELAY_OUTBOX_BASEBACKOFF": "20ms",
                    "MESSAGERELAY_OUTBOX_JITTERRATIO": "0.1",
                    "MESSAGERELAY_CIRCUITBREAKER_ENABLED": "true",
                    # Delivery concurrency: up to 8 workers x 16 webhook calls, or 64 across the SQS pollers.
                    "MESSAGERELAY_OUTBOX_DELIVERYCONCURRENCY": "16",
                    "MESSAGERELAY_OUTBOX_SQS_CONSUMERS": "4",
                    "MESSAGERELAY_OUTBOX_SQS_MAXINFLIGHT": "64",
                }
                app = start_app(args.java_bin, jar, app_port, postgres_port, app_log, mode, env)
                api_base = f"http://127.0.0.1:{app_port}"
                account_id = create_account(api_base, f"performance {mode}")
                endpoint_id = create_endpoint(api_base, account_id, f"http://127.0.0.1:{receiver_port}/webhook", secret)

                with tempfile.TemporaryDirectory() as temp_dir:
                    warmup_summary = Path(temp_dir) / "warmup.json"
                    run_k6(args.k6_bin, api_base, account_id, f"{mode}-warmup-{run_id}", args.warmup, args.vus, warmup_summary)
                    # Start the measured run with an empty backlog so it measures steady state, not warmup leftovers.
                    warmup_drained = wait_for_backlog_drain(api_base, args.drain_timeout_seconds) is not None
                    summary_temp = Path(temp_dir) / "summary.json"
                    sampler = BacklogSampler(api_base).start()
                    load_started = datetime.now(timezone.utc)
                    stdout = run_k6(args.k6_bin, api_base, account_id, f"{mode}-measured-{run_id}", args.duration, args.vus, summary_temp)
                    load_ended = datetime.now(timezone.utc)
                    drained_at = wait_for_backlog_drain(api_base, args.drain_timeout_seconds)
                    backlog_samples = sampler.stop()
                    final_queues = wait_for_sqs_empty(60)
                    summary = json.loads(summary_temp.read_text(encoding="utf-8"))
                    summary_path = RESULTS_DIR / f"performance-k6-{mode}-summary.json"
                    shutil.copyfile(summary_temp, summary_path)

                # Confirm the queues stay empty once the app has stopped (see confirm_sqs_empty).
                stop_app(app)
                app = None
                confirmed_queues = confirm_sqs_empty(settle_seconds=70)
                metrics = extract_metrics(summary)
                accepted = round(metrics["requests"] * (metrics["successfulCheckRate"] or 0))
                backlog_path = RAW_DIR / f"performance-backlog-{mode}-{run_id}.jsonl"
                backlog_path.write_text("".join(json.dumps(sample) + "\n" for sample in backlog_samples), encoding="utf-8")
                delivery = delivery_metrics(
                    read_jsonl(receiver_log), endpoint_id, load_started, load_ended, drained_at, accepted)
                delivery["warmupBacklogDrainedBeforeLoad"] = warmup_drained
                delivery["finalSqsQueues"] = final_queues
                delivery["sqsQueuesAfterAppStopped"] = confirmed_queues
                delivery["maxBacklog"] = max((sample.get("backlog", 0) for sample in backlog_samples), default=0)
                delivery["backlogSamplesFile"] = str(backlog_path.relative_to(ROOT))
                scenarios[mode] = {
                    **metrics,
                    "delivery": delivery,
                    "k6SummaryFile": str(summary_path.relative_to(ROOT)),
                    "vus": args.vus,
                    "duration": args.duration,
                    "warmup": args.warmup,
                }
                (RAW_DIR / f"performance-k6-{mode}-{run_id}.out").write_text(stdout, encoding="utf-8")
            finally:
                if app is not None:
                    stop_app(app)
                stop_container(postgres_name)

        comparison = None
        if {"outbox", "naive"} <= scenarios.keys():
            outbox, naive = scenarios["outbox"], scenarios["naive"]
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
        for mode, scenario in scenarios.items():
            delivery = scenario["delivery"]
            print(
                f"performance {mode}: {scenario['throughputPerSecond']:.2f} accepted/s, "
                f"POST p99 {scenario['latencyMs']['p99']:.2f} ms, "
                f"{delivery['deliveredDuringLoadPerSecond']:.2f} delivered/s during load, "
                f"accept-to-delivery p99 {delivery['acceptToDeliveryMs']['p99']} ms, "
                f"drained {delivery['secondsToDrainAfterLoad']} s after load"
            )
        print(f"wrote {path}")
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
