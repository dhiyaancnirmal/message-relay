#!/usr/bin/env python3
"""Measure webhook delivery while a fraction of endpoints fail or time out."""

import argparse
import math
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path

from common import (
    RAW_DIR,
    ROOT,
    create_account,
    create_endpoint,
    free_port,
    hardware_context,
    nearest_rank_percentile,
    outbox_stats,
    parse_iso8601,
    post_message,
    read_jsonl,
    sha256_file,
    start_app,
    start_postgres,
    start_receiver,
    stop_app,
    stop_container,
    wait_for_outbox_drain,
    write_result,
)


def post_batch(api_base: str, account_id: str, run_id: str, scenario: str, count: int) -> float:
    started = time.monotonic()

    def one(index: int):
        return post_message(api_base, account_id, f"failure-{run_id}-{scenario}-{index}")

    with ThreadPoolExecutor(max_workers=4) as executor:
        results = list(executor.map(one, range(count)))
    failures = [(status, body) for status, body in results if status != 201]
    if failures:
        raise RuntimeError(f"{len(failures)} message posts failed; first={failures[0]}")
    return time.monotonic() - started


def analyze_receiver_rows(rows: list[dict], bad_endpoints: set[str], expected_events: int, expected_healthy_events: int) -> dict:
    total_attempts = len(rows)
    successful_attempts = sum(1 for row in rows if row.get("plannedStatus") == 200 and row.get("signatureValid"))
    timeout_attempts = sum(1 for row in rows if row.get("failureKind") == "timeout")
    immediate_failure_attempts = sum(1 for row in rows if row.get("failureKind") == "fail")

    first_success_by_event = {}
    healthy_first_success_by_event = {}
    for row in rows:
        if not row.get("signatureValid") or row.get("plannedStatus") != 200:
            continue
        event_id = row.get("eventId")
        if event_id not in first_success_by_event:
            first_success_by_event[event_id] = row
        if row.get("endpoint") not in bad_endpoints and event_id not in healthy_first_success_by_event:
            healthy_first_success_by_event[event_id] = row

    healthy_latencies_ms = []
    for row in healthy_first_success_by_event.values():
        created = parse_iso8601(row["eventCreatedAt"])
        received = parse_iso8601(row["receivedAt"])
        healthy_latencies_ms.append((received - created).total_seconds() * 1000.0)

    return {
        "endpointAttempts": total_attempts,
        "successfulEndpointAttempts": successful_attempts,
        "attemptSuccessRate": successful_attempts / total_attempts if total_attempts else None,
        "timeoutAttempts": timeout_attempts,
        "immediateFailureAttempts": immediate_failure_attempts,
        "uniqueEventsDelivered": len(first_success_by_event),
        "eventualEventSuccessRate": len(first_success_by_event) / expected_events if expected_events else None,
        "healthyEventsDelivered": len(healthy_first_success_by_event),
        "healthyEventSuccessRate": len(healthy_first_success_by_event) / expected_healthy_events if expected_healthy_events else None,
        "healthyTimeToDeliverMs": {
            "p50": nearest_rank_percentile(healthy_latencies_ms, 50),
            "p99": nearest_rank_percentile(healthy_latencies_ms, 99),
            "max": max(healthy_latencies_ms) if healthy_latencies_ms else None,
            "samples": len(healthy_latencies_ms),
        },
    }


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--messages", type=int, default=60)
    parser.add_argument("--endpoints", type=int, default=10)
    parser.add_argument("--failure-duration-ms", type=int, default=3000)
    parser.add_argument("--failure-timeout-ms", type=int, default=400)
    parser.add_argument("--drain-timeout", type=int, default=45)
    parser.add_argument("--java-bin", default=str(Path.home() / ".local/opt/message-relay-tools/jdk-21.0.13.1+2/bin/java"))
    parser.add_argument("--jar", default=str(ROOT / "target/message-relay-0.1.0.jar"))
    args = parser.parse_args()

    jar = Path(args.jar)
    if not jar.exists():
        raise SystemExit(f"jar does not exist: {jar}; run mvn -DskipTests package first")

    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    RAW_DIR.mkdir(parents=True, exist_ok=True)
    secret = "failure-experiment-secret"
    started = time.monotonic()
    before = hardware_context(args.java_bin)
    scenarios = {}

    for failure_percent in [10, 30]:
        bad_count = max(1, math.ceil(args.endpoints * failure_percent / 100.0))
        bad_names = [f"ep{index}" for index in range(bad_count)]
        timeout_count = math.ceil(bad_count / 2)
        timeout_names = bad_names[:timeout_count]
        fail_names = bad_names[timeout_count:]
        for circuit_enabled in [True, False]:
            scenario = f"p{failure_percent}-circuit-{'on' if circuit_enabled else 'off'}"
            receiver_port = free_port()
            receiver_log = RAW_DIR / f"failure-{scenario}-{run_id}.jsonl"
            app_log = RAW_DIR / f"failure-{scenario}-{run_id}.log"
            receiver = None
            app = None
            postgres_name = None
            scenario_started = time.monotonic()
            try:
                receiver_args = [
                    "--failure-timeout-ms", str(args.failure_timeout_ms),
                    "--failure-duration-ms", str(args.failure_duration_ms),
                    "--timeout-endpoints", ",".join(timeout_names),
                    "--fail-endpoints", ",".join(fail_names),
                ]
                receiver = start_receiver(
                    ROOT / "experiments" / "receiver.py",
                    receiver_port,
                    receiver_log,
                    secret,
                    receiver_args,
                )
                postgres_name, postgres_port = start_postgres()
                app_port = free_port()
                env = {
                    "MESSAGERELAY_OUTBOX_WORKERS": "4",
                    "MESSAGERELAY_OUTBOX_BATCHSIZE": "20",
                    # The whole batch in flight at once, so a batch of 250 ms timeouts fits the 2 s stale claim.
                    "MESSAGERELAY_OUTBOX_DELIVERYCONCURRENCY": "20",
                    "MESSAGERELAY_OUTBOX_POLLDELAY": "5ms",
                    "MESSAGERELAY_OUTBOX_STALECLAIMTIMEOUT": "2s",
                    "MESSAGERELAY_OUTBOX_REQUESTTIMEOUT": "250ms",
                    "MESSAGERELAY_OUTBOX_MAXATTEMPTS": "5",
                    "MESSAGERELAY_OUTBOX_BASEBACKOFF": "25ms",
                    "MESSAGERELAY_OUTBOX_MAXBACKOFF": "150ms",
                    "MESSAGERELAY_OUTBOX_JITTERRATIO": "0",
                    "MESSAGERELAY_CIRCUITBREAKER_ENABLED": "true" if circuit_enabled else "false",
                    "MESSAGERELAY_CIRCUITBREAKER_FAILURETHRESHOLD": "2",
                    "MESSAGERELAY_CIRCUITBREAKER_OPENDURATION": "700ms",
                }
                app = start_app(args.java_bin, jar, app_port, postgres_port, app_log, "outbox", env)
                api_base = f"http://127.0.0.1:{app_port}"
                account_id = create_account(api_base, f"failure {scenario}")
                for index in range(args.endpoints):
                    create_endpoint(
                        api_base,
                        account_id,
                        f"http://127.0.0.1:{receiver_port}/webhook/ep{index}",
                        secret,
                    )

                send_seconds = post_batch(api_base, account_id, run_id, scenario, args.messages)
                drained = True
                try:
                    final_stats = wait_for_outbox_drain(api_base, args.drain_timeout)
                except TimeoutError:
                    final_stats = outbox_stats(api_base)
                    drained = False

                rows = read_jsonl(receiver_log)
                expected_events = args.messages * args.endpoints
                expected_healthy_events = args.messages * (args.endpoints - bad_count)
                metrics = analyze_receiver_rows(rows, set(bad_names), expected_events, expected_healthy_events)
                scenarios[scenario] = {
                    **metrics,
                    "config": {
                        "failurePercent": failure_percent,
                        "endpointCount": args.endpoints,
                        "badEndpointCount": bad_count,
                        "badEndpointsFailFast": fail_names,
                        "badEndpointsTimingOut": timeout_names,
                        "circuitBreakerEnabled": circuit_enabled,
                        "failureDurationMs": args.failure_duration_ms,
                        "failureTimeoutMs": args.failure_timeout_ms,
                        "messages": args.messages,
                    },
                    "sendSeconds": round(send_seconds, 3),
                    "drained": drained,
                    "finalOutboxStats": final_stats,
                    "scenarioRuntimeSeconds": round(time.monotonic() - scenario_started, 3),
                    "rawReceiverLogSha256": sha256_file(receiver_log),
                }
            finally:
                if app is not None:
                    stop_app(app)
                if receiver is not None:
                    receiver.terminate()
                    try:
                        receiver.wait(timeout=3)
                    except Exception:
                        receiver.kill()
                if postgres_name is not None:
                    stop_container(postgres_name)

    comparisons = {}
    for failure_percent in [10, 30]:
        on = scenarios[f"p{failure_percent}-circuit-on"]
        off = scenarios[f"p{failure_percent}-circuit-off"]
        comparisons[f"p{failure_percent}"] = {
            "attemptSuccessRateDeltaOnMinusOff": on["attemptSuccessRate"] - off["attemptSuccessRate"],
            "healthyP99ReductionPercent": (
                (off["healthyTimeToDeliverMs"]["p99"] - on["healthyTimeToDeliverMs"]["p99"])
                / off["healthyTimeToDeliverMs"]["p99"] * 100.0
            ),
            "healthyP50ReductionPercent": (
                (off["healthyTimeToDeliverMs"]["p50"] - on["healthyTimeToDeliverMs"]["p50"])
                / off["healthyTimeToDeliverMs"]["p50"] * 100.0
            ),
        }

    result = {
        "experiment": "delivery-under-endpoint-failure",
        "runId": run_id,
        "method": {
            "failureModel": "designated endpoints return 500 immediately or hold the request past the client timeout during a fixed outage, then recover",
            "eventTypeMeasured": "message.accepted",
            "healthyTimeToDeliver": "first valid successful receiver receipt per event, measured from event createdAt in the signed payload",
        },
        "scenarios": scenarios,
        "comparisons": comparisons,
        "runtimeSeconds": round(time.monotonic() - started, 3),
        "hardwareBefore": before,
        "hardwareAfter": hardware_context(args.java_bin),
    }
    path = write_result("failure-endpoints.json", result)
    print(f"failure experiment wrote {path}")
    for name, scenario in scenarios.items():
        print(
            f"{name}: attempt success {scenario['attemptSuccessRate']:.3f}, "
            f"healthy p99 {scenario['healthyTimeToDeliverMs']['p99']:.1f} ms, "
            f"drained={scenario['drained']}"
        )
    return 0


if __name__ == "__main__":
    sys.exit(main())
