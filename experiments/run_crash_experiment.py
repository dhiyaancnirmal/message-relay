#!/usr/bin/env python3
"""Measure at-least-once webhook correctness across forced SIGKILL crashes."""

import argparse
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

from delivery_metrics import confirm_sqs_empty, wait_for_sqs_empty
from common import (
    RAW_DIR,
    ROOT,
    create_account,
    create_endpoint,
    hardware_context,
    outbox_stats,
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
    free_port,
)


def count_accepted_events(rows: list[dict]) -> int:
    return sum(
        1
        for row in rows
        if row.get("eventType") == "message.accepted" and row.get("signatureValid")
    )



def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--crashes", type=int, default=50)
    parser.add_argument("--messages-per-cycle", type=int, default=8)
    parser.add_argument("--response-delay-ms", type=int, default=50)
    parser.add_argument("--java-bin", default=str(Path.home() / ".local/opt/message-relay-tools/jdk-21.0.13.1+2/bin/java"))
    parser.add_argument("--jar", default=str(ROOT / "target/message-relay-0.1.0.jar"))
    args = parser.parse_args()

    jar = Path(args.jar)
    if not jar.exists():
        raise SystemExit(f"jar does not exist: {jar}; run mvn -DskipTests package first")

    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    RAW_DIR.mkdir(parents=True, exist_ok=True)
    receiver_log = RAW_DIR / f"crash-receiver-{run_id}.jsonl"
    app_log = RAW_DIR / f"crash-app-{run_id}.log"
    secret = "crash-experiment-secret"
    receiver_port = free_port()
    app_port = free_port()
    postgres_name = None
    receiver = None
    app = None
    started = time.monotonic()
    before = hardware_context(args.java_bin)

    try:
        postgres_name, postgres_port = start_postgres()
        receiver = start_receiver(
            ROOT / "experiments" / "receiver.py",
            receiver_port,
            receiver_log,
            secret,
            ["--response-delay-ms", str(args.response_delay_ms)],
        )
        env = {
            "MESSAGERELAY_OUTBOX_WORKERS": "2",
            "MESSAGERELAY_OUTBOX_BATCHSIZE": "8",
            # The whole batch in flight at once, so the slowest batch (one 500 ms timeout) fits the 1 s stale claim twice.
            "MESSAGERELAY_OUTBOX_DELIVERYCONCURRENCY": "8",
            "MESSAGERELAY_OUTBOX_POLLDELAY": "10ms",
            "MESSAGERELAY_OUTBOX_STALECLAIMTIMEOUT": "1s",
            "MESSAGERELAY_OUTBOX_REQUESTTIMEOUT": "500ms",
            "MESSAGERELAY_OUTBOX_MAXATTEMPTS": "50",
            "MESSAGERELAY_OUTBOX_BASEBACKOFF": "20ms",
            "MESSAGERELAY_OUTBOX_MAXBACKOFF": "200ms",
            "MESSAGERELAY_OUTBOX_JITTERRATIO": "0.1",
            "MESSAGERELAY_CIRCUITBREAKER_ENABLED": "false",
        }
        app = start_app(args.java_bin, jar, app_port, postgres_port, app_log, "outbox", env)
        api_base = f"http://127.0.0.1:{app_port}"
        account_id = create_account(api_base, "crash correctness")
        create_endpoint(api_base, account_id, f"http://127.0.0.1:{receiver_port}/webhook", secret)

        accepted_message_ids = []
        crashes_completed = 0
        cycle = 0
        while crashes_completed < args.crashes:
            cycle += 1
            if app.poll() is not None:
                stop_app(app, graceful=False)
                app = start_app(args.java_bin, jar, app_port, postgres_port, app_log, "outbox", env)

            before_count = count_accepted_events(read_jsonl(receiver_log))
            for index in range(args.messages_per_cycle):
                key = f"crash-{run_id}-{cycle}-{index}"
                status, body = post_message(api_base, account_id, key)
                if status != 201:
                    raise RuntimeError(f"message post failed with {status}: {body}")
                accepted_message_ids.append(body["id"])

            saw_mid_dispatch_receipt = False
            deadline = time.monotonic() + 2.0
            while time.monotonic() < deadline:
                if count_accepted_events(read_jsonl(receiver_log)) > before_count:
                    saw_mid_dispatch_receipt = True
                    break
                time.sleep(0.005)
            if not saw_mid_dispatch_receipt:
                raise RuntimeError("receiver saw no new webhook before the forced crash")

            app.kill()
            app.wait(timeout=3)
            stop_app(app, graceful=False)
            crashes_completed += 1
            app = start_app(args.java_bin, jar, app_port, postgres_port, app_log, "outbox", env)

        final_stats = wait_for_outbox_drain(api_base, 45)
        # SQS runs end only when both queues are empty, so stranded or dead-lettered messages show up here.
        final_queues = wait_for_sqs_empty(60)
        # Then stop the app and confirm nothing comes back: a message received but not deleted when the
        # app stopped reappears after its visibility timeout (30 s on the dead-letter queue), and the
        # depth attributes can lag the last deletes by about a minute.
        stop_app(app)
        app = None
        confirmed_queues = confirm_sqs_empty(settle_seconds=70)
        rows = read_jsonl(receiver_log)
        accepted_rows = [
            row
            for row in rows
            if row.get("eventType") == "message.accepted" and row.get("signatureValid")
        ]
        total_deliveries = len(accepted_rows)
        unique_event_ids = {row.get("eventId") for row in accepted_rows}
        delivered_message_ids = {row.get("messageId") for row in accepted_rows}
        expected_message_ids = set(accepted_message_ids)
        lost_message_ids = sorted(expected_message_ids - delivered_message_ids)
        invalid_signatures = sum(
            1
            for row in rows
            if row.get("eventType") == "message.accepted" and not row.get("signatureValid")
        )
        truncated_or_malformed_payloads = sum(1 for row in rows if row.get("eventType") is None)
        duplicate_deliveries = total_deliveries - len(unique_event_ids)
        event_to_message = {}
        for row in accepted_rows:
            event_to_message.setdefault(row.get("eventId"), row.get("messageId"))
        duplicates_after_dedupe = max(0, len(event_to_message) - len(set(event_to_message.values())))
        runtime_seconds = time.monotonic() - started
        after = hardware_context(args.java_bin)
        result = {
            "experiment": "crash-correctness",
            "runId": run_id,
            "method": {
                "forcedCrashes": crashes_completed,
                "crashSignal": "SIGKILL",
                "messagesPerCycle": args.messages_per_cycle,
                "receiverResponseDelayMs": args.response_delay_ms,
                "eventTypeMeasured": "message.accepted",
                "receiverLogsBeforeResponding": True,
            },
            "acceptedMessages": len(accepted_message_ids),
            "webhookDeliveriesAtReceiver": total_deliveries,
            "uniqueEventIdsAtReceiver": len(unique_event_ids),
            "lostMessages": len(lost_message_ids),
            "lostMessageIds": lost_message_ids[:20],
            "duplicateDeliveries": duplicate_deliveries,
            "duplicatesAfterReceiverDedupe": duplicates_after_dedupe,
            "invalidSignatures": invalid_signatures,
            "truncatedOrMalformedPayloads": truncated_or_malformed_payloads,
            "finalOutboxStats": final_stats,
            "finalSqsQueues": final_queues,
            "sqsQueuesAfterAppStopped": confirmed_queues,
            "runtimeSeconds": round(runtime_seconds, 3),
            "rawReceiverLogSha256": sha256_file(receiver_log),
            "hardwareBefore": before,
            "hardwareAfter": after,
        }
        path = write_result("crash-correctness.json", result)
        print(json_summary(result, path))
        queues_empty = confirmed_queues is None or confirmed_queues["empty"]
        return 0 if result["lostMessages"] == 0 and final_stats["dead"] == 0 and queues_empty else 1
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


def json_summary(result: dict, path: Path) -> str:
    return (
        f"crash correctness: {result['lostMessages']} lost, "
        f"{result['duplicateDeliveries']} duplicate deliveries, "
        f"{result['duplicatesAfterReceiverDedupe']} duplicates after receiver dedupe; "
        f"wrote {path}"
    )


if __name__ == "__main__":
    sys.exit(main())
