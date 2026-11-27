#!/usr/bin/env python3
"""End-to-end webhook delivery measurement: backlog over time, drain time and accept-to-delivery latency."""

import json
import os
import subprocess
import threading
import time
from datetime import datetime, timezone

from common import nearest_rank_percentile, outbox_stats, parse_iso8601


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def backlog(stats: dict) -> int:
    return stats["pending"] + stats["processing"] + stats.get("published", 0)


def sqs_queue_depth(queue_url: str) -> dict | None:
    """Visible and in-flight message counts for one SQS queue, or None if the query fails."""
    command = [
        "aws", "sqs", "get-queue-attributes",
        "--queue-url", queue_url,
        "--attribute-names", "ApproximateNumberOfMessages", "ApproximateNumberOfMessagesNotVisible",
        "--query", "Attributes", "--output", "json",
    ]
    endpoint = os.environ.get("MESSAGERELAY_OUTBOX_SQS_ENDPOINT")
    if endpoint:
        command += ["--endpoint-url", endpoint]
    region = os.environ.get("MESSAGERELAY_OUTBOX_SQS_REGION")
    if region:
        command += ["--region", region]
    completed = subprocess.run(command, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True, timeout=10)
    if completed.returncode != 0:
        return None
    attributes = json.loads(completed.stdout)
    return {
        "visible": int(attributes["ApproximateNumberOfMessages"]),
        "inFlight": int(attributes["ApproximateNumberOfMessagesNotVisible"]),
    }


def sqs_queues() -> dict[str, str]:
    """The SQS queues of the current run, keyed events and deadLetter; empty for the database transport."""
    if os.environ.get("MESSAGERELAY_OUTBOX_TRANSPORT") != "sqs":
        return {}
    queues = {
        "events": os.environ.get("MESSAGERELAY_OUTBOX_SQS_QUEUEURL"),
        "deadLetter": os.environ.get("MESSAGERELAY_OUTBOX_SQS_DEADLETTERQUEUEURL"),
    }
    return {name: url for name, url in queues.items() if url}


def sqs_depth() -> dict | None:
    """Depth of the events queue, for the backlog samples."""
    url = sqs_queues().get("events")
    return sqs_queue_depth(url) if url else None


def wait_for_sqs_empty(timeout_seconds: float) -> dict | None:
    """Waits until every queue of the run is empty; returns final depths and the wait, or None without SQS."""
    queues = sqs_queues()
    if not queues:
        return None
    started = time.monotonic()
    deadline = started + timeout_seconds
    while True:
        depths = {name: sqs_queue_depth(url) for name, url in queues.items()}
        empty = all(depth is not None and depth["visible"] == 0 and depth["inFlight"] == 0 for depth in depths.values())
        if empty or time.monotonic() >= deadline:
            return {"empty": empty, "waitedSeconds": round(time.monotonic() - started, 3), "depths": depths}
        time.sleep(1)


def sqs_receive_count(queue_url: str, wait_seconds: int) -> int | None:
    """Long-polls one queue and counts the messages it returns, leaving them visible (visibility 0)."""
    command = [
        "aws", "sqs", "receive-message",
        "--queue-url", queue_url,
        "--max-number-of-messages", "10",
        "--visibility-timeout", "0",
        "--wait-time-seconds", str(wait_seconds),
        "--output", "json",
    ]
    endpoint = os.environ.get("MESSAGERELAY_OUTBOX_SQS_ENDPOINT")
    if endpoint:
        command += ["--endpoint-url", endpoint]
    region = os.environ.get("MESSAGERELAY_OUTBOX_SQS_REGION")
    if region:
        command += ["--region", region]
    completed = subprocess.run(
        command, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True, timeout=wait_seconds + 15
    )
    if completed.returncode != 0:
        return None
    return len(json.loads(completed.stdout or "{}").get("Messages", []))


def confirm_sqs_empty(settle_seconds: float, interval_seconds: float = 2.0) -> dict | None:
    """Confirms the run's queues are empty once no app is running, or None without SQS.

    Call it after the app has stopped. SQS depth attributes are approximate and can lag the app's
    last deletes by up to a minute, so one read proves little either way. This samples the depth
    while it waits out that lag and the visibility timeouts (a message received but never deleted
    becomes visible again). The queues count as empty when the final depth read of each is zero and
    a long poll of each returns nothing. Earlier non-zero reads are kept as evidence.
    """
    queues = sqs_queues()
    if not queues:
        return None
    reads = 0
    nonzero_reads = []
    final_depths: dict[str, dict | None] = {}
    deadline = time.monotonic() + settle_seconds
    while True:
        for name, url in queues.items():
            depth = sqs_queue_depth(url)
            final_depths[name] = depth
            reads += 1
            if depth is None or depth["visible"] or depth["inFlight"]:
                nonzero_reads.append({"at": utc_now().isoformat(), "queue": name, "depth": depth})
        if time.monotonic() >= deadline:
            break
        time.sleep(interval_seconds)
    received = {name: sqs_receive_count(url, 10) for name, url in queues.items()}
    final_zero = all(
        depth is not None and depth["visible"] == 0 and depth["inFlight"] == 0 for depth in final_depths.values())
    return {
        "afterAppStopped": True,
        "settleSeconds": settle_seconds,
        "attributeReads": reads,
        "nonZeroAttributeReadsWhileSettling": nonzero_reads,
        "finalDepths": final_depths,
        "receivedByLongPoll": received,
        "empty": final_zero and all(count == 0 for count in received.values()),
    }


class BacklogSampler:
    """Samples the outbox backlog (and SQS depth) once per interval on a background thread."""

    def __init__(self, api_base: str, interval_seconds: float = 1.0):
        self.api_base = api_base
        self.interval_seconds = interval_seconds
        self.samples: list[dict] = []
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, daemon=True)

    def start(self) -> "BacklogSampler":
        self._thread.start()
        return self

    def stop(self) -> list[dict]:
        self._stop.set()
        self._thread.join(timeout=15)
        return self.samples

    def _run(self) -> None:
        while not self._stop.is_set():
            started = time.monotonic()
            try:
                stats = outbox_stats(self.api_base)
                sample = {"at": utc_now().isoformat(), "backlog": backlog(stats), **stats}
                depth = sqs_depth()
                if depth is not None:
                    sample["sqs"] = depth
                self.samples.append(sample)
            except Exception as error:  # keep sampling through transient API errors
                self.samples.append({"at": utc_now().isoformat(), "error": str(error)})
            self._stop.wait(max(0.0, self.interval_seconds - (time.monotonic() - started)))


def wait_for_backlog_drain(api_base: str, timeout_seconds: float) -> datetime | None:
    """Returns when the outbox has nothing pending, processing or published, or None on timeout."""
    deadline = time.monotonic() + timeout_seconds
    while time.monotonic() < deadline:
        if backlog(outbox_stats(api_base)) == 0:
            return utc_now()
        time.sleep(0.2)
    return None


def delivery_metrics(
    rows: list[dict],
    endpoint_id: str,
    load_started: datetime,
    load_ended: datetime,
    drained_at: datetime | None,
    accepted_requests: int,
) -> dict:
    """Delivery of events accepted during the measured load window, from receiver timestamps."""
    first_delivery: dict[str, dict] = {}
    for row in rows:
        if row.get("payloadEndpointId") != endpoint_id or not row.get("signatureValid") or not row.get("eventId"):
            continue
        created = parse_iso8601(row["eventCreatedAt"])
        if not load_started <= created <= load_ended:
            continue
        received = parse_iso8601(row["receivedAt"])
        current = first_delivery.get(row["eventId"])
        if current is None or received < current["received"]:
            first_delivery[row["eventId"]] = {"created": created, "received": received}

    window_seconds = (load_ended - load_started).total_seconds()
    latencies_ms = [(item["received"] - item["created"]).total_seconds() * 1000 for item in first_delivery.values()]
    delivered_during_load = sum(1 for item in first_delivery.values() if item["received"] <= load_ended)
    return {
        "loadWindow": {"start": load_started.isoformat(), "end": load_ended.isoformat(), "seconds": window_seconds},
        "acceptedRequests": accepted_requests,
        "uniqueEventsDelivered": len(first_delivery),
        "allAcceptedEventsDelivered": len(first_delivery) == accepted_requests,
        "acceptRatePerSecond": accepted_requests / window_seconds,
        "deliveredDuringLoadPerSecond": delivered_during_load / window_seconds,
        "deliveredDuringLoad": delivered_during_load,
        "deliveredAfterLoad": len(first_delivery) - delivered_during_load,
        "secondsToDrainAfterLoad": None if drained_at is None else max(0.0, (drained_at - load_ended).total_seconds()),
        "acceptToDeliveryMs": {
            "p50": nearest_rank_percentile(latencies_ms, 50),
            "p90": nearest_rank_percentile(latencies_ms, 90),
            "p99": nearest_rank_percentile(latencies_ms, 99),
            "max": max(latencies_ms) if latencies_ms else None,
        },
    }
