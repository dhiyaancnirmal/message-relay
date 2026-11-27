#!/usr/bin/env python3
"""Signature-checking webhook receiver used by the local experiments."""

import argparse
import hashlib
import hmac
import json
import threading
import time
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlparse


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def endpoint_set(value: str) -> set[str]:
    if not value:
        return set()
    return {item.strip() for item in value.split(",") if item.strip()}


class ReceiverState:
    def __init__(self, args):
        self.secret = args.secret.encode()
        self.output_path = Path(args.output)
        self.output_path.parent.mkdir(parents=True, exist_ok=True)
        self.output = self.output_path.open("a", encoding="utf-8", buffering=1)
        self.lock = threading.Lock()
        self.failure_started_monotonic = None
        self.response_delay_seconds = args.response_delay_ms / 1000.0
        self.failure_timeout_seconds = args.failure_timeout_ms / 1000.0
        self.failure_duration_seconds = args.failure_duration_ms / 1000.0
        self.fail_endpoints = endpoint_set(args.fail_endpoints)
        self.timeout_endpoints = endpoint_set(args.timeout_endpoints)
        self.total_requests = 0
        self.invalid_signatures = 0

    def failure_kind(self, endpoint: str) -> str | None:
        if endpoint not in self.fail_endpoints and endpoint not in self.timeout_endpoints:
            return None
        if self.failure_duration_seconds > 0:
            now = time.monotonic()
            if self.failure_started_monotonic is None:
                self.failure_started_monotonic = now
            if now - self.failure_started_monotonic >= self.failure_duration_seconds:
                return None
        if endpoint in self.timeout_endpoints:
            return "timeout"
        return "fail"

    def signature_valid(self, timestamp: str | None, signature: str | None, body: bytes) -> bool:
        if not timestamp or not signature:
            return False
        signed = timestamp.encode() + b"." + body
        expected = "v1=" + hmac.new(self.secret, signed, hashlib.sha256).hexdigest()
        return hmac.compare_digest(expected, signature)

    def record(self, row: dict) -> None:
        with self.lock:
            self.output.write(json.dumps(row, separators=(",", ":")) + "\n")
            self.total_requests += 1
            if not row.get("signatureValid"):
                self.invalid_signatures += 1

    def stats(self) -> dict:
        with self.lock:
            return {
                "totalRequests": self.total_requests,
                "invalidSignatures": self.invalid_signatures,
                "output": str(self.output_path),
            }

    def close(self) -> None:
        self.output.close()


class Handler(BaseHTTPRequestHandler):
    server_version = "MessageRelayExperimentReceiver/0.1"
    # Keep-alive: without it every webhook opens a new TCP connection, and bursts overflow the listen backlog.
    protocol_version = "HTTP/1.1"
    # Headers and body go out as separate writes; with Nagle on, keep-alive responses stall on delayed ACKs.
    disable_nagle_algorithm = True

    @property
    def state(self) -> ReceiverState:
        return self.server.state

    def do_GET(self):
        path = urlparse(self.path).path
        if path == "/health":
            self.write_json(200, {"ok": True})
            return
        if path == "/stats":
            self.write_json(200, self.state.stats())
            return
        self.write_json(404, {"error": "not found"})

    def do_POST(self):
        path = urlparse(self.path).path
        if not path.startswith("/webhook"):
            self.write_json(404, {"error": "not found"})
            return

        length = int(self.headers.get("Content-Length", "0"))
        body = self.rfile.read(length)
        try:
            payload = json.loads(body.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            payload = {}
        parts = [part for part in path.split("/") if part]
        endpoint = parts[1] if len(parts) > 1 else "default"
        failure_kind = self.state.failure_kind(endpoint)
        data = payload.get("data") if isinstance(payload.get("data"), dict) else {}
        row = {
            "receivedAt": utc_now(),
            "path": path,
            "endpoint": endpoint,
            "eventId": payload.get("id"),
            "eventType": payload.get("type"),
            "eventCreatedAt": payload.get("createdAt"),
            "payloadEndpointId": payload.get("endpointId"),
            "messageId": data.get("messageId"),
            "messageStatus": data.get("status"),
            "signatureValid": self.state.signature_valid(
                self.headers.get("X-MessageRelay-Timestamp"),
                self.headers.get("X-MessageRelay-Signature"),
                body,
            ),
            "plannedStatus": 500 if failure_kind else 200,
            "failureKind": failure_kind,
        }
        self.state.record(row)

        if failure_kind == "timeout":
            time.sleep(self.state.failure_timeout_seconds)
        elif failure_kind is None:
            time.sleep(self.state.response_delay_seconds)

        try:
            self.write_json(row["plannedStatus"], {"received": row["plannedStatus"] == 200})
        except (BrokenPipeError, ConnectionResetError):
            pass

    def write_json(self, status: int, body: dict):
        encoded = json.dumps(body).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(encoded)))
        self.end_headers()
        self.wfile.write(encoded)

    def log_message(self, format, *args):
        pass


class ReceiverServer(ThreadingHTTPServer):
    daemon_threads = True
    # The socketserver default backlog of 5 refuses connections when many deliveries start at once.
    request_queue_size = 256

    def __init__(self, address, state):
        self.state = state
        super().__init__(address, Handler)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--output", required=True)
    parser.add_argument("--secret", required=True)
    parser.add_argument("--response-delay-ms", type=int, default=0)
    parser.add_argument("--failure-timeout-ms", type=int, default=400)
    parser.add_argument("--failure-duration-ms", type=int, default=0)
    parser.add_argument("--fail-endpoints", default="")
    parser.add_argument("--timeout-endpoints", default="")
    args = parser.parse_args()

    state = ReceiverState(args)
    server = ReceiverServer(("127.0.0.1", args.port), state)
    try:
        print(f"receiver listening on 127.0.0.1:{args.port}", flush=True)
        server.serve_forever()
    finally:
        state.close()


if __name__ == "__main__":
    main()
