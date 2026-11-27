#!/usr/bin/env python3
"""Shared process and measurement helpers for the local experiment harness."""

import json
import os
import platform
import socket
import subprocess
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen

ROOT = Path(__file__).resolve().parents[1]
# MESSAGE_RELAY_RESULTS_DIR (relative to the repository root) keeps runs such as the AWS one
# apart from the committed local results.
RESULTS_DIR = ROOT / os.environ.get("MESSAGE_RELAY_RESULTS_DIR", "experiments/results")
RAW_DIR = RESULTS_DIR / "raw"
DB_NAME = "message_relay"
DB_USER = "message_relay"
DB_PASSWORD = "message_relay"


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def request_json(method: str, url: str, body=None, headers=None, timeout=5.0):
    encoded = None if body is None else json.dumps(body).encode("utf-8")
    request_headers = {"Content-Type": "application/json", **(headers or {})}
    request = Request(url, data=encoded, headers=request_headers, method=method)
    try:
        with urlopen(request, timeout=timeout) as response:
            return response.status, read_json_response(response)
    except HTTPError as error:
        return error.code, read_json_response(error)


def read_json_response(response):
    raw = response.read()
    if not raw:
        return None
    try:
        return json.loads(raw.decode("utf-8"))
    except json.JSONDecodeError:
        return {"raw": raw.decode("utf-8", errors="replace")}


def wait_http(url: str, timeout_seconds: float, process=None) -> None:
    deadline = time.monotonic() + timeout_seconds
    while time.monotonic() < deadline:
        if process is not None and process.poll() is not None:
            raise RuntimeError(f"process exited with {process.returncode} while waiting for {url}")
        try:
            status, _ = request_json("GET", url, timeout=1.0)
            if 200 <= status < 300:
                return
        except Exception:
            pass
        time.sleep(0.1)
    raise TimeoutError(f"timed out waiting for {url}")


def start_postgres() -> tuple[str, int]:
    name = "mr-exp-pg-" + uuid.uuid4().hex[:10]
    subprocess.run(
        [
            "docker", "run", "-d", "--rm",
            "--name", name,
            "-e", f"POSTGRES_DB={DB_NAME}",
            "-e", f"POSTGRES_USER={DB_USER}",
            "-e", f"POSTGRES_PASSWORD={DB_PASSWORD}",
            "-p", "127.0.0.1::5432",
            "postgres:17",
        ],
        check=True,
        stdout=subprocess.PIPE,
        text=True,
    )
    deadline = time.monotonic() + 20
    while time.monotonic() < deadline:
        inspect = subprocess.run(
            ["docker", "inspect", "-f", "{{json .NetworkSettings.Ports}}", name],
            check=True,
            stdout=subprocess.PIPE,
            text=True,
        )
        ports = json.loads(inspect.stdout)
        binding = ports.get("5432/tcp")
        if binding:
            port = int(binding[0]["HostPort"])
            ready = subprocess.run(
                ["docker", "exec", name, "pg_isready", "-U", DB_USER, "-d", DB_NAME],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
            if ready.returncode == 0:
                return name, port
        time.sleep(0.2)
    stop_container(name)
    raise TimeoutError("postgres did not become ready")


def stop_container(name: str) -> None:
    subprocess.run(
        ["docker", "stop", "-t", "1", name],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )


def start_receiver(script: Path, port: int, output: Path, secret: str, extra_args=None) -> subprocess.Popen:
    command = [
        os.environ.get("PYTHON", "python3"),
        str(script),
        "--port", str(port),
        "--output", str(output),
        "--secret", secret,
        *(extra_args or []),
    ]
    process = subprocess.Popen(command, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    try:
        wait_http(f"http://127.0.0.1:{port}/health", 5, process)
    except Exception:
        process.kill()
        raise
    return process


def start_app(
    java_bin: str,
    jar: Path,
    port: int,
    postgres_port: int,
    log_path: Path,
    mode: str,
    extra_env=None,
) -> subprocess.Popen:
    env = os.environ.copy()
    env.update(
        {
            "SERVER_PORT": str(port),
            "SPRING_DATASOURCE_URL": f"jdbc:postgresql://127.0.0.1:{postgres_port}/{DB_NAME}",
            "SPRING_DATASOURCE_USERNAME": DB_USER,
            "SPRING_DATASOURCE_PASSWORD": DB_PASSWORD,
            "MESSAGERELAY_MODE": mode,
            "MESSAGERELAY_CARRIER_ENABLED": "false",
            "MESSAGERELAY_RATELIMIT_CAPACITY": "100000",
            "MESSAGERELAY_RATELIMIT_REFILLPERSECOND": "100000",
        }
    )
    env.update(extra_env or {})
    log_path.parent.mkdir(parents=True, exist_ok=True)
    log_file = log_path.open("ab")
    process = subprocess.Popen(
        [java_bin, "-jar", str(jar)],
        cwd=ROOT,
        env=env,
        stdout=log_file,
        stderr=subprocess.STDOUT,
    )
    process._message_relay_log_file = log_file
    try:
        wait_http(f"http://127.0.0.1:{port}/admin/outbox-stats", 20, process)
    except Exception:
        stop_app(process)
        raise
    return process


def stop_app(process: subprocess.Popen, graceful=True) -> None:
    if process.poll() is None:
        if graceful:
            process.terminate()
            try:
                process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=3)
        else:
            process.kill()
            process.wait(timeout=3)
    log_file = getattr(process, "_message_relay_log_file", None)
    if log_file is not None:
        log_file.close()


def create_account(api_base: str, name: str) -> str:
    status, body = request_json("POST", api_base + "/accounts", {"name": name})
    if status != 201:
        raise RuntimeError(f"create account failed with {status}: {body}")
    return body["id"]


def create_endpoint(api_base: str, account_id: str, url: str, secret: str) -> str:
    status, body = request_json(
        "POST",
        f"{api_base}/accounts/{account_id}/webhook-endpoints",
        {"url": url, "secret": secret},
    )
    if status != 201:
        raise RuntimeError(f"create endpoint failed with {status}: {body}")
    return body["id"]


def post_message(api_base: str, account_id: str, key: str, recipient="+15550001001", body="hello"):
    return request_json(
        "POST",
        api_base + "/messages",
        {"accountId": account_id, "recipient": recipient, "body": body},
        headers={"Idempotency-Key": key},
        timeout=5,
    )


def outbox_stats(api_base: str) -> dict:
    status, body = request_json("GET", api_base + "/admin/outbox-stats")
    if status != 200:
        raise RuntimeError(f"stats failed with {status}: {body}")
    return body


def wait_for_outbox_drain(api_base: str, timeout_seconds: float) -> dict:
    deadline = time.monotonic() + timeout_seconds
    last = None
    while time.monotonic() < deadline:
        last = outbox_stats(api_base)
        if last["pending"] == 0 and last["processing"] == 0 and last.get("published", 0) == 0:
            return last
        time.sleep(0.2)
    raise TimeoutError(f"outbox did not drain; final stats {last}")


def read_jsonl(path: Path) -> list[dict]:
    if not path.exists():
        return []
    rows = []
    with path.open(encoding="utf-8") as file:
        for line in file:
            line = line.strip()
            if line:
                rows.append(json.loads(line))
    return rows


def parse_iso8601(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def nearest_rank_percentile(values: list[float], percentile: float) -> float | None:
    if not values:
        return None
    ordered = sorted(values)
    index = max(0, min(len(ordered) - 1, int((percentile / 100.0) * len(ordered) + 0.999999) - 1))
    return ordered[index]


def hardware_context(java_bin: str) -> dict:
    cpu_model = "unknown"
    memory_total_kib = None
    try:
        with open("/proc/cpuinfo", encoding="utf-8") as file:
            for line in file:
                if line.startswith("model name"):
                    cpu_model = line.split(":", 1)[1].strip()
                    break
        with open("/proc/meminfo", encoding="utf-8") as file:
            for line in file:
                if line.startswith("MemTotal"):
                    memory_total_kib = int(line.split()[1])
                    break
    except OSError:
        pass
    java_version = subprocess.run(
        [java_bin, "-version"], stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True
    ).stdout.splitlines()[0]
    docker_version = subprocess.run(
        ["docker", "version", "--format", "{{.Server.Version}}"],
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
        text=True,
    ).stdout.strip()
    return {
        "capturedAt": datetime.now(timezone.utc).isoformat(),
        "outboxTransport": os.environ.get("MESSAGERELAY_OUTBOX_TRANSPORT", "database"),
        "sqsSettings": {
            key.removeprefix("MESSAGERELAY_OUTBOX_SQS_"): value
            for key, value in sorted(os.environ.items())
            # The queue URL carries the account ID; the queue name is enough to identify it.
            if key.startswith("MESSAGERELAY_OUTBOX_SQS_") and key != "MESSAGERELAY_OUTBOX_SQS_QUEUEURL"
        },
        "sqsQueueName": os.environ.get("MESSAGERELAY_OUTBOX_SQS_QUEUEURL", "").rsplit("/", 1)[-1] or None,
        "ec2": ec2_context(),
        "os": f"{platform.system()} {platform.release()}",
        "machine": platform.machine(),
        "cpuModel": cpu_model,
        "logicalCores": os.cpu_count(),
        "memoryTotalKiB": memory_total_kib,
        "loadAverage1m": os.getloadavg()[0],
        "javaVersion": java_version,
        "dockerServerVersion": docker_version,
        "gitCommit": subprocess.run(
            ["git", "rev-parse", "HEAD"], cwd=ROOT, stdout=subprocess.PIPE, text=True
        ).stdout.strip(),
    }


def ec2_context() -> dict | None:
    """Instance identity from IMDSv2 when MESSAGE_RELAY_EC2=1; None elsewhere."""
    if os.environ.get("MESSAGE_RELAY_EC2") != "1":
        return None
    base = "http://169.254.169.254/latest"
    token_request = Request(
        base + "/api/token",
        method="PUT",
        headers={"X-aws-ec2-metadata-token-ttl-seconds": "300"},
    )
    with urlopen(token_request, timeout=2) as response:
        token = response.read().decode()

    def metadata(path: str) -> str:
        with urlopen(Request(base + "/meta-data/" + path, headers={"X-aws-ec2-metadata-token": token}), timeout=2) as response:
            return response.read().decode()

    return {
        "region": metadata("placement/region"),
        "availabilityZone": metadata("placement/availability-zone"),
        "instanceType": metadata("instance-type"),
        "amiId": metadata("ami-id"),
    }


def sha256_file(path: Path) -> str:
    import hashlib

    digest = hashlib.sha256()
    with path.open("rb") as file:
        for chunk in iter(lambda: file.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def write_result(filename: str, payload: dict) -> Path:
    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    path = RESULTS_DIR / filename
    path.write_text(json.dumps(payload, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    return path
