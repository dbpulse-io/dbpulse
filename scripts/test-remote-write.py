#!/usr/bin/env python3
"""Run dbpulse against isolated, pinned Prometheus Remote Write receivers."""

import argparse
from base64 import b64encode
from contextlib import ExitStack
from http.server import BaseHTTPRequestHandler
import json
import os
from pathlib import Path
from queue import Empty, Queue
import ssl
import struct
import subprocess
import tempfile
import threading
import time
from urllib.parse import urlencode
import uuid
import zlib

from remote_write_benchmark import benchmark
from remote_write_fixture import (
    ENGINE, LAST_SUCCESS, PENDING, QUEUE_AVAILABLE, RETRY_NOT_BEFORE,
    SUCCESSFUL_CHECKS, backend, command, container, fetch, metrics_at, port,
    process_usage, queued, remote_write_args, samples, serve_http, stop, unblocked_receiver, victoria_paths,
    wait_until,
)


INSTANCE = "remote-write-test"
SELECTOR = f'dbpulse_pulse{{instance="{INSTANCE}",client_id="test-client"}}'


def test(binary, mode):
    prefix = f"dbpulse-rw-{uuid.uuid4().hex[:12]}"
    with tempfile.TemporaryDirectory(prefix=prefix) as root, ExitStack() as stack:
        scratch = Path(root)
        storage = scratch / "spool"
        valkey = container(stack, prefix + "-db", "docker.io/valkey/valkey:9.2.2", 6379)
        write_port, write_path, read_port, read_path, headers = backend(stack, prefix, mode, scratch)
        local_port = port()
        url, ready = unblocked_receiver(stack, f"http://127.0.0.1:{write_port}{write_path}")
        env = {name: value for name, value in os.environ.items() if not name.startswith("DBPULSE_")}
        args = [binary, *remote_write_args(valkey, local_port, url, storage, INSTANCE),
                "--client-id", "test-client"]
        if headers:
            header_file = scratch / "headers"
            header_file.write_text("".join(f"{k}: {v}\n" for k, v in headers.items()))
            args.extend(("--headers-file", str(header_file)))
        read_url = f"http://127.0.0.1:{read_port}{read_path}"

        def valid_sample(when):
            return any(entry["value"][1] == "1" for entry in samples(read_url, SELECTOR, when, headers))

        histogram = ('dbpulse_operation_duration_seconds_bucket'
                     f'{{instance="{INSTANCE}",operation="connect",le="+Inf"}}')

        with subprocess.Popen(args, env=env, stdout=subprocess.DEVNULL) as process:
            try:
                leftovers = wait_until("undelivered durable snapshots", lambda:
                    queued(storage) if len(queued(storage)) >= 3 else None)
                wait_until("local successful database probe", lambda:
                    "\ndbpulse_pulse 1\n" in fetch(f"http://127.0.0.1:{local_port}/metrics"))
                before_restart = time.time()
            finally:
                stop(process, crash=True)

        ready.set()
        with subprocess.Popen(args, env=env, stdout=subprocess.DEVNULL) as process:
            try:
                wait_until(f"stored {mode} sample from before restart",
                           lambda: valid_sample(before_restart), timeout=100)
                wait_until("stored classic histogram from before restart",
                           lambda: any(float(entry["value"][1]) > 0
                                       for entry in samples(read_url, histogram, before_restart, headers)))
                wait_until("reclaimed replayed segments", lambda: not any(path.exists() for path in leftovers))
            finally:
                stop(process)
        print(f"{mode}: push, query, pull endpoint, crash replay and SIGTERM checked", flush=True)
        if mode == "victoriametrics":
            verify_tenant_isolation(binary, scratch, valkey, write_port, read_port, env, stack)
            direct = f"http://127.0.0.1:{write_port}{write_path}"
            verify_oauth_suspension(binary, scratch, valkey, direct, read_url, env, stack)


def verify_tenant_isolation(binary, scratch, valkey, write_port, read_port, env, stack):
    selector = 'dbpulse_pulse{instance="tenant-replay",client_id="shared-label"}'
    for tenant, other in ((42, 43), (43, 42)):
        write_path, read_path = victoria_paths(tenant)
        _, other_path = victoria_paths(other)
        url, ready = unblocked_receiver(stack, f"http://127.0.0.1:{write_port}{write_path}")
        spool = scratch / f"tenant-{tenant}"
        listen = port()
        args = [binary, *remote_write_args(valkey, listen, url, spool, "tenant-replay"),
                "--client-id", "shared-label"]
        with subprocess.Popen(args, env=env, stdout=subprocess.DEVNULL) as process:
            try:
                start = time.time()
                wait_until("successful tenant probes and queued samples", lambda:
                           metrics_at(listen).get(SUCCESSFUL_CHECKS, 0) >= 4 and len(queued(spool)) >= 4)
                cutoff = time.time()
            finally:
                stop(process, crash=True)

        query = f"count_over_time({selector}[{int(cutoff - start)}s])"
        tenant_url = f"http://127.0.0.1:{read_port}{read_path}"
        other_url = f"http://127.0.0.1:{read_port}{other_path}"
        ready.set()
        with subprocess.Popen(args, env=env, stdout=subprocess.DEVNULL) as process:
            try:
                wait_until(f"tenant {tenant} replayed samples from before its crash", lambda:
                           any(float(entry["value"][1]) >= 2
                               for entry in samples(tenant_url, query, cutoff)))
                assert not samples(other_url, query, cutoff), f"tenant {other} received tenant {tenant} samples"
            finally:
                stop(process)
    print("VictoriaMetrics: identical series stayed in their own tenants after replay", flush=True)


def expire_retry(spool):
    """Simulate elapsed wall time at a stopped process's retry checkpoint."""
    path = spool / "retry"
    magic = b"DBPULSE-RW1\n"
    content = path.read_bytes()
    start = len(magic)
    length, checksum = struct.unpack_from("<II", content, start)
    payload = content[start + 8:]
    assert content.startswith(magic) and len(payload) == length and zlib.crc32(payload) == checksum
    checkpoint = json.loads(payload)
    assert checkpoint["auth_backoff"] and checkpoint["not_before_ms"] > time.time() * 1000
    checkpoint["not_before_ms"] = 0
    payload = json.dumps(checkpoint, separators=(",", ":")).encode()
    path.write_bytes(magic + struct.pack("<II", len(payload), zlib.crc32(payload)) + payload)


def oauth_fixture_tls(scratch):
    root = scratch / "oauth-tls"
    root.mkdir()
    config = root / "openssl.cnf"
    config.write_text("[req]\ndistinguished_name = dn\n[dn]\n"
                      "[ca]\nbasicConstraints = critical,CA:TRUE\nkeyUsage = critical,keyCertSign\n"
                      "[server]\nbasicConstraints = critical,CA:FALSE\nextendedKeyUsage = serverAuth\n"
                      "subjectAltName = IP:127.0.0.1\n")
    commands = (
        ("req", "-x509", "-days", "2", "-newkey", "rsa:2048", "-nodes", "-subj", "/CN=dbpulse fixture CA",
         "-config", config.name, "-extensions", "ca", "-keyout", "ca.key", "-out", "ca.crt"),
        ("req", "-new", "-newkey", "rsa:2048", "-nodes", "-subj", "/CN=127.0.0.1",
         "-config", config.name, "-keyout", "server.key", "-out", "server.csr"),
        ("x509", "-req", "-days", "2", "-in", "server.csr", "-CA", "ca.crt", "-CAkey", "ca.key",
         "-CAcreateserial", "-extfile", config.name, "-extensions", "server", "-out", "server.crt"),
    )
    for args in commands:
        subprocess.run(["openssl", *args], cwd=root, check=True, capture_output=True)
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(root / "server.crt", root / "server.key")
    return context, root / "ca.crt"


def verify_oauth_suspension(binary, scratch, valkey, write_url, read_url, env, stack):
    restored = threading.Event()
    token_requests = Queue()
    writes = Queue()
    client_id = "suspended-client"
    secret = "oauth-suspension-fixture-secret"
    token = "oauth-suspension-fixture-token"
    credentials = b64encode(f"{client_id}:{secret}".encode()).decode()

    class TokenEndpoint(BaseHTTPRequestHandler):
        def log_message(self, *_args):
            pass

        def do_POST(self):
            form = self.rfile.read(int(self.headers["Content-Length"]))
            if self.headers.get("Authorization") != f"Basic {credentials}" or form != b"grant_type=client_credentials":
                token_requests.put(None)
                self.send_error(400)
                return
            enabled = restored.is_set()
            token_requests.put(enabled)
            response = {"access_token": token, "token_type": "Bearer"} if enabled else {"error": "invalid_client"}
            body = json.dumps(response).encode()
            self.send_response(200 if enabled else 403)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

    def record_write(headers):
        authorized = headers.get("Authorization") == f"Bearer {token}"
        writes.put((time.monotonic(), authorized))
        return None if authorized else (403, None)

    tls, ca = oauth_fixture_tls(scratch)
    token_url = serve_http(stack, TokenEndpoint, tls) + "/token"
    url, _ = unblocked_receiver(stack, write_url, record_write)
    spool = scratch / "oauth-suspension"
    listen = port()
    quota = 128 * 1024
    quota_drops = 'dbpulse_remote_write_dropped_samples_total{reason="quota"}'
    log = scratch / "oauth-suspension.log"
    args = [binary, *remote_write_args(valkey, listen, url, spool, "oauth-suspension"),
            "--queue-max-bytes", str(quota), "--requests-per-second", "2",
            "--oauth-token-url", token_url, "--oauth-ca-file", str(ca), "--oauth-client-id", client_id]
    env = {**env, "DBPULSE_REMOTE_WRITE_OAUTH_CLIENT_SECRET": secret}

    with log.open("w") as errors:
        for attempt, minimum_delay in enumerate((300, 600)):
            with subprocess.Popen(args, env=env, stdout=subprocess.DEVNULL, stderr=errors) as process:
                try:
                    wait_until("a queued snapshot during OAuth suspension", lambda:
                               metrics_at(listen).get(PENDING, 0) > 0, timeout=20)
                    assert token_requests.get(timeout=20) is False
                    deadline = wait_until("durable OAuth denial cooldown", lambda:
                                          value if (value := metrics_at(listen).get(RETRY_NOT_BEFORE, 0))
                                          >= time.time() + minimum_delay - 3 else None)
                finally:
                    stop(process, crash=True)

            with subprocess.Popen(args, env=env, stdout=subprocess.DEVNULL, stderr=errors) as process:
                try:
                    wait_until("probes continue during restored OAuth cooldown", lambda:
                               metrics_at(listen).get(SUCCESSFUL_CHECKS, 0) >= 3)
                    assert metrics_at(listen)[RETRY_NOT_BEFORE] == deadline
                    if attempt == 0:
                        wait_until("suspended OAuth queue reaches its quota", lambda:
                                   metrics_at(listen).get(quota_drops, 0) > 0)
                    assert token_requests.empty() and writes.empty(), "restart bypassed OAuth suspension"
                    assert metrics_at(listen)[PENDING] > 0
                finally:
                    stop(process, crash=True)
            assert sum(path.stat().st_size for path in spool.iterdir() if path.is_file()) <= quota
            expire_retry(spool)

        before_restart = time.time()
        restored.set()
        with subprocess.Popen(args, env=env, stdout=subprocess.DEVNULL, stderr=errors) as process:
            try:
                assert token_requests.get(timeout=20) is True
                first, second, third = (writes.get(timeout=20) for _ in range(3))
                assert all(authorized for _, authorized in (first, second, third))
                assert min(second[0] - first[0], third[0] - second[0]) >= 0.45, "replay exceeded the configured rate"
                selector = 'dbpulse_pulse{instance="oauth-suspension"}'
                wait_until("OAuth recovery delivered samples captured before restart", lambda:
                           any(entry["value"][1] == "1" for entry in samples(read_url, selector, before_restart)))
                assert token_requests.empty(), "sender did not reuse the restored token"
            finally:
                stop(process)
    traces = log.read_text()
    assert secret not in traces and token not in traces
    print("OAuth denial cooldowns survived SIGKILL; probes, bounded queue and paced replay checked", flush=True)


def write_secret(path, text):
    staged = path.with_suffix(".new")
    staged.write_text(text)
    staged.replace(path)


def verify_restart_cooldown(binary, scratch, valkey, write_url, env, stack):
    arrivals = Queue()
    first_request = threading.Event()
    release_response = threading.Event()
    hold_retry = threading.Event()
    release_retry = threading.Event()
    resume = threading.Event()

    def reject(_headers):
        hold = hold_retry.is_set()
        arrivals.put((time.monotonic(), time.time()))
        if not first_request.is_set():
            first_request.set()
            release_response.wait(timeout=20)
            return None, None
        if hold:
            release_retry.wait(timeout=20)
            return None, None
        return None if resume.is_set() else (429, 12)

    def during_cooldown():
        try:
            arrivals.get(timeout=3)
        except Empty:
            return
        raise AssertionError("restart sent a request before the cooldown expired")

    url, _ = unblocked_receiver(stack, write_url, reject)
    spool = scratch / "restart-cooldown"
    listen = port()
    args = [binary, *remote_write_args(valkey, listen, url, spool, "restart-cooldown")]

    # Kill dbpulse while the receiver is still holding the first response.
    with subprocess.Popen(args, env=env, stdout=subprocess.DEVNULL) as process:
        try:
            first, _ = arrivals.get(timeout=20)
        finally:
            stop(process, crash=True)
            release_response.set()

    with subprocess.Popen(args, env=env, stdout=subprocess.DEVNULL) as process:
        try:
            during_cooldown()
            second, throttled_at = arrivals.get(timeout=20)
            assert second - first >= 9.8, "restart bypassed the pre-send crash guard"
            wait_until("durable Retry-After deadline", lambda:
                       metrics_at(listen).get(RETRY_NOT_BEFORE, 0) >= int(throttled_at) + 12)
        finally:
            stop(process, crash=True)

    with subprocess.Popen(args, env=env, stdout=subprocess.DEVNULL) as process:
        try:
            during_cooldown()
            third, _ = arrivals.get(timeout=20)
            assert third - second >= 11.8, "restart bypassed Retry-After"
            # Let the same process retry after the deadline, then kill it
            # before it receives the result of that retry.
            hold_retry.set()
            retry, _ = arrivals.get(timeout=20)
            assert retry - third >= 11.8, "running sender bypassed Retry-After"
        finally:
            stop(process, crash=True)
            release_retry.set()

    hold_retry.clear()
    resume.set()
    with subprocess.Popen(args, env=env, stdout=subprocess.DEVNULL) as process:
        try:
            during_cooldown()
            resumed, _ = arrivals.get(timeout=20)
            assert resumed - retry >= 9.8, "restart bypassed the in-flight retry crash guard"
            wait_until("delivery after restart cooldown", lambda: metrics_at(listen).get(LAST_SUCCESS, 0) > 0)
        finally:
            stop(process)
    print("First-send guard, in-flight retry guard and Retry-After survived SIGKILL and restart", flush=True)


def verify_outage(binary, scratch, valkey, write_url, read_url, env, stack, seconds):
    requests = Queue()
    accepting = threading.Event()
    disconnected = threading.Event()
    wrong_token = "fixture-rejected-bearer"
    right_token = "fixture-rotated-bearer"

    def reject(headers):
        if headers.get("Authorization") != f"Bearer {right_token}":
            requests.put((401, time.monotonic()))
            return 401, None
        if accepting.is_set():
            return None
        if disconnected.is_set():
            return None, None
        requests.put((429, time.monotonic()))
        return 429, 3

    url, _ = unblocked_receiver(stack, write_url, reject)
    spool = scratch / "fault-spool"
    token = scratch / "bearer"
    write_secret(token, wrong_token)
    log = scratch / "fault-log"
    listen = port()
    quota = 256 * 1024
    args = [binary, *remote_write_args(valkey, listen, url, spool, "fault-test"),
            "--bearer-token-file", str(token)]

    with log.open("w") as errors, subprocess.Popen(
        [*args, "--queue-max-bytes", str(quota)],
        env=env, stdout=subprocess.DEVNULL, stderr=errors,
    ) as process:
        try:
            status, _ = requests.get(timeout=20)
            assert status == 401
            checks = wait_until("initial database probe", lambda: metrics_at(listen).get(SUCCESSFUL_CHECKS))
            wait_until("continued probes after a rejected credential", lambda:
                       metrics_at(listen).get(SUCCESSFUL_CHECKS, 0) >= checks + 3)
            assert requests.empty(), "sender resubmitted rejected credentials"
            status_metrics = metrics_at(listen)
            assert status_metrics[PENDING] > 0
            assert status_metrics[RETRY_NOT_BEFORE] > time.time() + 285
            write_secret(token, right_token)

            status, first = requests.get(timeout=15)
            assert status == 429
            status, second = requests.get(timeout=15)
            assert status == 429 and second - first >= 2.9, "sender ignored the 429 Retry-After"
            disconnected.set()
            checks = metrics_at(listen)[SUCCESSFUL_CHECKS]
            initial_cpu, initial_rss, initial_written = process_usage(process.pid)
            deadline = time.monotonic() + seconds
            while time.monotonic() < deadline:
                assert process.poll() is None, "monitor stopped during receiver outage"
                assert metrics_at(listen)["dbpulse_remote_write_queue_bytes"] <= quota
                time.sleep(0.5)
            stats = metrics_at(listen)
            assert stats[SUCCESSFUL_CHECKS] >= checks + seconds - 3, "probes stalled during receiver outage"
            assert stats['dbpulse_remote_write_dropped_samples_total{reason="quota"}'] > 0
            assert stats['dbpulse_remote_write_failures_total{reason="transport"}'] > 0
            assert stats["dbpulse_remote_write_oldest_pending_age_seconds"] > 0
            cpu, peak_rss, written = process_usage(process.pid)
            assert peak_rss - initial_rss <= 8192, "RSS grew excessively during quota eviction"
            before_restart = time.time()
            print(f"{seconds}s receiver disconnect: {stats[SUCCESSFUL_CHECKS] - checks:.0f} successful probes, "
                  f"{stats['dbpulse_remote_write_queue_bytes']:.0f} queued bytes, "
                  f"{cpu - initial_cpu:.3f}s CPU, {peak_rss / 1024:.2f} MiB peak RSS, "
                  f"{(written - initial_written) / 1024:.0f} KiB written", flush=True)
        finally:
            stop(process, crash=True)

    assert sum(path.stat().st_size for path in spool.iterdir() if path.is_file()) <= quota
    corrupted = queued(spool)[0]
    with corrupted.open("r+b") as file:
        file.seek(-1, os.SEEK_END)
        last = file.read(1)
        file.seek(-1, os.SEEK_END)
        file.write(bytes([last[0] ^ 1]))
        file.flush()
        os.fsync(file.fileno())
    accepting.set()
    query = urlencode({"query": 'dbpulse_pulse{instance="fault-test"}', "time": before_restart})
    with log.open("a") as errors, subprocess.Popen(
        args, env=env, stdout=subprocess.DEVNULL, stderr=errors,
    ) as process:
        try:
            wait_until("corrupt segment accounted", lambda:
                       metrics_at(listen).get('dbpulse_remote_write_dropped_samples_total{reason="corrupt"}', 0) > 0)
            wait_until("retained snapshot from before the crash", lambda:
                       any(result["value"][1] == "1" for result in
                           json.loads(fetch(f"{read_url}?{query}"))["data"]["result"]))
        finally:
            stop(process)
    traces = log.read_text()
    assert wrong_token not in traces and right_token not in traces
    print("401 pause, secret rotation, 429 Retry-After, quota, checksum discard and crash replay checked", flush=True)


def verify_disk_exhaustion(binary, name, valkey, url, stack):
    listen = port()
    args = remote_write_args(valkey, listen, url, "/spool", "disk-fault")
    command("run", "-d", "--name", name, "--network", "host", "--cap-drop=ALL",
            "--tmpfs", "/spool:rw,size=512k,mode=0700",
            "-v", f"{binary}:/dbpulse:ro,Z", "--entrypoint=/dbpulse",
            "docker.io/library/alpine:3.23", *args, stdout=subprocess.DEVNULL)
    stack.callback(command, "rm", "-f", name, stdout=subprocess.DEVNULL)

    def caught_disk_fault(start):
        samples = metrics_at(listen)
        return samples if samples.get(QUEUE_AVAILABLE) == 0 and samples[SUCCESSFUL_CHECKS] >= start + 3 else None

    def caught_disk_recovery(previous):
        samples = metrics_at(listen)
        return samples[LAST_SUCCESS] > previous and samples[QUEUE_AVAILABLE] == 1

    wait_until("initial durable send on the bounded tmpfs", lambda:
               (samples := metrics_at(listen)).get(LAST_SUCCESS, 0) > 0 and samples[PENDING] == 0)
    starting = metrics_at(listen)
    fill = subprocess.run([ENGINE, "exec", name, "dd", "if=/dev/zero", "of=/spool/fill",
                           "bs=4096", "count=256"], capture_output=True, text=True)
    assert fill.returncode and "No space left on device" in fill.stderr, fill.stderr
    wait_until("database probes during ENOSPC", lambda: caught_disk_fault(starting[SUCCESSFUL_CHECKS]))
    wait_until("disk sample loss reported", lambda:
               metrics_at(listen).get('dbpulse_remote_write_dropped_samples_total{reason="disk"}', 0) > 0)
    command("exec", name, "rm", "/spool/fill")
    wait_until("delivery after freeing disk space", lambda: caught_disk_recovery(starting[LAST_SUCCESS]))

    starting = metrics_at(listen)
    command("exec", name, "chmod", "0500", "/spool")
    wait_until("database probes during EACCES", lambda: caught_disk_fault(starting[SUCCESSFUL_CHECKS]))
    command("exec", name, "chmod", "0700", "/spool")
    wait_until("delivery after restoring permission", lambda: caught_disk_recovery(starting[LAST_SUCCESS]))
    logs = command("logs", name, capture_output=True).stderr
    assert "No space left on device" in logs and "Permission denied" in logs, logs
    print("Real ENOSPC and EACCES checked on a disposable tmpfs, probes continued and delivery recovered", flush=True)


def test_faults(binary, seconds):
    prefix = f"dbpulse-rw-faults-{uuid.uuid4().hex[:12]}"
    with tempfile.TemporaryDirectory(prefix=prefix) as root, ExitStack() as stack:
        scratch = Path(root)
        valkey = container(stack, prefix + "-db", "docker.io/valkey/valkey:9.2.2", 6379)
        write, write_path, read, read_path, _ = backend(stack, prefix, "prometheus", scratch)
        write_url = f"http://127.0.0.1:{write}{write_path}"
        read_url = f"http://127.0.0.1:{read}{read_path}"
        env = {name: value for name, value in os.environ.items() if not name.startswith("DBPULSE_")}
        verify_restart_cooldown(binary, scratch, valkey, write_url, env, stack)
        verify_outage(binary, scratch, valkey, write_url, read_url, env, stack, seconds)
        verify_disk_exhaustion(binary, prefix + "-disk", valkey, write_url, stack)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary")
    parser.add_argument("receivers", nargs="*", default=["prometheus", "victoriametrics", "cortex"])
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--benchmark-seconds", type=float)
    mode.add_argument("--fault-seconds", type=int)
    parser.add_argument("--outage-seconds", type=int,
                        help="seconds per outage in benchmark mode (default: 900)")
    args = parser.parse_args()
    if args.outage_seconds is not None and args.benchmark_seconds is None:
        parser.error("--outage-seconds requires --benchmark-seconds")
    if args.fault_seconds is not None:
        if args.fault_seconds < 30:
            parser.error("fault test needs at least 30 seconds of receiver throttling")
        test_faults(str(Path(args.binary).resolve()), args.fault_seconds)
        return
    if args.benchmark_seconds is not None:
        if args.benchmark_seconds < 31:
            parser.error("benchmark needs at least 31 seconds per mode")
        outage = 900 if args.outage_seconds is None else args.outage_seconds
        if outage < 30:
            parser.error("benchmark needs at least 30 seconds per outage")
        benchmark(str(Path(args.binary).resolve()), args.benchmark_seconds, outage)
        return
    for receiver in args.receivers:
        if receiver not in {"prometheus", "victoriametrics", "cortex"}:
            parser.error(f"unknown receiver {receiver}")
        test(str(Path(args.binary).resolve()), receiver)


if __name__ == "__main__":
    main()
