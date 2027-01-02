#!/usr/bin/env python3
"""Run dbpulse against isolated, pinned Prometheus Remote Write receivers."""

import argparse
from contextlib import ExitStack
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
from queue import Empty, Queue
import socket
import subprocess
import tempfile
import threading
import time
from urllib.parse import urlencode, urlparse
from urllib.error import HTTPError
from urllib.request import Request, urlopen
import uuid


ENGINE = os.environ.get("CONTAINER_ENGINE", "podman")
VM = "docker.io/victoriametrics"
VM_VERSION = "v1.159.0-cluster"
INSTANCE = "remote-write-test"
SELECTOR = f'dbpulse_pulse{{instance="{INSTANCE}",client_id="test-client"}}'


def command(*args, **kwargs):
    return subprocess.run([ENGINE, *args], check=True, text=True, **kwargs)


def wait_until(description, read, timeout=60):
    end = time.monotonic() + timeout
    last_error = None
    while time.monotonic() < end:
        try:
            value = read()
            if value:
                return value
        except (OSError, ValueError) as error:
            last_error = error
        time.sleep(0.15)
    raise RuntimeError(f"Timed out waiting for {description}") from last_error


def fetch(url, headers=None):
    with urlopen(Request(url, headers=headers or {}), timeout=2) as response:
        return response.read().decode()


def port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def container(stack, name, image, listen, *arguments, network=None, mount=None):
    flags = ["-d", "--name", name, "--pull=missing"]
    if network:
        flags.extend(("--network", network))
    if mount:
        flags.extend(("-v", mount))
    if listen:
        flags.extend(("-p", f"127.0.0.1::{listen}/tcp"))
    command("run", *flags, image, *arguments, stdout=subprocess.DEVNULL)
    stack.callback(command, "rm", "-f", "-t", "1", name, stdout=subprocess.DEVNULL)
    if not listen:
        return None
    published = command("port", name, f"{listen}/tcp", capture_output=True).stdout.strip()
    return int(published.rsplit(":", 1)[1])


def backend(stack, prefix, mode, temporary):
    if mode == "prometheus":
        config = temporary / "prometheus.yml"
        config.write_text("scrape_configs: []\n")
        listen = container(
            stack, prefix, "docker.io/prom/prometheus:v3.17.0", 9090,
            "--web.enable-remote-write-receiver", "--config.file=/etc/prometheus.yml",
            mount=f"{config}:/etc/prometheus.yml:ro,Z",
        )
        return listen, "/api/v1/write", listen, "/api/v1/query", {}
    if mode == "victoriametrics":
        network = prefix + "-net"
        command("network", "create", network, stdout=subprocess.DEVNULL)
        stack.callback(command, "network", "rm", network, stdout=subprocess.DEVNULL)
        storage = prefix + "-storage"
        container(stack, storage, f"{VM}/vmstorage:{VM_VERSION}", None, network=network)
        write = container(
            stack, prefix + "-insert", f"{VM}/vminsert:{VM_VERSION}", 8480,
            f"-storageNode={storage}:8400", network=network,
        )
        read = container(
            stack, prefix + "-select", f"{VM}/vmselect:{VM_VERSION}", 8481,
            f"-storageNode={storage}:8401", "-search.latencyOffset=0s", network=network,
        )
        base = "/prometheus/api/v1"
        return write, f"/insert/42{base}/write", read, f"/select/42{base}/query", {}
    listen = container(
        stack, prefix, "quay.io/cortexproject/cortex:v1.22.0", 9009,
        "-target=distributor,ingester,querier,store-gateway", "-server.http-listen-port=9009", "-blocks-storage.backend=filesystem",
        "-blocks-storage.filesystem.dir=/tmp/blocks", "-blocks-storage.tsdb.dir=/tmp/tsdb",
        "-blocks-storage.bucket-store.sync-dir=/tmp/tsdb-sync",
        "-ring.store=inmemory", "-distributor.replication-factor=1",
        "-limits.query-store-after=1h", "-querier.store-gateway-addresses=127.0.0.1:9095",
    )
    return listen, "/api/v1/push", listen, "/prometheus/api/v1/query", {"X-Scope-OrgID": "test-client"}


def unblocked_receiver(stack, url, reject=None):
    """Return a loopback route that can reject or forward the same POST."""
    ready = threading.Event()

    class Proxy(BaseHTTPRequestHandler):
        def log_message(self, *_args):
            pass

        def do_POST(self):
            data = self.rfile.read(int(self.headers["Content-Length"]))
            refusal = reject(self.headers) if reject else (None if ready.is_set() else (503, 1))
            if refusal:
                status, delay = refusal
                if status is None:
                    self.close_connection = True
                    return
                self.send_response(status)
                if delay is not None:
                    self.send_header("Retry-After", str(delay))
                self.end_headers()
                return
            request = Request(url, data=data, headers={
                name: value for name, value in self.headers.items()
                if name.lower() not in {"host", "connection", "content-length"}
            })
            try:
                with urlopen(request, timeout=4) as response:
                    status = response.status
            except HTTPError as error:
                status = error.code
            except OSError:
                status = 503
            self.send_response(status)
            self.end_headers()

    server = ThreadingHTTPServer(("127.0.0.1", 0), Proxy)
    worker = threading.Thread(target=server.serve_forever, daemon=True)
    worker.start()
    stack.callback(server.server_close)
    stack.callback(server.shutdown)
    return f"http://127.0.0.1:{server.server_port}{urlparse(url).path}", ready


def queued(root):
    return sorted(root.glob("*.batch"))

def stop(process, *, crash=False):
    if process.poll() is None:
        if crash:
            process.kill()
        else:
            process.terminate()
        try:
            process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()
            raise
    if not crash and process.returncode:
        raise RuntimeError(f"dbpulse exited with status {process.returncode}")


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
        args = [
            binary, "--dsn", f"valkey://tcp(127.0.0.1:{valkey})/0",
            "--listen", "127.0.0.1", "--port", str(local_port), "--interval", "1",
            "--remote-write-url", url, "--remote-write-instance", INSTANCE,
            "--remote-write-client-id", "test-client", "--remote-write-queue-dir", str(storage),
        ]
        if headers:
            header_file = scratch / "headers"
            header_file.write_text("".join(f"{k}: {v}\n" for k, v in headers.items()))
            args.extend(("--remote-write-headers-file", str(header_file)))
        def samples(query, when):
            params = urlencode({"query": query, "time": when})
            body = json.loads(fetch(f"http://127.0.0.1:{read_port}{read_path}?{params}", headers))
            return body["data"]["result"]

        def valid_sample(when):
            return any(entry["value"][1] == "1" for entry in samples(SELECTOR, when))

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
                                       for entry in samples(histogram, before_restart)))
                wait_until("reclaimed replayed segments", lambda: not any(path.exists() for path in leftovers))
            finally:
                stop(process)
        print(f"{mode}: push, query, pull endpoint, crash replay and SIGTERM checked", flush=True)


def process_usage(pid):
    proc = Path(f"/proc/{pid}")
    fields = (proc / "stat").read_text().rsplit(")", 1)[1].split()
    cpu = (int(fields[11]) + int(fields[12])) / os.sysconf("SC_CLK_TCK")
    peak = next(int(row.split()[1]) for row in (proc / "status").read_text().splitlines()
                if row.startswith("VmHWM:"))
    written = next(int(row.split()[1]) for row in (proc / "io").read_text().splitlines()
                   if row.startswith("write_bytes:"))
    return cpu, peak, written


SUCCESSFUL_CHECKS = 'dbpulse_iterations_total{database="valkey",status="success"}'
PENDING = "dbpulse_remote_write_pending_samples"
QUEUE_AVAILABLE = "dbpulse_remote_write_queue_available"
LAST_SUCCESS = "dbpulse_remote_write_last_success_timestamp_seconds"
RETRY_NOT_BEFORE = "dbpulse_remote_write_retry_not_before_timestamp_seconds"


def metrics_at(listen):
    samples = {}
    for line in fetch(f"http://127.0.0.1:{listen}/metrics").splitlines():
        if line and not line.startswith("#"):
            metric, value = line.rsplit(maxsplit=1)
            samples[metric] = float(value)
    return samples


def remote_write_args(valkey, listen, url, spool, instance):
    return [
        "--dsn", f"valkey://tcp(127.0.0.1:{valkey})/0",
        "--listen", "127.0.0.1", "--port", str(listen), "--interval", "1",
        "--remote-write-url", url, "--remote-write-instance", instance,
        "--remote-write-queue-dir", str(spool),
    ]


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
            "--remote-write-bearer-token-file", str(token)]

    with log.open("w") as errors, subprocess.Popen(
        [*args, "--remote-write-queue-max-bytes", str(quota)],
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
    stack.callback(command, "rm", "-f", "-t", "1", name, stdout=subprocess.DEVNULL)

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


def add_vmagent(stack, root, listen, write_url, name):
    config = root / "vmagent.yml"
    config.write_text(
        f"global:\n  scrape_interval: 30s\nscrape_configs:\n"
        f"  - job_name: dbpulse\n    static_configs:\n"
        f"      - targets: ['127.0.0.1:{listen}']\n"
    )
    command(
        "run", "-d", "--name", name, "--network", "host", "-e", "GOMAXPROCS=1",
        "-v", f"{config}:/etc/vmagent.yml:ro,Z",
        "docker.io/victoriametrics/vmagent:v1.159.0",
        f"-httpListenAddr=127.0.0.1:{port()}", "-promscrape.config=/etc/vmagent.yml",
        f"-remoteWrite.url={write_url}", stdout=subprocess.DEVNULL,
    )
    stack.callback(command, "rm", "-f", "-t", "1", name, stdout=subprocess.DEVNULL)
    return int(command("inspect", "--format", "{{.State.Pid}}", name, capture_output=True).stdout)


def benchmark_replay(binary, scratch, valkey, write_url, env, stack):
    blocked_url, ready = unblocked_receiver(stack, write_url)
    listen = port()
    spool = scratch / "recovery"
    args = ["taskset", "-c", str(min(os.sched_getaffinity(0))), binary,
            "--dsn", f"valkey://tcp(127.0.0.1:{valkey})/0",
            "--listen", "127.0.0.1", "--port", str(listen), "--interval", "1",
            "--remote-write-url", blocked_url, "--remote-write-instance", "benchmark-recovery",
            "--remote-write-queue-dir", str(spool)]
    local = f"http://127.0.0.1:{listen}/metrics"
    with subprocess.Popen(args, env=env, stdout=subprocess.DEVNULL) as process:
        try:
            wait_until("benchmark recovery probe", lambda: "\ndbpulse_pulse 1\n" in fetch(local))
            before = process_usage(process.pid)
            started = time.monotonic()
            backlog = wait_until("12 queued snapshots", lambda: queued(spool) if len(queued(spool)) >= 12 else None)
            elapsed = time.monotonic() - started
            after = process_usage(process.pid)
            print(f"Outage at 1 s cadence: {len(backlog)} snapshots in {elapsed:.1f}s, "
                  f"{after[0] - before[0]:.3f}s CPU, {after[1] / 1024:.2f} MiB peak RSS, "
                  f"{(after[2] - before[2]) / 1024:.1f} KiB written", flush=True)
            ready.set()
            started = time.monotonic()
            wait_until("recovery backlog", lambda: not any(path.exists() for path in backlog))
            replay = time.monotonic() - started
            recovered = process_usage(process.pid)
            print(f"Replay: {len(backlog)} snapshots in {replay:.1f}s while sampling, "
                  f"{len(backlog) / replay:.2f} backlog snapshots/s, {recovered[0] - after[0]:.3f}s CPU, "
                  f"{recovered[1] / 1024:.2f} MiB peak RSS, {(recovered[2] - after[2]) / 1024:.1f} KiB written",
                  flush=True)
            if replay >= elapsed:
                raise RuntimeError("Replay did not drain faster than the capture rate")
        finally:
            stop(process)

def benchmark(binary, seconds):
    prefix = f"dbpulse-rw-bench-{uuid.uuid4().hex[:10]}"
    with tempfile.TemporaryDirectory(prefix=prefix) as root, ExitStack() as stack:
        scratch = Path(root)
        valkey = container(stack, prefix + "-db", "docker.io/valkey/valkey:9.2.2", 6379)
        write, path, _, _, _ = backend(stack, prefix, "prometheus", scratch)
        write_url = f"http://127.0.0.1:{write}{path}"
        env = {key: value for key, value in os.environ.items() if not key.startswith("DBPULSE_")}
        print(f"Healthy 30 s cadence, {seconds:g} s per mode")
        print("mode                 CPU (% of one core)  peak RSS (MiB)  written (KiB)  maximum probe gap (s)", flush=True)
        results = {}
        for mode in ("pull", "native", "vmagent"):
            listen = port()
            args = ["taskset", "-c", str(min(os.sched_getaffinity(0))), binary,
                    "--dsn", f"valkey://tcp(127.0.0.1:{valkey})/0",
                    "--listen", "127.0.0.1", "--port", str(listen)]
            if mode == "native":
                args.extend(("--remote-write-url", write_url, "--remote-write-instance", "benchmark",
                             "--remote-write-queue-dir", str(scratch / "spool")))
            metrics_url = f"http://127.0.0.1:{listen}/metrics"
            log = scratch / f"{mode}.log"
            with log.open("w") as output, subprocess.Popen(args, env=env, stdout=output) as process, ExitStack() as agent:
                try:
                    wait_until("benchmark probe", lambda: "\ndbpulse_pulse 1\n" in fetch(metrics_url))
                    pids = [process.pid]
                    if mode == "vmagent":
                        pids.append(add_vmagent(agent, scratch, listen, write_url, prefix + "-agent"))
                    before = [process_usage(pid) for pid in pids]
                    started = time.monotonic()
                    next_scrape = started
                    while time.monotonic() - started < seconds:
                        now = time.monotonic()
                        if mode == "pull" and now >= next_scrape:
                            fetch(metrics_url)
                            next_scrape += 30
                        time.sleep(min(1, max(0, started + seconds - now)))
                    elapsed = time.monotonic() - started
                    after = [process_usage(pid) for pid in pids]
                    cpu = sum(end[0] - start[0] for start, end in zip(before, after)) / elapsed * 100
                    rss = sum(end[1] for end in after) / 1024
                    writes = sum(end[2] - start[2] for start, end in zip(before, after)) / 1024
                    times = [datetime.fromisoformat(json.loads(row)["time"]).timestamp()
                             for row in log.read_text().splitlines() if row.startswith("{")]
                    gap = max((end - start for start, end in zip(times, times[1:])), default=0)
                    results[mode] = (cpu, rss)
                    print(f"{mode:<20} {cpu:18.3f}  {rss:14.2f}  {writes:13.1f}  {gap:21.1f}", flush=True)
                finally:
                    stop(process)
        cpu = results["native"][0] - results["pull"][0]
        rss = results["native"][1] - results["pull"][1]
        print(f"Native overhead: {cpu:+.3f} percentage points of one core, {rss:+.2f} MiB peak RSS")
        benchmark_replay(binary, scratch, valkey, write_url, env, stack)
        if cpu > 1.0 or rss > 8.0:
            raise RuntimeError("Native sender exceeded the healthy-state resource targets")

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary")
    parser.add_argument("receivers", nargs="*", default=["prometheus", "victoriametrics", "cortex"])
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--benchmark-seconds", type=float)
    mode.add_argument("--fault-seconds", type=int)
    args = parser.parse_args()
    if args.fault_seconds is not None:
        if args.fault_seconds < 30:
            parser.error("fault test needs at least 30 seconds of receiver throttling")
        test_faults(str(Path(args.binary).resolve()), args.fault_seconds)
        return
    if args.benchmark_seconds is not None:
        if args.benchmark_seconds < 31:
            parser.error("benchmark needs at least 31 seconds per mode")
        benchmark(str(Path(args.binary).resolve()), args.benchmark_seconds)
        return
    for receiver in args.receivers:
        if receiver not in {"prometheus", "victoriametrics", "cortex"}:
            parser.error(f"unknown receiver {receiver}")
        test(str(Path(args.binary).resolve()), receiver)


if __name__ == "__main__":
    main()
