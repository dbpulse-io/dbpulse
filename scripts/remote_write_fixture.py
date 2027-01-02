"""Shared local containers, HTTP fixtures, and process helpers for remote write."""

from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import socket
import subprocess
import threading
import time
from urllib.error import HTTPError
from urllib.parse import urlencode, urlparse
from urllib.request import Request, urlopen


ENGINE = os.environ.get("CONTAINER_ENGINE", "podman")
VM = "docker.io/victoriametrics"
VM_VERSION = "v1.159.0-cluster"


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


def samples(url, query, when, headers=None):
    params = urlencode({"query": query, "time": when})
    return json.loads(fetch(f"{url}?{params}", headers))["data"]["result"]


def victoria_paths(tenant):
    base = "/prometheus/api/v1"
    return f"/insert/{tenant}{base}/write", f"/select/{tenant}{base}/query"


def port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def process_usage(pid):
    proc = Path(f"/proc/{pid}")
    fields = (proc / "stat").read_text().rsplit(")", 1)[1].split()
    cpu = (int(fields[11]) + int(fields[12])) / os.sysconf("SC_CLK_TCK")
    peak = next(int(row.split()[1]) for row in (proc / "status").read_text().splitlines()
                if row.startswith("VmHWM:"))
    written = next(int(row.split()[1]) for row in (proc / "io").read_text().splitlines()
                   if row.startswith("write_bytes:"))
    return cpu, peak, written


def container(stack, name, image, listen, *arguments, network=None, mount=None):
    flags = ["-d", "--name", name, "--pull=missing"]
    if network:
        flags.extend(("--network", network))
    if mount:
        flags.extend(("-v", mount))
    if listen:
        flags.extend(("-p", f"127.0.0.1::{listen}/tcp"))
    command("run", *flags, image, *arguments, stdout=subprocess.DEVNULL)
    stack.callback(command, "rm", "-f", name, stdout=subprocess.DEVNULL)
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
        write_path, read_path = victoria_paths(42)
        return write, write_path, read, read_path, {}
    listen = container(
        stack, prefix, "quay.io/cortexproject/cortex:v1.22.0", 9009,
        "-target=distributor,ingester,querier,store-gateway", "-server.http-listen-port=9009",
        "-blocks-storage.backend=filesystem",
        "-blocks-storage.filesystem.dir=/tmp/blocks", "-blocks-storage.tsdb.dir=/tmp/tsdb",
        "-blocks-storage.bucket-store.sync-dir=/tmp/tsdb-sync",
        "-ring.store=inmemory", "-distributor.replication-factor=1",
        "-limits.query-store-after=1h", "-querier.store-gateway-addresses=127.0.0.1:9095",
    )
    return listen, "/api/v1/push", listen, "/prometheus/api/v1/query", {"X-Scope-OrgID": "test-client"}


def serve_http(stack, handler, tls=None):
    server = ThreadingHTTPServer(("127.0.0.1", 0), handler)
    stack.callback(server.server_close)
    if tls is not None:
        server.socket = tls.wrap_socket(server.socket, server_side=True)
    worker = threading.Thread(target=server.serve_forever, daemon=True)
    worker.start()
    stack.callback(server.shutdown)
    scheme = "https" if tls is not None else "http"
    return f"{scheme}://127.0.0.1:{server.server_port}"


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

    return f"{serve_http(stack, Proxy)}{urlparse(url).path}", ready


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
        "remote", "--dsn", f"valkey://tcp(127.0.0.1:{valkey})/0",
        "--listen", "127.0.0.1", "--port", str(listen), "--interval", "1",
        "--url", url, "--instance", instance, "--queue-dir", str(spool),
    ]
