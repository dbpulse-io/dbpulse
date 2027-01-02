"""Measure the Linux cost of native remote write and a vmagent sidecar."""

from contextlib import ExitStack
from datetime import datetime
import json
import os
from pathlib import Path
import subprocess
import tempfile
import time
import uuid

from remote_write_fixture import (
    PENDING, backend, command, container, fetch, metrics_at, port, process_usage, samples,
    stop, unblocked_receiver, wait_until,
)


def add_vmagent(stack, root, listen, write_url, name, interval, instance):
    config = root / "vmagent.yml"
    config.write_text(
        f"global:\n  scrape_interval: {interval}s\nscrape_configs:\n"
        f"  - job_name: dbpulse\n    static_configs:\n"
        f"      - targets: ['127.0.0.1:{listen}']\n        labels:\n          instance: {instance}\n"
    )
    spool = root / "vmagent-spool"
    spool.mkdir()
    agent_port = port()
    command(
        "run", "-d", "--name", name, "--network", "host", "-e", "GOMAXPROCS=1",
        "-v", f"{config}:/etc/vmagent.yml:ro,Z", "-v", f"{spool}:/queue:Z",
        "docker.io/victoriametrics/vmagent:v1.159.0",
        f"-httpListenAddr=127.0.0.1:{agent_port}", "-promscrape.config=/etc/vmagent.yml",
        f"-remoteWrite.url={write_url}", "-remoteWrite.tmpDataPath=/queue",
        "-remoteWrite.forcePromProto=true", stdout=subprocess.DEVNULL,
    )
    stack.callback(command, "rm", "-f", name, stdout=subprocess.DEVNULL)
    pid = int(command("inspect", "--format", "{{.State.Pid}}", name, capture_output=True).stdout)
    wait_until("vmagent metrics", lambda: metrics_at(agent_port))
    return pid, agent_port


def probe_args(binary, valkey, listen, interval, mode, url, spool, instance):
    args = ["taskset", "-c", str(min(os.sched_getaffinity(0))), binary]
    if mode == "native":
        args.append("remote")
    args.extend(("--dsn", f"valkey://tcp(127.0.0.1:{valkey})/0", "--listen", "127.0.0.1",
                 "--port", str(listen), "--interval", str(interval)))
    if mode == "native":
        args.extend(("--url", url, "--instance", instance, "--queue-dir", str(spool)))
    return args


def resource_delta(before, after):
    cpu = sum(end[0] - start[0] for start, end in zip(before, after))
    rss = sum(end[1] for end in after) / 1024
    writes = sum(end[2] - start[2] for start, end in zip(before, after)) / 1024
    return cpu, rss, writes


def probe_gap(log, started, ended):
    times = [datetime.fromisoformat(json.loads(row)["time"]).timestamp()
             for row in log.read_text().splitlines() if row.startswith("{")]
    window = [started, *(at for at in times if started <= at <= ended), ended]
    return max(end - start for start, end in zip(window, window[1:]))


def benchmark_healthy(binary, scratch, valkey, urls, env, prefix, seconds):
    write_url, read_url = urls
    print(f"Healthy 30 s cadence, {seconds:g} s per mode")
    print("mode                 CPU (% of one core)  peak RSS (MiB)  written (KiB)  maximum probe gap (s)", flush=True)
    results = {}
    for mode in ("pull", "native", "vmagent"):
        root = scratch / mode
        root.mkdir()
        listen = port()
        instance = f"benchmark-healthy-{mode}"
        args = probe_args(binary, valkey, listen, 30, mode, write_url, root / "spool", instance)
        metrics_url = f"http://127.0.0.1:{listen}/metrics"
        log = root / "probe.log"
        with log.open("w") as output, subprocess.Popen(args, env=env, stdout=output) as process, ExitStack() as agent:
            try:
                wait_until("benchmark probe", lambda: "\ndbpulse_pulse 1\n" in fetch(metrics_url))
                pids = [process.pid]
                if mode == "vmagent":
                    pid, _ = add_vmagent(agent, root, listen, write_url, prefix + "-agent", 30, instance)
                    pids.append(pid)
                if mode != "pull":
                    selector = f'dbpulse_pulse{{instance="{instance}"}}'
                    wait_until(f"{mode} healthy delivery to VictoriaMetrics", lambda:
                               samples(read_url, selector, time.time()))
                before = [process_usage(pid) for pid in pids]
                wall_start = time.time()
                started = time.monotonic()
                next_scrape = started
                while time.monotonic() < started + seconds:
                    now = time.monotonic()
                    if mode == "pull" and now >= next_scrape:
                        fetch(metrics_url)
                        next_scrape += 30
                    time.sleep(min(1, max(0, started + seconds - now)))
                elapsed = time.monotonic() - started
                wall_end = time.time()
                cpu, rss, writes = resource_delta(before, [process_usage(pid) for pid in pids])
                cpu = cpu / elapsed * 100
                gap = probe_gap(log, wall_start, wall_end)
                results[mode] = (cpu, rss)
                print(f"{mode:<20} {cpu:18.3f}  {rss:14.2f}  {writes:13.1f}  {gap:21.1f}", flush=True)
            finally:
                stop(process)
    cpu = results["native"][0] - results["pull"][0]
    rss = results["native"][1] - results["pull"][1]
    print(f"Native overhead: {cpu:+.3f} percentage points of one core, {rss:+.2f} MiB peak RSS", flush=True)
    return cpu <= 1.0 and rss <= 8.0


def agent_has_pending_data(agent_port):
    metrics = metrics_at(agent_port)
    names = {"vm_persistentqueue_bytes_pending", "vmagent_remotewrite_pending_inmemory_blocks"}
    pending = {key.partition("{")[0]: value for key, value in metrics.items() if key.partition("{")[0] in names}
    assert pending.keys() == names, "vmagent did not expose its pending queue metrics"
    return any(pending.values())


def await_replay(read_url, instance, cutoff, seconds, pending):
    selector = f'dbpulse_pulse{{instance="{instance}"}}'
    query = f"count_over_time({selector}[{seconds}s])"
    recent = f"count_over_time({selector}[3s])"
    # The next outbound attempt may still be in backoff when the receiver returns.
    deadline = time.monotonic() + 60 + max(60, seconds)

    def historical_count():
        results = samples(read_url, query, cutoff)
        return sum(int(float(entry["value"][1])) for entry in results)

    wait_until("first outage sample to reach VictoriaMetrics", historical_count,
               timeout=deadline - time.monotonic())
    first_seen = time.monotonic()

    def replayed():
        if pending() or not samples(read_url, recent, cutoff):
            return None
        count = historical_count()
        return count if count >= seconds * 0.8 else None

    count = wait_until("queued samples to reach VictoriaMetrics", replayed, timeout=deadline - first_seen)
    return count, first_seen


def benchmark_outage(binary, scratch, valkey, urls, env, prefix, seconds, mode):
    write_url, read_url = urls
    root = scratch / f"outage-{mode}"
    root.mkdir()
    listen = port()
    instance = f"benchmark-outage-{mode}"
    log = root / "probe.log"
    with ExitStack() as stack:
        blocked_url, ready = unblocked_receiver(stack, write_url)
        args = probe_args(binary, valkey, listen, 1, mode, blocked_url, root / "spool", instance)
        with log.open("w") as output, subprocess.Popen(args, env=env, stdout=output) as process:
            try:
                wait_until("successful outage probe", lambda: "\ndbpulse_pulse 1\n" in
                           fetch(f"http://127.0.0.1:{listen}/metrics"))
                pids = [process.pid]
                agent_port = None
                if mode == "vmagent":
                    pid, agent_port = add_vmagent(stack, root, listen, blocked_url, prefix + "-outage", 1, instance)
                    pids.append(pid)

                def pending():
                    if agent_port is not None:
                        return agent_has_pending_data(agent_port)
                    return metrics_at(listen)[PENDING] > 0

                before = [process_usage(pid) for pid in pids]
                wall_start = time.time()
                started = time.monotonic()
                time.sleep(seconds)
                elapsed = time.monotonic() - started
                cutoff = time.time()
                after = [process_usage(pid) for pid in pids]
                cpu, rss, writes = resource_delta(before, after)
                gap = probe_gap(log, wall_start, cutoff)
                print(f"{mode}: {elapsed:.1f}s outage at 1s cadence, {cpu / elapsed * 100:.3f}% CPU, "
                      f"{rss:.2f} MiB peak RSS, {writes:.1f} KiB written, {gap:.2f}s max probe gap", flush=True)
                started = time.monotonic()
                ready.set()
                count, first_seen = await_replay(read_url, instance, cutoff, seconds, pending)
                finished = time.monotonic()
                replay = finished - started
                cpu, rss, writes = resource_delta(after, [process_usage(pid) for pid in pids])
                gap = probe_gap(log, cutoff, time.time())
                print(f"{mode}: {count} stored outage snapshots replayed in {replay:.2f}s "
                      f"({count / replay:.2f}/s, first sample after {first_seen - started:.2f}s), "
                      f"{cpu / replay * 100:.3f}% CPU, {rss:.2f} MiB peak RSS, "
                      f"{writes:.1f} KiB written, {gap:.2f}s max probe gap", flush=True)
                if mode == "native" and replay >= elapsed:
                    raise RuntimeError("Native replay did not drain faster than the capture rate")
            finally:
                stop(process)


def benchmark(binary, seconds, outage_seconds):
    prefix = f"dbpulse-rw-bench-{uuid.uuid4().hex[:10]}"
    with tempfile.TemporaryDirectory(prefix=prefix) as root, ExitStack() as stack:
        scratch = Path(root)
        valkey = container(stack, prefix + "-db", "docker.io/valkey/valkey:9.2.2", 6379)
        write, write_path, read, read_path, _ = backend(stack, prefix, "victoriametrics", scratch)
        write_url = f"http://127.0.0.1:{write}{write_path}"
        read_url = f"http://127.0.0.1:{read}{read_path}"
        env = {key: value for key, value in os.environ.items() if not key.startswith("DBPULSE_")}
        within_budget = benchmark_healthy(binary, scratch, valkey, (write_url, read_url), env, prefix, seconds)
        for mode in ("native", "vmagent"):
            benchmark_outage(binary, scratch, valkey, (write_url, read_url), env, prefix, outage_seconds, mode)
        if not within_budget:
            raise RuntimeError("Native sender exceeded the healthy-state resource targets")
