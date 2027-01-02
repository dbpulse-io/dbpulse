#!/usr/bin/env python3
"""Validate grafana/dashboard.json and replay incidents through its queries.

Structure: panel IDs, grid, collapsed rows, datasources, variables, and every
metric name against the Rust metrics modules. Behaviour: promtool evaluates the
dashboard's own PromQL against synthetic series, including the SQLx 0.9.0
connection regression. Set PROMTOOL to use a local binary, or CONTAINER_ENGINE
to choose between podman and docker.
"""
import json
import os
import re
import shutil
import subprocess
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
IMAGE = "docker.io/prom/prometheus:v3.17.0"
DASHBOARD = json.loads((ROOT / "grafana/dashboard.json").read_text())
DURATION = "dbpulse_operation_duration_seconds"
ATTEMPTS = "dbpulse_operation_attempts_total"
FAILURES = "dbpulse_operation_failure_duration_seconds"


def walk(panels):
    for panel in panels:
        yield panel
        yield from walk(panel.get("panels", []))


PANELS = {panel["id"]: panel for panel in walk(DASHBOARD["panels"])}
ANNOTATIONS = {a["name"]: a for a in DASHBOARD["annotations"]["list"]}


def queries():
    for panel in PANELS.values():
        for target in panel.get("targets", []):
            yield f'{panel["title"]} {target["refId"]}', target
    for name, annotation in ANNOTATIONS.items():
        if "expr" in annotation:
            yield f"annotation {name}", annotation


def check_grid(panels):
    used = {}
    for panel in panels:
        pos = panel["gridPos"]
        assert 0 <= pos["x"] and pos["x"] + pos["w"] <= 24, f'{panel["title"]} leaves the grid'
        for x in range(pos["x"], pos["x"] + pos["w"]):
            for y in range(pos["y"], pos["y"] + pos["h"]):
                other = used.setdefault((x, y), panel["title"])
                assert other == panel["title"], f'{panel["title"]} overlaps {other}'


def check_structure():
    assert len(PANELS) == len(list(walk(DASHBOARD["panels"]))), "duplicate panel ID"
    # Collapsed children keep their own coordinates below their row.
    check_grid(DASHBOARD["panels"])
    for panel in DASHBOARD["panels"]:
        if panel["type"] == "row":
            assert panel["collapsed"] == bool(panel["panels"]), f'{panel["title"]} row state'
            check_grid(panel["panels"])
            assert all(p["gridPos"]["y"] > panel["gridPos"]["y"] for p in panel["panels"])

    required = {r["id"] for r in DASHBOARD["__requires"] if r["type"] == "panel"}
    assert required == {p["type"] for p in PANELS.values()}, "__requires does not match the panel types"

    # An empty stat takes the base colour, which must not read as a status.
    for panel in PANELS.values():
        if panel["type"] == "stat":
            base = panel["fieldConfig"]["defaults"]["thresholds"]["steps"][0]
            assert base == {"color": "#8e8e8e", "value": None}, f'{panel["title"]} colours missing data'

    metrics = ROOT / "src/metrics.rs"
    sources = [metrics, *sorted(metrics.with_suffix("").glob("*.rs"))]
    source = "\n".join(path.read_text() for path in sources)
    exported = set(re.findall(r'"(dbpulse_[a-z0-9_]+)"', source))
    lookups = {v["name"]: v["definition"] for v in DASHBOARD["templating"]["list"] if v["type"] == "query"}
    assert lookups == {
        "job": "label_values(dbpulse_pulse,job)",
        "instance": 'label_values(dbpulse_pulse{job="$job"},instance)',
    }, "unexpected variable query"
    for variable in DASHBOARD["templating"]["list"]:
        assert variable["type"] != "query" or variable["query"]["query"] == variable["definition"], variable["name"]
    variables = {v["name"] for v in DASHBOARD["templating"]["list"]} | {"__range", "__range_s", "__interval"}
    for name, target in queries():
        expr = target["expr"]
        assert target["datasource"] == {"type": "prometheus", "uid": "${datasource}"}, name
        assert set(re.findall(r"\$([A-Za-z_]\w*)", expr)) <= variables, f"{name}: unknown variable"
        for selector in re.findall(r"dbpulse_\w+(?:\{[^}]*\})?", expr):
            metric, _, labels = selector.partition("{")
            assert metric in exported or re.sub(r"_(sum|count|bucket)$", "", metric) in exported, f"{name}: {metric}"
            assert 'job="$job", instance="$instance"' in labels, f"{name}: {metric} is not scoped to the instance"


def substitute(expr, instance, window="5m", interval="1m", span="1h"):
    seconds = int(span[:-1]) * {"m": 60, "h": 3600}[span[-1]]
    for name, value in {  # $__range is a prefix of $__range_s, so it comes second
        "__range_s": str(seconds), "__range": span, "__interval": interval, "window": window, "job": "j", "instance": instance,
    }.items():
        expr = expr.replace(f"${name}", value)
    return expr


def parse_rules():
    """Every query as a recording rule, so promtool rejects one that does not parse."""
    rules = [
        {"record": f"dashboard:query{index}", "expr": substitute(target["expr"], "any")}
        for index, (_, target) in enumerate(queries())
    ]
    return {"groups": [{"name": "parse", "interval": "1000d", "rules": rules}]}


def series(name, values, **labels):
    text = ",".join(f'{k}="{v}"' for k, v in {"job": "j", **labels}.items())
    return {"series": f"{name}{{{text}}}", "values": values}


def steady(instance, operation, seconds, samples, database="postgres"):
    """One observation of the same duration per 30-second scrape."""
    labels = {"instance": instance, "database": database, "operation": operation}
    return [
        series(f"{DURATION}_count", f"0+1x{samples}", **labels),
        series(f"{DURATION}_sum", f"0+{seconds}x{samples}", **labels),
    ]


def shift(instance, operation, before, after, recovered):
    """A day at `before`, 40 minutes at `after`, then 40 minutes recovered."""
    labels = {"instance": instance, "database": "postgres", "operation": operation}
    first, second = before * 2880, before * 2880 + after * 80
    return [
        series(f"{DURATION}_count", "0+1x3040", **labels),
        series(
            f"{DURATION}_sum",
            f"0+{before}x2880 {first + after:.6f}+{after}x79 {second + recovered:.6f}+{recovered}x79",
            **labels,
        ),
    ]


def target(panel, ref="A"):
    return next(t["expr"] for t in PANELS[panel]["targets"] if t["refId"] == ref)


def case(expr, at, expected, instance, **settings):
    """Evaluate a dashboard expression. `expected` maps label text to a value."""
    return {
        "expr": f"round({substitute(expr, instance, **settings)}, 0.0001)",
        "eval_time": at,
        "exp_samples": [{"labels": f"{{{labels}}}", "value": value} for labels, value in expected.items()],
    }


def op(name):
    return f'operation="{name}"'


def incidents():
    """The SQLx regression: TLS connects step from 18 to 62 ms, queries do not move."""
    breakdown, status = target(7), target(36, "E")
    ok, slow, fixed = "23h50m", "24h20m", "25h20m"
    quiet = {op("ping"): 0.0003, op("insert"): 0.0028}
    inputs = (
        shift("sqlx", "connect", 0.018, 0.062, 0.018)
        + steady("sqlx", "ping", 0.0003, 3040)
        + steady("sqlx", "insert", 0.0028, 3040)
        # Hourly maintenance never collects enough samples for a verdict.
        + [
            series(f"{DURATION}_count", "1x2860 2x179", instance="sqlx", database="postgres", operation="drop"),
            series(f"{DURATION}_sum", "0.001x2860 0.9x179", instance="sqlx", database="postgres", operation="drop"),
        ]
        # 1 to 1.9 ms: a large ratio on a small number is not an incident.
        + shift("small", "connect", 0.001, 0.0019, 0.001)
        # 100 to 130 ms: a small ratio with a noticeable cost.
        + shift("slower", "connect", 0.1, 0.13, 0.1)
        + [
            series("dbpulse_build_info", "1x2880 _x160", instance="sqlx", sqlx_version="0.8.6"),
            series("dbpulse_build_info", "_x2881 1x159", instance="sqlx", sqlx_version="0.9.0"),
            # The same build returning after a gap is not an upgrade.
            series("dbpulse_build_info", "1x2860 _x20 1x159", instance="small", sqlx_version="0.9.0"),
        ]
    )
    build = ANNOTATIONS["Build changes"]["expr"]
    return inputs, [
        case(breakdown, ok, {op("connect"): 0.018, **quiet}, "sqlx"),
        case(breakdown, slow, {op("connect"): 0.062, **quiet}, "sqlx"),
        case(breakdown, fixed, {op("connect"): 0.018, **quiet}, "sqlx"),
        case(status, ok, {op("connect"): 0, op("ping"): 0, op("insert"): 0}, "sqlx"),
        case(status, slow, {op("connect"): 2, op("ping"): 0, op("insert"): 0}, "sqlx"),
        case(status, fixed, {op("connect"): 0, op("ping"): 0, op("insert"): 0}, "sqlx"),
        case(target(36), slow, {op("connect"): 0.062, **quiet}, "sqlx"),
        case(target(36, "B"), slow, {op("connect"): 0.0182, **quiet}, "sqlx"),
        case(target(36, "C"), slow, {op("connect"): 0.0438, op("ping"): 0, op("insert"): 0}, "sqlx"),
        case(f'({target(36, "D")}) > 3', slow, {op("connect"): 3.4154}, "sqlx"),
        case(target(27, "C"), slow, {"": 0.0617}, "sqlx"),
        case(status, slow, {op("connect"): 0}, "small"),
        case(status, slow, {op("connect"): 1}, "slower"),
        case(build, "24h2m", {'instance="sqlx", job="j", sqlx_version="0.9.0"': 1}, "sqlx"),
        case(build, "24h2m", {}, "small"),
        case(build, "24h30m", {}, "sqlx"),
    ]


def states():
    """Health and history never turn a replica into an outage or silence into health."""
    def pulse(instance, values, readonly, iterations="1+1x79", up="1x80", **labels):
        labels["instance"] = instance
        inputs = [
            series("dbpulse_pulse", values, **labels),
            series("dbpulse_database_readonly", readonly, database="postgres", **labels),
            series("dbpulse_iterations_total", iterations, database="postgres", status="success", **labels),
        ]
        if up is not None:
            inputs.append(series("up", up, **labels))
        return inputs

    health, history = target(1), target(2)
    inputs = (
        pulse("up", "1x80", "0x80")
        + pulse("down", "1x40 0x39", "0x40 _x40")
        + pulse("replica", "0x80", "1x80")
        + pulse("starting", "0x80", "0x80", iterations="0x80")
        # A scrape between the two gauge updates of a failing pulse.
        + pulse("torn", "1x40 0x39", "0x80")
        + pulse("gone", "1x40 stale", "0x40 stale", "1+1x40 stale", "1x40 0x39")
        # A push-only receiver has probe data without scraper-generated up.
        + pulse("push", "1x40 stale", "0x40 stale", "1+1x40 stale", up=None)
        # A three-minute scrape outage that recovers inside one coarse cell.
        + pulse("gap", "1x69 stale _x5 1x4", "0x69 stale _x5 0x4", "1+1x69 stale _x5 76+1x4", "1x69 0x6 1x3")
        # The same job and instance scraped in two environments.
        + pulse("twice", "1x80", "0x80", environment="a")
        + pulse("twice", "1x80", "0x80", environment="b")
        # An address that rotates every scrape, and target labels named like the reported ones.
        + [
            series("dbpulse_database_host_info", "1 stale " * 40, instance="rotating", database="postgres", host="10.0.0.5"),
            series("dbpulse_database_host_info", "_ 1 " + "stale 1 " * 39, instance="rotating", database="postgres", host="10.0.0.6"),
            series("dbpulse_database_host_info", "1x80", instance="shadowed", host="probe", exported_host="10.0.0.5"),
            series("dbpulse_database_version_info", "1x80", instance="shadowed", version="prod", exported_version="18.4"),
        ]
        + [
            series("dbpulse_database_host_info", "1x28 stale", instance="relabeling", server="a", host="before", exported_host="10.0.0.5"),
            series("dbpulse_database_host_info", "_x28 1x50", instance="relabeling", server="b", host="after", exported_host="10.0.0.5"),
            series("dbpulse_pulse", "1x80", instance="mixed"),
            series(f"{FAILURES}_count", "2x20 3x60", instance="mixed", operation="get", status="error", environment="old"),
            series(f"{FAILURES}_sum", "4x20 14x60", instance="mixed", operation="get", status="error", environment="old"),
            series(f"{FAILURES}_count", "_x30 1x50", instance="mixed", operation="get", status="error", environment="new"),
            series(f"{FAILURES}_sum", "_x30 0.2x50", instance="mixed", operation="get", status="error", environment="new"),
        ]
        # A failover with an outage between the two servers.
        + [
            series("dbpulse_build_info", "1x80", instance="moved", version="0.12.1", sqlx_version="0.9.1",
                   redis_version="1.8.6"),
            series("dbpulse_database_host_info", "1x30 stale", instance="moved", database="postgres", host="10.0.0.5"),
            series("dbpulse_database_host_info", "_x50 1x30", instance="moved", database="postgres", host="10.0.0.6"),
        ]
        # A target label named like ours, so Prometheus renames ours.
        + [
            series(name, values, instance="relabeled", database="reporting", **labels)
            for name, values, labels in (
                ("up", "1x80", {}),
                ("dbpulse_pulse", "1x80", {}),
                ("dbpulse_database_readonly", "0x80", {"exported_database": "postgres"}),
                ("dbpulse_iterations_total", "1+1x79", {"exported_database": "postgres", "status": "success"}),
            )
        ]
        # A single failed scrape between two samples of a coarse graph.
        + pulse("blip", "1x70 0 1x8", "0x70 _ 0x8")
    )
    cases = [
        case(health, "30m", {"": value}, name)
        for name, value in {
            "up": 1, "down": 0, "replica": 2, "starting": 3, "torn": 0, "gone": -1, "unknown": -1, "twice": 1,
        }.items()
    ]
    cases += [
        case(history, "30m", {"": value}, name)
        for name, value in {
            "up": 1, "down": 0, "replica": 2, "starting": 3, "torn": 0, "gone": -1, "unknown": -1, "twice": 1,
        }.items()
    ]
    cases += [
        # The identity rows name the value, and end it when it is not reported.
        case(target(2, "B"), "10m", {'build="0.12.1 · SQLx 0.9.1 · redis-rs 1.8.6"': 1}, "moved"),
        case(target(2, "C"), "10m", {'server="10.0.0.5"': 1}, "moved"),
        case(target(2, "C"), "20m", {"": 0}, "moved"),
        case(target(2, "C"), "30m", {'server="10.0.0.6"': 1}, "moved"),
        case(target(2, "D"), "30m", {"": 0}, "moved"),
        case(target(2, "C"), "10m", {'server="Multiple"': 2}, "rotating"),
        case(target(2, "C"), "10m", {'server="10.0.0.5"': 1}, "shadowed"),
        case(target(2, "D"), "10m", {'release="18.4"': 1}, "shadowed"),
        # Two target labels for one address are one address.
        case(target(2, "C"), "20m", {'server="10.0.0.5"': 1}, "relabeling", interval="10m"),
        # One 10 s failure on an old series and one 0.2 s failure on a new one.
        case(target(33), "20m", {'operation="get", status="error"': 5.162}, "mixed", window="20m"),
        case(target(38, "E"), "20m", {'operation="get"': 5.162}, "mixed", span="20m"),
        case(health, "38m", {"": 1}, "relabeled"),
        case(history, "38m", {"": 1}, "relabeled"),
        case(health, "38m", {"": 1}, "blip"),
        case(history, "38m", {"": 0}, "blip", interval="5m"),
        case(history, "38m", {"": 1}, "blip", interval="1m"),
        case(history, "39m", {"": -1}, "gap", interval="5m"),
        case(health, "39m", {"": 1}, "gap"),
        case(health, "10m", {"": 1}, "push"),
        case(history, "10m", {"": 1}, "push"),
        case(health, "30m", {"": -1}, "push"),
        case(history, "30m", {"": -1}, "push"),
        case(target(3), "30m", {}, "starting"),
        case(target(3), "30m", {'instance="replica", job="j", database="postgres"': 1}, "replica"),
    ]
    return inputs, cases


def reliability():
    """Failures stay visible inside healthy pulses, and zero differs from silence."""
    def attempts(instance, operation, **statuses):
        return [
            series(ATTEMPTS, values, instance=instance, database="mysql", operation=operation, status=status)
            for status, values in statuses.items()
        ]

    labels = {"instance": "a", "database": "mysql"}
    inputs = (
        attempts("a", "insert", success="0+1x120", error="0x120", timeout="0x120")
        # Denied replication status: every attempt fails while the pulse passes.
        + attempts("a", "replication", success="0x120", error="0+1x120", timeout="0x120")
        # A Valkey replica refuses SET on every pulse. That is not a failure.
        + attempts("replica", "set", read_only="0+1x120", success="0x120", error="0x120", timeout="0x120")
        + attempts("demoted", "set", read_only="0+1x60 60x59", success="0x120", error="0x60 0+1x59", timeout="0x120")
        + [series("dbpulse_pulse", "0x120", instance="replica")]
        + [series(ATTEMPTS, "0+1x120", instance="relabeled", database="reporting", exported_database=engine,
                  operation=operation, status="success")
           for engine, operation in (("mysql", "replication"), ("postgres", "replication"), ("valkey", "server_info"))]
        + attempts("a", "drop", success="0x120", error="0x120", timeout="0x120")
        + [
            series("dbpulse_pulse", "1x120", instance="a"),
            series("dbpulse_pulse", "1x120", instance="calm"),
            series(ATTEMPTS, "0+1x120", instance="calm", database="mysql", operation="ping", status="success"),
            # Two slow old failures, a scrape gap, then one fast failure.
            series(f"{FAILURES}_count", "2x98 stale _x9 2x5 3x5", instance="returned", operation="get", status="error"),
            series(f"{FAILURES}_sum", "10x98 stale _x9 10x5 10.2x5", instance="returned", operation="get", status="error"),
            series("dbpulse_pulse", "1x98 stale _x9 1x11", instance="returned"),
            # The first scrape of the agent already carries a TLS failure, and a
            # second one follows. Only the second is known to be recent.
            series("dbpulse_tls_connection_errors_total", "_x110 1x4 2x4", instance="fresh", error_type="handshake"),
            series("dbpulse_pulse", "_x110 0x9", instance="fresh"),
            # Telemetry returns after a long gap with 500 old errors and one new.
            series("dbpulse_tls_connection_errors_total", "500x5 stale _x103 500x5 501x4", instance="gap", error_type="handshake"),
            series("dbpulse_pulse", "1x5 stale _x103 1x10", instance="gap"),
            # An agent restarts after 500 errors and fails once much later.
            series("dbpulse_tls_handshake_duration_seconds_count", "2x5 stale _x103 2x5 3x4", instance="gap", database="postgres"),
            series("dbpulse_tls_handshake_duration_seconds_sum", "10x5 stale _x103 10x5 10.2x4", instance="gap", database="postgres"),
            series("dbpulse_tls_connection_errors_total", "500x50 stale _x48 1x20", instance="reborn", error_type="handshake"),
            series("dbpulse_pulse", "1x120", instance="reborn"),
            # A replica: every pulse gets a read-only answer. A promotion halfway.
            series("dbpulse_iterations_total", "0+1x120", instance="replica", status="read_only"),
            series("dbpulse_iterations_total", "0x120", instance="replica", status="success"),
            series("dbpulse_iterations_total", "0x120", instance="replica", status="error"),
            series("dbpulse_iterations_total", "0+1x60 60x59", instance="promoted", status="read_only"),
            series("dbpulse_iterations_total", "0x60 0+1x59", instance="promoted", status="success"),
            series("dbpulse_iterations_total", "0x120", instance="promoted", status="error"),
            # The agent restarts halfway: 60 failures before, 59 after.
            series("dbpulse_iterations_total", "0+1x60 0+1x59", instance="restarted", status="error"),
            series("dbpulse_iterations_total", "0+1x120", status="success", **labels),
            series("dbpulse_iterations_total", "0x120", status="error", **labels),
            series("dbpulse_errors_total", "500x120", error_type="query", **labels),
            # A labelled series is born with its first failure already counted.
            series(f"{FAILURES}_count", "_x116 1x3", operation="insert", status="timeout", **labels),
            series(f"{FAILURES}_sum", "_x116 5x3", operation="insert", status="timeout", **labels),
            series("dbpulse_tls_connection_errors_total", "_x116 1x3", error_type="handshake", **labels),
            series("dbpulse_last_success_timestamp_seconds", "0x120", **labels),
        ]
    )
    return inputs, [
        case(target(24), "1h", {"": 100}, "a"),
        case(target(35), "1h", {"": 0}, "a"),
        case(target(24), "1h", {}, "missing"),
        case(target(35), "1h", {}, "missing"),
        case(target(24), "1h", {}, "replica"),
        case(target(35), "1h", {"": 0}, "replica"),
        case(target(24), "1h", {"": 100}, "promoted"),
        # 500 lifetime errors predate the range, which saw none.
        case(target(11), "1h", {'error_type="query"': 0}, "a"),
        case(target(4), "1h", {'instance="a", job="j", database="mysql"': -1}, "a"),
        case(target(38, "D"), "1h", {op("insert"): 0, op("replication"): 100}, "a"),
        case(target(38), "1h", {
            'operation="insert", impact="Fails pulse"': 120,
            'operation="replication", impact="Best effort"': 120,
        }, "a"),
        case(target(38), "1h", {
            'operation="replication", impact="Best effort"': 120,
            'operation="replication", impact="Fails pulse"': 120,
            'operation="server_info", impact="Best effort"': 120,
        }, "relabeled"),
        case(target(33), "59m", {'operation="get", status="error"': 0.2}, "returned"),
        # increase() extrapolates one error to the edges of the window.
        case(target(17), "59m", {'error_type="handshake"': 1.0625}, "fresh"),
        case(target(17), "1h", {'error_type="handshake"': 1.1111}, "gap"),
        case(target(16, "B"), "1h", {'database="postgres"': 0.2}, "gap"),
        case(target(17), "51m", {'error_type="handshake"': 1}, "reborn"),
        case(target(35), "1h", {"": 119}, "restarted"),
        case(target(38, "E"), "1h", {op("insert"): 5}, "a"),
        case(target(32), "30m", {'operation="replication", status="error"': 10}, "a"),
        case(target(38, "B"), "1h", {op("insert"): 0, op("replication"): 120}, "a"),
        case(target(38, "C"), "1h", {op("insert"): 0, op("replication"): 0}, "a"),
        case(target(38, "D"), "1h", {}, "replica"),
        # Half the range as a replica, then every write fails.
        case(target(38, "D"), "1h", {op("set"): 100}, "demoted"),
        case(target(32), "30m", {op("none"): 0}, "replica"),
        case(target(32), "30m", {op("none"): 0}, "calm"),
        case(target(32), "30m", {}, "missing"),
        case(target(33), "1h", {'operation="insert", status="timeout"': 5}, "a"),
        case(target(17), "1h", {'error_type="handshake"': 1}, "a"),
        case(target(17), "30m", {'error_type="none"': 0}, "a"),
    ]


def percentiles():
    """Quantiles are withheld until the window holds enough observations."""
    inputs = []
    for instance, step in {"busy": 1, "idle": 0.25}.items():
        labels = {"instance": instance, "database": "valkey", "operation": "get"}
        for name in ("dbpulse_runtime", "dbpulse_connection_duration_seconds"):
            inputs += [series(f"{name}_count", f"0+{step}x130", instance=instance)]
            inputs += [series(f"{name}_bucket", f"0+{step}x130", instance=instance, le=le) for le in ("0.01", "+Inf")]
        inputs += [series(f"{DURATION}_count", f"0+{step}x130", **labels)]
        inputs += [series(f"{DURATION}_bucket", f"0+{step}x130", le=le, **labels) for le in ("0.01", "+Inf")]
    return inputs, [
        case(target(37, "D"), "1h", {op("get"): 0.0099}, "busy"),
        case(target(30), "1h", {op("get"): 0.0099}, "busy"),
        case(target(37, "C"), "1h", {op("get"): 0.0095}, "idle"),
        case(target(37, "D"), "1h", {}, "idle"),
        case(target(6, "B"), "1h", {"": 0.0099}, "busy"),
        case(target(6, "B"), "1h", {}, "idle"),
        case(target(12, "B"), "1h", {"": 0.0099}, "busy"),
        case(target(12, "B"), "1h", {}, "idle"),
        case(target(30), "1h", {}, "idle"),
    ]


def promtool(directory):
    if binary := os.environ.get("PROMTOOL") or shutil.which("promtool"):
        return [binary, "test", "rules", str(Path(directory) / "dashboard.test.json")]
    engine = os.environ.get("CONTAINER_ENGINE") or next(filter(shutil.which, ("podman", "docker")), None)
    if not engine:
        raise SystemExit("Install promtool, podman, or docker to evaluate the dashboard queries.")
    return [engine, "run", "--rm", "--entrypoint=/bin/promtool", "-v", f"{directory}:/t:ro,z", IMAGE,
            "test", "rules", "/t/dashboard.test.json"]


def main():
    check_structure()
    tests = []
    for scenario in (incidents, states, reliability, percentiles):
        inputs, cases = scenario()
        tests.append({"name": scenario.__name__, "interval": "30s", "input_series": inputs, "promql_expr_test": cases})
    with tempfile.TemporaryDirectory() as directory:
        os.chmod(directory, 0o755)
        # promtool reads YAML, which accepts JSON.
        path = Path(directory) / "dashboard.test.json"
        (Path(directory) / "queries.json").write_text(json.dumps(parse_rules()))
        path.write_text(json.dumps({"rule_files": ["queries.json"], "evaluation_interval": "30s", "tests": tests}))
        subprocess.run(promtool(directory), check=True)
    checked = sum(len(t["promql_expr_test"]) for t in tests)
    print(f"Dashboard OK: {len(PANELS)} panels, {len(list(queries()))} queries, {checked} replayed evaluations.")


if __name__ == "__main__":
    main()
