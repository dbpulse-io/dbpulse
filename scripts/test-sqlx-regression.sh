#!/usr/bin/env bash
# Reproduce the SQLx 0.9.0 connection regression and check that the dashboard shows it.
#
# SQLx 0.9.0 stopped setting TCP_NODELAY, which adds about 40 ms to each TLS
# connection. See https://github.com/transact-rs/sqlx/pull/4336. This builds the
# current source twice, once with SQLx 0.9.0, and swaps the binary behind the
# same Prometheus instance: locked version, 0.9.0, locked version again.
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.."

bad_version=0.9.0
pod=dbpulse-sqlx-regression
owner_label=io.dbpulse.sqlx-regression
work="$PWD/target/sqlx-regression"
grafana_port=3003
prometheus_url=http://127.0.0.1:9093

usage() {
    echo "Usage: $0 [run|keep|stop]" >&2
    echo "Each run replaces a pod left by keep." >&2
    echo "  run   test and clean up (default)" >&2
    echo "  keep  test, then leave Grafana running on port $grafana_port" >&2
    echo "  stop  remove the pod left by keep" >&2
    exit 2
}

remove_pod() {
    podman pod exists "$pod" || return 0
    if [[ "$(podman pod inspect --format "{{index .Labels \"$owner_label\"}}" "$pod")" != true ]]; then
        echo "Pod '$pod' belongs to something else." >&2
        exit 1
    fi
    podman pod rm --force "$pod" >/dev/null
}

mode=${1:-run}
case "$mode" in
    # The effect is 40 ms on every connection, so a dozen pulses settle it.
    run) phase_seconds=25 window=20s ;;
    # Longer phases draw a readable graph.
    keep) phase_seconds=90 window=1m ;;
    stop) ;;
    *) usage ;;
esac

# The pod name and ports are fixed, so a second run must not remove this one.
exec 9>"${XDG_RUNTIME_DIR:-/tmp}/$pod.lock"
if ! flock --nonblock 9; then
    echo "Another run of this test is in progress." >&2
    exit 1
fi
remove_pod
[[ "$mode" != stop ]] || exit 0

case "$(uname -sm)" in
    'Linux x86_64') target=x86_64-unknown-linux-musl ;;
    'Linux aarch64') target=aarch64-unknown-linux-musl ;;
    *) echo "This test requires x86-64 or ARM64 Linux with a native musl toolchain." >&2; exit 1 ;;
esac

locked_version() {
    cargo metadata --locked --format-version 1 --manifest-path "$1/Cargo.toml" |
        jq -er '.packages[] | select(.name == "sqlx") | .version'
}

build() {
    # Separate target directories keep both builds cached between runs.
    local source=$1 output=$2
    cargo build --quiet --release --locked --jobs "$jobs" --target "$target" \
        --manifest-path "$source/Cargo.toml" --target-dir "$work/build-$output"
    install -m 0755 "$work/build-$output/$target/release/dbpulse" "$work/$output"
}

mkdir -p "$work"
jobs=$((($(nproc) + 1) / 2))
good_version="$(locked_version .)"
if [[ "$good_version" == "$bad_version" ]]; then
    echo "Cargo.lock already uses SQLx $bad_version. There is nothing to compare." >&2
    exit 1
fi

# The downgrade happens in a copy, so the checkout keeps its lockfile.
rm -rf -- "$work/source"
mkdir "$work/source"
# Keep timestamps, so an unchanged source does not rebuild.
cp -Rp Cargo.toml Cargo.lock build.rs README.md src "$work/source/"
if ! cargo update --quiet --manifest-path "$work/source/Cargo.toml" -p sqlx --precise "$bad_version"; then
    echo "Cargo.toml no longer accepts SQLx $bad_version. Run this test from an older commit." >&2
    exit 1
fi
echo "Building dbpulse with SQLx $good_version and $bad_version"
build . good &
good_build=$!
build "$work/source" bad
wait "$good_build"

# shellcheck disable=SC2329 # invoked by the trap
finish() {
    local status=$?
    if ((status != 0)); then
        podman pod logs --tail 5 "$pod" >&2 || true
    fi
    if ((status != 0)) || [[ "$mode" == run ]]; then
        remove_pod
    fi
}
trap finish EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

# Detached containers must not inherit the lock.
run() {
    local service=$1
    shift
    podman run --detach --pod "$pod" --name "$pod-$service" --image-volume=ignore "$@" >/dev/null 9>&-
}

podman pod create --name "$pod" --label "$owner_label=true" \
    --publish "127.0.0.1:$grafana_port:3000" --publish 127.0.0.1:9093:9090 >/dev/null 9>&-
# shellcheck disable=SC2016 # expands inside the container
run postgres --env POSTGRES_PASSWORD=secret --env POSTGRES_DB=dbpulse --entrypoint bash \
    docker.io/library/postgres:19 -c '
        set -e
        openssl req -x509 -newkey rsa:2048 -nodes -days 30 -subj /CN=localhost \
            -addext subjectAltName=DNS:localhost -keyout /tmp/server.key -out /tmp/server.crt 2>/dev/null
        chown postgres /tmp/server.key
        chmod 0600 /tmp/server.key
        exec docker-entrypoint.sh postgres -c ssl=on \
            -c ssl_cert_file=/tmp/server.crt -c ssl_key_file=/tmp/server.key'
# MariaDB 11.4 and later generate their own certificate.
run mariadb --env MARIADB_ROOT_PASSWORD=secret --env MARIADB_DATABASE=dbpulse \
    --env MARIADB_USER=dbpulse --env MARIADB_PASSWORD=secret docker.io/library/mariadb:12
run prometheus \
    --volume "$PWD/grafana/dev/prometheus.yml:/etc/prometheus/prometheus.yml:ro,z" \
    --volume "$PWD/grafana/alerts.yml:/etc/prometheus/dbpulse-alerts.yml:ro,z" \
    docker.io/prom/prometheus:v3.17.0
if [[ "$mode" == keep ]]; then
    run grafana \
        --env GF_AUTH_ANONYMOUS_ENABLED=true --env GF_AUTH_ANONYMOUS_ORG_ROLE=Viewer \
        --volume "$PWD/grafana/dev/datasource.yml:/etc/grafana/provisioning/datasources/dbpulse.yml:ro,z" \
        --volume "$PWD/grafana/dev/dashboard.yml:/etc/grafana/provisioning/dashboards/dbpulse.yml:ro,z" \
        --volume "$PWD/grafana:/var/lib/grafana/dashboards:ro,z" \
        docker.io/grafana/grafana:13.3.2
fi

probe() {
    local binary=$1 backend=$2 dsn=$3 port=$4
    podman rm --force --ignore "$pod-probe-$backend" >/dev/null
    run "probe-$backend" --env "DBPULSE_DSN=$dsn" --volume "$work/$binary:/dbpulse:ro,z" \
        --entrypoint /dbpulse docker.io/library/postgres:19 \
        --listen 127.0.0.1 --port "$port" --interval 2
}

probes() {
    probe "$1" postgres 'postgres://postgres:secret@tcp(localhost:5432)/dbpulse?sslmode=require' 9300
    probe "$1" mariadb 'mysql://dbpulse:secret@tcp(localhost:3306)/dbpulse?sslmode=require' 9301
}

query() {
    curl -fsSG --max-time 5 --data-urlencode "query=$1" "$prometheus_url/api/v1/query" |
        jq -er '.data.result | if length == 1 then .[0].value[1] | select(test("^[0-9.]+(e-?[0-9]+)?$")) else empty end'
}

# The flagship panel's own query, in milliseconds.
breakdown="$(jq -er '.. | objects | select(.title? == "Operation Duration Breakdown") | .targets[0].expr' grafana/dashboard.json)"
mean_ms() {
    local backend=$1 operation=$2 expr=$breakdown
    expr=${expr//\$window/$window}
    expr=${expr//\$job/dbpulse}
    expr=${expr//\$instance/$backend}
    query "1000 * sum by (operation) (($expr) and on (operation) dbpulse_operation_duration_seconds_count{job=\"dbpulse\", instance=\"$backend\", operation=\"$operation\"})"
}

healthy() {
    local version=$1 attempt
    for ((attempt = 0; attempt < 60; attempt++)); do
        if [[ "$(query "count(dbpulse_pulse{job=\"dbpulse\"} == 1 and on (instance) dbpulse_build_info{sqlx_version=\"$version\"} and on (instance) dbpulse_tls_info)" 2>/dev/null)" == 2 ]]; then
            return
        fi
        sleep 2
    done
    echo "The probes did not report healthy TLS pulses with SQLx $version." >&2
    return 1
}

declare -A connect ping
phase() {
    local name=$1 binary=$2 version=$3 backend
    echo "$name: SQLx $version for ${phase_seconds}s"
    probes "$binary"
    healthy "$version"
    sleep "$phase_seconds"
    for backend in postgres mariadb; do
        connect[$name-$backend]="$(mean_ms "$backend" connect)"
        ping[$name-$backend]="$(mean_ms "$backend" ping)"
    done
}

phase before good "$good_version"
phase regressed bad "$bad_version"
phase fixed good "$good_version"

failed=0
check() {
    local label=$1 expression=$2
    if awk "BEGIN { exit !($expression) }"; then
        echo "ok    $label"
    else
        echo "FAIL  $label ($expression)"
        failed=1
    fi
}

printf '\n%-10s %-10s %14s %14s %14s\n' database operation "$good_version" "$bad_version" "$good_version"
for backend in postgres mariadb; do
    printf '%-10s %-10s %11.2f ms %11.2f ms %11.2f ms\n' \
        "$backend" connect "${connect[before-$backend]}" "${connect[regressed-$backend]}" "${connect[fixed-$backend]}" \
        "$backend" ping "${ping[before-$backend]}" "${ping[regressed-$backend]}" "${ping[fixed-$backend]}"
done
echo
for backend in postgres mariadb; do
    before=${connect[before-$backend]} regressed=${connect[regressed-$backend]} fixed=${connect[fixed-$backend]}
    flat="${ping[before-$backend]}"
    # The limits that mark a Regression in the dashboard and fire the alert.
    check "$backend connect crosses the regression limits" "$regressed > 2 * $before && $regressed - $before > 10"
    check "$backend connect recovers with $good_version" "$fixed < 2 * $before && $fixed - $before < 10"
    for phase in regressed fixed; do
        check "$backend ping stays flat while $phase" \
            "${ping[$phase-$backend]} - $flat < 2 && $flat - ${ping[$phase-$backend]} < 2"
    done
done

if [[ "$mode" == keep ]] && ((failed == 0)); then
    printf '\nGrafana: http://127.0.0.1:%s/d/dbpulse-dashboard/dbpulse?var-datasource=dbpulse-prometheus&var-job=dbpulse&var-instance=postgres&var-window=1m&from=now-15m&to=now\n' "$grafana_port"
    echo "Run 'just test-sqlx-regression stop' to remove the pod."
fi
exit "$failed"
