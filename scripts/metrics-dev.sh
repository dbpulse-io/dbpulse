#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.."

pod=dbpulse-metrics-dev
owner_label=io.dbpulse.metrics-dev
image=localhost/dbpulse-metrics-dev
grafana_url=http://127.0.0.1:3002
dashboard_path="/d/dbpulse-dashboard/dbpulse?var-datasource=dbpulse-prometheus&var-job=dbpulse&var-instance=postgres"

pod_exists() {
    local status=0
    podman pod exists "$pod" || status=$?
    case "$status" in
        0|1) return "$status" ;;
        *) exit "$status" ;;
    esac
}

check_owner() {
    local owner
    owner="$(podman pod inspect --format '{{index .Labels "io.dbpulse.metrics-dev"}}' "$pod")"
    if [[ "$owner" != true ]]; then
        echo "Pod '$pod' is already in use." >&2
        exit 1
    fi
}

print_urls() {
    local addresses=127.0.0.1 address
    if [[ "$listen" == 0.0.0.0 ]]; then
        # The ports are bound on IPv4 only. Container bridges are not reachable
        # from other machines.
        addresses="$(ip -json -4 address show up | jq -r '
            .[] | select(.ifname | test("^(docker[0-9]|podman[0-9]|br-[0-9a-f]{12}$|cni|veth|virbr)") | not)
            | .addr_info[] | select(.family == "inet") | .local')"
    fi
    for address in ${addresses:-127.0.0.1}; do
        printf 'Grafana:    http://%s:3002%s\nPrometheus: http://%s:9092\n' \
            "$address" "$dashboard_path" "$address"
    done
}

wait_for_dashboard() {
    local query_url="$grafana_url/api/datasources/proxy/uid/dbpulse-prometheus/api/v1/query"
    # A database made read-only on purpose still answers.
    local answering='dbpulse_pulse{job="dbpulse"} == 1 or on (instance) dbpulse_database_readonly{job="dbpulse"} == 1'
    local attempt
    for ((attempt = 0; attempt < 60; attempt++)); do
        if curl -fs --max-time 2 "$grafana_url/api/dashboards/uid/dbpulse-dashboard" >/dev/null &&
            curl -fsG --max-time 2 --data-urlencode "query=$answering" "$query_url" |
                jq -e '[.data.result[]? | .metric.instance] | sort == ["mariadb", "postgres", "valkey"]' >/dev/null; then
            print_urls
            return
        fi
        sleep 2
    done
    echo "Grafana did not load the dashboard and receive answers from all three databases." >&2
    podman ps -a --filter "pod=$pod" --format '{{.Names}} {{.Status}}' >&2
    podman pod logs --tail 8 "$pod" >&2 || true
    return 1
}

run() {
    local service=$1
    shift
    podman run --detach --pod "$pod" --name "$pod-$service" --image-volume=ignore "$@" >/dev/null
}

monitor() {
    local backend=$1 dsn=$2 port=$3
    run "probe-$backend" --pull=never --env "DBPULSE_DSN=$dsn" "$image" \
        --listen 127.0.0.1 --port "$port" --interval 2
}

case "${1:-}" in
    stop)
        if pod_exists; then
            check_owner
            podman pod rm --force "$pod" >/dev/null
        fi
        exit
        ;;
    start)
        listen=${2:-127.0.0.1}
        case "$listen" in
            127.0.0.1|0.0.0.0) ;;
            *)
                echo "Use 'just metrics' for loopback or 'just metrics 0.0.0.0' for all IPv4 interfaces." >&2
                exit 2
                ;;
        esac
        tools=(podman jq curl)
        [[ "$listen" != 0.0.0.0 ]] || tools+=(ip)
        for tool in "${tools[@]}"; do
            if ! command -v "$tool" >/dev/null; then
                echo "'just metrics' requires $tool." >&2
                exit 1
            fi
        done
        if pod_exists; then
            check_owner
            bindings="$(podman pod inspect --format '{{json .InfraConfig.PortBindings}}' "$pod")"
            if ! jq -e --arg listen "$listen" '
                .["3000/tcp"] == [{HostIp: $listen, HostPort: "3002"}] and
                .["9090/tcp"] == [{HostIp: $listen, HostPort: "9092"}]
            ' <<<"$bindings" >/dev/null; then
                echo "The metrics pod has different port bindings. Run 'just metrics-stop' before changing the listen address." >&2
                exit 1
            fi
            podman pod start "$pod" >/dev/null
            wait_for_dashboard
            exit
        fi
        ;;
    *)
        echo "Usage: $0 start [127.0.0.1|0.0.0.0] | stop" >&2
        exit 2
        ;;
esac

case "$(uname -sm)" in
    'Linux x86_64') arch=amd64; target=x86_64-unknown-linux-musl ;;
    'Linux aarch64') arch=arm64; target=aarch64-unknown-linux-musl ;;
    *)
        echo "The local metrics stack requires x86-64 or ARM64 Linux with a native musl toolchain." >&2
        exit 1
        ;;
esac

context="$(mktemp -d)"
pod_id=
cleanup() {
    local status=$?
    rm -rf -- "$context"
    if ((status != 0)) && [[ -n "$pod_id" ]]; then
        podman pod rm --force --ignore "$pod_id" >/dev/null
    fi
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

cargo build --release --locked --target "$target"
metadata="$(cargo metadata --locked --no-deps --format-version 1)"
target_dir="$(jq -er '.target_directory' <<<"$metadata")"
install -D -m 0644 "$target_dir/$target/release/dbpulse" "$context/bin/$arch/dbpulse"
podman build --quiet --build-arg "TARGETARCH=$arch" --file Dockerfile --tag "$image" "$context"
version="$(jq -er '.packages[0].version' <<<"$metadata")"
CONTAINER_ENGINE=podman bash .github/container/smoke-test.sh "$image" "$version"

pod_id="$(podman pod create --name "$pod" --label "$owner_label=true" \
    --publish "$listen:3002:3000" --publish "$listen:9092:9090")"
run postgres --env POSTGRES_PASSWORD=secret --env POSTGRES_DB=dbpulse docker.io/library/postgres:19
run mariadb --env MARIADB_ROOT_PASSWORD=secret --env MARIADB_DATABASE=dbpulse \
    --env MARIADB_USER=dbpulse --env MARIADB_PASSWORD=secret docker.io/library/mariadb:12
run valkey docker.io/valkey/valkey:9

monitor postgres 'postgres://postgres:secret@tcp(127.0.0.1:5432)/dbpulse' 9300
monitor mariadb 'mysql://dbpulse:secret@tcp(127.0.0.1:3306)/dbpulse' 9301
monitor valkey 'valkey://tcp(127.0.0.1:6379)/0' 9302

run prometheus \
    --volume "$PWD/grafana/dev/prometheus.yml:/etc/prometheus/prometheus.yml:ro,z" \
    --volume "$PWD/grafana/alerts.yml:/etc/prometheus/dbpulse-alerts.yml:ro,z" \
    docker.io/prom/prometheus:v3.17.0
run grafana \
    --env GF_AUTH_ANONYMOUS_ENABLED=true --env GF_AUTH_ANONYMOUS_ORG_ROLE=Viewer \
    --volume "$PWD/grafana/dev/datasource.yml:/etc/grafana/provisioning/datasources/dbpulse.yml:ro,z" \
    --volume "$PWD/grafana/dev/dashboard.yml:/etc/grafana/provisioning/dashboards/dbpulse.yml:ro,z" \
    --volume "$PWD/grafana:/var/lib/grafana/dashboards:ro,z" \
    docker.io/grafana/grafana:13.3.2
wait_for_dashboard
