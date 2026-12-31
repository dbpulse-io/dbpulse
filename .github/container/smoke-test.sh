#!/usr/bin/env bash
set -euo pipefail

image=${1:?Expected an image reference}
version=${2:?Expected the dbpulse version}
engine=${CONTAINER_ENGINE:-docker}
options=(--read-only --network=none --cap-drop=ALL --security-opt=no-new-privileges)

user="$("$engine" image inspect --format '{{.Config.User}}' "$image")"
[[ "$user" == 65534:65534 ]] || { echo "Expected dbpulse to run as 65534:65534, got '$user'." >&2; exit 1; }
actual="$("$engine" run --rm "${options[@]}" "$image" -V)"
[[ "$actual" == "dbpulse $version" ]] || { echo "Unexpected image version: $actual" >&2; exit 1; }
help="$("$engine" run --rm "${options[@]}" "$image")"
grep -Fq 'Usage: dbpulse' <<<"$help"

container=
trap 'if [[ -n "$container" ]]; then "$engine" rm -f "$container" >/dev/null; fi' EXIT
for signal in SIGTERM SIGINT; do
    container="$("$engine" run --detach --stop-signal "$signal" "${options[@]}" "$image" \
        --dsn 'valkey://tcp(127.0.0.1:1)/0' --listen 127.0.0.1)"
    for ((attempt = 0; attempt < 25; attempt++)); do
        logs="$("$engine" logs "$container" 2>&1)"
        if grep -Fq 'Listening on 127.0.0.1:' <<<"$logs"; then
            break
        fi
        sleep 0.2
    done
    if ((attempt == 25)); then
        printf 'dbpulse did not start its metrics listener.\n%s\n' "$logs" >&2
        exit 1
    fi
    "$engine" stop --time 3 "$container" >/dev/null
    status="$("$engine" inspect --format '{{.State.ExitCode}}' "$container")"
    [[ "$status" == 0 ]] || { echo "Expected dbpulse to exit cleanly on $signal, got $status." >&2; exit 1; }
    "$engine" rm "$container" >/dev/null
    container=
done
echo "$actual runs as $user, displays help by default, and stops cleanly."
