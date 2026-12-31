#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.."

stub_dir="$(mktemp -d)"
trap 'rm -rf -- "$stub_dir"' EXIT
cat > "$stub_dir/gh" <<'STUB'
#!/usr/bin/env bash
printf '%s' "${RELEASE_TAGS:-}"
STUB
chmod +x "$stub_dir/gh"
export PATH="$stub_dir:$PATH"
export GITHUB_REPOSITORY=dbpulse-io/dbpulse
export RELEASE_TAGS=

check() {
    bash .github/scripts/check-release-version.sh "$1"
}

reject() {
    local result
    if result="$(check "$1" 2>&1)"; then
        echo "Unexpectedly accepted $1 with tags: $RELEASE_TAGS" >&2
        exit 1
    fi
    [[ "$result" == *"$2"* ]] || { printf '%s\n' "$result" >&2; exit 1; }
}

reject 0.12.0 'After 0.12.0'
reject 0.11.0 'After 0.12.0'
check 0.12.1
check 0.13.0
check 1.0.0
RELEASE_TAGS=$'0.13.0\n0.14.0-rc.1'
reject 0.12.1 'After 0.13.0'
check 0.13.1
echo 'Release version checks passed with and without a stable tag.'
