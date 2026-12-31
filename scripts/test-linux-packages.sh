#!/usr/bin/env bash
set -euo pipefail
shopt -s nullglob

out=${1:?Expected the package output directory}
package=${2:?Expected the package name}
version=${3:?Expected the package version}
repository=https://github.com/dbpulse-io/dbpulse

debs=("$out"/*.deb)
rpms=("$out"/*.rpm)
if [[ ${#debs[@]} != 1 || ${#rpms[@]} != 1 ]]; then
    echo "Expected one DEB and one RPM in $out." >&2
    exit 1
fi
deb=${debs[0]}
rpm=${rpms[0]}

expect() {
    local field=$1 actual=$2 expected=$3
    if [[ "$actual" != "$expected" ]]; then
        printf 'Expected %s to be %s, got %s.\n' "$field" "$expected" "$actual" >&2
        exit 1
    fi
}

expect "DEB package" "$(dpkg-deb --field "$deb" Package)" "$package"
expect "DEB version" "$(dpkg-deb --field "$deb" Version)" "$version-1"
expect "DEB architecture" "$(dpkg-deb --field "$deb" Architecture)" "$(dpkg --print-architecture)"
expect "DEB homepage" "$(dpkg-deb --field "$deb" Homepage)" "$repository/blob/main/README.md"
expect "DEB section" "$(dpkg-deb --field "$deb" Section)" "utils"

case "$(uname -m)" in
    x86_64) rpm_arch=x86_64 ;;
    aarch64) rpm_arch=aarch64 ;;
    *) echo "Unsupported native RPM architecture." >&2; exit 1 ;;
esac
expect "RPM identity, architecture, URL and license" \
    "$(rpm -qp --queryformat '%{NAME} %{VERSION}-%{RELEASE} %{ARCH} %{URL} %{LICENSE}' "$rpm")" \
    "$package $version-1 $rpm_arch $repository BSD-3-Clause"

scratch="$(mktemp -d)"
trap 'rm -rf -- "$scratch"' EXIT
dpkg-deb -x "$deb" "$scratch"
test -x "$scratch/usr/bin/$package"
copyright="$scratch/usr/share/doc/$package/copyright"
grep -Fq '2019, Nicolas Embriz' "$copyright"
grep -Fq '2026, dbpulse.io' "$copyright"
files="$(rpm -qp --queryformat '[%{FILEMODES:perms} %{FILENAMES}\n]' "$rpm")"
grep -Fxq -- "-rwxr-xr-x /usr/bin/$package" <<<"$files"
grep -Fxq -- "-rw-r--r-- /usr/share/licenses/$package/LICENSE" <<<"$files"
echo "Verified package identity, executable and license files for $package $version."
