#!/bin/bash
# Installs, updates or repairs ADS-B Dashboard on Raspberry Pi OS and Debian.
#
#   curl -fsSL https://github.com/caiusseverus/adsb-dashboard/releases/latest/download/install.sh | sudo bash
#
# Options (after "bash -s --"), or the same as environment variables:
#   --receiver HOST:PORT   ADSB_RECEIVER    --location LAT,LON   ADSB_LOCATION
#   --country NAME         ADSB_COUNTRY     --port NUMBER        ADSB_PORT
#   --version X.Y.Z        ADSB_VERSION     --yes                ADSB_YES=1
#
# Everything is in one function that the last line calls, so half a download does nothing.

main() {
    set -euo pipefail
    local repo=https://github.com/caiusseverus/adsb-dashboard
    local program=/usr/local/lib/adsb-dashboard command=/usr/local/bin/adsb-dashboard
    local version=${ADSB_VERSION:-}
    local args=() arch os_id os_version package folder

    fail() { printf '\n%s\n' "$*" >&2; exit 1; }
    fetch() { curl -fsSL --proto '=https' --retry 3 --connect-timeout 20 "$@"; }

    [[ -z ${ADSB_RECEIVER:-} ]] || args+=(--receiver "$ADSB_RECEIVER")
    [[ -z ${ADSB_LOCATION:-} ]] || args+=(--location "$ADSB_LOCATION")
    [[ -z ${ADSB_COUNTRY:-} ]] || args+=(--country "$ADSB_COUNTRY")
    [[ -z ${ADSB_PORT:-} ]] || args+=(--port "$ADSB_PORT")
    [[ -z ${ADSB_YES:-} ]] || args+=(--yes)
    while (($#)); do
        case $1 in
            --receiver|--location|--country|--port)
                [[ $# -ge 2 ]] || fail "$1 needs a value."
                args+=("$1" "$2"); shift 2 ;;
            --version) [[ $# -ge 2 ]] || fail "$1 needs a value."; version=${2#v}; shift 2 ;;
            --yes) args+=(--yes); shift ;;
            *) fail "Unknown option: $1. Use --receiver, --location, --country, --port, --version or --yes." ;;
        esac
    done

    # What is needed, before anything is changed.
    [[ $EUID == 0 ]] || fail "Run this as root: put sudo before bash."
    os_id=$(. /etc/os-release && echo "${ID:-}"); os_version=$(. /etc/os-release && echo "${VERSION_ID:-}")
    case $os_id:$os_version in
        debian:12|debian:13|raspbian:12|raspbian:13) ;;
        *) fail "This system is not supported: $(. /etc/os-release && echo "${PRETTY_NAME:-unknown}").
Use Raspberry Pi OS 64-bit or Debian, version 12 or 13, or install with Docker: $repo/blob/main/INSTALL.md" ;;
    esac
    case $(dpkg --print-architecture) in
        arm64) arch=arm64 ;;
        amd64) arch=amd64 ;;
        *) fail "This is a 32-bit system, which is not supported.
Use the 64-bit Raspberry Pi OS, or install with Docker on another computer: $repo/blob/main/INSTALL.md" ;;
    esac
    [[ -d /run/systemd/system ]] || fail "This system does not run systemd, which starts the dashboard. Install with Docker instead: $repo/blob/main/INSTALL.md"
    for tool in curl tar gzip sha256sum; do
        command -v "$tool" > /dev/null || fail "$tool is missing. Install it with: sudo apt install $tool"
    done
    (($(df --output=avail -k /usr/local | tail -1) > 1200000)) || fail "Not enough free space in /usr/local: 1.2 GB is needed."

    if [[ -z $version ]]; then
        version=$(fetch -o /dev/null -w '%{url_effective}' "$repo/releases/latest") ||
            fail "GitHub could not be reached. Check this computer's internet connection, then try again."
        version=${version##*/tag/v}
    fi
    [[ $version =~ ^[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.]+)?$ ]] || fail "No published version was found. Try again later."

    if [[ -x $command ]] && "$command" healthy "$version" 2> /dev/null; then
        echo "ADS-B Dashboard $version is installed and works. Nothing was changed."
        "$command" status
        return
    fi

    mkdir -p "$program"
    folder=$(mktemp -d "$program/.install.XXXXXX")
    # shellcheck disable=SC2064  # the folder's name of now
    trap "rm -rf '${folder:?}'; rmdir --ignore-fail-on-non-empty '$program' 2> /dev/null || true" EXIT
    chmod 755 "$folder"
    package=adsb-dashboard-$version-linux-$arch.tar.gz
    echo "Downloading version $version"
    fetch -o "$folder/SHA256SUMS" "$repo/releases/download/v$version/SHA256SUMS" ||
        fail "Version $version could not be downloaded. Check the version and the internet connection, then try again."
    fetch -o "$folder/$package" "$repo/releases/download/v$version/$package" ||
        fail "The package could not be downloaded. Check the internet connection and free space, then try again."
    (cd "$folder" && grep -E "^[0-9a-f]{64} [ *]$package\$" SHA256SUMS | sha256sum --check --status -) ||
        fail "The download is damaged: its checksum is wrong. Nothing was changed. Try again."
    tar xzf "$folder/$package" -C "$folder" || fail "The package could not be unpacked. Nothing was changed."
    rm "$folder/$package"
    "$folder/adsb-dashboard-$version/python/bin/python3" -I "$folder/adsb-dashboard-$version/manager.py" install "${args[@]}"
}

main "$@"
