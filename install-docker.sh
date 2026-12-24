#!/bin/sh
# Installs or updates ADS-B Dashboard with Docker.
#
#   curl -fsSL https://github.com/caiusseverus/adsb-dashboard/releases/latest/download/install-docker.sh | sh
#
# Options (after "sh -s --"):
#   --with-updater         update from the dashboard's page. Its container can use Docker, which
#                          amounts to root access to this computer.
#   --receiver HOST:PORT  --location LAT,LON  --country NAME  --port NUMBER
#   --version X.Y.Z       instead of the newest
#   --dir FOLDER          instead of ~/adsb-dashboard
#
# Everything is in one function that the last line calls, so half a download does nothing.

main() {
    set -eu
    repo=https://github.com/caiusseverus/adsb-dashboard
    dir=${HOME:?}/adsb-dashboard updater='' receiver='' location='' country='' port='' version=${ADSB_VERSION:-}
    fail() { printf '\n%s\n' "$*" >&2; exit 1; }
    while [ $# -gt 0 ]; do
        case $1 in
            --with-updater) updater=1; shift; continue ;;
            --yes) shift; continue ;;
            --receiver|--location|--country|--port|--version|--dir) [ $# -ge 2 ] || fail "$1 needs a value." ;;
            *) fail "Unknown option: $1" ;;
        esac
        case $1 in
            --receiver) receiver=$2 ;; --location) location=$2 ;; --country) country=$2 ;;
            --port) port=$2 ;; --version) version=${2#v} ;; --dir) dir=$2 ;;
        esac
        shift 2
    done
    case $port in *[!0-9]*) fail "--port must be a number." ;; esac
    case $receiver in *[!A-Za-z0-9._:-]*) fail "--receiver must look like 192.168.1.10:30005" ;; esac
    case $location in ''|*[0-9],[0-9-]*) ;; *) fail "--location must look like 52.33,4.71" ;; esac

    # What is needed, before anything is changed.
    command -v curl > /dev/null || fail "curl is missing. Install it first."
    command -v docker > /dev/null || fail "Docker is missing. Install it first: https://docs.docker.com/get-docker/"
    docker info > /dev/null 2>&1 || fail "Docker does not answer. Start it, or run this as a user who may use it: put sudo before sh."
    docker compose version > /dev/null 2>&1 || fail "Docker Compose version 2 is missing: https://docs.docker.com/compose/install/"
    engine=$(docker version -f '{{.Server.Version}}')
    [ "${engine%%.*}" -ge 24 ] 2> /dev/null || fail "Docker $engine is too old. Version 24 or later is needed."
    case $(docker info -f '{{.Architecture}}') in
        x86_64|amd64|aarch64|arm64) ;;
        *) fail "This processor type is not supported. A 64-bit system is needed." ;;
    esac
    system=$(docker info -f '{{.OperatingSystem}}')

    if [ -z "$version" ]; then
        version=$(curl -fsSL -o /dev/null -w '%{url_effective}' "$repo/releases/latest") ||
            fail "GitHub could not be reached. Check the internet connection, then try again."
        version=${version##*/tag/v}
    fi
    case $version in [0-9]*.[0-9]*.[0-9]*) ;; *) fail "No published version was found. Try again later." ;; esac
    files=$repo/releases/download/v$version

    mkdir -p "$dir"; cd "$dir"; dir=$(pwd)
    compose_file=
    for f in compose.yaml compose.yml docker-compose.yaml docker-compose.yml; do [ ! -f "$f" ] || { compose_file=$f; break; }; done
    set_line() { # name, value: in .env, which docker compose reads
        touch .env
        { grep -v "^$1=" .env || true; printf '%s=%s\n' "$1" "$2"; } > .env.new
        cat .env.new > .env; rm .env.new
    }
    get_line() { sed -n "s/^$1=//p" .env 2> /dev/null | tail -1; }
    port=${port:-$(get_line HOST_PORT)}; port=${port:-8000}

    if [ -z "$compose_file" ]; then
        # Exit code 7 is a refused connection: nothing uses the port.
        code=0; curl -s -o /dev/null --max-time 3 "http://127.0.0.1:$port/" || code=$?
        [ "$code" = 7 ] || fail "Port $port is used by another program. Choose another one: --port 8080"
        compose_file=docker-compose.yml source=docker-compose.yml
        [ "$system" != "Docker Desktop" ] || source=docker-compose.desktop.yml
        curl -fsSL -o .download "$files/$source" || fail "The download failed. Check the version and the internet connection, then try again."
        mv .download docker-compose.yml
        [ "$port" = 8000 ] || set_line HOST_PORT "$port"
        if [ -n "$receiver" ]; then
            set_line BEAST_HOST "${receiver%:*}"
            case $receiver in *:*) set_line BEAST_PORT "${receiver##*:}" ;; esac
        fi
        [ -z "$location" ] || { set_line RECEIVER_LAT "${location%,*}"; set_line RECEIVER_LON "${location#*,}"; }
        [ -z "$country" ] || set_line HOME_COUNTRY "$country"
    else
        echo "Using $dir/$compose_file as it is."
        [ -z "$receiver$location$country" ] || echo "Your settings are kept. Change them in the dashboard."
    fi

    if [ -n "$updater" ]; then
        echo "The updater's container can use Docker, which amounts to root access to this computer."
        for f in docker-compose.updater.yml updater.sh; do
            curl -fsSL -o .download "$files/$f" || fail "The download failed. Try again."
            mv .download "$f"
        done
        set_line ADSB_STACK_DIR "$dir"
        set_line COMPOSE_FILE "$compose_file:docker-compose.updater.yml"
    fi
    # A version that is named, or was pinned by the updater, stays pinned.
    if [ -n "${ADSB_VERSION:-}$(get_line ADSB_VERSION)" ] || [ "$version" != "$(curl -fsSL -o /dev/null -w '%{url_effective}' "$repo/releases/latest" | sed 's#.*/tag/v##')" ]; then
        set_line ADSB_VERSION "$version"
    fi

    docker compose pull || fail "The image could not be downloaded. Check the internet connection and free space, then try again."
    docker compose up -d
    # It goes on with the old script otherwise: only that file has changed, not the container's settings.
    [ -z "$updater" ] || docker compose up -d --no-deps --force-recreate adsb-updater
    printf 'Waiting until it is ready '
    waited=0
    until docker compose exec -T adsb-dashboard adsb-dashboard ready > /dev/null 2>&1 < /dev/null; do
        waited=$((waited + 1))
        restarts=$(docker inspect -f '{{.RestartCount}}' "$(docker compose ps -aq adsb-dashboard)")
        if [ "$restarts" -gt 1 ] || [ "$waited" -gt 900 ]; then
            docker compose logs --no-log-prefix --tail 12 adsb-dashboard
            fail "It does not start. The lines above say why."
        fi
        printf .; sleep 2
    done
    host=localhost
    [ "$system" = "Docker Desktop" ] || host=$(hostname -I 2> /dev/null | cut -d' ' -f1)
    printf '\n\nADS-B Dashboard %s is running: http://%s:%s\n' "$(docker compose exec -T adsb-dashboard adsb-dashboard version < /dev/null)" "${host:-localhost}" "$port"
    echo "Its files are in $dir. To stop it: docker compose down. Your data is kept."
}

main "$@"
