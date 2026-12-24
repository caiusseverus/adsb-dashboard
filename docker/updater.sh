#!/bin/sh
# Updates the dashboard's container when an administrator asks for it on the dashboard's page.
# It runs in its own container. A request is an empty file, whose contents are never read. Named "test",
# it asks for the newest test version, and otherwise for the newest release.
# A journal is written before the change and removed after it, so a power cut in between is undone too.
set -u
REPO=https://github.com/caiusseverus/adsb-dashboard
RELEASES='https://api.github.com/repos/caiusseverus/adsb-dashboard/releases?per_page=30'
IMAGE=caiusseverus/adsb-dashboard
SERVICE=adsb-dashboard
REQUEST=/update/request STATUS=/update/status JOURNAL=/update/status/journal
QUIET=${QUIET:-300} LONGEST=${LONGEST:-1800} PACE=${PACE:-60}

cd "$ADSB_STACK_DIR" || exit 1
PROJECT=$(docker inspect -f '{{index .Config.Labels "com.docker.compose.project"}}' "$(hostname)") || exit 1
compose() { docker compose -p "$PROJECT" "$@" < /dev/null; }
now() { date +%s; }
plain() { printf %s "$1" | tr -d '"\\' | tr -c ' -~' ' ' | cut -c1-300; }

FROM='' TO='' STARTED=0
report() { # state, then more fields as JSON
    printf '{"state": "%s", "from": "%s", "to": "%s", "started": %s%s}\n' "$1" "$FROM" "$TO" "$STARTED" "$2" > "$STATUS/.new"
    mv "$STATUS/.new" "$STATUS/update.json"
}
step() { echo "$2"; report running ", \"number\": $1, \"steps\": 5, \"step\": \"$(plain "$2")\""; }
finish() { echo "$1: $2"; report "$1" ", \"finished\": $(now), \"message\": \"$(plain "$2")\""; }

latest() { # this address never leads to a draft or a pre-release
    timeout 60 wget -S --spider "$REPO/releases/latest" 2>&1 | sed -n "s#.*[Ll]ocation: *$REPO/releases/tag/v\([0-9]*\.[0-9]*\.[0-9]*\)[[:space:]]*\$#\1#p" | tail -1
}
latest_test() { # the newest of releases and release candidates; without signing in, GitHub lists no drafts
    best=''
    for tag in $(timeout 60 wget -q -O - "$RELEASES" | grep -o '"tag_name": *"v[^"]*"' | cut -d '"' -f 4 |
            grep -xE 'v[0-9]+\.[0-9]+\.[0-9]+(-rc\.[0-9]+)?'); do
        if [ -z "$best" ] || newer "${tag#v}" "$best"; then best=${tag#v}; fi
    done
    echo "$best"
}
newer() { # is $1 newer than $2? A release candidate comes before its release, a development build after it.
    awk -v a="$1" -v b="$2" 'function parts(v, p) {
            p[4] = v ~ /-rc\./ ? 0 : v ~ /-dev\./ ? 2 : 1; p[5] = 0
            if (match(v, /-rc\.[0-9]+/)) p[5] = substr(v, RSTART + 4, RLENGTH - 4)
            sub(/[-+].*/, "", v); split(v, n, "."); for (i = 1; i <= 3; i++) p[i] = n[i] }
        BEGIN { parts(a, x); parts(b, y)
            for (i = 1; i <= 5; i++) if (x[i]+0 != y[i]+0) exit !(x[i]+0 > y[i]+0); exit 1 }'
}
container() { compose ps -aq "$SERVICE" | head -1; }
label() { docker inspect -f '{{index .Config.Labels "org.opencontainers.image.version"}}' "$1"; }
pin() { # the version in the stack's .env, which docker-compose.yml uses
    touch .env; cp -p .env .env.adsb-new
    { grep -v '^ADSB_VERSION=' .env; echo "ADSB_VERSION=$1"; } > .env.adsb-new
    sync; mv .env.adsb-new .env; sync
}

wait_ready() { # version; the reason is in WHY
    began=$(now) news=$began seen='' WHY=''
    while :; do
        id=$(container)
        answer=$(docker exec "$id" adsb-dashboard ready 2>&1) && [ "$(label "$id")" = "$1" ] && return 0
        # shellcheck disable=SC2046  # two words, on purpose
        set -- "$1" $(docker inspect -f '{{.RestartCount}} {{.State.Status}}' "$id")
        if [ "${2:-0}" != 0 ] || [ "${3:-}" = exited ]; then
            WHY="It stopped while starting: $(docker logs --tail 60 "$id" 2>&1 | grep -E '^[A-Za-z_.]*(Error|NoSpace|Exception)' | tail -1)"
            return 1
        fi
        report=$(timeout 10 docker exec "$id" head -c 2000 data/startup.json 2> /dev/null)
        if [ -n "$report" ] && [ "$report" != "$seen" ]; then
            seen=$report news=$(now)
            step 3 "Starting the new version: $(printf %s "$report" | sed -n 's/.*"phase": "\([^"]*\)".*/\1/p')"
        fi
        t=$(now)
        if [ $((t - news)) -gt "$QUIET" ] || [ $((t - began)) -gt "$LONGEST" ]; then
            WHY="It did not become ready: $answer"; return 1
        fi
        sleep 2
    done
}

undo() { # reason
    echo "$1. Putting everything back"
    compose stop "$SERVICE"
    lost=''
    pin "$OLD_TAG"   # first: whatever is wrong with the new version must not stop its own undoing
    copy=$(compose run --rm -T "$SERVICE" copy | tail -1)
    at=$(printf %s "$copy" | sed -n 's/.*"at": \([0-9]*\).*/\1/p')
    case $copy in *"\"to\": \"$TO\""*)
        if [ "${at:-0}" -ge "$STARTED" ]; then
            compose run --rm -T "$SERVICE" restore-database || lost='. The copy of the database could not be put back'
        fi ;;
    esac
    compose up -d --no-deps "$SERVICE"
    reason=$1
    if wait_ready "$FROM"; then finish rolled_back "$reason$lost"
    else finish failed "$reason$lost. The old version does not start either. See: docker compose logs"; fi
    rm -f "$JOURNAL"
}

update() { # the command that finds the version
    FROM=$(label "$(container)") STARTED=$(now) TO=''
    TO=$("$1")
    [ -n "$TO" ] || { finish failed 'GitHub could not be reached'; return; }
    newer "$TO" "$FROM" || { finish failed "Version $FROM is the newest"; return; }
    step 0 Downloading
    docker pull -q "$IMAGE:$TO" > /tmp/pull 2>&1 || { finish failed "The download failed: $(tail -1 /tmp/pull)"; return; }
    step 1 'Checking the image'
    [ "$(label "$IMAGE:$TO")" = "$TO" ] || { finish failed 'The image is not the version it is named after'; return; }
    timeout 600 docker run --rm --network none --entrypoint .venv/bin/python3 "$IMAGE:$TO" self_test.py > /tmp/test 2>&1 ||
        { finish failed "The new version does not run on this computer: $(tail -1 /tmp/test)"; return; }
    short=$(docker exec "$(container)" adsb-dashboard missing-space)
    [ "$short" = 0 ] || { finish failed "$((short / 1000000 + 1)) MB more free space is needed for a copy of the database"; return; }
    # The old image keeps a name of its own: "latest" may be the new one by now.
    OLD_TAG=$(printf %s "$FROM" | tr '+' '-')
    docker tag "$(docker inspect -f '{{.Image}}' "$(container)")" "$IMAGE:$OLD_TAG"
    printf '%s\n' "$FROM" "$TO" "$OLD_TAG" "$STARTED" > "$JOURNAL.new"; sync; mv "$JOURNAL.new" "$JOURNAL"; sync
    step 2 Stopping
    pin "$TO"
    step 3 'Starting the new version'
    if compose up -d --no-deps "$SERVICE" && wait_ready "$TO"; then
        rm -f "$JOURNAL"; sync
        finish 'done' ''
    else undo "${WHY:-The new container could not be started}"; fi
}

adduser -D -H -u 1000 adsb 2> /dev/null
chown 1000:1000 "$REQUEST"; chmod 755 "$STATUS"
WHY=''
if [ -f "$JOURNAL" ]; then
    { read -r FROM; read -r TO; read -r OLD_TAG; read -r STARTED; } < "$JOURNAL"
    undo 'the update was interrupted'
elif grep -q '"state": "running"' "$STATUS/update.json" 2> /dev/null; then
    finish failed 'the update was interrupted'
fi
echo test > "$STATUS/updater"   # this updater knows test versions
trap 'exit 0' TERM INT
last=0
while :; do
    sleep 2 & wait $!
    [ -n "$(ls -A "$REQUEST")" ] || continue
    find=latest; [ ! -e "$REQUEST/test" ] || find=latest_test
    # As adsb, who owns the folder: a link planted there leads nowhere that adsb could not go itself.
    su -s /bin/sh adsb -c "find $REQUEST -mindepth 1 -delete"
    pause=$((last + PACE - $(now)))
    [ "$pause" -le 0 ] || sleep "$pause"
    update "$find"
    last=$(now)
done
