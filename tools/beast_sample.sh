#!/usr/bin/env bash
# Record a sample of a receiver's raw Beast output, compress it and (optionally) upload it.
#
# Reads only: it connects to the decoder's Beast output (readsb / dump1090 / airspy_adsb via readsb,
# usually port 30005) and never sends anything to it, and it leaves the decoder running.
#
# Easiest: run it with no options and it asks for what it needs:
#
#   curl -fsSL https://raw.githubusercontent.com/caiusseverus/adsb-dashboard/dev/tools/beast_sample.sh | bash
#
# Or give everything as options (add them after "| bash -s --" when piping):
#
#   bash beast_sample.sh -n NAME [-m MINUTES] [-h HOST] [-p PORT] [--lat LAT --lon LON] [--no-upload] [-y]
#
#   -n NAME       a short name for your station, used in the file name (letters, digits, - and _)
#   -m MINUTES    how long to record; default 120. Ctrl-C stops early and still keeps what was recorded.
#   -h HOST       where the decoder runs; default localhost
#   -p PORT       its Beast output port; default 30005. Not 30006 (beast-reduce), which leaves out
#                 the short Mode-S replies this sample is for.
#   --lat, --lon  your receiver's position (decimal degrees). Optional, but the sample can't be used to
#                 locate radars without it. It is written into the sample only if you give it.
#   --no-upload   only make the file; you send it some other way
#   -y            upload without asking first
#
# For a long recording over ssh, run it inside screen or tmux, or with nohup and -y. If the session
# drops, the script stops recording, packages what it has, and (with -y) uploads it.
#
# Output: NAME_YYYYMMDD-HHMMZ.tar in the current directory (your home folder if that can't be written),
# holding beast.gz (the raw stream, gzipped) and meta.json (start and end times, decoder found, position
# if given). About 90-100 MB per hour at a busy site. The upload goes to transfer.whalebone.io (kept 7
# days, 350 MB per file; larger samples go up in parts) and the links are printed at the end and saved
# next to the sample.

# Everything is inside main, called on the last line, so that when this arrives through a pipe
# ("curl ... | bash") bash has read all of it before anything runs. Questions are read from the
# terminal (/dev/tty), not from the pipe.

set -uo pipefail

usage() {
    cat <<'EOF'
Record a sample of your receiver's raw Beast output for radar analysis, and upload it.

  bash beast_sample.sh                 asks for everything it needs
  bash beast_sample.sh -n NAME [-m MINUTES] [-h HOST] [-p PORT] [--lat LAT --lon LON] [--no-upload] [-y]

  -n NAME       a short name for your station (letters, digits, - and _)
  -m MINUTES    how long to record; default 120. Ctrl-C stops early and keeps what was recorded.
  -h HOST       where the decoder runs; default localhost
  -p PORT       its Beast output port; default 30005 (not 30006, beast-reduce)
  --lat, --lon  your receiver's position, decimal degrees; written into the sample only if given
  --no-upload   only make the file
  -y            upload without asking first
EOF
}

die() { echo "error: $*" >&2; exit 1; }

have_tty() { [ -r /dev/tty ] && [ -w /dev/tty ] && { : </dev/tty; } 2>/dev/null; }

# ask PROMPT DEFAULT: one line from the terminal; the default if left blank.
ask() {
    local reply
    if [ -n "$2" ]; then
        read -r -p "$1 [$2]: " reply </dev/tty || reply=""
    else
        read -r -p "$1: " reply </dev/tty || reply=""
    fi
    echo "${reply:-$2}"
}

# yes_no PROMPT DEFAULT(y|n)
yes_no() {
    local reply hint="[y/N]"
    [ "$2" = y ] && hint="[Y/n]"
    read -r -p "$1 $hint " reply </dev/tty || reply=""
    reply="${reply:-$2}"
    [[ "$reply" =~ ^[Yy] ]]
}

valid_name() { [[ "$1" =~ ^[A-Za-z0-9_-]{1,40}$ ]]; }
valid_minutes() { [[ "$1" =~ ^[0-9]+$ ]] && [ "$1" -ge 1 ] && [ "$1" -le 1440 ]; }
valid_degrees() { [[ "$1" =~ ^-?[0-9]{1,3}(\.[0-9]+)?$ ]]; }

# Beast data at host:port within 3 s? (Many 0x1a frame marks in the first 4 KB.)
beast_at() {
    local marks
    marks=$(timeout 3 bash -c "cat </dev/tcp/$1/$2" 2>/dev/null | head -c 4096 | od -An -tx1 -v | tr -s ' \n' '\n' | grep -c '^1a$')
    [ "${marks:-0}" -gt 10 ]
}

# The position the decoder was set up with, if it says: "LAT LON" or nothing.
decoder_position() {
    local file text lat lon
    for file in /run/readsb/receiver.json /run/dump1090-fa/receiver.json /run/dump1090/receiver.json \
                /run/adsb-feeder-ultrafeeder/readsb/receiver.json /usr/local/share/tar1090/html/data/receiver.json; do
        [ -r "$file" ] || continue
        text=$(tr -d '\n' <"$file")
        lat=$(echo "$text" | grep -o '"lat" *: *-\{0,1\}[0-9.]*' | head -1 | sed 's/.*: *//')
        lon=$(echo "$text" | grep -o '"lon" *: *-\{0,1\}[0-9.]*' | head -1 | sed 's/.*: *//')
        if valid_degrees "${lat:-x}" && valid_degrees "${lon:-x}"; then
            echo "$lat $lon"
            return
        fi
    done
}

main() {
    local name="" minutes=120 host="localhost" port=30005 lat="" lon="" upload=1 assume_yes=0
    local upload_site="https://transfer.whalebone.io"
    local part_size=$((340 * 1024 * 1024))
    local interactive=0

    [ $# -eq 0 ] && interactive=1
    while [ $# -gt 0 ]; do
        case "$1" in
            -n) name="${2:-}"; shift 2 ;;
            -m) minutes="${2:-}"; shift 2 ;;
            -h) host="${2:-}"; shift 2 ;;
            -p) port="${2:-}"; shift 2 ;;
            --lat) lat="${2:-}"; shift 2 ;;
            --lon) lon="${2:-}"; shift 2 ;;
            --no-upload) upload=0; shift ;;
            -y) assume_yes=1; shift ;;
            --help|-\?) usage; exit 0 ;;
            *) echo "unknown option: $1" >&2; usage; exit 1 ;;
        esac
    done

    for tool in timeout gzip tar od split; do
        command -v "$tool" >/dev/null || die "$tool is missing (sudo apt install coreutils gzip tar)"
    done
    if ! [ -w . ]; then
        cd "$HOME" || die "cannot write here or in your home folder"
    fi

    if [ "$interactive" = 1 ]; then
        have_tty || die "no terminal to ask questions on; give the details as options (see --help)"
        echo
        echo "This records your receiver's raw Beast output for radar analysis."
        echo "It only reads the decoder's output; your feeders keep running as normal."
        echo

        while :; do
            name=$(ask "A short name for your station (letters, digits, - and _)" "")
            valid_name "$name" && break
            echo "  Please use 1-40 letters, digits, - or _."
        done

        if beast_at "$host" "$port"; then
            echo "Found Beast output at $host:$port."
        else
            echo "No Beast output at $host:$port."
            while :; do
                host=$(ask "Host the decoder runs on" "$host")
                port=$(ask "Its Beast output port" "$port")
                if [[ "$port" =~ ^[0-9]+$ ]] && beast_at "$host" "$port"; then
                    echo "Found Beast output at $host:$port."
                    break
                fi
                echo "  No Beast data there. (readsb and dump1090 usually give it on port 30005.)"
            done
        fi

        while :; do
            minutes=$(ask "How many minutes to record (2 hours or more is best; Ctrl-C stops early)" "$minutes")
            valid_minutes "$minutes" && break
            echo "  Please give a whole number of minutes, 1 to 1440."
        done

        echo
        echo "Your receiver's position is needed to use the sample. It goes only into the sample file."
        local found
        found=$(decoder_position)
        if [ -n "$found" ] && yes_no "Your decoder is set to ${found% *}, ${found#* }. Include that?" y; then
            lat=${found% *} lon=${found#* }
        else
            while :; do
                lat=$(ask "Latitude in decimal degrees (blank to leave out)" "")
                [ -z "$lat" ] && { lon=""; break; }
                lon=$(ask "Longitude in decimal degrees" "")
                valid_degrees "$lat" && valid_degrees "$lon" && break
                echo "  Please give both as decimal degrees, for example 52.123 and -1.234."
            done
        fi

        echo
        echo "When it's done, it can upload the sample to $upload_site, where anyone with the link"
        echo "can download it for 7 days, and print the link for you to send on."
        if yes_no "Upload it when done?" y; then
            upload=1 assume_yes=1
        else
            upload=0
        fi
        if [ -n "${SSH_CONNECTION:-}" ] && [ -z "${TMUX:-}" ] && [[ "${TERM:-}" != screen* ]]; then
            echo
            echo "You're connected over ssh. If the connection drops, recording stops early but what was"
            echo "recorded is kept$( [ "$upload" = 1 ] && echo " and uploaded"). For long recordings, screen or tmux is safer."
        fi
        echo
    else
        [ -n "$name" ] || { echo "error: give your station a name with -n, or run with no options to be asked" >&2; usage; exit 1; }
        valid_name "$name" || die "the name may use letters, digits, - and _ only"
        valid_minutes "$minutes" || die "minutes must be 1 to 1440"
        [[ "$port" =~ ^[0-9]+$ ]] || die "port must be a number"
        if [ -n "$lat$lon" ]; then
            valid_degrees "$lat" && valid_degrees "$lon" || die "--lat and --lon need decimal degrees, both"
        fi
    fi

    [ "$port" = 30006 ] && echo "warning: 30006 is usually beast-reduce, which leaves out the replies this sample is for" >&2
    if [ "$upload" = 1 ]; then
        command -v curl >/dev/null || die "curl is missing (sudo apt install curl), or use --no-upload"
    fi
    if [ "$interactive" = 0 ]; then
        echo "Checking the Beast output at $host:$port ..."
        beast_at "$host" "$port" || die "no Beast data from $host:$port. Is the decoder running, and is its Beast output on that port?"
    fi

    local stamp base work
    stamp=$(date -u +%Y%m%d-%H%MZ)
    base="${name}_${stamp}"
    work=$(mktemp -d "./.${base}.XXXX") || die "cannot make a working folder here"
    trap 'rm -rf "$work"' EXIT

    local needed free
    needed=$((minutes * 110 / 60 + 50))  # MB: compressed sample plus room
    free=$(df -Pm . | awk 'NR==2 {print $4}')
    [ -n "$free" ] && [ "$free" -lt "$needed" ] && die "about ${needed} MB of free space is needed in $(pwd); ${free} MB is free"

    local decoder="" proc
    for proc in readsb dump1090-fa dump1090 airspy_adsb rtl_tcp modesmixer2 mlat-client; do
        pgrep -x "$proc" >/dev/null 2>&1 && decoder="${decoder:+$decoder, }$proc"
    done

    echo "Recording for $minutes min to $(pwd)/${base}.tar (Ctrl-C stops early and keeps what was recorded) ..."
    local start end recorder reported elapsed
    start=$(date +%s.%N)
    # timeout runs the reader itself, so it ends it; its pid is kept to stop it early.
    # Ctrl-C, kill, or a dropped ssh session: stop recording and keep what was recorded.
    trap 'echo; echo "Stopping early."; kill -TERM "$(cat "$work/reader" 2>/dev/null)" 2>/dev/null' INT TERM HUP
    trap 'kill -TERM "$(cat "$work/reader" 2>/dev/null)" 2>/dev/null; rm -rf "$work"' EXIT
    {
        timeout "$((minutes * 60))" cat <"/dev/tcp/$host/$port" &
        echo $! >"$work/reader"
        wait $!
    } | gzip -6 >"$work/beast.gz" &
    recorder=$!
    reported=0
    while kill -0 "$recorder" 2>/dev/null; do
        sleep 2 & wait $! 2>/dev/null
        elapsed=$(( $(date +%s) - ${start%.*} ))
        if kill -0 "$recorder" 2>/dev/null && [ $((elapsed / 60)) -gt "$reported" ]; then
            reported=$((elapsed / 60))
            printf '  %3d of %d min, %s MB so far\n' "$reported" "$minutes" $(( $(stat -c %s "$work/beast.gz") / 1048576 ))
        fi
    done
    wait "$recorder" 2>/dev/null
    trap - INT TERM HUP
    end=$(date +%s.%N)

    local size short
    size=$(stat -c %s "$work/beast.gz")
    [ "$size" -gt 100000 ] || die "the sample is nearly empty ($size bytes); the connection may have dropped"

    # Short Mode-S frames (Beast type '2') carry the replies this is for; a filtered feed has none.
    short=$(gzip -dc "$work/beast.gz" 2>/dev/null | head -c 4000000 | od -An -tx1 -v | tr -s ' \n' '\n' | grep -A1 '^1a$' | grep -c '^32$')
    [ "${short:-0}" -gt 100 ] || echo "warning: the sample has almost no short Mode-S frames; the feed may be filtered (beast-reduce?)" >&2

    {
        printf '{"name": "%s", "start_unix_s": %s, "end_unix_s": %s, "host": "%s", "port": %s' "$name" "$start" "$end" "$host" "$port"
        printf ', "decoder": "%s", "short_frames_in_first_4MB": %s' "$decoder" "${short:-0}"
        [ -n "$lat" ] && printf ', "receiver_lat": %s, "receiver_lon": %s' "$lat" "$lon"
        printf ', "script": "beast_sample.sh 2"}\n'
    } >"$work/meta.json"

    tar -C "$work" -cf "${base}.tar" meta.json beast.gz || die "could not write ${base}.tar"
    local total
    total=$(stat -c %s "${base}.tar")
    printf 'Saved %s (%d MB, %s min recorded).\n' "$(pwd)/${base}.tar" $((total / 1048576)) "$(echo "$end $start" | awk '{printf "%.0f", ($1 - $2) / 60}')"

    [ "$upload" = 1 ] || { echo "Not uploaded. Please send ${base}.tar to whoever asked for it."; exit 0; }
    if [ "$assume_yes" != 1 ]; then
        if ! have_tty; then
            echo "Not uploaded (no terminal to ask on; use -y to upload). Please send ${base}.tar some other way."
            exit 0
        fi
        echo "Upload it to $upload_site? Anyone with the link can download it for 7 days."
        [ -n "$lat" ] && echo "It includes the receiver position you gave."
        yes_no "Upload now?" n || { echo "Not uploaded. Please send ${base}.tar some other way, or run again with -y."; exit 0; }
    fi

    local files=("${base}.tar") file url links="${base}.links.txt"
    if [ "$total" -gt "$part_size" ]; then
        split -b "$part_size" -d -a 2 "${base}.tar" "${base}.tar.part" || die "could not split the sample"
        files=( "${base}.tar.part"* )
        echo "The sample is over 340 MB, so it goes up in ${#files[@]} parts."
    fi
    : >"$links"
    for file in "${files[@]}"; do
        echo "Uploading $file ..."
        url=$(curl --fail --show-error --progress-bar -H "Max-Days: 7" --upload-file "$file" "$upload_site/$(basename "$file")") \
            || die "the upload of $file failed; the sample is still here as $(pwd)/${base}.tar"
        echo "$url" | tee -a "$links"
    done
    [ "${#files[@]}" -gt 1 ] && rm -f "${base}.tar.part"*
    echo
    echo "Done. Please send these links (also saved in $(pwd)/$links) to whoever asked for the sample:"
    cat "$links"
}

main "$@"
