#!/usr/bin/env bash
# Record a sample of a receiver's raw Beast output, compress it and (optionally) upload it.
#
# Reads only: it connects to the decoder's Beast output (readsb / dump1090 / airspy_adsb via readsb,
# usually port 30005) and never sends anything to it, and it leaves the decoder running.
#
#   bash beast_sample.sh -n NAME [-m MINUTES] [-h HOST] [-p PORT] [--lat LAT --lon LON] [--no-upload] [-y]
#
#   -n NAME       a short name for your station, used in the file name (letters, digits, - and _)
#   -m MINUTES    how long to record; default 120. Ctrl-C stops early and still keeps what was recorded.
#   -h HOST       where the decoder runs; default localhost
#   -p PORT       its Beast output port; default 30005. Not 30006 (beast-reduce), which leaves out
#                 the short Mode-S replies this sample is for.
#   --lat, --lon  your receiver's position (decimal degrees). Optional, but the sample can't be used to
#                 locate radars without it. It is written into the sample only if you give it here.
#   --no-upload   only make the file; you send it some other way
#   -y            upload without asking first
#
# For a long recording over ssh, run it inside screen or tmux, or with nohup and -y. If the session
# drops, the script stops recording, packages what it has, and (with -y) uploads it.
#
# Output: NAME_YYYYMMDD-HHMMZ.tar in the current directory, holding beast.gz (the raw stream, gzipped)
# and meta.json (start and end times, decoder found, position if given). About 90-100 MB per hour at a
# busy site. The upload goes to transfer.whalebone.io (kept 7 days, 350 MB per file; larger samples go
# up in parts) and the links are printed at the end and saved next to the sample.

set -uo pipefail

name="" minutes=120 host="localhost" port=30005 lat="" lon="" upload=1 assume_yes=0
upload_site="https://transfer.whalebone.io"
part_size=$((340 * 1024 * 1024))

die() { echo "error: $*" >&2; exit 1; }
usage() { sed -n '2,27p' "$0" | sed 's/^# \{0,1\}//'; exit "${1:-0}"; }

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
        --help|-\?) usage 0 ;;
        *) echo "unknown option: $1" >&2; usage 1 ;;
    esac
done

[ -n "$name" ] || { echo "error: give your station a name with -n" >&2; usage 1; }
[[ "$name" =~ ^[A-Za-z0-9_-]{1,40}$ ]] || die "the name may use letters, digits, - and _ only"
[[ "$minutes" =~ ^[0-9]+$ ]] && [ "$minutes" -ge 1 ] && [ "$minutes" -le 1440 ] || die "minutes must be 1 to 1440"
[[ "$port" =~ ^[0-9]+$ ]] || die "port must be a number"
[ "$port" = 30006 ] && echo "warning: 30006 is usually beast-reduce, which leaves out the replies this sample is for" >&2
if [ -n "$lat$lon" ]; then
    [[ "$lat" =~ ^-?[0-9]+(\.[0-9]+)?$ && "$lon" =~ ^-?[0-9]+(\.[0-9]+)?$ ]] || die "--lat and --lon need decimal degrees, both"
fi

for tool in timeout gzip tar od; do
    command -v "$tool" >/dev/null || die "$tool is missing (sudo apt install coreutils gzip tar)"
done
if [ "$upload" = 1 ]; then
    command -v curl >/dev/null || die "curl is missing (sudo apt install curl), or use --no-upload"
fi

# Reading the stream: bash's own /dev/tcp, else nc. timeout runs the reader itself, so it ends it.
use_tcp=0
if timeout 5 bash -c "exec 3<>/dev/tcp/$host/$port" 2>/dev/null; then
    use_tcp=1
elif ! command -v nc >/dev/null; then
    die "cannot connect to $host:$port (and nc is not installed to try another way)"
fi
read_stream() {  # seconds [pid file]
    if [ "$use_tcp" = 1 ]; then
        timeout "$1" cat <"/dev/tcp/$host/$port" &
    else
        timeout "$1" nc "$host" "$port" </dev/null &
    fi
    local reader=$!
    [ -n "${2:-}" ] && echo "$reader" > "$2"
    wait "$reader"
}

echo "Checking the Beast output at $host:$port ..."
first=$(read_stream 3 2>/dev/null | head -c 4096 | od -An -tx1 -v | tr -s ' \n' '\n' | grep -c '^1a$' || true)
[ "${first:-0}" -gt 10 ] || die "no Beast data from $host:$port. Is the decoder running, and is its Beast output on that port?"

stamp=$(date -u +%Y%m%d-%H%MZ)
base="${name}_${stamp}"
work=$(mktemp -d "./.${base}.XXXX") || die "cannot make a working folder here"
trap 'rm -rf "$work"' EXIT

needed=$((minutes * 110 / 60 + 50))  # MB: compressed sample plus room
free=$(df -Pm . | awk 'NR==2 {print $4}')
[ -n "$free" ] && [ "$free" -lt "$needed" ] && die "about ${needed} MB of free space is needed here; ${free} MB is free"

decoder=""
for proc in readsb dump1090-fa dump1090 airspy_adsb rtl_tcp modesmixer2 mlat-client; do
    pgrep -x "$proc" >/dev/null 2>&1 && decoder="${decoder:+$decoder, }$proc"
done

echo "Recording for $minutes min to ${base}.tar (Ctrl-C stops early and keeps what was recorded) ..."
start=$(date +%s.%N)
stop_reader() { kill -TERM "$(cat "$work/reader" 2>/dev/null)" 2>/dev/null; }
# Ctrl-C, kill, or a dropped ssh session: stop recording and keep what was recorded.
trap 'echo; echo "Stopping early."; stop_reader' INT TERM HUP
trap 'stop_reader; rm -rf "$work"' EXIT
read_stream "$((minutes * 60))" "$work/reader" | gzip -6 > "$work/beast.gz" &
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

size=$(stat -c %s "$work/beast.gz")
[ "$size" -gt 100000 ] || die "the sample is nearly empty ($size bytes); the connection may have dropped"

# Short Mode-S frames (Beast type '2') carry the replies this is for; a filtered feed has none.
short=$(gzip -dc "$work/beast.gz" 2>/dev/null | head -c 4000000 | od -An -tx1 -v | tr -s ' \n' '\n' | grep -A1 '^1a$' | grep -c '^32$' || true)
[ "${short:-0}" -gt 100 ] || echo "warning: the sample has almost no short Mode-S frames; the feed may be filtered (beast-reduce?)" >&2

{
    printf '{"name": "%s", "start_unix_s": %s, "end_unix_s": %s, "host": "%s", "port": %s' "$name" "$start" "$end" "$host" "$port"
    printf ', "decoder": "%s", "short_frames_in_first_4MB": %s' "$decoder" "${short:-0}"
    [ -n "$lat" ] && printf ', "receiver_lat": %s, "receiver_lon": %s' "$lat" "$lon"
    printf ', "script": "beast_sample.sh 1"}\n'
} > "$work/meta.json"

tar -C "$work" -cf "${base}.tar" meta.json beast.gz || die "could not write ${base}.tar"
total=$(stat -c %s "${base}.tar")
printf 'Saved %s (%d MB, %s min recorded).\n' "${base}.tar" $((total / 1048576)) "$(echo "$end $start" | awk '{printf "%.0f", ($1 - $2) / 60}')"

[ "$upload" = 1 ] || { echo "Not uploaded (--no-upload). Send ${base}.tar to whoever asked for it."; exit 0; }
if [ "$assume_yes" != 1 ]; then
    echo "Upload it to $upload_site? Anyone with the link can download it for 7 days."
    [ -n "$lat" ] && echo "It includes the receiver position you gave."
    read -r -p "Upload now? [y/N] " answer
    [[ "$answer" =~ ^[Yy] ]] || { echo "Not uploaded. Send ${base}.tar some other way, or run again with -y."; exit 0; }
fi

files=("${base}.tar")
if [ "$total" -gt "$part_size" ]; then
    split -b "$part_size" -d -a 2 "${base}.tar" "${base}.tar.part" || die "could not split the sample"
    files=( "${base}.tar.part"* )
    echo "The sample is over 340 MB, so it goes up in ${#files[@]} parts (join them with: cat ${base}.tar.part* > ${base}.tar)."
fi

links="${base}.links.txt"
: > "$links"
for file in "${files[@]}"; do
    echo "Uploading $file ..."
    url=$(curl --fail --show-error --progress-bar -H "Max-Days: 7" --upload-file "$file" "$upload_site/$(basename "$file")") \
        || die "the upload of $file failed; the sample is still here as ${base}.tar"
    echo "$url" | tee -a "$links"
done
[ "${#files[@]}" -gt 1 ] && rm -f "${base}.tar.part"*
echo
echo "Done. Please send these links (also saved in $links) to whoever asked for the sample:"
cat "$links"
