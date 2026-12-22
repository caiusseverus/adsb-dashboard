#!/usr/bin/env bash
# Run from the repository root. All input and per-aircraft files remain local.
set -euo pipefail
umask 077
root=$PWD
replay=$(realpath "${1:?replay.csv}")
catalogue=$(realpath "${2:?radars.json}")
out=$(realpath -m "${3:?new private output directory}")
mode=${4:-sample}
case "$mode" in
  quiet) options=(--quiet); cohort=group ;;
  sample) options=(); cohort=sample ;;
  *) echo 'expected quiet or sample' >&2; exit 2 ;;
esac
python3 tools/localise_survey_inputs.py "$replay" "$out" "${options[@]}"
scratch=$(mktemp -d)
trap 'rm -f "$scratch/runner" "$scratch/changed" "$scratch/removed"; rmdir "$scratch"' EXIT
(cd radar-core && go test -c -o "$scratch/runner" ./cmd/radar-core)
run_survey() {
  env -i PATH="$PATH" GOMAXPROCS=2 LOCALISE_REPLAY_CSV="$1" \
    LOCALISE_REPLAY_RADARS="$catalogue" SURVEY_TARGETS="$out/$2.txt" \
    SURVEY_OUT="$out/$3.csv" "$scratch/runner" \
    -test.run '^TestBlindObservationSurvey$' -test.v >"$out/$3.log" 2>&1
}
report_survey() {
  python3 "$root/tools/localise_survey_report.py" --replay "$replay" \
    --decisions "$out/$1.csv" --targets "$out/$2.txt" --out "$out/$3"
}
run_survey "$replay" "$cohort-all" original
report_survey original "$cohort" "$cohort"
for variant in changed removed; do
  awk -F, -v variant="$variant" 'BEGIN{OFS=","} NR==FNR{a[$1]=1; next}
    $1=="p" && ($5 in a) {if(variant=="removed")next; $7=-20; $8=100} {print}' \
    "$out/$cohort-all.txt" "$replay" > "$scratch/$variant"
  run_survey "$scratch/$variant" "$cohort-all" "$variant"
  cmp "$out/original.csv" "$out/$variant.csv"
done
if [[ -s "$out/unpositioned.txt" ]]; then
  run_survey "$replay" unpositioned native
  report_survey native unpositioned native
  report_survey original unpositioned unpositioned
fi
if [[ $mode == quiet ]]; then
  run_survey "$replay" single-all single
  report_survey single single single-single
  report_survey original single group-single
  awk -F, '$1=="r"{print $5}' "$replay" | sort -nu > "$out/all.txt"
  head -1 "$out/single.csv" > "$out/individual.csv"
  i=0
  while read -r id; do
    i=$((i+1))
    echo "$id" > "$out/target$i.txt"
    run_survey "$replay" "target$i" "individual$i"
    tail -n +2 "$out/individual$i.csv" >> "$out/individual.csv"
  done < "$out/all.txt"
  report_survey individual all all-individual
fi
sha256sum "$replay" "$catalogue" "$out/"*.txt "$out/"*.csv > "$out/manifest.sha256"
